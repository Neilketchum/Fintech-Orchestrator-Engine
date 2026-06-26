// =============================================================================
//  Orchestrator — the brain of the engine
// =============================================================================
//  Responsibilities:
//    * start a new instance from a definition (idempotently)
//    * dispatch a task to the right worker and interpret the result
//    * on success: merge output → context, compute next node(s) via the DAG,
//      create the next task(s), advance instance status — all atomically
//    * on retryable failure: schedule exponential backoff
//    * on permanent failure / exhausted retries: dead-letter + fail the instance
//    * on in_progress: park the task in WAITING (async machine or human)
//    * resume a parked task when its webhook / human completion arrives
//    * recover after a crash by re-dispatching non-terminal work
//
//  INTERVIEW FRAMING: in production I would NOT hand-roll this — I'd use Temporal
//  or AWS Step Functions for durable execution, retries, and human-task parking.
//  This class exists to show I understand *what those tools do for me* and the
//  invariants they protect (atomic advance, idempotency, optimistic locking,
//  crash recovery). All workflow state lives in the DB, never in memory, which is
//  precisely why a managed orchestrator can pick up where a crashed one left off.
// =============================================================================

import { DEFAULT_RETRY_POLICY, type RetryPolicy, type TaskContext, type TaskNode } from './types.js';
import { parseDefinition, getNode, getNextNodes, validateWorkflow } from './dag.js';
import { assertTransition } from './stateMachine.js';
import type { WorkerRegistry } from '../workers/registry.js';
import type {
  NewTaskSpec,
  TaskRow,
  WorkflowRepository,
} from '../persistence/repository.js';

/// Pluggable clock + id/key generators so the engine is deterministic in tests.
export interface EngineDeps {
  repo: WorkflowRepository;
  registry: WorkerRegistry;
  now(): Date;
  newId(): string;
  log?(event: string, data: Record<string, unknown>): void;
}

export class Orchestrator {
  constructor(private readonly deps: EngineDeps) {}

  private log(event: string, data: Record<string, unknown>): void {
    this.deps.log?.(event, data);
  }

  // ===========================================================================
  //  START — create a new workflow instance (idempotent)
  // ===========================================================================
  /// `idempotencyKey` is client-supplied (generated when the form renders). A
  /// double-clicked Submit reuses the same key, so we return the existing
  /// instance instead of opening a second loan. The @unique DB constraint is the
  /// final backstop if two requests race past the read check.
  async startWorkflow(args: {
    definitionId: string;
    idempotencyKey: string;
    initialContext?: Record<string, unknown>;
    actor: string;
  }): Promise<{ instanceId: string; created: boolean }> {
    const existing = await this.deps.repo.findInstanceByIdempotencyKey(args.idempotencyKey);
    if (existing) {
      this.log('start.idempotent_hit', { instanceId: existing.id });
      return { instanceId: existing.id, created: false };
    }

    const defRow = await this.deps.repo.getDefinition(args.definitionId);
    if (!defRow) throw new Error(`Definition ${args.definitionId} not found`);
    const def = parseDefinition(defRow);
    validateWorkflow(def); // cheap insurance; normally validated at publish time

    const context = args.initialContext ?? {};
    const startNode = getNode(def, def.startNodeId);

    // Build the very first task(s). The start node is usually a single node, but
    // the model supports a fan-out start too.
    const firstTasks: NewTaskSpec[] = [this.buildTaskSpec(startNode, context)];

    const { instance } = await this.deps.repo.createInstanceWithFirstTasks({
      definitionId: def.id,
      bankId: def.bankId,
      idempotencyKey: args.idempotencyKey,
      context,
      startNodeId: def.startNodeId,
      tasks: firstTasks,
      transition: {
        fromStatus: 'NONE',
        toStatus: 'RUNNING',
        actor: args.actor,
        reason: 'workflow started',
      },
    });

    this.log('start.created', { instanceId: instance.id });

    // Dispatch the first task(s). In production this is "enqueue onto SQS and a
    // worker pool drains it"; here we drive it inline for a legible demo.
    for (const task of (await this.deps.repo.getOpenTasksForInstance(instance.id))) {
      await this.dispatchTask(task.id);
    }

    return { instanceId: instance.id, created: true };
  }

  // ===========================================================================
  //  DISPATCH — run one task through its worker and interpret the outcome
  // ===========================================================================
  async dispatchTask(taskId: string): Promise<void> {
    const task = await this.deps.repo.getTask(taskId);
    if (!task) return;
    // Only PENDING/FAILED(retry-due) tasks are dispatchable. Skipping others
    // makes dispatch idempotent — a duplicate queue delivery is harmless.
    if (task.status !== 'PENDING' && task.status !== 'FAILED') {
      this.log('dispatch.skip_not_dispatchable', { taskId, status: task.status });
      return;
    }

    // Claim the task with the optimistic lock. If someone else claimed it first
    // (a duplicate SQS message, a racing retry), our update touches 0 rows and we
    // bail — exactly one worker ever runs a given attempt.
    const claimed = await this.deps.repo.markTaskInProgress(task.id, task.version);
    if (!claimed) {
      this.log('dispatch.lost_claim', { taskId });
      return;
    }

    const instance = await this.deps.repo.getInstance(task.workflowInstanceId);
    if (!instance) return;

    const worker = this.deps.registry.get(task.taskType);
    if (!worker) {
      // Mis-authored recipe: no code for this task type. Permanent failure.
      await this.failPermanently(task, 'no worker registered for taskType');
      return;
    }

    const ctx: TaskContext = {
      workflowInstanceId: task.workflowInstanceId,
      taskId: task.id,
      taskType: task.taskType,
      idempotencyKey: task.idempotencyKey,
      attemptNumber: task.attemptNumber,
      bankId: instance.bankId,
    };

    let result;
    try {
      result = await worker.execute(task.input, ctx);
    } catch (err) {
      // A worker that *throws* (rather than returning a failed result) is treated
      // as a retryable failure — could be a transient bug or infra hiccup.
      result = {
        status: 'failed' as const,
        error: err instanceof Error ? err.message : String(err),
        retryable: true,
      };
    }

    // Re-read the task to get the version bumped by markTaskInProgress.
    const claimedTask = await this.deps.repo.getTask(task.id);
    if (!claimedTask) return;

    switch (result.status) {
      case 'success':
        await this.handleSuccess(claimedTask, result.output as Record<string, unknown>);
        break;
      case 'in_progress':
        // Park on async/human work. The webhook or completion call resumes it.
        await this.deps.repo.markTaskWaiting(
          claimedTask.id,
          result.waitToken,
          claimedTask.version,
        );
        // A human task means the *instance* is waiting on a person.
        this.log('dispatch.parked', { taskId, waitToken: result.waitToken });
        break;
      case 'failed':
        if (result.retryable && claimedTask.attemptNumber < claimedTask.maxAttempts) {
          await this.scheduleRetry(claimedTask, result.error);
        } else {
          await this.failPermanently(claimedTask, result.error);
        }
        break;
    }
  }

  // ===========================================================================
  //  RESUME — a parked task's webhook / human completion arrived
  // ===========================================================================
  /// Called by:
  ///   * POST /tasks/:id/complete       (human clicks Approve)
  ///   * POST /webhooks/extraction      (Textract finished)
  ///   * the polling fallback           (webhook never arrived)
  /// All three converge here. `waitToken` authenticates + locates the task.
  async completeWaitingTask(args: {
    waitToken: string;
    output: Record<string, unknown>;
  }): Promise<{ accepted: boolean }> {
    const task = await this.deps.repo.getTaskByWaitToken(args.waitToken);
    if (!task) {
      this.log('resume.unknown_token', { waitToken: args.waitToken });
      return { accepted: false };
    }
    // Idempotent: if the task is already COMPLETED (duplicate webhook, double
    // click), accept silently and do nothing.
    if (task.status === 'COMPLETED') {
      return { accepted: true };
    }
    if (task.status !== 'WAITING') {
      this.log('resume.not_waiting', { taskId: task.id, status: task.status });
      return { accepted: false };
    }
    await this.handleSuccess(task, args.output);
    return { accepted: true };
  }

  // ===========================================================================
  //  Internal: success path → merge context, compute next, advance atomically
  // ===========================================================================
  private async handleSuccess(task: TaskRow, output: Record<string, unknown>): Promise<void> {
    const instance = await this.deps.repo.getInstance(task.workflowInstanceId);
    if (!instance) return;

    const defRow = await this.deps.repo.getDefinition(instance.definitionId);
    if (!defRow) return;
    const def = parseDefinition(defRow);
    const node = getNode(def, task.nodeId);

    // Write the task output into the instance context under the node's outputKey
    // so downstream nodes can read it.
    const outputKey = node.outputKey ?? task.taskType;
    const newContext = { ...instance.context, [outputKey]: output };

    // Compute next node(s) from the DAG. Conditions are evaluated against the
    // just-produced output overlaid on context (so an edge can branch on
    // `decision === 'approved'`).
    const branchData = { ...newContext, ...output };
    const nextNodes = getNextNodes(def, task.nodeId, branchData);

    // ── Concurrency check ──────────────────────────────────────────────────
    // For a fan-out (parallel branches), a node should only advance once ALL its
    // sibling tasks are done. We check whether any OTHER open tasks remain for
    // this instance before declaring branches complete.
    const openTasks = (await this.deps.repo.getOpenTasksForInstance(instance.id))
      .filter((t) => t.id !== task.id && t.status !== 'COMPLETED');

    const nextStatus = this.computeInstanceStatus(nextNodes, openTasks.length, instance.status);

    // Build the next task specs. If a successor node has multiple predecessors
    // (a join), we only create it when the LAST predecessor finishes — i.e. when
    // there are no other open tasks. Otherwise we defer it to that sibling.
    const nextTasks: NewTaskSpec[] =
      openTasks.length === 0
        ? nextNodes.map((n) => this.buildTaskSpec(n, newContext))
        : [];

    assertTransition(instance.status, nextStatus); // illegal moves throw → 409

    const result = await this.deps.repo.completeTaskAndAdvance({
      taskId: task.id,
      expectedTaskVersion: task.version,
      output,
      instanceId: instance.id,
      expectedInstanceVersion: instance.version,
      newContext,
      nextStatus,
      nextCurrentNodeId: nextNodes[0]?.id ?? null,
      nextTasks,
      transition: {
        fromStatus: instance.status,
        toStatus: nextStatus,
        actor: 'system',
        reason: `node ${task.nodeId} completed`,
        payload: output,
      },
    });

    if (!result.ok && !result.alreadyCompleted) {
      // Optimistic-lock loss: someone advanced the instance under us. Re-read and
      // retry the success handling against fresh state. (Bounded in real code.)
      this.log('advance.lock_lost_retry', { taskId: task.id });
      const fresh = await this.deps.repo.getTask(task.id);
      if (fresh && fresh.status === 'WAITING') return this.handleSuccess(fresh, output);
      return;
    }
    if (result.alreadyCompleted) {
      this.log('advance.already_completed', { taskId: task.id });
      return;
    }

    this.log('advance.ok', {
      instanceId: instance.id,
      from: task.nodeId,
      nextStatus,
      dispatched: nextTasks.map((t) => t.nodeId),
    });

    // Dispatch any newly-created automated tasks. (Human tasks self-park.)
    for (const open of await this.deps.repo.getOpenTasksForInstance(instance.id)) {
      if (open.status === 'PENDING') await this.dispatchTask(open.id);
    }
  }

  /// Decide the instance's coarse status after a task completes.
  private computeInstanceStatus(
    nextNodes: TaskNode[],
    otherOpenTaskCount: number,
    current: string,
  ): 'RUNNING' | 'WAITING_HUMAN' | 'COMPLETED' {
    // No successors AND no sibling tasks still running ⇒ the workflow is done.
    if (nextNodes.length === 0 && otherOpenTaskCount === 0) return 'COMPLETED';
    // If the (only) thing we're about to dispatch is a human node, we're parked.
    if (otherOpenTaskCount === 0 && nextNodes.every((n) => n.kind === 'HUMAN')) {
      return 'WAITING_HUMAN';
    }
    return 'RUNNING';
  }

  // ===========================================================================
  //  Internal: failure paths
  // ===========================================================================
  private async scheduleRetry(task: TaskRow, error: string): Promise<void> {
    const policy = this.retryPolicyFor(task);
    const delay = this.backoffDelay(policy, task.attemptNumber);
    const nextRetryAt = new Date(this.deps.now().getTime() + delay);

    await this.deps.repo.scheduleTaskRetry({
      taskId: task.id,
      expectedVersion: task.version,
      nextRetryAt,
      attemptNumber: task.attemptNumber + 1,
    });
    this.log('task.retry_scheduled', {
      taskId: task.id,
      attempt: task.attemptNumber,
      delayMs: delay,
      error,
    });
  }

  private async failPermanently(task: TaskRow, error: string): Promise<void> {
    await this.deps.repo.markTaskDeadLetter(task.id, task.version, error);
    // Fail the whole instance. A human/ops process picks it out of the dead-letter
    // queue. (A more advanced design could fail only this branch and compensate.)
    const instance = await this.deps.repo.getInstance(task.workflowInstanceId);
    if (instance && instance.status !== 'FAILED') {
      assertTransition(instance.status, 'FAILED');
      await this.deps.repo.completeTaskAndAdvance({
        taskId: task.id,
        expectedTaskVersion: task.version + 1, // bumped by markTaskDeadLetter
        output: { error },
        instanceId: instance.id,
        expectedInstanceVersion: instance.version,
        newContext: instance.context,
        nextStatus: 'FAILED',
        nextCurrentNodeId: task.nodeId,
        nextTasks: [],
        transition: {
          fromStatus: instance.status,
          toStatus: 'FAILED',
          actor: 'system',
          reason: `task ${task.nodeId} dead-lettered`,
          payload: { error },
        },
      });
    }
    this.log('task.dead_letter', { taskId: task.id, error });
  }

  // ===========================================================================
  //  Sweepers — what a managed orchestrator does for you, made explicit
  // ===========================================================================
  /// Cron-driven: re-dispatch tasks whose backoff has elapsed.
  async runRetrySweep(limit = 100): Promise<number> {
    const due = await this.deps.repo.findDueRetries(this.deps.now(), limit);
    for (const task of due) await this.dispatchTask(task.id);
    return due.length;
  }

  /// Cron-driven: fail tasks that blew past their deadline (and webhooks that
  /// never arrived — the "Flink polls pending payments" pattern, done with a cron).
  async runTimeoutSweep(limit = 100): Promise<number> {
    const stuck = await this.deps.repo.findTimedOutTasks(this.deps.now(), limit);
    for (const task of stuck) {
      if (task.attemptNumber < task.maxAttempts) {
        await this.scheduleRetry(task, 'task timed out');
      } else {
        await this.failPermanently(task, 'task timed out, retries exhausted');
      }
    }
    return stuck.length;
  }

  /// Crash recovery: on startup, re-dispatch any PENDING tasks. Because all state
  /// is in the DB (never in orchestrator memory) we can resume cleanly — this is
  /// the whole reason the engine is stateless and durable.
  async recoverOnStartup(limit = 500): Promise<number> {
    const instances = await this.deps.repo.findResumableInstances(limit);
    let resumed = 0;
    for (const inst of instances) {
      for (const task of await this.deps.repo.getOpenTasksForInstance(inst.id)) {
        if (task.status === 'PENDING') {
          await this.dispatchTask(task.id);
          resumed++;
        }
      }
    }
    this.log('recovery.complete', { instances: instances.length, resumed });
    return resumed;
  }

  // ===========================================================================
  //  Helpers
  // ===========================================================================
  private buildTaskSpec(node: TaskNode, context: Record<string, unknown>): NewTaskSpec {
    // Resolve this node's inputs from the running context "scratchpad".
    const input: Record<string, unknown> = {};
    for (const key of node.inputKeys ?? []) {
      input[key] = context[key];
    }
    // Human nodes carry their role/prompt as input so the human worker can queue
    // them; we also pass through anything the node declares.
    if (node.kind === 'HUMAN') {
      input['humanRole'] = node.humanRole ?? 'reviewer';
    }

    const timeoutAt = node.timeoutMs
      ? new Date(this.deps.now().getTime() + node.timeoutMs)
      : null;

    return {
      nodeId: node.id,
      taskType: node.taskType,
      kind: node.kind,
      input,
      // Per-task idempotency key = instance-stable + node + attempt seed. Threaded
      // into external calls so retries don't double-execute side effects.
      idempotencyKey: `${node.id}:${this.deps.newId()}`,
      maxAttempts: node.retryPolicy?.maxAttempts ?? DEFAULT_RETRY_POLICY.maxAttempts,
      timeoutAt,
      assignedTo: null,
    };
  }

  private retryPolicyFor(task: TaskRow): RetryPolicy {
    // In a fuller impl we'd read the node's policy off the definition; the default
    // covers the common case and keeps the demo focused.
    return { ...DEFAULT_RETRY_POLICY, maxAttempts: task.maxAttempts };
  }

  /// Exponential backoff with a cap: base * multiplier^(attempt-1), clamped.
  private backoffDelay(policy: RetryPolicy, attemptNumber: number): number {
    const raw = policy.baseDelayMs * policy.backoffMultiplier ** (attemptNumber - 1);
    return Math.min(raw, policy.maxDelayMs);
  }
}
