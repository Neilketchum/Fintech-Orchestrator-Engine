// =============================================================================
//  In-memory repository — makes the engine runnable without a database
// =============================================================================
//  This stands in for the Prisma-backed implementation so the demo executes the
//  REAL orchestrator logic end-to-end. The "atomic" methods mutate the maps
//  synchronously inside one call — in Postgres these become db.$transaction(...).
//  The optimistic-lock checks (expectedVersion) are modelled faithfully so the
//  race-condition handling is genuinely exercised, not hand-waved.
// =============================================================================

import type {
  DefinitionRow,
  InstanceRow,
  NewTaskSpec,
  TaskRow,
  TransitionSpec,
  WorkflowRepository,
} from './repository.js';
import type { InstanceStatus } from '../workflow/types.js';

interface TransitionRecord extends TransitionSpec {
  id: string;
  workflowInstanceId: string;
  createdAt: Date;
}

export class InMemoryRepository implements WorkflowRepository {
  private readonly definitions = new Map<string, DefinitionRow>();
  private readonly instances = new Map<string, InstanceRow>();
  private readonly tasks = new Map<string, TaskRow>();
  readonly transitions: TransitionRecord[] = []; // exposed so the demo can print the audit log

  constructor(
    private readonly newId: () => string,
    private readonly now: () => Date,
  ) {}

  seedDefinition(row: DefinitionRow): void {
    this.definitions.set(row.id, row);
  }

  async getDefinition(id: string): Promise<DefinitionRow | undefined> {
    return this.definitions.get(id);
  }

  async findInstanceByIdempotencyKey(key: string): Promise<InstanceRow | undefined> {
    for (const inst of this.instances.values()) {
      if (inst.idempotencyKey === key) return { ...inst };
    }
    return undefined;
  }

  // ── ATOMIC: create instance + first tasks + opening audit row ──────────────
  async createInstanceWithFirstTasks(args: {
    definitionId: string;
    bankId: string;
    idempotencyKey: string;
    context: Record<string, unknown>;
    startNodeId: string;
    tasks: NewTaskSpec[];
    transition: TransitionSpec;
  }): Promise<{ instance: InstanceRow; tasks: TaskRow[] }> {
    const instance: InstanceRow = {
      id: this.newId(),
      definitionId: args.definitionId,
      bankId: args.bankId,
      status: 'RUNNING',
      currentNodeId: args.startNodeId,
      context: args.context,
      version: 0,
      idempotencyKey: args.idempotencyKey,
    };
    this.instances.set(instance.id, instance);

    const created: TaskRow[] = args.tasks.map((spec) => this.insertTask(instance.id, spec));
    this.recordTransition(instance.id, args.transition);

    return { instance: { ...instance }, tasks: created.map((t) => ({ ...t })) };
  }

  async getTask(id: string): Promise<TaskRow | undefined> {
    const t = this.tasks.get(id);
    return t ? { ...t } : undefined;
  }

  async getTaskByWaitToken(token: string): Promise<TaskRow | undefined> {
    for (const t of this.tasks.values()) {
      if (t.waitToken === token) return { ...t };
    }
    return undefined;
  }

  async getInstance(id: string): Promise<InstanceRow | undefined> {
    const i = this.instances.get(id);
    return i ? { ...i, context: { ...i.context } } : undefined;
  }

  async getOpenTasksForInstance(instanceId: string): Promise<TaskRow[]> {
    return [...this.tasks.values()]
      .filter((t) => t.workflowInstanceId === instanceId)
      .filter((t) => !['COMPLETED', 'DEAD_LETTER', 'CANCELLED'].includes(t.status))
      .map((t) => ({ ...t }));
  }

  // ── Optimistic-locked status writes ────────────────────────────────────────
  async markTaskInProgress(taskId: string, expectedVersion: number): Promise<boolean> {
    return this.casTask(taskId, expectedVersion, (t) => {
      t.status = 'IN_PROGRESS';
    });
  }

  async markTaskWaiting(taskId: string, waitToken: string, expectedVersion: number): Promise<boolean> {
    return this.casTask(taskId, expectedVersion, (t) => {
      t.status = 'WAITING';
      t.waitToken = waitToken;
    });
  }

  async scheduleTaskRetry(args: {
    taskId: string;
    expectedVersion: number;
    nextRetryAt: Date;
    attemptNumber: number;
  }): Promise<boolean> {
    return this.casTask(args.taskId, args.expectedVersion, (t) => {
      t.status = 'FAILED'; // dispatchable again once nextRetryAt elapses
      t.nextRetryAt = args.nextRetryAt;
      t.attemptNumber = args.attemptNumber;
    });
  }

  async markTaskDeadLetter(taskId: string, expectedVersion: number, _error: string): Promise<boolean> {
    return this.casTask(taskId, expectedVersion, (t) => {
      t.status = 'DEAD_LETTER';
    });
  }

  // ── ATOMIC: complete task + merge context + create next + advance + audit ──
  async completeTaskAndAdvance(args: {
    taskId: string;
    expectedTaskVersion: number;
    output: Record<string, unknown>;
    instanceId: string;
    expectedInstanceVersion: number;
    newContext: Record<string, unknown>;
    nextStatus: InstanceStatus;
    nextCurrentNodeId: string | null;
    nextTasks: NewTaskSpec[];
    transition: TransitionSpec;
  }): Promise<{ ok: boolean; alreadyCompleted: boolean }> {
    const task = this.tasks.get(args.taskId);
    if (!task) return { ok: false, alreadyCompleted: false };

    // Idempotency: already completed ⇒ safe no-op (duplicate webhook/click).
    if (task.status === 'COMPLETED') return { ok: false, alreadyCompleted: true };

    // Optimistic locks: both task and instance must be at the expected version.
    const instance = this.instances.get(args.instanceId);
    if (!instance) return { ok: false, alreadyCompleted: false };
    if (task.version !== args.expectedTaskVersion) return { ok: false, alreadyCompleted: false };
    if (instance.version !== args.expectedInstanceVersion) return { ok: false, alreadyCompleted: false };

    // --- everything below is the "transaction body" ---
    task.status = 'COMPLETED';
    task.output = args.output;
    task.version += 1;

    instance.context = args.newContext;
    instance.status = args.nextStatus;
    instance.currentNodeId = args.nextCurrentNodeId;
    instance.version += 1;

    for (const spec of args.nextTasks) this.insertTask(instance.id, spec);
    this.recordTransition(instance.id, args.transition);

    return { ok: true, alreadyCompleted: false };
  }

  // ── Sweeper queries ─────────────────────────────────────────────────────────
  async findDueRetries(now: Date, limit: number): Promise<TaskRow[]> {
    return [...this.tasks.values()]
      .filter((t) => t.status === 'FAILED' && t.nextRetryAt !== null && t.nextRetryAt <= now)
      .slice(0, limit)
      .map((t) => ({ ...t }));
  }

  async findTimedOutTasks(now: Date, limit: number): Promise<TaskRow[]> {
    return [...this.tasks.values()]
      .filter((t) => ['IN_PROGRESS', 'WAITING'].includes(t.status))
      .filter((t) => t.timeoutAt !== null && t.timeoutAt <= now)
      .slice(0, limit)
      .map((t) => ({ ...t }));
  }

  async findResumableInstances(limit: number): Promise<InstanceRow[]> {
    return [...this.instances.values()]
      .filter((i) => ['RUNNING', 'WAITING_HUMAN'].includes(i.status))
      .slice(0, limit)
      .map((i) => ({ ...i }));
  }

  // ── helpers ──────────────────────────────────────────────────────────────────
  private insertTask(instanceId: string, spec: NewTaskSpec): TaskRow {
    const row: TaskRow = {
      id: this.newId(),
      workflowInstanceId: instanceId,
      nodeId: spec.nodeId,
      taskType: spec.taskType,
      kind: spec.kind,
      status: 'PENDING',
      input: spec.input,
      output: null,
      idempotencyKey: spec.idempotencyKey,
      attemptNumber: 1,
      maxAttempts: spec.maxAttempts,
      nextRetryAt: null,
      timeoutAt: spec.timeoutAt,
      waitToken: null,
      assignedTo: spec.assignedTo,
      version: 0,
    };
    this.tasks.set(row.id, row);
    return row;
  }

  /// Compare-and-swap on a task's version. Mirrors
  ///   UPDATE task SET ..., version = version+1 WHERE id = ? AND version = ?
  /// returning whether 1 row was affected.
  private casTask(taskId: string, expectedVersion: number, mutate: (t: TaskRow) => void): boolean {
    const t = this.tasks.get(taskId);
    if (!t || t.version !== expectedVersion) return false;
    mutate(t);
    t.version += 1;
    return true;
  }

  private recordTransition(instanceId: string, spec: TransitionSpec): void {
    this.transitions.push({
      id: this.newId(),
      workflowInstanceId: instanceId,
      createdAt: this.now(),
      ...spec,
    });
  }
}
