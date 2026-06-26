// =============================================================================
//  Prisma repository SKETCH — how the in-memory ports map to real Postgres
// =============================================================================
//  NOT wired into the demo (we don't spin up Postgres here), but this is the
//  production implementation of WorkflowRepository. The point of showing it: the
//  two ATOMIC methods become db.$transaction(...) blocks, and the optimistic
//  locks become `where: { id, version }` + checking the affected-row count.
//
//  To use for real: set DATABASE_URL, `prisma migrate dev`, `prisma generate`,
//  then `new PrismaRepository(new PrismaClient())`.
// =============================================================================

import type { PrismaClient } from '@prisma/client';
import type {
  DefinitionRow,
  InstanceRow,
  NewTaskSpec,
  TaskRow,
  TransitionSpec,
  WorkflowRepository,
} from './repository.js';
import type { InstanceStatus } from '../workflow/types.js';

export class PrismaRepository implements WorkflowRepository {
  constructor(private readonly db: PrismaClient) {}

  async getDefinition(id: string): Promise<DefinitionRow | undefined> {
    const d = await this.db.workflowDefinition.findUnique({ where: { id } });
    if (!d) return undefined;
    // nodes/edges are JSON strings on SQLite — parse them so the engine sees the
    // TaskNode[]/Edge[] shapes parseDefinition() expects. (On Postgres they're
    // already objects and this parse is a no-op you can drop.)
    return { ...d, nodes: parseJson(d.nodes), edges: parseJson(d.edges) };
  }

  async findInstanceByIdempotencyKey(key: string): Promise<InstanceRow | undefined> {
    const i = await this.db.workflowInstance.findUnique({ where: { idempotencyKey: key } });
    return i ? toInstanceRow(i) : undefined;
  }

  // ── ATOMIC #1 ──────────────────────────────────────────────────────────────
  async createInstanceWithFirstTasks(args: {
    definitionId: string;
    bankId: string;
    idempotencyKey: string;
    context: Record<string, unknown>;
    startNodeId: string;
    tasks: NewTaskSpec[];
    transition: TransitionSpec;
  }): Promise<{ instance: InstanceRow; tasks: TaskRow[] }> {
    // ONE transaction: instance + its first tasks + the opening audit row commit
    // together or not at all. The @unique on idempotencyKey makes a concurrent
    // duplicate-submit fail at the DB level (caught and converted to a re-read).
    return this.db.$transaction(async (tx) => {
      const instance = await tx.workflowInstance.create({
        data: {
          definitionId: args.definitionId,
          bankId: args.bankId,
          idempotencyKey: args.idempotencyKey,
          status: 'RUNNING',
          currentNodeId: args.startNodeId,
          // SQLite has no Json type, so JSON columns are stringified at this
          // boundary and parsed back in the mappers. On Postgres these are `Json`
          // and the stringify/parse goes away.
          context: JSON.stringify(args.context),
          version: 0,
        },
      });
      const tasks = [];
      for (const spec of args.tasks) {
        tasks.push(
          await tx.task.create({ data: taskCreateData(instance.id, spec) }),
        );
      }
      await tx.stateTransition.create({
        data: {
          workflowInstanceId: instance.id,
          ...args.transition,
          payload: args.transition.payload ? JSON.stringify(args.transition.payload) : null,
        },
      });
      return { instance: toInstanceRow(instance), tasks: tasks.map(toTaskRow) };
    });
  }

  async getTask(id: string): Promise<TaskRow | undefined> {
    const t = await this.db.task.findUnique({ where: { id } });
    return t ? toTaskRow(t) : undefined;
  }
  async getTaskByWaitToken(token: string): Promise<TaskRow | undefined> {
    const t = await this.db.task.findUnique({ where: { waitToken: token } });
    return t ? toTaskRow(t) : undefined;
  }
  async getInstance(id: string): Promise<InstanceRow | undefined> {
    const i = await this.db.workflowInstance.findUnique({ where: { id } });
    return i ? toInstanceRow(i) : undefined;
  }
  async getOpenTasksForInstance(instanceId: string): Promise<TaskRow[]> {
    const ts = await this.db.task.findMany({
      where: {
        workflowInstanceId: instanceId,
        status: { notIn: ['COMPLETED', 'DEAD_LETTER', 'CANCELLED'] },
      },
    });
    return ts.map(toTaskRow);
  }

  // ── Optimistic-locked status writes ────────────────────────────────────────
  // Each is: updateMany WHERE id AND version → affected count tells us if we won.
  async markTaskInProgress(taskId: string, expectedVersion: number): Promise<boolean> {
    const r = await this.db.task.updateMany({
      where: { id: taskId, version: expectedVersion },
      data: { status: 'IN_PROGRESS', startedAt: new Date(), version: { increment: 1 } },
    });
    return r.count === 1;
  }
  async markTaskWaiting(taskId: string, waitToken: string, expectedVersion: number): Promise<boolean> {
    const r = await this.db.task.updateMany({
      where: { id: taskId, version: expectedVersion },
      data: { status: 'WAITING', waitToken, version: { increment: 1 } },
    });
    return r.count === 1;
  }
  async scheduleTaskRetry(args: {
    taskId: string;
    expectedVersion: number;
    nextRetryAt: Date;
    attemptNumber: number;
  }): Promise<boolean> {
    const r = await this.db.task.updateMany({
      where: { id: args.taskId, version: args.expectedVersion },
      data: {
        status: 'FAILED',
        nextRetryAt: args.nextRetryAt,
        attemptNumber: args.attemptNumber,
        version: { increment: 1 },
      },
    });
    return r.count === 1;
  }
  async markTaskDeadLetter(taskId: string, expectedVersion: number, _error: string): Promise<boolean> {
    const r = await this.db.task.updateMany({
      where: { id: taskId, version: expectedVersion },
      data: { status: 'DEAD_LETTER', version: { increment: 1 } },
    });
    return r.count === 1;
  }

  // ── ATOMIC #2 ──────────────────────────────────────────────────────────────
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
    return this.db.$transaction(async (tx) => {
      // Idempotency: if it's already COMPLETED, bail as a safe no-op.
      const current = await tx.task.findUnique({ where: { id: args.taskId } });
      if (current?.status === 'COMPLETED') return { ok: false, alreadyCompleted: true };

      // Optimistic-lock the task COMPLETED.
      const taskUpdate = await tx.task.updateMany({
        where: { id: args.taskId, version: args.expectedTaskVersion },
        data: { status: 'COMPLETED', output: JSON.stringify(args.output), completedAt: new Date(), version: { increment: 1 } },
      });
      if (taskUpdate.count !== 1) return { ok: false, alreadyCompleted: false };

      // Optimistic-lock the instance forward.
      const instUpdate = await tx.workflowInstance.updateMany({
        where: { id: args.instanceId, version: args.expectedInstanceVersion },
        data: {
          status: args.nextStatus,
          currentNodeId: args.nextCurrentNodeId,
          context: JSON.stringify(args.newContext),
          version: { increment: 1 },
        },
      });
      // If the instance lock lost, the whole tx rolls back (including the task
      // completion) by throwing — the caller re-reads and retries.
      if (instUpdate.count !== 1) throw new Error('instance optimistic lock lost');

      for (const spec of args.nextTasks) {
        await tx.task.create({ data: taskCreateData(args.instanceId, spec) });
      }
      await tx.stateTransition.create({
        data: {
          workflowInstanceId: args.instanceId,
          ...args.transition,
          payload: args.transition.payload ? JSON.stringify(args.transition.payload) : null,
        },
      });
      return { ok: true, alreadyCompleted: false };
    }).catch((err) => {
      // Convert the rollback into the same "lock lost" signal the in-memory repo
      // returns, so the orchestrator's retry logic is implementation-agnostic.
      if (err instanceof Error && err.message === 'instance optimistic lock lost') {
        return { ok: false, alreadyCompleted: false };
      }
      throw err;
    });
  }

  // ── Sweepers (each backed by a dedicated index — see schema.prisma) ────────
  async findDueRetries(now: Date, limit: number): Promise<TaskRow[]> {
    const ts = await this.db.task.findMany({
      where: { status: 'FAILED', nextRetryAt: { lte: now } },
      take: limit,
    });
    return ts.map(toTaskRow);
  }
  async findTimedOutTasks(now: Date, limit: number): Promise<TaskRow[]> {
    const ts = await this.db.task.findMany({
      where: { status: { in: ['IN_PROGRESS', 'WAITING'] }, timeoutAt: { lte: now } },
      take: limit,
    });
    return ts.map(toTaskRow);
  }
  async findResumableInstances(limit: number): Promise<InstanceRow[]> {
    const is = await this.db.workflowInstance.findMany({
      where: { status: { in: ['RUNNING', 'WAITING_HUMAN'] } },
      take: limit,
    });
    return is.map(toInstanceRow);
  }
}

// ── JSON-string <-> object helpers (SQLite has no Json type) ──────────────────
// On Postgres the columns are `Json`, these become identity, and the casts in
// the mappers/taskCreateData replace them.
function parseJson(s: unknown): Record<string, unknown> {
  if (s == null) return {};
  if (typeof s !== 'string') return s as Record<string, unknown>; // already parsed (Postgres)
  return JSON.parse(s) as Record<string, unknown>;
}

// ── row mappers (Prisma model → port row) ────────────────────────────────────
function toInstanceRow(i: any): InstanceRow {
  return {
    id: i.id,
    definitionId: i.definitionId,
    bankId: i.bankId,
    status: i.status,
    currentNodeId: i.currentNodeId,
    context: parseJson(i.context),
    version: i.version,
    idempotencyKey: i.idempotencyKey,
  };
}
function toTaskRow(t: any): TaskRow {
  return {
    id: t.id,
    workflowInstanceId: t.workflowInstanceId,
    nodeId: t.nodeId,
    taskType: t.taskType,
    kind: t.kind,
    status: t.status,
    input: parseJson(t.input),
    output: t.output == null ? null : parseJson(t.output),
    idempotencyKey: t.idempotencyKey,
    attemptNumber: t.attemptNumber,
    maxAttempts: t.maxAttempts,
    nextRetryAt: t.nextRetryAt,
    timeoutAt: t.timeoutAt,
    waitToken: t.waitToken,
    assignedTo: t.assignedTo,
    version: t.version,
  };
}
function taskCreateData(instanceId: string, spec: NewTaskSpec) {
  return {
    workflowInstanceId: instanceId,
    nodeId: spec.nodeId,
    taskType: spec.taskType,
    kind: spec.kind,
    status: 'PENDING' as const,
    input: JSON.stringify(spec.input),
    idempotencyKey: spec.idempotencyKey,
    maxAttempts: spec.maxAttempts,
    timeoutAt: spec.timeoutAt,
    assignedTo: spec.assignedTo,
    version: 0,
  };
}
