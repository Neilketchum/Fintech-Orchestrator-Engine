// =============================================================================
//  Persistence ports — the orchestrator's view of the database
// =============================================================================
//  These interfaces are exactly the operations the orchestrator needs, expressed
//  as a port so the engine doesn't depend on Prisma directly. In production the
//  implementation wraps PrismaClient (see prismaRepository.ts sketch); in the
//  demo it's an in-memory store. The methods map 1:1 onto the Prisma models.
//
//  The two methods that MUST be atomic (run in a single DB transaction) are
//  flagged: `createInstanceWithFirstTasks` and `completeTaskAndAdvance`. Atomicity
//  is what guarantees the audit log can never disagree with the state.
// =============================================================================

import type {
  InstanceStatus,
  TaskKind,
  TaskStatus,
} from '../workflow/types.js';

export interface InstanceRow {
  id: string;
  definitionId: string;
  bankId: string;
  status: InstanceStatus;
  currentNodeId: string | null;
  context: Record<string, unknown>;
  version: number;
  idempotencyKey: string;
}

export interface TaskRow {
  id: string;
  workflowInstanceId: string;
  nodeId: string;
  taskType: string;
  kind: TaskKind;
  status: TaskStatus;
  input: Record<string, unknown>;
  output: Record<string, unknown> | null;
  idempotencyKey: string;
  attemptNumber: number;
  maxAttempts: number;
  nextRetryAt: Date | null;
  timeoutAt: Date | null;
  waitToken: string | null;
  assignedTo: string | null;
  version: number;
}

export interface DefinitionRow {
  id: string;
  bankId: string;
  name: string;
  version: number;
  startNodeId: string;
  nodes: unknown;
  edges: unknown;
}

export interface NewTaskSpec {
  nodeId: string;
  taskType: string;
  kind: TaskKind;
  input: Record<string, unknown>;
  idempotencyKey: string;
  maxAttempts: number;
  timeoutAt: Date | null;
  assignedTo: string | null;
}

export interface TransitionSpec {
  fromStatus: string;
  toStatus: string;
  actor: string;
  reason?: string;
  payload?: Record<string, unknown>;
}

export interface WorkflowRepository {
  // ── Definitions (metadata) ────────────────────────────────────────────────
  getDefinition(id: string): Promise<DefinitionRow | undefined>;

  // ── Instance creation (ATOMIC) ────────────────────────────────────────────
  /// Idempotent: if an instance with `idempotencyKey` already exists, return it
  /// unchanged (no second loan file). Otherwise create the instance + its first
  /// task(s) + the opening audit row, all in ONE transaction.
  findInstanceByIdempotencyKey(key: string): Promise<InstanceRow | undefined>;
  createInstanceWithFirstTasks(args: {
    definitionId: string;
    bankId: string;
    idempotencyKey: string;
    context: Record<string, unknown>;
    startNodeId: string;
    tasks: NewTaskSpec[];
    transition: TransitionSpec;
  }): Promise<{ instance: InstanceRow; tasks: TaskRow[] }>;

  // ── Task reads ────────────────────────────────────────────────────────────
  getTask(id: string): Promise<TaskRow | undefined>;
  getTaskByWaitToken(token: string): Promise<TaskRow | undefined>;
  getInstance(id: string): Promise<InstanceRow | undefined>;
  getOpenTasksForInstance(instanceId: string): Promise<TaskRow[]>;

  // ── Task status writes (each guarded by optimistic lock on `version`) ──────
  /// Returns false if the optimistic lock failed (someone else moved the row).
  markTaskInProgress(taskId: string, expectedVersion: number): Promise<boolean>;
  markTaskWaiting(taskId: string, waitToken: string, expectedVersion: number): Promise<boolean>;
  scheduleTaskRetry(args: {
    taskId: string;
    expectedVersion: number;
    nextRetryAt: Date;
    attemptNumber: number;
  }): Promise<boolean>;
  markTaskDeadLetter(taskId: string, expectedVersion: number, error: string): Promise<boolean>;

  // ── Completion + advance (ATOMIC) ─────────────────────────────────────────
  /// The heart of the engine. In ONE transaction:
  ///   1. optimistic-lock the task → COMPLETED with its output  (idempotency: if
  ///      already COMPLETED, return early — safe double-fire)
  ///   2. merge output into instance.context
  ///   3. create the next task(s) per the DAG
  ///   4. update instance status (+ version bump) and write the audit transition
  /// If the lock fails at step 1, the whole thing rolls back and the caller retries.
  completeTaskAndAdvance(args: {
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
  }): Promise<{ ok: boolean; alreadyCompleted: boolean }>;

  // ── Recovery / sweepers ───────────────────────────────────────────────────
  findDueRetries(now: Date, limit: number): Promise<TaskRow[]>;
  findTimedOutTasks(now: Date, limit: number): Promise<TaskRow[]>;
  findResumableInstances(limit: number): Promise<InstanceRow[]>;
}
