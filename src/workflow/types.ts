// =============================================================================
//  Core domain types — the DAG and the state machine
// =============================================================================
//  These mirror the JSON we persist in WorkflowDefinition.nodes / .edges and the
//  enums in the Prisma schema. Keeping them here (rather than only in Prisma)
//  gives the orchestrator strongly-typed access to the graph it traverses.
// =============================================================================

/// A workflow is a DAG: nodes are tasks, edges are "after this, do that".
/// Acyclic, because a workflow that can loop back on itself can loop forever.
/// "Retry" and "go back a step" are modelled as explicit retry policy / new
/// instances, NOT as graph cycles.

export type TaskKind = 'AUTOMATED' | 'HUMAN';

/// One node in the DAG. `taskType` is the routing key the orchestrator uses to
/// pick a worker from the registry. For HUMAN nodes, `humanRole` says which
/// queue the task lands in (e.g. "underwriter").
export interface TaskNode {
  id: string;
  taskType: string; // "kyb_check", "doc_extraction", "underwriter_review", …
  kind: TaskKind;
  /// Where the inputs for this task come from. We read these keys out of the
  /// instance.context "scratchpad" and hand them to the worker as `input`.
  inputKeys?: string[];
  /// Where to write the worker's output back into instance.context, so
  /// downstream nodes can read it. Defaults to taskType if omitted.
  outputKey?: string;
  retryPolicy?: RetryPolicy;
  timeoutMs?: number; // task-level deadline; sweeper fails it if exceeded
  humanRole?: string; // HUMAN nodes only: which queue / role owns this
  slaMs?: number; // HUMAN nodes only: due-by for the work queue
}

/// A directed edge. `condition` (optional) lets us branch: after the underwriter
/// node we have two edges, "approved" and "declined", and only the one whose
/// condition matches the task output is traversed.
export interface Edge {
  from: string; // source node id
  to: string; // target node id
  condition?: EdgeCondition;
}

/// A tiny, safe condition language. We deliberately do NOT eval arbitrary code
/// from the DB — banks author these, and we never want a recipe to run code in
/// our process. A condition reads one key from the *just-completed* task's
/// output (or the instance context) and compares it.
export interface EdgeCondition {
  key: string; // path into the task output, e.g. "decision"
  op: 'eq' | 'neq' | 'gt' | 'gte' | 'lt' | 'lte' | 'in';
  value: unknown;
}

/// Exponential backoff with a cap. Lives on the node; the orchestrator applies
/// it when a task reports a *retryable* failure.
export interface RetryPolicy {
  maxAttempts: number;
  baseDelayMs: number; // first backoff
  maxDelayMs: number; // cap
  backoffMultiplier: number; // e.g. 2 ⇒ 30s, 60s, 120s, …
}

export const DEFAULT_RETRY_POLICY: RetryPolicy = {
  maxAttempts: 5,
  baseDelayMs: 30_000, // 30s
  maxDelayMs: 3_600_000, // 1h cap
  backoffMultiplier: 2,
};

/// The full recipe, parsed out of the persisted JSON.
export interface WorkflowDefinition {
  id: string;
  bankId: string;
  name: string;
  version: number;
  startNodeId: string;
  nodes: TaskNode[];
  edges: Edge[];
}

// -----------------------------------------------------------------------------
//  State-machine status enums (kept in sync with Prisma)
// -----------------------------------------------------------------------------

export type InstanceStatus =
  | 'RUNNING'
  | 'WAITING_HUMAN'
  | 'COMPLETED'
  | 'FAILED'
  | 'CANCELLED';

export type TaskStatus =
  | 'PENDING'
  | 'IN_PROGRESS'
  | 'WAITING'
  | 'COMPLETED'
  | 'FAILED'
  | 'DEAD_LETTER'
  | 'CANCELLED';

/// Terminal statuses — once here, an instance never transitions again. The
/// orchestrator uses this to know when to stop and to skip instances during
/// crash-recovery sweeps.
export const TERMINAL_INSTANCE_STATUSES: ReadonlySet<InstanceStatus> = new Set([
  'COMPLETED',
  'FAILED',
  'CANCELLED',
]);

// -----------------------------------------------------------------------------
//  Worker contract types
// -----------------------------------------------------------------------------

/// Context every worker receives. The idempotencyKey is the load-bearing field:
/// it's threaded into every external API call so retries are safe.
export interface TaskContext {
  workflowInstanceId: string;
  taskId: string;
  taskType: string;
  idempotencyKey: string;
  attemptNumber: number;
  bankId: string;
}

/// A worker's three possible outcomes:
///   success     — done, here's the output
///   failed      — couldn't do it; `retryable` tells the orchestrator whether to
///                 back off and retry or fail permanently
///   in_progress — kicked off async/out-of-band work (webhook, human); park the
///                 task in WAITING and resume when the callback arrives
export type TaskResult<T = unknown> =
  | { status: 'success'; output: T }
  | { status: 'failed'; error: string; retryable: boolean }
  | { status: 'in_progress'; waitToken: string; checkBackInMs?: number };

/// The interface every task worker implements. Stateless: a worker receives a
/// task, does the work, returns a result. It NEVER mutates workflow state — that
/// is the orchestrator's sole job, so state changes are centralised and audited.
export interface TaskWorker<TInput = unknown, TOutput = unknown> {
  readonly taskType: string;
  execute(input: TInput, ctx: TaskContext): Promise<TaskResult<TOutput>>;
}
