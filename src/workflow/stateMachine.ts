// =============================================================================
//  State machine — legal transitions for a workflow instance
// =============================================================================
//  Why an explicit transition table instead of "just set the status"?
//
//    * Validation   — you cannot go DRAFT → FUNDED. Illegal transitions throw
//                     loudly instead of silently corrupting a loan's state.
//    * Auditability — every legal move is enumerated, so the set of things that
//                     can happen to a loan is reviewable by compliance.
//    * Idempotency  — re-applying a transition you've already made is a no-op,
//                     not a bug (important when webhooks/retries double-fire).
//
//  NOTE: InstanceStatus is the *coarse* lifecycle (RUNNING / WAITING_HUMAN / …).
//  The fine-grained "which node am I on" lives on WorkflowInstance.currentNodeId
//  and the Task rows — driven by the DAG, not hard-coded here. This keeps the
//  engine generic: banks author new node sequences without us editing this file.
// =============================================================================

import type { InstanceStatus } from './types.js';

/// Adjacency list of *valid* instance-level transitions.
/// RUNNING ⇄ WAITING_HUMAN because a loan can bounce between automated work and
/// human review several times (e.g. underwriter requests more docs).
const VALID_INSTANCE_TRANSITIONS: Record<InstanceStatus, ReadonlySet<InstanceStatus>> = {
  RUNNING: new Set(['WAITING_HUMAN', 'COMPLETED', 'FAILED', 'CANCELLED']),
  WAITING_HUMAN: new Set(['RUNNING', 'COMPLETED', 'FAILED', 'CANCELLED']),
  COMPLETED: new Set([]), // terminal
  FAILED: new Set([]), // terminal
  CANCELLED: new Set([]), // terminal
};

export function canTransition(from: InstanceStatus, to: InstanceStatus): boolean {
  return VALID_INSTANCE_TRANSITIONS[from].has(to);
}

/// Thrown when code attempts an illegal transition. Surfacing this as a typed
/// error (rather than a generic Error) lets the API layer map it to a 409.
export class IllegalTransitionError extends Error {
  constructor(
    public readonly from: InstanceStatus,
    public readonly to: InstanceStatus,
  ) {
    super(`Illegal instance transition: ${from} → ${to}`);
    this.name = 'IllegalTransitionError';
  }
}

/// Assert + return-or-throw helper used by the orchestrator before every write.
export function assertTransition(from: InstanceStatus, to: InstanceStatus): void {
  // Idempotent no-op: re-applying the same status is allowed and does nothing.
  if (from === to) return;
  if (!canTransition(from, to)) {
    throw new IllegalTransitionError(from, to);
  }
}
