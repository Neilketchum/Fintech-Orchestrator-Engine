// =============================================================================
//  DAG utilities — validation, traversal, edge-condition evaluation
// =============================================================================
//  A WorkflowDefinition is just nodes + edges. This module is the only place
//  that understands graph *shape*: it validates a recipe before we publish it,
//  finds the next node(s) after a task completes, and evaluates branch
//  conditions safely (no eval of DB-authored code).
// =============================================================================

import type {
  Edge,
  EdgeCondition,
  TaskNode,
  WorkflowDefinition,
} from './types.js';

export class InvalidWorkflowError extends Error {
  constructor(message: string) {
    super(`Invalid workflow definition: ${message}`);
    this.name = 'InvalidWorkflowError';
  }
}

/// Validate a recipe at *publish time*, not at run time. Catching a malformed
/// DAG when a bank saves it is cheap; catching it mid-loan is a production
/// incident. We check four things:
///   1. start node exists
///   2. every edge points at real nodes
///   3. the graph is actually acyclic (the "A" in DAG)
///   4. every non-start node is reachable from the start (no orphans)
export function validateWorkflow(def: WorkflowDefinition): void {
  const nodeIds = new Set(def.nodes.map((n) => n.id));

  if (!nodeIds.has(def.startNodeId)) {
    throw new InvalidWorkflowError(`startNodeId "${def.startNodeId}" is not a node`);
  }

  for (const edge of def.edges) {
    if (!nodeIds.has(edge.from)) {
      throw new InvalidWorkflowError(`edge.from "${edge.from}" is not a node`);
    }
    if (!nodeIds.has(edge.to)) {
      throw new InvalidWorkflowError(`edge.to "${edge.to}" is not a node`);
    }
  }

  assertAcyclic(def);
  assertAllReachable(def);
}

/// Cycle detection via DFS with a recursion stack (the classic 3-colour scan).
/// If we re-enter a node that's already on the current DFS path, there's a cycle.
function assertAcyclic(def: WorkflowDefinition): void {
  const adjacency = buildAdjacency(def.edges);
  const VISITING = 1;
  const DONE = 2;
  const state = new Map<string, number>();

  const visit = (nodeId: string): void => {
    state.set(nodeId, VISITING);
    for (const edge of adjacency.get(nodeId) ?? []) {
      const childState = state.get(edge.to);
      if (childState === VISITING) {
        throw new InvalidWorkflowError(`cycle detected at edge ${nodeId} → ${edge.to}`);
      }
      if (childState !== DONE) visit(edge.to);
    }
    state.set(nodeId, DONE);
  };

  for (const node of def.nodes) {
    if (state.get(node.id) !== DONE) visit(node.id);
  }
}

/// Every node should be reachable from the start node — an unreachable node is
/// almost always an authoring mistake (a dangling step that never runs).
function assertAllReachable(def: WorkflowDefinition): void {
  const adjacency = buildAdjacency(def.edges);
  const seen = new Set<string>([def.startNodeId]);
  const queue = [def.startNodeId];

  while (queue.length) {
    const current = queue.shift()!;
    for (const edge of adjacency.get(current) ?? []) {
      if (!seen.has(edge.to)) {
        seen.add(edge.to);
        queue.push(edge.to);
      }
    }
  }

  const orphans = def.nodes.filter((n) => !seen.has(n.id)).map((n) => n.id);
  if (orphans.length) {
    throw new InvalidWorkflowError(`unreachable node(s): ${orphans.join(', ')}`);
  }
}

function buildAdjacency(edges: Edge[]): Map<string, Edge[]> {
  const adjacency = new Map<string, Edge[]>();
  for (const edge of edges) {
    const list = adjacency.get(edge.from) ?? [];
    list.push(edge);
    adjacency.set(edge.from, list);
  }
  return adjacency;
}

export function getNode(def: WorkflowDefinition, nodeId: string): TaskNode {
  const node = def.nodes.find((n) => n.id === nodeId);
  if (!node) throw new InvalidWorkflowError(`node "${nodeId}" not found`);
  return node;
}

/// Given a completed node and the data it produced, return the next node(s) to
/// dispatch. Multiple results ⇒ a fan-out (e.g. KYB and credit-pull in parallel).
/// Zero results ⇒ this branch terminates here.
///
/// `outputAndContext` is the merged view the conditions evaluate against: the
/// just-completed task's output, overlaid on the instance context.
export function getNextNodes(
  def: WorkflowDefinition,
  completedNodeId: string,
  outputAndContext: Record<string, unknown>,
): TaskNode[] {
  const outgoing = def.edges.filter((e) => e.from === completedNodeId);
  const next: TaskNode[] = [];

  for (const edge of outgoing) {
    // Unconditional edge, or condition matches ⇒ traverse it.
    if (!edge.condition || evaluateCondition(edge.condition, outputAndContext)) {
      next.push(getNode(def, edge.to));
    }
  }
  return next;
}

/// Safe, declarative condition evaluation. No eval, no Function constructor —
/// the condition is data (key/op/value) and we interpret it. A bank-authored
/// recipe can never execute arbitrary code in our process.
export function evaluateCondition(
  condition: EdgeCondition,
  data: Record<string, unknown>,
): boolean {
  const actual = readPath(data, condition.key);
  const expected = condition.value;

  switch (condition.op) {
    case 'eq':
      return actual === expected;
    case 'neq':
      return actual !== expected;
    case 'gt':
      return typeof actual === 'number' && actual > (expected as number);
    case 'gte':
      return typeof actual === 'number' && actual >= (expected as number);
    case 'lt':
      return typeof actual === 'number' && actual < (expected as number);
    case 'lte':
      return typeof actual === 'number' && actual <= (expected as number);
    case 'in':
      return Array.isArray(expected) && expected.includes(actual);
    default:
      return false;
  }
}

/// Read a dotted path ("decision", "kyb.status") out of a nested object.
function readPath(obj: Record<string, unknown>, path: string): unknown {
  return path.split('.').reduce<unknown>((acc, key) => {
    if (acc && typeof acc === 'object' && key in (acc as object)) {
      return (acc as Record<string, unknown>)[key];
    }
    return undefined;
  }, obj);
}

/// Parse the JSON columns from a persisted WorkflowDefinition row back into the
/// typed shape the orchestrator works with.
export function parseDefinition(row: {
  id: string;
  bankId: string;
  name: string;
  version: number;
  startNodeId: string;
  nodes: unknown;
  edges: unknown;
}): WorkflowDefinition {
  return {
    id: row.id,
    bankId: row.bankId,
    name: row.name,
    version: row.version,
    startNodeId: row.startNodeId,
    nodes: row.nodes as TaskNode[],
    edges: row.edges as Edge[],
  };
}
