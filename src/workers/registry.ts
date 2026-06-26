// =============================================================================
//  Worker registry — routes a task to the code that fulfils it
// =============================================================================
//  The orchestrator never knows about concrete workers. It looks up a worker by
//  `taskType` and calls execute(). Adding a new step to a loan product is:
//    1. author a node with the new taskType in the DAG (data, no deploy)
//    2. register a worker for that taskType here (one deploy)
//  This is the open/closed boundary of the engine.
// =============================================================================

import type { TaskWorker } from '../workflow/types.js';

export class WorkerRegistry {
  private readonly workers = new Map<string, TaskWorker>();

  register(worker: TaskWorker): void {
    if (this.workers.has(worker.taskType)) {
      throw new Error(`Worker already registered for taskType "${worker.taskType}"`);
    }
    this.workers.set(worker.taskType, worker);
  }

  /// Returns undefined for unknown task types so the orchestrator can fail the
  /// task cleanly (mis-authored recipe) rather than throwing into the dispatch loop.
  get(taskType: string): TaskWorker | undefined {
    return this.workers.get(taskType);
  }

  has(taskType: string): boolean {
    return this.workers.has(taskType);
  }
}
