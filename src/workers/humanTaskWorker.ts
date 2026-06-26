// =============================================================================
//  Human Task Worker — THE key insight of the whole design
// =============================================================================
//  "A human task is a task that's waiting on an API call from a human."
//
//  When the orchestrator dispatches a human node (e.g. underwriter_review), this
//  worker does NOT do the review. It just *creates the to-do* — assigns the task
//  to a queue/role and returns `in_progress`. The instance parks in WAITING_HUMAN.
//
//  Later, the underwriter opens their dashboard, clicks Approve/Decline, and that
//  click hits POST /tasks/:id/complete — THE SAME endpoint an automated worker
//  calls. The orchestrator advances the workflow identically whether a bot or a
//  person completed the task. That symmetry is the architectural payoff.
// =============================================================================

import type {
  TaskContext,
  TaskResult,
  TaskWorker,
} from '../workflow/types.js';

export interface HumanTaskInput {
  humanRole: string; // which queue: "underwriter", "loan_officer", "applicant"
  assignTo?: string; // optional: pin to a specific user; else any role member claims it
  prompt?: string; // what the human is being asked to decide
}

/// Output isn't produced *here* — it's supplied later by the human via the
/// completion endpoint. We just describe what we're waiting on.
export interface HumanTaskAssignment {
  queue: string;
  assignedTo: string | null;
}

/// Port over wherever human work lives (a "tasks" table / Linear-style queue).
/// In this design it's just rows in our own Task table indexed by
/// (assignedTo, status), but the port keeps the worker decoupled.
export interface HumanQueue {
  enqueue(args: {
    taskId: string;
    workflowInstanceId: string;
    role: string;
    assignedTo: string | null;
    prompt?: string;
    waitToken: string;
  }): Promise<void>;
}

export class HumanTaskWorker implements TaskWorker<HumanTaskInput, never> {
  // A single worker handles *all* human task types — the role distinguishes the
  // queue. The DAG node's taskType is set to this constant for human nodes.
  static readonly TASK_TYPE = 'human_task';
  readonly taskType = HumanTaskWorker.TASK_TYPE;

  constructor(private readonly queue: HumanQueue) {}

  async execute(input: HumanTaskInput, ctx: TaskContext): Promise<TaskResult<never>> {
    // The waitToken matches the eventual /complete call back to this task,
    // exactly like the async extraction worker's token. Human and async-machine
    // tasks are mechanically identical — only the latency differs.
    const waitToken = `wt_${ctx.taskId}_${ctx.attemptNumber}`;

    await this.queue.enqueue({
      taskId: ctx.taskId,
      workflowInstanceId: ctx.workflowInstanceId,
      role: input.humanRole,
      assignedTo: input.assignTo ?? null,
      prompt: input.prompt,
      waitToken,
    });

    // Park indefinitely. No checkBackInMs — there's no provider to poll; we wait
    // for a person. (A separate SLA sweeper can escalate via Task.dueAt.)
    return { status: 'in_progress', waitToken };
  }
}
