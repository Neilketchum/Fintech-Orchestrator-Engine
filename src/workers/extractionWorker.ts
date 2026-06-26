// =============================================================================
//  Document Extraction Worker — the ASYNC worker pattern (e.g. AWS Textract)
// =============================================================================
//  OCR/extraction is slow and out-of-band: you submit a job, the provider works
//  for seconds-to-minutes, then calls a webhook. This worker therefore returns
//  `in_progress` with a waitToken — the orchestrator parks the task in WAITING
//  and resumes it when the webhook (or the polling fallback) reports completion.
//
//  This is the contrast to the KYB worker (synchronous success/fail) and the
//  human worker (waits on a person). All three reuse the same TaskResult union.
// =============================================================================

import type {
  TaskContext,
  TaskResult,
  TaskWorker,
} from '../workflow/types.js';

export interface ExtractionInput {
  s3Key: string; // the document to extract, already in S3
  docType: string; // hints the extraction template ("tax_return", …)
}

export interface ExtractionOutput {
  fields: Record<string, unknown>; // structured data pulled from the document
  confidence: number;
}

/// Port over the async OCR provider. submitJob kicks off work and returns a job
/// id; the provider later calls our webhook with that id + the result.
export interface ExtractionProvider {
  submitJob(args: {
    s3Key: string;
    docType: string;
    idempotencyKey: string; // dedupe duplicate submissions
    callbackToken: string; // echoed back on the webhook so we can match it
  }): Promise<{ jobId: string }>;
}

export class ExtractionWorker implements TaskWorker<ExtractionInput, ExtractionOutput> {
  readonly taskType = 'doc_extraction';

  constructor(private readonly provider: ExtractionProvider) {}

  async execute(
    input: ExtractionInput,
    ctx: TaskContext,
  ): Promise<TaskResult<ExtractionOutput>> {
    try {
      // The waitToken is the rendezvous between this dispatch and the eventual
      // webhook. We persist it on the Task row (Task.waitToken) and hand a copy
      // to the provider as callbackToken. When the webhook fires we look the
      // task up by this token and resume it. It also doubles as a shared secret
      // that authenticates the callback.
      const waitToken = `wt_${ctx.taskId}_${ctx.attemptNumber}`;

      await this.provider.submitJob({
        s3Key: input.s3Key,
        docType: input.docType,
        idempotencyKey: ctx.idempotencyKey,
        callbackToken: waitToken,
      });

      // Park the task. checkBackInMs gives the polling fallback a hint for how
      // long to wait before actively asking "is this job done yet?" in case the
      // webhook never arrives (webhooks WILL sometimes be dropped).
      return { status: 'in_progress', waitToken, checkBackInMs: 30_000 };
    } catch (err) {
      return {
        status: 'failed',
        error: err instanceof Error ? err.message : String(err),
        retryable: true, // submitting a job is safe to retry (idempotent upstream)
      };
    }
  }
}
