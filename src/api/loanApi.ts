// =============================================================================
//  API layer — the thin HTTP surface over the orchestrator
// =============================================================================
//  Framework-agnostic on purpose (no Express/tRPC import) so it reads as the
//  *contract*. Each method is one route. The two that matter for the interview:
//
//    completeTask()  — the SINGLE endpoint that both automated workers AND humans
//                      hit to finish a task. The underwriter's "Approve" click and
//                      Textract's webhook are the same call. This is the design's
//                      punchline.
//
//    submitApplication() — idempotent create, so a double-click can't open two loans.
// =============================================================================

import type { Orchestrator } from '../workflow/orchestrator.js';
import type { DocumentService } from '../storage/documentService.js';

export class LoanApi {
  constructor(
    private readonly orchestrator: Orchestrator,
    private readonly documents: DocumentService,
  ) {}

  // POST /applications  — start a loan
  /// `idempotencyKey` comes from the client (generated at form render). Returns
  /// the same instance on retry instead of creating a duplicate.
  async submitApplication(req: {
    definitionId: string;
    idempotencyKey: string;
    applicant: Record<string, unknown>;
    actor: string;
  }): Promise<{ applicationId: string; created: boolean }> {
    const { instanceId, created } = await this.orchestrator.startWorkflow({
      definitionId: req.definitionId,
      idempotencyKey: req.idempotencyKey,
      initialContext: { applicant: req.applicant },
      actor: req.actor,
    });
    return { applicationId: instanceId, created };
  }

  // POST /applications/:id/documents/upload-url  — get a presigned S3 PUT URL
  async requestUploadUrl(req: {
    applicationId: string;
    filename: string;
    contentType: string;
  }): Promise<{ url: string; s3Key: string }> {
    return this.documents.getUploadUrl(req);
  }

  // POST /tasks/:waitToken/complete
  /// THE shared completion endpoint. Used by:
  ///   * an underwriter clicking Approve/Decline    (human)
  ///   * the extraction webhook handler             (async machine)
  ///   * the KYB worker (if it were synchronous it wouldn't hit this; async ones do)
  /// The orchestrator advances the workflow identically regardless of caller.
  ///
  /// Idempotency + auth both ride on the waitToken: it's unguessable, single-use,
  /// and re-submitting it after completion is a safe no-op.
  async completeTask(req: {
    waitToken: string;
    output: Record<string, unknown>;
  }): Promise<{ accepted: boolean }> {
    return this.orchestrator.completeWaitingTask({
      waitToken: req.waitToken,
      output: req.output,
    });
  }

  // POST /webhooks/extraction  — Textract (or stub) reports a finished job
  /// Thin adapter: verify the callback token, then funnel into the SAME
  /// completeWaitingTask path a human would use.
  async handleExtractionWebhook(req: {
    callbackToken: string;
    fields: Record<string, unknown>;
    confidence: number;
  }): Promise<{ accepted: boolean }> {
    return this.orchestrator.completeWaitingTask({
      waitToken: req.callbackToken,
      output: { fields: req.fields, confidence: req.confidence },
    });
  }
}
