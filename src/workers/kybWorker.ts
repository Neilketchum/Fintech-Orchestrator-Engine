// =============================================================================
//  KYB Worker — "Know Your Business" verification (e.g. Middesk)
// =============================================================================
//  The canonical *automated* worker and the canonical place to show idempotency.
//  Stateless: input in, result out, no workflow-state mutation.
// =============================================================================

import type {
  TaskContext,
  TaskResult,
  TaskWorker,
} from '../workflow/types.js';

export interface KYBInput {
  ein: string; // employer identification number
  legalName: string;
}

export interface KYBOutput {
  verified: boolean;
  riskScore: number; // 0–100
  watchlistHit: boolean;
}

/// A tiny port over the external KYB provider. In production this is the Middesk
/// SDK; here it's an interface so the worker is testable and the demo can stub it.
export interface KYBProvider {
  verify(args: {
    ein: string;
    legalName: string;
    idempotencyKey: string; // provider-side dedupe — no double charge on retry
  }): Promise<KYBOutput>;
}

/// A trivial cache port (Redis in prod). Stores the result keyed by the task's
/// idempotency key so an orchestrator retry returns the cached answer instead of
/// re-calling — and re-paying — the provider.
export interface ResultCache {
  get(key: string): Promise<KYBOutput | undefined>;
  set(key: string, value: KYBOutput): Promise<void>;
}

/// A simulated network error so the demo can show the retryable-vs-not decision.
export class NetworkError extends Error {}

export class KYBWorker implements TaskWorker<KYBInput, KYBOutput> {
  readonly taskType = 'kyb_check';

  constructor(
    private readonly provider: KYBProvider,
    private readonly cache: ResultCache,
  ) {}

  async execute(input: KYBInput, ctx: TaskContext): Promise<TaskResult<KYBOutput>> {
    // ── Idempotency guard ────────────────────────────────────────────────────
    // If we've already completed this exact task (same idempotencyKey), return
    // the cached result. This is what makes orchestrator retries safe: a network
    // blip *after* Middesk charged us won't charge us again.
    const cached = await this.cache.get(ctx.idempotencyKey);
    if (cached) {
      return { status: 'success', output: cached };
    }

    try {
      const result = await this.provider.verify({
        ein: input.ein,
        legalName: input.legalName,
        // Thread the SAME key to the provider so *they* dedupe too. Belt and
        // suspenders: our cache prevents a re-call; the provider key prevents a
        // double-charge if our cache write lost the race.
        idempotencyKey: ctx.idempotencyKey,
      });
      await this.cache.set(ctx.idempotencyKey, result);
      return { status: 'success', output: result };
    } catch (err) {
      // Classify the failure. NetworkError ⇒ transient ⇒ retryable. A validation
      // error (bad EIN) is permanent ⇒ not retryable ⇒ goes to DEAD_LETTER.
      const retryable = err instanceof NetworkError;
      return {
        status: 'failed',
        error: err instanceof Error ? err.message : String(err),
        retryable,
      };
    }
  }
}
