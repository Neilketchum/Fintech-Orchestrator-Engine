// =============================================================================
//  A concrete loan product expressed as a DAG (the "recipe")
// =============================================================================
//  This is the data a bank would author and we'd persist in WorkflowDefinition.
//  It demonstrates: a parallel fan-out (KYB ∥ credit), a join (both must finish
//  before docs), an async node (extraction), a human node (underwriter), and a
//  conditional branch on the underwriter's decision (approved → e-sign → fund;
//  declined → notify).
//
//      submitted
//          │
//     ┌────┴────┐
//   kyb_check  credit_pull          (parallel)
//     └────┬────┘
//      doc_request                   (join)
//          │
//      doc_extraction                (async — Textract)
//          │
//   underwriter_review               (human)
//          │
//      ┌───┴───┐  decision == approved │ declined
//   e_sign   notify_decline
//      │
//   fund_loan
// =============================================================================

import { HumanTaskWorker } from '../workers/humanTaskWorker.js';
import type { WorkflowDefinition } from './types.js';

export const SBA_7A_LOAN: WorkflowDefinition = {
  id: 'def_sba_7a_v1',
  bankId: 'bank_acme',
  name: 'SBA 7(a)',
  version: 1,
  startNodeId: 'submitted',
  nodes: [
    // The start node is a no-op gate that immediately fans out. Modelled as an
    // automated "noop" worker (see demo) so there's a single clean entry point.
    { id: 'submitted', taskType: 'noop', kind: 'AUTOMATED' },

    // ── Parallel branch ──────────────────────────────────────────────────────
    {
      id: 'kyb_check',
      taskType: 'kyb_check',
      kind: 'AUTOMATED',
      inputKeys: ['applicant'],
      outputKey: 'kyb',
      timeoutMs: 60_000,
    },
    {
      id: 'credit_pull',
      taskType: 'credit_pull',
      kind: 'AUTOMATED',
      inputKeys: ['applicant'],
      outputKey: 'credit',
      timeoutMs: 60_000,
    },

    // ── Join: document request ──────────────────────────────────────────────
    { id: 'doc_request', taskType: 'noop', kind: 'AUTOMATED' },

    // ── Async extraction ─────────────────────────────────────────────────────
    {
      id: 'doc_extraction',
      taskType: 'doc_extraction',
      kind: 'AUTOMATED',
      inputKeys: ['s3Key', 'docType'],
      outputKey: 'extraction',
      timeoutMs: 300_000, // 5 min; webhook expected well before this
    },

    // ── Human review ─────────────────────────────────────────────────────────
    {
      id: 'underwriter_review',
      taskType: HumanTaskWorker.TASK_TYPE, // 'human_task'
      kind: 'HUMAN',
      humanRole: 'underwriter',
      outputKey: 'underwriting',
      slaMs: 86_400_000, // 24h SLA on the human queue
    },

    // ── Decision branches ────────────────────────────────────────────────────
    { id: 'e_sign', taskType: HumanTaskWorker.TASK_TYPE, kind: 'HUMAN', humanRole: 'applicant', outputKey: 'esign' },
    { id: 'notify_decline', taskType: 'notify', kind: 'AUTOMATED', outputKey: 'notify' },
    { id: 'fund_loan', taskType: 'fund', kind: 'AUTOMATED', outputKey: 'funding' },
  ],
  edges: [
    // fan-out
    { from: 'submitted', to: 'kyb_check' },
    { from: 'submitted', to: 'credit_pull' },
    // join — both predecessors point at doc_request; the orchestrator only
    // creates doc_request once BOTH kyb_check and credit_pull have completed.
    { from: 'kyb_check', to: 'doc_request' },
    { from: 'credit_pull', to: 'doc_request' },
    // linear middle
    { from: 'doc_request', to: 'doc_extraction' },
    { from: 'doc_extraction', to: 'underwriter_review' },
    // conditional branch on the underwriter's decision
    {
      from: 'underwriter_review',
      to: 'e_sign',
      condition: { key: 'decision', op: 'eq', value: 'approved' },
    },
    {
      from: 'underwriter_review',
      to: 'notify_decline',
      condition: { key: 'decision', op: 'eq', value: 'declined' },
    },
    // happy path tail
    { from: 'e_sign', to: 'fund_loan' },
  ],
};
