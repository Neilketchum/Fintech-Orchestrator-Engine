// =============================================================================
//  Runnable end-to-end demo  (npm run demo)
// =============================================================================
//  Drives a real loan through the REAL orchestrator against the in-memory repo:
//
//    submit → [kyb ∥ credit] join → doc_request → extraction(async webhook)
//           → underwriter(human approve) → e-sign(human) → fund → COMPLETED
//
//  Then prints the immutable audit trail. Also demonstrates idempotency
//  (double-submit) and the async webhook + human-completion both hitting the
//  SAME completion path.
// =============================================================================

import { Orchestrator } from './workflow/orchestrator.js';
import { WorkerRegistry } from './workers/registry.js';
import { InMemoryRepository } from './persistence/inMemoryRepository.js';
import { LoanApi } from './api/loanApi.js';
import { DocumentService } from './storage/documentService.js';
import { SBA_7A_LOAN } from './workflow/loanProducts.js';
import { KYBWorker, type KYBProvider, type ResultCache, type KYBOutput } from './workers/kybWorker.js';
import { ExtractionWorker, type ExtractionProvider } from './workers/extractionWorker.js';
import { HumanTaskWorker, type HumanQueue } from './workers/humanTaskWorker.js';
import type { TaskContext, TaskResult, TaskWorker } from './workflow/types.js';

// ── deterministic id/clock for legible output ────────────────────────────────
let idCounter = 0;
const newId = () => `id_${(++idCounter).toString().padStart(4, '0')}`;
let clock = new Date('2026-06-26T17:00:00Z');
const now = () => clock;
const advanceClock = (ms: number) => (clock = new Date(clock.getTime() + ms));

const log = (event: string, data: Record<string, unknown>) =>
  console.log(`  · ${event.padEnd(28)} ${JSON.stringify(data)}`);

// ── stub providers ───────────────────────────────────────────────────────────
const kybProvider: KYBProvider = {
  async verify() {
    return { verified: true, riskScore: 22, watchlistHit: false };
  },
};
const kybCache: ResultCache = {
  store: new Map<string, KYBOutput>(),
  async get(k) {
    return (this as any).store.get(k);
  },
  async set(k, v) {
    (this as any).store.set(k, v);
  },
} as ResultCache & { store: Map<string, KYBOutput> };

// captures the extraction callback token so the demo can fire the webhook
let pendingExtractionToken: string | null = null;
const extractionProvider: ExtractionProvider = {
  async submitJob({ callbackToken }) {
    pendingExtractionToken = callbackToken;
    return { jobId: newId() };
  },
};

// captures human task tokens by role so the demo can "click" as that role
const humanTokens = new Map<string, string>(); // role → waitToken
const humanQueue: HumanQueue = {
  async enqueue({ role, waitToken, taskId }) {
    humanTokens.set(role, waitToken);
    log('human.enqueued', { role, taskId });
  },
};

// ── trivial inline workers for the noop / credit / notify / fund nodes ───────
const simpleWorker = (
  taskType: string,
  output: Record<string, unknown>,
): TaskWorker => ({
  taskType,
  async execute(_input: unknown, _ctx: TaskContext): Promise<TaskResult> {
    return { status: 'success', output };
  },
});

async function main() {
  // ── wire up ────────────────────────────────────────────────────────────────
  const repo = new InMemoryRepository(newId, now);
  repo.seedDefinition({
    id: SBA_7A_LOAN.id,
    bankId: SBA_7A_LOAN.bankId,
    name: SBA_7A_LOAN.name,
    version: SBA_7A_LOAN.version,
    startNodeId: SBA_7A_LOAN.startNodeId,
    nodes: SBA_7A_LOAN.nodes,
    edges: SBA_7A_LOAN.edges,
  });

  const registry = new WorkerRegistry();
  registry.register(new KYBWorker(kybProvider, kybCache));
  registry.register(new ExtractionWorker(extractionProvider));
  registry.register(new HumanTaskWorker(humanQueue));
  registry.register(simpleWorker('noop', { ok: true }));
  registry.register(simpleWorker('credit_pull', { score: 742, bureau: 'experian' }));
  registry.register(simpleWorker('notify', { sent: true }));
  registry.register(simpleWorker('fund', { disbursed: true, amount: 250_000 }));

  const orchestrator = new Orchestrator({ repo, registry, now, newId, log });
  const presigner = {
    async presignPut() {
      return 'https://s3.amazonaws.com/casca-documents/...&X-Amz-Signature=demo';
    },
    async presignGet() {
      return 'https://s3.amazonaws.com/casca-documents/...&X-Amz-Signature=demo';
    },
  };
  const documents = new DocumentService(presigner, 'casca-documents', newId);
  const api = new LoanApi(orchestrator, documents);

  // ── 1. submit (idempotent) ───────────────────────────────────────────────────
  console.log('\n=== 1. Submit application (note idempotency) ===');
  const idemKey = 'application-form-uuid-abc123';
  const first = await api.submitApplication({
    definitionId: SBA_7A_LOAN.id,
    idempotencyKey: idemKey,
    applicant: { ein: '12-3456789', legalName: 'Acme Robotics LLC' },
    actor: 'applicant_user_1',
  });
  console.log(`  → created application ${first.applicationId} (created=${first.created})`);

  // double-click: same key ⇒ same application, no second loan
  const dup = await api.submitApplication({
    definitionId: SBA_7A_LOAN.id,
    idempotencyKey: idemKey,
    applicant: { ein: '12-3456789', legalName: 'Acme Robotics LLC' },
    actor: 'applicant_user_1',
  });
  console.log(`  → double-click returns SAME application ${dup.applicationId} (created=${dup.created}) ✅`);

  const appId = first.applicationId;

  // At this point: submitted ran → fanned out kyb ∥ credit → both completed →
  // join created doc_request → doc_request completed → doc_extraction dispatched
  // and PARKED on the async webhook.
  console.log('\n=== 2. Parallel KYB ∥ credit ran, joined, extraction is parked ===');
  await printOpenTasks(repo, appId);

  // ── 3. presigned upload (document never transits the API) ────────────────────
  console.log('\n=== 3. Presigned S3 upload URL ===');
  const upload = await api.requestUploadUrl({
    applicationId: appId,
    filename: 'tax_return_2025.pdf',
    contentType: 'application/pdf',
  });
  console.log(`  → s3Key: ${upload.s3Key}`);
  console.log(`  → client PUTs bytes directly to S3, bypassing our API`);

  // ── 4. extraction webhook fires → SAME completion path ───────────────────────
  console.log('\n=== 4. Extraction webhook (async machine completes a task) ===');
  advanceClock(45_000);
  if (!pendingExtractionToken) throw new Error('expected a parked extraction task');
  const wh = await api.handleExtractionWebhook({
    callbackToken: pendingExtractionToken,
    fields: { annualRevenue: 4_200_000, netIncome: 610_000 },
    confidence: 0.97,
  });
  console.log(`  → webhook accepted=${wh.accepted}; workflow advanced to underwriter review`);
  await printOpenTasks(repo, appId);

  // ── 5. underwriter approves → SAME endpoint a webhook used ──────────────────
  console.log('\n=== 5. Underwriter approves (human completes a task — same API) ===');
  const underwriterToken = humanTokens.get('underwriter');
  if (!underwriterToken) throw new Error('expected an underwriter human task');
  await api.completeTask({
    waitToken: underwriterToken,
    output: { decision: 'approved', reviewer: 'underwriter_jane', notes: 'DSCR 1.4, approved' },
  });
  console.log('  → decision=approved ⇒ DAG branched to e-sign');
  await printOpenTasks(repo, appId);

  // ── 6. applicant e-signs → fund → COMPLETED ─────────────────────────────────
  console.log('\n=== 6. Applicant e-signs → fund → COMPLETED ===');
  const esignToken = humanTokens.get('applicant');
  if (!esignToken) throw new Error('expected an e-sign human task');
  await api.completeTask({
    waitToken: esignToken,
    output: { signed: true, signedAt: clock.toISOString() },
  });
  const finalInstance = await repo.getInstance(appId);
  console.log(`  → final status: ${finalInstance?.status} ✅`);

  // ── 7. the immutable audit trail ─────────────────────────────────────────────
  console.log('\n=== 7. Immutable audit trail (StateTransition rows) ===');
  for (const t of repo.transitions.filter((x) => x.workflowInstanceId === appId)) {
    console.log(
      `  ${t.createdAt.toISOString()}  ${t.fromStatus.padEnd(13)} → ${t.toStatus.padEnd(13)}  by ${t.actor.padEnd(18)} ${t.reason ?? ''}`,
    );
  }

  console.log('\n✅ Demo complete — loan funded end-to-end through the workflow engine.\n');
}

async function printOpenTasks(repo: InMemoryRepository, appId: string) {
  const open = await repo.getOpenTasksForInstance(appId);
  if (open.length === 0) {
    console.log('  (no open tasks)');
    return;
  }
  for (const t of open) {
    console.log(`    • ${t.nodeId.padEnd(20)} ${t.kind.padEnd(10)} ${t.status}`);
  }
}

main().catch((err) => {
  console.error('Demo failed:', err);
  process.exit(1);
});
