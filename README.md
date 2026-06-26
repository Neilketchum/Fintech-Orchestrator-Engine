# Casca Loan Origination — Workflow Engine (LLD)

A greenfield **workflow automation engine** for bank loan origination, built in
TypeScript + Prisma. A loan product is a **DAG** of typed tasks; each running
loan is a **workflow instance** with a state machine; tasks are fulfilled by
stateless **workers**; and **human-in-the-loop** tasks (underwriter review,
e-sign) hit the *same* completion API as automated workers.

This is an interview LLD — the code **runs end-to-end** against an in-memory
store so every claim is demonstrated, not asserted.

```bash
npm install
npm run demo            # happy path: submit → KYB∥credit → docs → underwriter → fund
npx tsx src/failureModesDemo.ts   # retries, idempotency, dead-letter, optimistic lock
npm run typecheck
```

---

## The one-paragraph pitch

> A workflow definition is a **DAG of typed tasks** stored in Postgres. Each
> running loan is a **workflow instance** with a coarse state machine
> (`RUNNING ⇄ WAITING_HUMAN → COMPLETED/FAILED`). The **orchestrator** advances
> instances: on each task completion it merges the output into the instance
> context, walks the DAG to find the next node(s), and creates the next task(s)
> — **atomically, with the audit-log write in the same transaction**. Workers
> are **stateless**, one per task type, with **idempotency keys** threaded into
> every external call. **Human tasks use the same completion endpoint as
> automated tasks** — an underwriter clicking Approve and Textract's webhook are
> the same API call. Documents go **straight to S3 via presigned URLs**, never
> through our API. For v1 everything lives in Postgres; in production I'd run the
> orchestration on **Temporal or Step Functions** rather than hand-roll durable
> execution.

---

## Architecture

```
Client ──HTTPS──► LoanApi ──► Orchestrator ──► WorkerRegistry ──► Workers ──► Middesk / Textract / SES
                     │             │                                  │
                     │             ▼                                  ▼
              DocumentService   WorkflowRepository (Postgres)   (human queue)
                     │             ├─ WorkflowDefinition  (metadata: the recipe)
                     ▼             ├─ WorkflowInstance    (live state + context)
                  S3 (presigned)   ├─ Task                (one node execution)
                                   ├─ StateTransition     (immutable audit log)
                                   └─ Document            (S3 key + extraction status)
```

## Code map — what to point at in the interview

| File | What it shows |
|---|---|
| [prisma/schema.prisma](prisma/schema.prisma) | **The data model.** Two DBs (metadata vs instance), optimistic-lock `version` columns, every index justified, immutable audit table. Targets **SQLite** (zero infra) — enums are `String` unions and JSON columns are `String`; both are one-line swaps for Postgres. |
| [src/workflow/types.ts](src/workflow/types.ts) | DAG + worker contract types; the `TaskResult` union (`success` / `failed` / `in_progress`). |
| [src/workflow/dag.ts](src/workflow/dag.ts) | DAG **validation** (cycle detection, reachability), next-node traversal, **safe** condition eval (no `eval` of DB-authored code). |
| [src/workflow/stateMachine.ts](src/workflow/stateMachine.ts) | Explicit transition table; illegal transitions throw; idempotent no-ops. |
| [src/workflow/orchestrator.ts](src/workflow/orchestrator.ts) | **The brain.** Dispatch, atomic advance, retries/backoff, dead-letter, parking, **crash recovery**, sweepers. |
| [src/workers/](src/workers/) | KYB (sync + idempotency), extraction (async webhook), **human task (the key insight)**. |
| [src/api/loanApi.ts](src/api/loanApi.ts) | The thin API; the **shared `completeTask` endpoint**. |
| [src/storage/documentService.ts](src/storage/documentService.ts) | **Presigned S3** upload/download; server picks the key for tenant isolation. |
| [src/persistence/prismaRepository.ts](src/persistence/prismaRepository.ts) | How the atomic ports become `db.$transaction` + `updateMany WHERE version`. |
| [src/workflow/loanProducts.ts](src/workflow/loanProducts.ts) | A real **SBA 7(a)** DAG: parallel fan-out, join, async node, human node, conditional branch. |

## The six things to say

1. **Ask before drawing** — scale, multi-tenant, MVP boundary, integrations, do banks author their own workflows.
2. **Workflow = DAG of tasks** — definition (recipe, versioned/immutable) vs instance (one loan). Two access patterns.
3. **State machine with explicit transitions** — validated, every move written to an immutable audit table in the same txn.
4. **Human tasks use the same API as automated tasks** — the senior-sounding insight; see `humanTaskWorker.ts` + `loanApi.completeTask`.
5. **Idempotency keys everywhere** — instance create (no dup loans), task execution (no double-charge), completion (safe webhook re-fire).
6. **Don't build an orchestrator — use Temporal / Step Functions.** This repo shows I know *what they protect* (atomic advance, optimistic locks, durable state, crash recovery).

## Failure modes (all demonstrated in `failureModesDemo.ts`)

| Failure | Handling |
|---|---|
| External integration 5xx / timeout | Worker returns `retryable: true` → exponential backoff → retry sweep. |
| Webhook never arrives | `timeoutAt` + timeout sweep = polling fallback (the "Flink polls payments" pattern, done with a cron). |
| Duplicate submission | Client idempotency key + `@unique` constraint → returns existing instance. |
| Orchestrator crash mid-flight | All state in DB → `recoverOnStartup()` re-dispatches non-terminal tasks. |
| Two workers complete the same task | Optimistic lock (`version`) → exactly one wins; loser is a safe no-op. |
| Permanent (non-retryable) failure | Retries exhausted → `DEAD_LETTER` → instance `FAILED` → ops alert. |

## Production notes (intentionally simplified for the exercise)

- **Orchestration**: replace the hand-rolled dispatch loop with Temporal/Step Functions; the worker contract and data model stay.
- **Queue**: tasks would be enqueued onto SQS/Kafka and drained by a worker pool; here dispatch runs inline for a legible demo.
- **Scaling the instance DB**: partition `Task`/`WorkflowInstance` by `bankId`, or move them to DynamoDB (PK = instanceId). Metadata stays in Postgres + Redis cache.
- **Joins**: handled by "create the successor only when no sibling tasks remain open." A production engine would track explicit join-counters per node for fan-in > 2.
