# BatchDaddy architecture

BatchDaddy is the server side of the phone-NPU compute network. It is a
marketplace, a tracker, and a payout ledger. It does not run inference and it
does not hold company treasury keys.

## Roles

| Role | Who | Responsibility |
|---|---|---|
| Platform admin | BatchDaddy operator | Creates companies, submits platform jobs, prepares platform BATCH payouts |
| Company | A tenant with its own CoCo sub-coin | Posts company jobs, joins workers, signs company payouts |
| Worker | NPU King on an Android phone | Registers, heartbeats, pulls tasks, posts results |
| Payout agent | Company or platform host | Signs asset transfers with a treasury key and confirms the batch |

## Data model

SQLite, additive migrations. The schema is created by `cloud/tracker.py` and
`cloud/company.py`.

| Table | Purpose |
|---|---|
| `workers` | Registered phones: identity hash, NPU profile, payout address, token, battery/status |
| `heartbeats` | Raw heartbeat samples (battery, charging, load, status) |
| `usage_daily` | Per-worker/day active seconds, charging seconds, tasks, compute ms |
| `jobs` | Batch job header: name, type, priority, target workers, state, company/asset |
| `tasks` | One row per worker slot: pending / assigned / done / failed, payload, input, timeout |
| `reward_ledger` | Earned rewards: worker, payout address, kind, amount, company/asset, status, tx |
| `payouts` | Payout batch header: total, count, status, tx, company/asset, signer |
| `companies` | Tenant metadata: slug, asset ID, coin, treasury, rates, status, admin token hash |
| `company_members` | Worker membership in a company pool and the payout address used there |
| `settings` | Reserved key/value store |

`company_id` and `asset_id` are carried on jobs, reward rows, and payouts. Rows
created before the multi-tenant migration are backfilled to the platform
`batchdaddy` tenant.

## Job lifecycle

1. Admin or company creates a job with `company_slug` and `target_workers`.
2. The tracker creates `target_workers` task rows with status `PENDING`.
3. A worker calls `next-task`. The tracker atomically claims one task
   (`BEGIN IMMEDIATE`), only from the platform pool or a company the worker has
   joined.
4. The worker posts a result. The task becomes `DONE` or `FAILED`; the job
   counter advances.
5. When all tasks are done, the job becomes `COMPLETE` (or `FAILED` if any task
   failed).
6. Assigned tasks that time out are returned to `PENDING` by the next
   `next-task` call.

The beta compute path in NPU King is a labelled XOR stub. The protocol and
accounting are real; the inference is not yet.

## Reward lifecycle

- Uptime: heartbeat deltas are capped at 300 seconds per gap, written to
  `usage_daily`, and converted to reward rows when a payout is prepared.
- Tasks: a completed task accrues the company's `reward_task` amount (or the
  platform BATCH rate) to the worker's payout address.
- Daily caps are applied per worker. Capped uptime is preserved for a later day;
  amounts are floored to the coin's decimals.
- Reward rows move `pending` → `prepared` → `paid`, or back to `pending` if a
  prepared batch is cancelled.

## Payout lifecycle

1. Company (or platform admin) calls `prepare`.
2. The tracker groups pending rows by payout address and writes a `prepared`
   payout batch. It does **not** sign anything.
3. The company's payout agent signs one asset transfer per address with the
   company key, using the company's RPC endpoint.
4. The agent calls `confirm` with the tx hashes and signer. The tracker marks the
   rows `paid` and stores the receipt.
5. The dashboard links the batch and tx hashes.

The tracker never receives a seed, mnemonic, or private key. The platform BATCH
treasury key is isolated in a root-only env file on the payout host.

## Tenant isolation

- A worker can only claim tasks for the platform pool or a company it joined.
- Company payout prepare/confirm requires that company's bearer token.
- Public worker APIs never return `api_token`, `device_id`, or the device secret
  hash.
- Company records never return `admin_token_hash`.

## Transports

- **REST / FastAPI** on `:8001` is the current worker and dashboard transport.
- **gRPC** on `:50051` is retained for the original relay and desktop CLI. It
  calls the same tracker functions with `allow_legacy=True`; new workers should
  use REST.
- **SQLite** is the single source of truth. There is no external queue.

## Deployment topology

```
public nginx host  nginx  batch.cocoio.cc  ──►  tracker host  batchdaddy-cloud.service  :8001
                                              │
                                              └── /opt/batchdaddy/tracker.db

public nginx host  chain/*.js  ──►  CoCo chain (dev for BATCH, mainnet for company assets)
```

Backups: nightly SQLite backup on the tracker host, off-box rsync to the public nginx host, 14/30-day
retention. See `docs/OPERATIONS.md`.
