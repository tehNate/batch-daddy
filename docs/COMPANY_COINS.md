# BatchDaddy — company coins and multi-tenant tracker

Status: **multi-tenant tracker deployed to the live beta (Oct 29, 2026).**
The additive migration, company create/list/summary, worker join, company-scoped
jobs/tasks/rewards, and company-signed payout prepare/confirm passed the
staging tests and are live on the tracker host. NPU King company selection ships in v0.3.0.
On-chain asset verification and the company-admin dashboard UI are the next
follow-ups; until verification lands, company activation is operator-verified.

## Product split

- **BatchDaddy** — the marketplace and tracker. Companies post jobs, workers
  opt in, usage is tracked, company coins are earned, payout batches are
  prepared, and receipts are auditable.
- **NPU King** — the Android compute side. NPU detection, device probe, worker
  service, and the worker UI. It can run standalone or connect to BatchDaddy.
  Real NPU inference is a follow-up; the beta compute path is a labelled stub.

The two are separate products with equal branding. Neither is a subtitle of the
other. BatchDaddy never ships the Android app; NPU King never owns the tracker.

## Goal

A company brings its **own CoCo sub-coin** and attaches it to BatchDaddy:

1. Company registers a tenant in the tracker with its asset ID and treasury
   address.
2. The tracker verifies the asset on-chain (metadata, decimals, issuer).
3. Company jobs are scoped to that tenant; workers opt into the pool.
4. Completed work accrues rewards in the company's coin.
5. The tracker prepares a payout batch. The **company signs** the transfers in
   its browser/app or with its own payout agent. The tracker confirms the tx
   and writes the receipt. The tracker never holds a treasury key.
6. A public company dashboard shows jobs, workers, usage, rewards, payouts, and
   on-chain links. A company-admin view adds the token and payout controls.

## Tracker schema (SQLite, additive migration)

```sql
CREATE TABLE companies (
  company_id      TEXT PRIMARY KEY,          -- uuid
  slug            TEXT UNIQUE NOT NULL,      -- URL-safe
  name            TEXT NOT NULL,
  asset_id        INTEGER NOT NULL,          -- CoCo assets pallet
  coin_symbol     TEXT,
  coin_decimals   INTEGER NOT NULL DEFAULT 2,
  treasury_address TEXT NOT NULL,            -- SS58 prefix 42
  reward_task     REAL NOT NULL DEFAULT 0.1, -- company coin
  daily_cap       REAL NOT NULL DEFAULT 50,
  status          TEXT NOT NULL DEFAULT 'pending', -- pending|active|paused
  admin_token_hash TEXT NOT NULL,            -- SHA-256 of the company token
  verified_at     REAL,
  created_at      REAL NOT NULL
);

CREATE TABLE company_members (
  company_id   TEXT NOT NULL,
  worker_id    TEXT NOT NULL,
  payout_address TEXT NOT NULL,              -- SS58, per company coin
  joined_at    REAL NOT NULL,
  status       TEXT NOT NULL DEFAULT 'active',
  PRIMARY KEY (company_id, worker_id)
);
```

Additive columns:

```sql
ALTER TABLE jobs ADD COLUMN company_id TEXT;           -- null = platform/BATCH
ALTER TABLE jobs ADD COLUMN reward_asset_id INTEGER;
ALTER TABLE reward_ledger ADD COLUMN company_id TEXT;
ALTER TABLE reward_ledger ADD COLUMN asset_id INTEGER;
ALTER TABLE payouts ADD COLUMN company_id TEXT;
ALTER TABLE payouts ADD COLUMN asset_id INTEGER;
ALTER TABLE payouts ADD COLUMN signed_by TEXT;         -- company address
```

The existing BATCH pool becomes the default company row (slug `batchdaddy`,
asset from `BATCH_ASSET_ID`, treasury from `BATCH_TREASURY_ADDRESS`). Existing
jobs/rewards/payouts are backfilled with `company_id = 'batchdaddy'`.

## API

### Company (admin creates; company token operates its own tenant)

```
POST /api/companies                 (platform admin)
  { name, slug, asset_id, treasury_address, coin_symbol?, coin_decimals?,
    reward_task?, daily_cap? }
  -> { company, admin_token }        # token shown once

GET  /api/companies                 public list (status=active)
GET  /api/companies/:slug           public metadata
GET  /api/companies/:slug/summary   fleet/jobs/usage/rewards for the tenant

POST /api/companies/:slug/join      worker token
  { worker_id, token, payout_address }
  -> membership

POST /api/companies/:slug/leave     worker token
GET  /api/companies/:slug/members   company token (no secrets)
```

Company token: `Authorization: Bearer <company-token>` or
`X-Company-Token`. Stored only as SHA-256. Never returned after creation.

### Jobs

```
POST /api/jobs                      platform admin or company token
  { job_name, job_type, input_b64, payload_b64, target_workers, priority,
    company_slug? }
```

`company_slug` defaults to `batchdaddy`. A company token may only create jobs
for its own slug. `target_workers` counts **opted-in** workers for that company.

`POST /api/worker/next-task` returns only tasks whose job is for a company the
worker has joined. A worker may join several pools; task priority then breaks
ties.

### Rewards

- Task rewards accrue to the job's company coin and the worker's membership
  payout address for that company.
- Platform/BATCH uptime rewards remain in the default BATCH pool.
- `GET /api/tracker/rewards?company=slug` returns per-company rows.

### Payouts (company-signed)

```
POST /api/companies/:slug/payouts/prepare   company token
  -> { batch_id, asset_id, total, count, payments:[{address,amount,workers}] }

POST /api/companies/:slug/payouts/:id/confirm company token
  { tx_hash, signed_by, results? }
```

The tracker prepares accounting only. It does **not** build or sign extrinsics
for company coins. A company payout agent (or the company's browser/app) reads
the prepared batch, signs `assets.transferKeepAlive(asset_id, address, amount)`
for each recipient, and submits. Reference agent:

```
BATCHDADDY_URL=https://batch.cocoio.cc \
COMPANY_SLUG=acme COMPANY_TOKEN=... \
COCO_RPC=wss://companycoin.org/ws ASSET_ID=1234 \
COMPANY_SEED_FILE=/path/to/company.seed \
node chain/company-payout-agent.js
```

The agent is idempotent per batch: if a tx is already in the batch's `results`,
it skips it. The tracker confirms only after all recipients are submitted.

## Asset verification (planned)

The current `POST /api/companies` validates the SS58 treasury address and stores
the declared asset ID. It does **not** yet query the chain. Until verification
lands, company activation is operator-verified.

The planned contract is:

```
GET /api/chain/mainnet/asset/:asset_id
```

Checks:

- asset exists and is active;
- `symbol` and `decimals` match the registration;
- the issuer/admin address is the declared treasury (or an approved
  multisig/proxy);
- the treasury has enough reserve for the first payout batch (optional warning).

If the API is unavailable, the company is created as `pending` and cannot post
jobs until an admin re-verifies. No unverified asset can accrue rewards.

## CoCo integration

- **Identity:** company and worker payout addresses are SS58 (prefix 42).
- **Coin:** company rewards use the company's `assets` pallet sub-coin; BATCH is
  the platform pool and optional platform fee.
- **Receipts:** each completed job can mint/append a CoCo DataCoin row with
  `job_id`, company slug, task count, compute ms, result hash, and payout tx
  hashes. This makes compute receipts auditable from CoCoX.
- **Explorer:** dashboards link to the asset, payout txs, and the company
  treasury on the CoCo explorer.
- **Platform fee:** optional BATCH/COCO fee per job or payout; recorded in the
  payout ledger.

## Security / isolation

- Company tokens are scoped to one tenant; admin token is platform-wide.
- Every company query filters by `company_id`; tests must prove tenant A cannot
  read or mutate tenant B.
- No treasury keys in the tracker DB, logs, git, or API responses.
- Payout confirmation requires the company token; the tx hash is recorded.
- Worker tokens remain per-install; joining a company requires the worker token
  and a valid SS58 payout address.
- Rate-limit company registration and join; audit company create/join/payout.
- Public dashboards never expose worker device IDs, tokens, or PII.

## Migration from the single-tenant beta

1. Add tables/columns; backfill existing rows to `batchdaddy`.
2. Seed the default company from `BATCH_ASSET_ID` / `BATCH_TREASURY_ADDRESS`.
3. Keep existing `/api/tracker/*` endpoints as aliases for the BATCH tenant.
4. Deploy tracker first; NPU King app gets company selection in v0.3.0.
5. Test with a temporary company coin on dev, then mainnet.

## Tests

- Create company; duplicate slug rejected; invalid SS58 rejected.
- Asset verification success/failure; pending company cannot post jobs.
- Worker joins A and B; next-task returns only A/B jobs; tenant isolation.
- Task reward uses company asset and membership payout address.
- Company A cannot prepare/confirm B's payout.
- Payout prepare is idempotent; confirm writes tx hash; duplicate confirm is safe.
- Dashboard summary counts only the tenant.
- No secret fields in public responses.
