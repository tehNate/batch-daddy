# BatchDaddy

**Multi-tenant compute marketplace and tracker for phone NPU fleets.**

BatchDaddy lets companies post batch-compute jobs, lets phone workers opt in,
tracks usage, accrues rewards in the company's own CoCo sub-coin, and prepares
payout batches that the company signs itself. The tracker never holds treasury
keys.

> **Status:** tracker **0.7.0** (profiles + skill ratings + job-type taxonomy on top of BatchBay/ModelDock/Chat in 0.5–0.6). See [`docs/PROFILES_RATINGS.md`](docs/PROFILES_RATINGS.md), [`docs/BATCHBAY_MODELDOCK.md`](docs/BATCHBAY_MODELDOCK.md), [`docs/BATCH_CHAT_PLANS.md`](docs/BATCH_CHAT_PLANS.md).
> The platform BATCH pool remains dev asset #1023; the real **mainnet BATCH**
> is asset #1011 (Nov 30 2026) with the `batchdaddy-mainnet` company. Tasks
> store verified results, `MATMUL_I32` is checked server-side, and payouts
> record per-recipient tx/block receipts. Mainnet companies are **pending**
> until their on-chain asset owner, symbol, and decimals verify. The Android
> worker is [NPU King](https://github.com/tehNate/npu-king) (0.9.0 adds Chat).
>
> **Chat 0.5.0:** `https://batch.cocoio.cc/chat` (and the Chat tab in
> BatchDaddy Desktop 0.2.0 / Chat panel in NPU King 0.9.0). Local Qwen is free;
> BATCH mode debits prepaid BATCH credit (top up by sending BATCH #1011 to the
> treasury; scanner auto-credits) and runs each turn as a paid tracker job. No
> rate limits. The assistant drafts **BatchPlan v1** cards that validate,
> estimate, deploy as tracker jobs/projects (LLM feeds, document OCR jobs,
> linear multi-stage pipelines) and refund unused credit. See
> [`docs/BATCH_CHAT_PLANS.md`](docs/BATCH_CHAT_PLANS.md).

## What it does

- A company creates a tenant with its own CoCo asset ID and treasury address.
- A worker joins the company pool and sets an SS58 payout address.
- Jobs are scoped to a company. A worker only receives jobs from pools it has
  joined, plus the platform BATCH pool.
- Uptime and completed tasks accrue company-coin rewards.
- The tracker prepares a payout batch. The company signs the transfers with its
  own key and confirms the transaction. The tracker writes the receipt.
- The dashboard shows companies, workers, jobs, rewards, and payout batches.

## Architecture

```
NPU King (Android)
      │  HTTPS / REST
      ▼
BatchDaddy tracker  ──────────────►  SQLite
(FastAPI + gRPC relay)               companies, workers, jobs,
      │                              rewards, payouts
      │  prepare payout
      ▼
company payout agent  ─────────────►  CoCo chain
(company-owned key)                  company sub-coin transfer
```

The tracker is the marketplace and the source of truth for jobs, usage, and
reward accounting. NPU King is the worker. They are separate products with
separate releases; neither owns the other's keys.

## Components

| Component | Stack | Purpose |
|---|---|---|
| Tracker / marketplace | Python, FastAPI, SQLite | Companies, workers, jobs, rewards, payouts, dashboard |
| gRPC relay | Python, grpcio | Optional legacy/streaming worker transport on `:50051` |
| Desktop CLI | Python, stdlib argparse | Submit jobs, inspect results and payouts over REST (`bdcli`) |
| Company payout agent | Node.js, Polkadot.js | Signs company-coin transfers with the company's key and confirms the batch |
| Platform payout script | Node.js, Polkadot.js | Pays the platform BATCH pool from its treasury |
| NPU King | Kotlin, Jetpack Compose | Android worker: NPU detection, heartbeat, tasks, results |

## Quick start

### Tracker

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -r cloud/requirements.txt

export BATCHDADDY_DB=/tmp/batchdaddy.db
export BATCHDADDY_ADMIN_TOKEN=dev-admin
export BATCH_ASSET_ID=1023
export BATCH_TREASURY_ADDRESS=5EoGeqwFepjpdut2omC6Ep6oB1c5u5JdFXpTFxRs8ouK5FqR

python cloud/main.py
```

- Dashboard: `http://127.0.0.1:8001/`
- OpenAPI: `http://127.0.0.1:8001/docs`
- REST: `:8001`
- gRPC relay: `:50051`

### Create a company

```bash
curl -sS -X POST http://127.0.0.1:8001/api/companies \
  -H "X-Admin-Token: $BATCHDADDY_ADMIN_TOKEN" \
  -H 'content-type: application/json' \
  -d '{
    "name": "Acme Compute",
    "slug": "acme",
    "asset_id": 1200,
    "treasury_address": "5GrwvaEF5zXb26Fz9rcQpDWS57CtERHpNehXCPcNoHGKutQY",
    "coin_symbol": "ACME",
    "coin_decimals": 2,
    "reward_task": 0.5,
    "daily_cap": 10
  }'
```

The response contains `admin_token` **once**. Store it securely; it authorizes
the company's payout prepare/confirm calls. The tracker stores only its SHA-256.

### Submit a job

```bash
curl -sS -X POST http://127.0.0.1:8001/api/jobs \
  -H "X-Admin-Token: $BATCHDADDY_ADMIN_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"job_name":"demo","company_slug":"acme","target_workers":1,"payload_b64":"","input_b64":""}'
```

A worker must join the company pool before it can receive that company's jobs.

Or use the REST CLI:

```bash
python3 desktop/bdcli/main.py kat \
  --m 8 --n 8 --k 8 --seed 1234 \
  --company batchdaddy-mainnet --workers 1 --wait
python3 desktop/bdcli/main.py results <job_id> \
  --admin-token "$BATCHDADDY_ADMIN_TOKEN"
```

### Prepare and pay a company batch

```bash
BATCHDADDY_URL=https://batch.cocoio.cc \
COMPANY_SLUG=acme \
COMPANY_TOKEN=<company admin token> \
COCO_RPC=wss://companycoin.org/ws \
ASSET_ID=1200 \
ASSET_DECIMALS=2 \
COMPANY_SEED_FILE=/path/to/company.seed \
node chain/company-payout-agent.js
```

The tracker prepares the batch, the agent signs each transfer with the
company's key, and the agent confirms the transaction. The key never leaves the
company host.

## Company coins

A company brings a normal CoCo `assets` sub-coin. BatchDaddy records:

- `companies`: slug, name, asset ID, coin symbol/decimals, treasury address,
  reward rates, network (`dev`/`mainnet`), verification state, status.
- `company_members`: which workers joined which pool, and their payout address.
- `company_id` / `asset_id` on jobs, reward rows, and payout batches.
- Company-signed payout receipts (`signed_by`, tx hashes).

The platform BATCH pool is the default tenant (`batchdaddy`). Company jobs are
isolated: a worker that has not joined a company cannot claim its tasks.

On-chain asset verification is enforced for **mainnet** companies: the tracker
fetches the public CoCo asset record and requires the asset ID, owner/treasury,
symbol, and decimals to match before the company moves from `pending` to
`active`. The API contract and schema are in
[`docs/COMPANY_COINS.md`](docs/COMPANY_COINS.md).

### Mainnet BATCH

The real mainnet BATCH is **asset #1011** (`Batch`, 2 decimals,
100,000,000.00 supply), administered by the BatchDaddy wallet
`5E5MFHdZmHnPRVHikgn5Ne2gK7fb1jR4aqRPNTWMsRDERQ8B`. The tracker tenant is
`batchdaddy-mainnet`. The platform dev pool remains asset #1023.

The company payout agent signs mainnet asset transfers with
`COMPANY_SEED_FILE`, funds recipient COCO deposits from `FUNDER_SEED_FILE`,
records per-recipient tx/block receipts, and refuses non-mainnet RPCs when
`NETWORK=mainnet`. See the CoCo repo's `docs/MAINNET_BATCH.md` for wallets,
tx hashes, custody, and the tax ledger.

## Security model

- **No treasury keys in the tracker or the phone.** Company payouts are signed
  by the company's own agent. The platform BATCH treasury key stays in a
  root-only env file on the payout host.
- **Admin token** (`X-Admin-Token`) creates companies and platform jobs and
  prepares platform payouts.
- **Company token** authorizes only that company's payout prepare/confirm.
- **Worker token + per-install device secret** gate heartbeat, task, and result
  calls. Tokens are never exposed by the public worker list.
- **SS58 payout validation** (prefix 42) before a worker can accrue rewards.
- **TLS is required for public deployments.** Do not send real payout addresses
  over plain HTTP.
- The SQLite DB and backups are mode `600`; the tracker runs with `UMask=0077`.

## Document OCR + Qwen jobs

Company-scoped PDF/image OCR jobs with optional Qwen3.5-0.8B analysis, 72h content retention, webhook export, and job budgets/rewards. See [docs/DOCUMENT_JOBS.md](docs/DOCUMENT_JOBS.md).

## Repository layout

```
cloud/        FastAPI tracker, SQLite schema, company tenants, dashboard
desktop/      bdcli desktop client
protos/       gRPC protocol definitions
chain/        Platform and company payout agents
deploy/       systemd, nginx, env examples, TLS helper
docs/         Architecture, API, company coins, operations
scripts/      Smoke test and database backup
tests/        Company/tenant integration test
```

## API

The REST API is documented in [`docs/API.md`](docs/API.md). The live OpenAPI
UI is served at `/docs` by the tracker.

Key routes:

- `POST /api/worker/register`, `/heartbeat`, `/next-task`, `/result`
- `GET /api/workers`, `/api/jobs`, `/api/tracker/summary`
- `POST /api/companies`, `GET /api/companies`
- `POST /api/companies/{slug}/join`
- `POST /api/companies/{slug}/payouts/prepare`
- `POST /api/companies/{slug}/payouts/{batch_id}/confirm`

## Deployment

The beta runs on the CoCo infrastructure:

- Tracker: the tracker host (`batchdaddy-cloud.service`), SQLite at
  `the configured tracker SQLite database (`BATCHDADDY_DB`)`
- Public vhost: the public nginx host → `batch.cocoio.cc`
- Platform payout / company agent host: the public nginx host

See [`docs/OPERATIONS.md`](docs/OPERATIONS.md) and [`deploy/README.md`](deploy/README.md).

## NPU King

NPU King is the Android compute client. It can run standalone (device/NPU probe)
or connect to a BatchDaddy tracker as a worker. It is developed and released
separately:

- https://github.com/tehNate/npu-king

The worker protocol is documented in [`docs/API.md`](docs/API.md).

## Roadmap

- Company-admin dashboard UI (create company, manage token, run payouts).
- On-chain asset verification before a company goes active.
- Real NPU inference and result verification in NPU King (the beta compute path
  is a labelled stub).
- Mainnet BATCH decision and release-signing keys.
- Generic receipt ledger for all payout and contract writes.

## License

GPL-3.0. See [`LICENSE`](LICENSE).
