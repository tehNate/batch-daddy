# BatchDaddy API

Base URL: `https://batch.cocoio.cc` (beta: HTTP is redirected to HTTPS once the
certificate is installed).

All request and response bodies are JSON. Errors use FastAPI's shape:

```json
{ "detail": "human-readable message" }
```

## Authentication

| Scope | Header / field | Used by |
|---|---|---|
| Platform admin | `X-Admin-Token: <BATCHDADDY_ADMIN_TOKEN>` | Create company, create platform job, platform payout prepare/cancel/confirm |
| Company | `Authorization: Bearer <company admin token>` | Company payout prepare/confirm |
| Worker | `token` field in the JSON body | Heartbeat, next-task, result |

The company admin token is returned **once** by `POST /api/companies`. The
tracker stores only its SHA-256.

## Worker endpoints

### `POST /api/worker/register`

Creates or refreshes this install's worker. Re-registering the same
`device_id` requires the same `device_secret`; a mismatch returns `409`.

```json
{
  "device_id": "android-...",
  "device_secret": "...",
  "device_name": "Google Pixel 8",
  "npu": {
    "chipset": "tensor",
    "vendor": "google",
    "driver": "NNAPI",
    "api_level": "NNAPI 5",
    "compute_units": 4,
    "max_memory_mb": 2048,
    "supported_ops": ["ADD", "MUL", "CONV_2D"]
  },
  "battery_pct": 82,
  "charging": true,
  "android_version": "15",
  "payout_address": "5..."
}
```

Response:

```json
{
  "worker_id": "a1b2c3d4",
  "api_token": "...",
  "heartbeat_interval_s": 30,
  "payout_address": "5...",
  "asset_id": "1023"
}
```

`payout_address` is optional but required before rewards can accrue. It must be
a valid SS58 address with prefix 42.

### `POST /api/worker/heartbeat`

```json
{
  "worker_id": "a1b2c3d4",
  "token": "...",
  "battery_pct": 82,
  "charging": true,
  "cpu_load": 0.1,
  "npu_load": 0.0,
  "memory_used_mb": 512,
  "status": "IDLE"
}
```

Response: `{ "acknowledged": true, "backoff_s": 30 }`.

Heartbeat deltas are capped at 300 seconds so a sleeping phone cannot claim days
of uptime at once.

### `POST /api/worker/next-task`

```json
{ "worker_id": "a1b2c3d4", "token": "...", "max_tasks": 1 }
```

Response when a task is available:

```json
{
  "task": {
    "job_id": "abc123",
    "task_id": "abc123-0",
    "job_type": "MATMUL_I32",
    "payload_b64": "...",
    "input_b64": "...",
    "timeout_s": 300
  }
}
```

Response when idle: `{ "task": null }`.

The claim is atomic. A worker only sees the platform pool and companies it has
joined.

### `POST /api/worker/result`

```json
{
  "worker_id": "a1b2c3d4",
  "token": "...",
  "job_id": "abc123",
  "task_id": "abc123-0",
  "data_b64": "...",
  "compute_time_ms": 42.5,
  "error": ""
}
```

Response:

```json
{
  "received": true,
  "job_complete": false,
  "verified": true,
  "result_sha256": "85fcdc…",
  "verification_error": null
}
```

An `error` marks the task `FAILED`. A successful result accrues the task reward
for the job's company (or the platform BATCH pool). For `MATMUL_I32`, a result
whose `sha256` does not match the server's known-answer computation marks the
task `FAILED` and accrues no reward.

### Job types

| Type | Payload | Result |
|---|---|---|
| `MATMUL_I32` | JSON `{m,n,k,seed}` | JSON `{sha256,m,n,k,compute_ms}`; server verifies |
| `INFERENCE` | JSON `{model,image,expected_top1}` | JSON `{top1,delegate,latency_ms,...}`; server checks `top1` if expected |
| `CUSTOM_BINARY` / legacy | arbitrary base64 | arbitrary; stored, not verified |

Results are capped at `BATCH_MAX_RESULT_BYTES` (default 4 MiB).

#### `MATMUL_I32` algorithm

- PRNG `xorshift32`: `x = seed & 0xffffffff` (0 becomes `0x12345678`); each
  step `x ^= (x << 13) & 0xffffffff; x ^= x >> 17; x ^= (x << 5) & 0xffffffff;
  x &= 0xffffffff`.
- Generate `A` row-major `m*k`, then `B` row-major `k*n`.
- Treat each 32-bit value as signed Int32 for arithmetic; `C[i][j] =
  sum(A[i][p]*B[p][j])` with Int32 wraparound.
- Serialize `C` row-major as **unsigned 32-bit little-endian** and SHA-256 it.
- Known vector: `m=n=k=8`, `seed=1234` →
  `85fcdc39515470ab8c0a78718344741e7b2f0a4ce99a365931fa1c5f51fe3bb3`.

Admin result endpoints:

| Method | Path | Returns |
|---|---|---|
| `GET` | `/api/jobs/{job_id}/results?include_data=1` | Task result metadata (and base64 data if requested) |
| `GET` | `/api/tasks/{task_id}/result?include_data=1` | One task result |

Both require `X-Admin-Token`.

## Public read endpoints

| Method | Path | Returns |
|---|---|---|
| `GET` | `/api/health` | Service status, asset ID, time |
| `GET` | `/api/tracker/summary` | Workers, online, jobs/tasks by state, pending/paid BATCH, uptime, rates |
| `GET` | `/api/workers` | Worker list without tokens/device IDs; includes NPU profile, battery, payout, pending |
| `GET` | `/api/workers/{worker_id}` | One worker with the same redactions |
| `GET` | `/api/jobs` | Job list |
| `GET` | `/api/jobs/{job_id}` | One job and its tasks |
| `GET` | `/api/tracker/rewards` | Reward ledger grouped by worker/address/kind/status |
| `GET` | `/api/tracker/payouts` | Payout batches |
| `GET` | `/api/tracker/payouts/{batch_id}` | One batch and per-address payments |

Example:

```bash
curl -sS https://batch.cocoio.cc/api/tracker/summary
```

## Admin job endpoints

### `POST /api/jobs`

```json
{
  "job_name": "demo",
  "job_type": "TENSOR_MATMUL",
  "company_slug": "acme",
  "target_workers": 1,
  "priority": 50,
  "payload_b64": "",
  "input_b64": "",
  "submitter": "ops"
}
```

`company_slug` is optional; omit it for the platform BATCH pool. The response
contains `job_id`, `accepted`, `estimated_workers`, and `total_tasks`.

### Platform payout routes

| Method | Path | Auth |
|---|---|---|
| `POST` | `/api/tracker/payouts/prepare` | Admin |
| `POST` | `/api/tracker/payouts/{batch_id}/cancel` | Admin |
| `POST` | `/api/tracker/payouts/confirm` | Admin |

The platform payout script is `chain/batchdaddy-payout.js`.

## Company endpoints

### `POST /api/companies` (admin)

```json
{
  "name": "Acme Compute",
  "slug": "acme",
  "asset_id": 1200,
  "treasury_address": "5...",
  "coin_symbol": "ACME",
  "coin_decimals": 2,
  "reward_task": 0.5,
  "daily_cap": 10,
  "network": "mainnet"
}
```

`network` is `dev` or `mainnet` (default `dev`). Dev companies are test pools
and activate immediately. Mainnet companies are created `pending`; the tracker
fetches `GET /api/chain/mainnet/asset/{asset_id}` from the public CoCo API and
requires the asset ID, owner/treasury address, symbol, and decimals to match.
A successful verification moves the company to `active`.

Response:

```json
{
  "company": {
    "company_id": "…",
    "slug": "acme",
    "name": "Acme Compute",
    "asset_id": 1200,
    "treasury_address": "5...",
    "network": "mainnet",
    "status": "pending",
    "verified_at": null,
    "verification_error": null
  },
  "admin_token": "…",
  "verification": {
    "ok": true,
    "status": "active",
    "asset": { "asset_id": 1200, "symbol": "ACME", "decimals": 2 }
  }
}
```

`admin_token` is shown once. Store it in the company's secret manager. If the
asset lookup fails, the company remains `pending` and `verification_error`
explains why.

### `POST /api/companies/{slug}/verify` (admin)

Re-runs the on-chain verification for a company. Dev companies are marked
active without a mainnet lookup. Mainnet companies become `active` only when
the asset ID, owner/treasury, symbol, and decimals match; otherwise they stay
`pending` with `verification_error` set.

### `GET /api/companies`

Returns `{ "companies": [...] }` with `network`, `verified_at`, and
`verification_error`. The admin token hash is never included.

### `GET /api/companies/{slug}`

Returns one company without the token hash, including `network`, verification
state, and payout summary.

### `GET /api/companies/{slug}/summary`

Returns the company, active worker count, jobs by state, and pending/paid
company-coin totals. The company object includes `network`, `verified_at`, and
`verification_error`.

### `POST /api/companies/{slug}/join`

A worker opts into a company pool:

```json
{
  "worker_id": "a1b2c3d4",
  "token": "...",
  "payout_address": "5..."
}
```

The worker token must match. The payout address is validated as SS58. The
membership is idempotent.

### `POST /api/companies/{slug}/payouts/prepare` (company bearer token)

Creates a `prepared` batch and returns one payment per payout address:

```json
{
  "batch_id": "…",
  "asset_id": 1200,
  "coin_decimals": 2,
  "total": 1.5,
  "count": 1,
  "payments": [
    { "address": "5...", "amount": 1.5, "workers": ["a1b2c3d4"] }
  ]
}
```

No transaction is signed by the tracker.

### `POST /api/companies/{slug}/payouts/{batch_id}/confirm` (company bearer token)

```json
{
  "tx_hash": "0x...",
  "signed_by": "5...",
  "results": [
    { "address": "5...", "tx_hash": "0x..." }
  ]
}
```

Marks the batch `paid`, stores the receipt, and makes the operation idempotent.

## Worker protocol summary for NPU King

1. `POST /api/worker/register` → save `worker_id`, `api_token`.
2. If a company slug is configured, `POST /api/companies/{slug}/join`.
3. Loop: `POST /api/worker/heartbeat` every 30 s.
4. `POST /api/worker/next-task` every 5 s.
5. Execute the task.
6. `POST /api/worker/result`.
7. Repeat. Re-register on `403`/`404`; rotate the device identity on `409`.

The NPU King app implements this flow in
`app/src/main/java/com/batchdaddy/worker/WorkerService.kt`.


## Document jobs (`DOC_OCR_ANALYZE`)

See [`DOCUMENT_JOBS.md`](DOCUMENT_JOBS.md) for the full manual.

- `POST /api/jobs/doc` (multipart, company or admin token) — upload PDF/image, plan map tasks + optional Qwen reduce task, reserve BATCH/company-coin budget.
- `GET /api/jobs/{job_id}/document` (company/admin token) — merged OCR pages, Qwen analyses, budget, export status; 410/empty after 72h purge.
- `GET /api/jobs/{job_id}/input` (company/admin token) — original document while retained (≤72h).
- `GET /api/worker/task-input/{task_id}` (worker headers `X-Worker-Id`, `X-Worker-Token`) — assigned worker downloads input or reduce chunk JSON.
- `POST/GET /api/companies/{slug}/webhook` (company token) — configure / rotate job-export webhook (HMAC-SHA256).
- `GET /api/companies/{slug}/spend` (company token) — job budgets, rewards by status, storage credits.
- `GET/POST /api/companies/{slug}/storage-credits` (company token / admin token) — BATCH prepaid storage-credit ledger (charging disabled).

Worker register/heartbeat now accept `capabilities` (list), `app_version`, and `models`. Document content is purged after 72 hours; tracker metadata/ledger is permanent.


## Desktop / LLM endpoints (2026-12-26)

- `GET /api/models`, `GET /api/models/{id}` — model catalog.
- `POST /api/models` — company (pending) or admin (active) manifest registration; `POST /api/models/sync` admin import; `POST /api/models/{id}/approve` admin.
- `POST /api/jobs/llm` — `LLM_GENERATE` jobs (model_id, prompt, system_prompt, max_tokens, temperature, top_p, backend_weights).
- `GET /api/tracker/backend-stats` — tasks/workers by backend, platform, device class and model.
- Worker register/heartbeat accept `platform`, `device_class`, `hardware`, `backends`, and `models[]` list.
- Document map tasks accept either `ocr_mlkit` (Android) or `ocr_tesseract` (Desktop) plus `pdf_render`.
See [DESKTOP_WORKER.md](DESKTOP_WORKER.md).
