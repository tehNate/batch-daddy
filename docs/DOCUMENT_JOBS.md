# BatchDaddy Document OCR + Qwen Analysis Jobs — Instruction Manual

**Version:** 0.5.0 document pipeline (NPU King 0.8.0+ workers)
**Job type:** `DOC_OCR_ANALYZE`
**Status:** tracker + NPU King 0.8.0 implemented; payouts are dry-run only in this phase.
**Retention:** document content is deleted after **72 hours**. Tracker ledger/metadata is permanent.

This manual explains how to plan, submit, distribute, verify, export and pay for
PDF / image OCR jobs that optionally run Qwen3.5-0.8B analysis on the phone.
No document content is sent to any cloud AI service.

---

## 1. Concepts

| Term | Meaning |
|---|---|
| **Company** | A BatchDaddy tenant with its own CoCo sub-coin (e.g. `batchdaddy-mainnet`, BATCH asset #1011). Jobs are billed in that company coin. |
| **Job** | One uploaded document + analysis options. Has a page count, task plan, budget and state. |
| **Map task** | Processes a page range (`page_start..page_end`): PDF render, ML Kit OCR, optional Qwen analysis of that chunk. |
| **Reduce task** | Optional final Qwen task that merges map analyses into one document-level summary / merged fields / classification. Only dispatched after all map tasks are terminal. |
| **Replica** | An optional duplicate of every map task sent to independent workers so results can be compared. Default 1 (off). |
| **Chunk** | One page range assigned to a map task. |
| **Budget** | `total_tasks × reward_per_task` in the company coin, recorded when the job is planned. |
| **Reward** | Amount accrued to a worker's payout address for each verified DONE task. |
| **Export** | Webhook delivery of the completed job package (OCR text, Qwen analyses, manifest) before the 72h purge. |

### How planning works

1. Company uploads a PDF or image via `POST /api/jobs/doc`.
2. Tracker validates the file, reads the PDF page count (`pypdf`), hashes the
   input (SHA-256), stores it privately (Cloudflare R2 when `R2_*` env vars are
   set, otherwise private local storage) and creates the job atomically.
3. **Map tasks:** `ceil(pages / pages_per_task) × replicas`. Example: a 5-page
   PDF with `pages_per_task=2`, `replicas=1` → page ranges `0–2`, `2–4`, `4–5`
   = 3 map tasks.
4. **Reduce task:** created when `analysis_mode` is `summary`, `fields` or
   `classify`; depends on all map task IDs. It is not claimable until all map
   tasks are DONE/FAILED/CANCELLED, and is cancelled if no map task succeeded.
5. **Total tasks / budget:** 5-page summary example above → 3 map + 1 reduce =
   4 tasks. At `reward_task = 1.0 BATCH` (company policy) the job budget is
   `4.0 BATCH`.
6. Tasks are routed only to workers that advertise all required capabilities:

| Task | Required worker capabilities |
|---|---|
| Map OCR only (`analysis_mode=none`) | `ocr_mlkit`, `pdf_render` |
| Map OCR + Qwen analysis | `ocr_mlkit`, `pdf_render`, `qwen_text` |
| Reduce Qwen analysis | `qwen_text` |

Workers advertise capabilities in `POST /api/worker/register` and every
heartbeat. NPU King 0.7.x and older advertise nothing and will never receive a
document task.

### Replicas explained

`replicas=1` (recommended default): one worker handles each page range.

`replicas=2` (or up to 3, opt-in): the same page range is created as two
independent tasks for different workers. Both are paid if verified; the
tracker's document result marks a page `conflict: true` when replicas return
different OCR text. Use it only for contracts, invoices, or disputed fields
where accuracy matters more than cost and latency. Budget and task count scale
linearly with replicas.

---

## 2. Supported documents and limits

| Input | Support |
|---|---|
| PDF (text or scanned) | Rendered page-by-page on the phone, then ML Kit OCR. Up to 50 pages (default `BATCH_MAX_DOC_PAGES=50`), 20 MB (`BATCH_MAX_DOC_BYTES=20971520`). |
| PNG / JPEG / WebP | Single page image, OCR on phone. |
| Encrypted PDFs | Rejected. |
| OCR languages | ML Kit bundled Latin model only. |

Privacy / content rules:
- Job `name` is public metadata via `GET /api/jobs`; **do not put PII in job names**.
- Original filename, document bytes, OCR text, and Qwen outputs are content and
  are purged after 72 hours.
- Workers receive the document only after claiming the task, through an
  authenticated task-input endpoint; input URLs are short-lived.

---

## 3. Submitting a job

Auth: `X-Company-Token: <company-token>` (company owns the job) or
`X-Admin-Token: <admin-token>` (platform admin).

```bash
curl -sS https://batch.cocoio.cc/api/jobs/doc \
  -H "X-Company-Token: $COMPANY_TOKEN" \
  -F file=@invoice.pdf \
  -F company_slug=batchdaddy-mainnet \
  -F job_name=invoice-scan-batch-1 \
  -F analysis_mode=summary \
  -F analysis_prompt="Summarize the invoice and note any due dates." \
  -F pages_per_task=2 \
  -F replicas=1 \
  -F priority=50
```

Form fields:

| Field | Default | Notes |
|---|---|---|
| `file` | required | PDF/PNG/JPEG/WebP |
| `company_slug` | required for non-admin | Tenant that owns job/budget |
| `job_name` | `document-job` | Non-sensitive label |
| `analysis_mode` | `none` | `none`, `summary`, `fields`, `classify` |
| `analysis_prompt` | empty | Extra instruction (max 4000 chars); never put secrets here |
| `fields_schema` | empty | JSON object required for `fields` mode (e.g. `{"type":"object","required":["total"],"properties":{"total":{"type":"number"}}}`) |
| `pages_per_task` | 2 | 1–4 |
| `replicas` | 1 | 1–3 (see above) |
| `priority` | 50 | Higher claims first |

Response:

```json
{
  "job_id": "a1b2c3d4e5f6",
  "accepted": true,
  "job_type": "DOC_OCR_ANALYZE",
  "page_count": 5,
  "pages_per_task": 2,
  "replicas": 1,
  "analysis_mode": "summary",
  "map_tasks": 3,
  "reduce_task": true,
  "total_tasks": 4,
  "reward_per_task": 1.0,
  "asset_id": 1011,
  "budget_amount": 4.0,
  "input_sha256": "…",
  "input_bytes": 123456,
  "retention_hours": 72,
  "storage": "r2"
}
```

Validation failures return HTTP 400: unsupported/empty file, corrupt or
encrypted PDF, page/size limit, bad `analysis_mode`, missing `fields_schema`,
invalid replicas/pages_per_task, company inactive, budget > `max_job_budget`,
or daily spend cap exceeded.

`POST /api/jobs` (legacy JSON job creation) now accepts a company token for its
own `company_slug` as well as the admin token.

---

## 4. Worker execution (NPU King 0.8.0+)

1. Install NPU King **0.8.0** (versionCode 11, arm64-v8a) and download/verify
   `Qwen3.5-0.8B-Q4_0.gguf` if you want Qwen tasks. OCR-only jobs work without
   the model.
2. In the app choose tracker `https://batch.coco.cc` (fallback
   `https://batch.cocoio.cc`), company `batchdaddy-mainnet`, and your SS58
   payout address, then start the worker.
3. The worker registers/heartbeats capability list:
   - `ocr_mlkit`, `pdf_render` (always in 0.8.0)
   - `qwen_text` once the Qwen text model is verified
   - `qwen_vision` once the vision projector is also verified (not needed for
     document analysis; text OCR + text LLM only)
4. On claiming a `DOC_OCR_ANALYZE` task, the app downloads the input:
   - map task: PDF/image bytes, checks SHA-256/size, renders PDF pages with
     Android `PdfRenderer` (~1600 px long edge), OCRs each page with ML Kit;
     if analysis requested, runs Qwen3.5-0.8B (CPU, llama.cpp) on up to 8,000
     characters of OCR text (fields mode returns strict JSON).
   - reduce task: tracker returns JSON with all successful map results; Qwen
     merges the chunk notes into the final summary/fields/classification on up
     to 7,000 characters of notes.
5. Result JSON is posted with existing `POST /api/worker/result` (max 4 MiB).
   Temp PDF/page bitmaps are deleted after the task; no document bytes are
   stored by the app.
6. Task timeout is 900 s; stale assigned tasks are requeued once (max 2
   attempts), then marked FAILED. Failed tasks earn nothing.

Keep the phone on charger/network for long PDFs; 0.8B Qwen generation is
CPU-only (`npu_claimed=false`) at roughly 10–40 tokens/s on modern phones.

---

## 5. Result schema and verification

Map result (`data_b64` decoded JSON):

```json
{
  "version": 1,
  "job_type": "DOC_OCR_ANALYZE",
  "stage": "map",
  "input_sha256": "…",
  "page_start": 0,
  "page_end": 2,
  "page_count": 5,
  "pages": [
    {"page": 0, "text": "OCR text…", "chars": 1234, "ocr_ms": 850.2}
  ],
  "full_text_sha256": "sha256 of pages text joined with \\n\\f\\n",
  "analysis": {"text": "…"} ,
  "engine": {"ocr": "mlkit-text-recognition-v2-latin", "pdf": "android-pdf-renderer", "llm": "qwen.cpp-cpu"},
  "model": {"name": "Qwen3.5-0.8B-Q4_0.gguf", "sha256": "57d1…", "backend": "CPU", "npu_claimed": false},
  "metrics": {"ocr_ms": 850.2, "llm_ms": 2100.0, "total_ms": 2950.2, "prompt_tokens": 900, "generated_tokens": 80, "tokens_per_sec": 38.1},
  "npu_claimed": false
}
```

- For `fields` mode, `analysis` must include `{"text": "...", "json": {…}}`
  with all schema `required` fields present and basic property types matching.
- Reduce result uses `"stage":"reduce"` and only requires the `analysis` object.
- Server verification is **structural** (always required for DOC jobs): valid
  JSON/version/stage, matching input SHA-256, page range/contiguity, recomputed
  `full_text_sha256`, engine/metrics objects, analysis schema validation.
  Invalid results mark the task FAILED and accrue **no reward**.
- Verification is not semantic ground truth. Treat Qwen output as assistive;
  ML Kit OCR is the raw text baseline. Use replicas for higher assurance.

---

## 6. Fetching results

Company token or admin token required:

```bash
# Full job metadata + merged OCR pages + per-task & final analyses + export log
curl -sS https://batch.cocoio.cc/api/jobs/<job_id>/document \
  -H "X-Company-Token: $COMPANY_TOKEN"

# Download original document while it is available (≤72h)
curl -sS -L -o original.pdf "https://batch.cocoio.cc/api/jobs/<job_id>/input" \
  -H "X-Company-Token: $COMPANY_TOKEN"
```

`/api/jobs/<id>/document` returns `result.pages` (merged page OCR, chosen from
successful map results, with `replicas`/`conflict` flags), `result.analyses`,
`result.final_analysis`, `export` delivery status, budget fields, and
`result.purged` once content has been deleted. Public `GET /api/jobs/<id>` does
not expose document text or filenames.

Worker task input endpoint (worker-auth only, used by the app):

```
GET /api/worker/task-input/{task_id}
Headers: X-Worker-Id, X-Worker-Token
```

Returns PDF/image bytes for map tasks (or a 302 to a short-lived presigned R2
URL), or JSON chunk results for reduce tasks. Only the assigned worker can
fetch it while the task is ASSIGNED.

---

## 7. Retention: 72 hours for content, permanent for tracker records

**Deleted at 72 hours (background maintenance runs every 15 s):**
- Original input file (local `/opt/coco/batchdaddy/inputs` or R2 object; the
  tracker also deletes an R2 object on its own schedule and relies on the
  bucket lifecycle rule `inputs/` = 3 days as a backstop)
- Original filename (`job_inputs` row removed)
- OCR text, full-text output, Qwen analysis JSON/text (`tasks.result_b64` set
  NULL for the job)

**Kept permanently (no document content):**
- Job metadata: ID, type, company, state, page count, task counts, timestamps,
  `input_sha256`, input bytes/MIME, analysis mode
- Task metadata: status, worker, timings, `result_sha256`, result bytes,
  verification flags/errors
- Reward ledger, job budget (`budget_amount`, `budget_spent`,
  `budget_released`), payout batches/items/tx hashes
- Company/worker/membership records, webhook delivery log (status, attempts,
  package SHA-256, timestamps), BATCH storage credit entries

The purge still runs if webhook delivery is failing. `BATCH_RETENTION_HOURS`
defaults to 72; do not raise it above 72 for production.

---

## 8. Webhook export (only export mechanism in this phase)

Configure per company (company token):

```bash
curl -sS -X POST https://batch.cocoio.cc/api/companies/<slug>/webhook \
  -H "X-Company-Token: $COMPANY_TOKEN" -H "Content-Type: application/json" \
  -d '{"url":"https://your-app.example/hooks/batchdaddy"}'
# -> {"webhook_url":"…","webhook_secret":"<64 hex>","has_secret":true}
```

- HTTPS required (HTTP only when `BATCH_ALLOW_HTTP_WEBHOOK=1` for local tests).
- Rotate with `{"url":"…","rotate":true}`; disable with `{"url":""}`.
- `GET /api/companies/<slug>/webhook` returns URL + `has_secret`.

On job terminal success (`COMPLETE` or `PARTIAL` with ≥1 DONE task), the
tracker queues one delivery and POSTs JSON:

```
POST <webhook_url>
Content-Type: application/json
X-BatchDaddy-Event: job.completed
X-BatchDaddy-Delivery: <delivery_id>
X-BatchDaddy-Signature: sha256=<hex HMAC-SHA256(secret, raw_body)>
```

Package body: `event`, `exported_at`, `company`, `job` metadata/budget,
`pages` (merged OCR), `analyses`, `final_analysis`, `source`
(`download_url` presigned for R2 or null, `api_path` requiring company token,
`available`), and `results` (every successful task result).

Verify in Python:

```python
import hmac, hashlib
expected = "sha256=" + hmac.new(secret.encode(), raw_body, hashlib.sha256).hexdigest()
assert hmac.compare_digest(expected, headers["X-BatchDaddy-Signature"])
```

Retries use exponential backoff (30 s, 60 s, … capped 1 h) until delivered or
the job's 72h retention expires. Delivery status is shown in
`/api/jobs/<id>/document` (`export` + `export_status`) and stored in
`webhook_deliveries`.

---

## 9. Coins: expenditure, earnings, payouts, storage credits

### Earning (workers)
- Each verified task (map or reduce) accrues the company's `reward_task`
  amount, or the job's `reward_per_task` (= company `reward_task` at planning
  time), to the worker's payout address.
- Daily cap per worker per company (`companies.daily_cap`) applies; amounts
  are floored to the company coin's `coin_decimals`.
- Failed, rejected, cancelled, or timed-out tasks earn 0.
- Reward rows flow `pending` → `prepared` → `paid` via existing company
  payout APIs (`POST /api/companies/{slug}/payouts/prepare`,
  `POST …/{batch_id}/confirm`).

### Spending (company budget)
- At job creation: `budget_amount = total_tasks × reward_per_task`, checked
  against `companies.max_job_budget` (default 1000) and optional
  `companies.daily_spend_cap`. Budget fields are permanent job metadata.
- Each verified task increments `budget_spent`. When the job reaches a
  terminal state, `budget_released = budget_amount - budget_spent` (unspent
  tasks, failed tasks). No coins move at job creation; settlement happens via
  the company signed payout batch from its own treasury (tracker never holds
  keys).
- View spend (company token):

```bash
curl -sS https://batch.cocoio.cc/api/companies/<slug>/spend \
  -H "X-Company-Token: $COMPANY_TOKEN"
```

Returns totals (`job_budget_committed`, `job_budget_spent`,
`job_budget_released`, rewards by status, `storage_credit_balance`), per-job
cost rows, and storage config.

### Payout status — dry run now, payout later
- Tracker payout preparation/confirmation logic is implemented and tested with
  temp DB data; no live mainnet payout will be signed/broadcast in this phase.
- Company payout agent dry run (validates current mainnet spec 115, balances,
  and planck conversion without signing):

```bash
BATCHDADDY_URL=https://batch.cocoio.cc \
COMPANY_SLUG=batchdaddy-mainnet COMPANY_TOKEN=… \
COCO_RPC=wss://companycoin.org/ws ASSET_ID=1011 ASSET_DECIMALS=2 \
COMPANY_SEED_FILE=/etc/coco/batchdaddy-mainnet.seed \
FUNDER_SEED_FILE=… BATCH_ID=<prepared_batch> \
node chain/company-payout-agent.js
# CONFIRM unset = dry run; CONFIRM=1 broadcasts (not used now)
```

### Storage credits (BATCH) — ready, charging disabled
- Denominated in **BATCH**, the BatchDaddy sub-coin (asset #1011 mainnet;
  dev pool #1023).
- Prepaid credit ledger: admin confirms an on-chain BATCH deposit into the
  platform treasury and records it:

```bash
curl -sS -X POST https://batch.cocoio.cc/api/companies/<slug>/storage-credits \
  -H "X-Admin-Token: $ADMIN_TOKEN" -H "Content-Type: application/json" \
  -d '{"amount":5.0,"tx_hash":"0x…","note":"storage credit deposit"}'
# GET with X-Company-Token shows balance, entries, archive_enabled, rate
```

- With webhook-only export + 72h hard retention there is currently no
  long-lived managed archive on our servers, so `STORAGE_ARCHIVE_ENABLED` is
  `false` and no credits are debited. When managed archive is enabled later,
  default rate placeholder is `STORAGE_BATCH_PER_GB_MONTH=0.1` BATCH/GB-month;
  no live charging happens now.

---

## 10. Configuration (tracker env)

| Variable | Default | Purpose |
|---|---|---|
| `BATCH_RETENTION_HOURS` | `72` | Content retention window (do not raise for prod) |
| `BATCH_MAX_DOC_BYTES` | `20971520` | Max upload size |
| `BATCH_MAX_DOC_PAGES` | `50` | Max PDF pages |
| `BATCH_INPUT_DIR` | `/opt/coco/batchdaddy/inputs` | Private local input fallback |
| `R2_ENDPOINT` / `R2_ACCOUNT_ID` | — | Cloudflare R2 endpoint (one required for R2) |
| `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY` | — | R2 credentials (keep secret) |
| `R2_BUCKET` / `R2_INPUT_BUCKET` | — | Bucket for inputs (prefix `inputs/`) |
| `BATCH_ALLOW_HTTP_WEBHOOK` | `false` | Testing only; production must be HTTPS |
| `STORAGE_ARCHIVE_ENABLED` | `false` | Future managed archive switch |
| `STORAGE_BATCH_PER_GB_MONTH` | `0.1` | Future storage rate in BATCH |
| `BATCH_DISABLE_BACKGROUND` | `false` | Tests only (disables purge/delivery loop) |

When R2 env vars are absent the tracker uses `BATCH_INPUT_DIR` private files
(mode 600, dir 700) and still purges at 72h. To enable R2, set all four
`R2_*` credential/bucket variables in `/etc/coco/batchdaddy.env`, create the
private bucket with a **3-day lifecycle expiration** for `inputs/`, and restart
`batchdaddy-cloud`.

---

## 11. Operations / runbook

```bash
# On 110 (tracker host) after code/deps deploy
/root/batch-daddy/venv/bin/python -m py_compile /root/batch-daddy/cloud/*.py
./scripts/backup-db.sh  # or sqlite3 .backup before restart
systemctl restart batchdaddy-cloud
curl -sS https://batch.cocoio.cc/api/health
```

Maintenance loop (inside the FastAPI process) every 15 s:
1. purge inputs where `expires_at <= now`
2. purge task results where job `expires_at <= now` (sets `purged_at`)
3. deliver/retry due webhooks

Observability: `GET /api/jobs/<id>`, `GET /api/jobs/<id>/document` (export
status/attempts), `GET /api/companies/<slug>/spend`, `GET /api/tracker/summary`.

Backup/rollback: DB backup before deploy (`/root/backups/...`); schema changes
are additive (`ALTER TABLE`/new tables), so old code can run against the new
DB if rollback is needed. No mainnet chain upgrade is involved.
