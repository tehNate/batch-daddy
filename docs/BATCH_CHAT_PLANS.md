# BatchDaddy Chat + BatchPlan projects (v0.5.0)

Tracker chat lives at **https://batch.cocoio.cc/chat** (web), in **BatchDaddy Desktop 0.2.0** (Chat tab)
and in **NPU King 0.9.0** (Chat panel).

## Modes

| Mode | Runs on | Cost |
|---|---|---|
| **Local** | The device's own Qwen3.5-0.8B (Desktop: llama.cpp CPU/Vulkan/CUDA; NPU King: JNI CPU) | Free, private |
| **BATCH → tracker** | Tracker workers (`LLM_GENERATE`, private 1-task job in the chat company pool) | Prepaid **BATCH** credit, no rate limits |

Every tracker chat turn is a real paid job: the sender's credit is debited by
`chat_turn_price` and the worker earns `chat_turn_reward` through the normal
reward ledger. Failed or cancelled turns are refunded automatically.

## Login / identity

- **Web**: clicking **Sign in with CoCo** goes to `https://cocoio.cc/chat-sso.html?return=…`.
  The site reads the existing CoCo login (`coco_token`), calls
  `GET /api/account/chat-token`, and redirects back with `#sso=<short-lived token>`.
  The tracker exchanges it at `POST /api/chat/session` for an HttpOnly session
  cookie on `batch.cocoio.cc`.
- **Desktop / NPU King**: **Link CoCo account** starts a device-link code
  (`POST /api/chat/link/start`), opens `https://batch.cocoio.cc/link?code=…` in
  the browser (same SSO), and polls `GET /api/chat/link/{code}?poll_secret=…`
  until the account approves. The app stores the returned account token.
- **Company token**: `X-Company-Token` + `X-Company-Slug` (or `company_slug` in
  request bodies) lets a company pay from its own BATCH credit ledger.

## BATCH credit ledger

- Prepaid balance per **account** or **company** (`credit_ledger`, BATCH 2dp).
- **Top up**: send BATCH (CoCo Mainnet asset **#1011**) to the BatchDaddy
  treasury (`BATCH_TREASURY_ADDRESS`) from the account's linked BATCH wallet.
  `scripts/batch-credit-scanner.js` on 204 scans finalized
  `assets.Transferred` events and calls `POST /api/credits/deposit`
  (`from_address`, `amount`, `tx_hash`, `block`); deposits are idempotent by tx
  hash. Admin/service calls can also credit explicitly.
- **Debits**: atomic (`BEGIN IMMEDIATE`) before a chat turn or project deploy;
  insufficient balance returns **HTTP 402** with `{balance, needed}`. There are
  no per-day rate limits.
- **Companies**: a company token pays from the company's own BATCH credit
  ledger (same deposit endpoint with `owner_type: "company"`, credited by the
  website/service token or admin). Projects/payouts follow the company's
  normal reward policy; only BATCH-asset companies are accepted for paid chat.
- **Uploads**: document file uploads go through nginx on batch.cocoio.cc with
  a 10 MB request limit (`client_max_body_size 10m`) — keep per-request upload
  batches under that.
- **Refunds**: failed/cancelled turns refund the full price; finished/failed/
  cancelled projects refund `price − (spent + fee)` idempotently.

Tariff settings (`settings` table; `GET /api/chat/tariff`, admin `PUT /api/chat/tariff`):

| Key | Default | Meaning |
|---|---|---|
| `chat_turn_price` | `0.10` BATCH | Charged at turn submit |
| `chat_turn_reward` | `0.10` BATCH | Paid to the worker (job reward override) |
| `project_fee_pct` | `0` | Platform fee on project job spend |
| `chat_company_slug` | `batchdaddy-mainnet` | Company pool running chat/project jobs (must be BATCH asset) |

## Chat API

| Method | Path | Auth | Purpose |
|---|---|---|---|
| GET | `/api/chat/config` | public | SSO URL, deposit info, tariff |
| POST | `/api/chat/session` | account token in body | Exchange SSO token for session cookie |
| POST | `/api/chat/session/logout` | cookie | Clear session |
| GET | `/api/chat/me` | account/company | Identity, credit balance, tariff |
| POST | `/api/chat/link/start` | public | Start device link (`code`, `poll_secret`, `url`) |
| GET | `/api/chat/link/{code}?poll_secret=` | poll secret | Poll (`pending`/`approved`/`expired`/`consumed`) |
| POST | `/api/chat/link/{code}/approve` | account | Approve device link |
| GET/POST | `/api/chat/conversations` | account/company | List / create conversations |
| GET/DELETE | `/api/chat/conversations/{id}` | owner | Transcript / soft delete |
| POST | `/api/chat/turns` | account/company | New conversation + turn (or use `/conversations/{id}/turns`) |
| GET | `/api/chat/turns/{message_id}?wait=15` | owner | Poll assistant message (optional long-poll ≤25 s) |
| POST | `/api/chat/turns/{message_id}/cancel` | owner | Cancel pending turn + refund |
| GET | `/api/credits/balance` · `/api/credits/ledger` | account/company | Balance summary / entries |
| POST | `/api/credits/deposit` | admin or `X-Service-Token` | Credit account/company (idempotent) |

Turn request body: `{content, model_id?, max_tokens? (≤1024), temperature?, top_p?, system_prompt?}`.
Response: `{conversation_id, user_message, assistant_message, job_id, price_batch, reward_batch, balance}`.
Chat jobs are **private** (`is_private=1`): hidden from `GET /api/jobs` and 404 on the public job endpoint.

## AI BatchPlan v1 → tracker jobs

The system prompt asks the model to include one fenced ```` ```batchplan ```` JSON block when the
user asks for work at scale:

```json
{
  "version": 1,
  "title": "Summarize 120 support tickets",
  "summary": "Summarize each ticket then merge into one report",
  "company_slug": "batchdaddy-mainnet",
  "inputs": [{"id": "tickets", "kind": "items", "label": "Support tickets"}],
  "stages": [
    {"id": "summarize", "job_type": "LLM_GENERATE", "mode": "feed", "input_ref": "tickets",
     "instructions": "Summarize this support ticket.", "max_tokens": 128},
    {"id": "report", "job_type": "LLM_GENERATE",
     "inputs_from": {"stage": "summarize", "wiring": "merge_text"},
     "instructions": "Write a short final report from these summaries."}
  ]
}
```

- Stage types: `LLM_GENERATE` (feed of items or single `merge_text` batch task) and
  `DOC_OCR_ANALYZE` (one document job per uploaded file, optional Qwen analysis).
- Sources: `input_ref` (declared input), literal `items[]`, or
  `inputs_from {stage, wiring: each_item | merge_text}` (earlier stage only).
- **Inputs** are supplied at deploy: `input_values: {id: [strings]}` for
  items/text; files are uploaded first via `POST /api/projects/uploads`
  (multipart) and passed as `uploads: {id: [upload_id…]}`.
- Flow: `POST /api/plans/validate` → preview (normalized plan, per-stage tasks,
  job budget, fee, total BATCH, `needs_inputs`, `errors`, balance) →
  `POST /api/projects` (debits credit, creates project + stages, starts stage 1)
  → background runner starts the next linear stage when the previous is
  complete/partial → `GET /api/projects/{id}` (owner sees stage status,
  done/failed counts, outputs) → `POST /api/projects/{id}/cancel` (refunds).
- Project jobs are marked **private** too.

## Deployment note (credit scanner)

`scripts/batch-credit-scanner.js` on 204 requires `BATCHDADDY_ADMIN_TOKEN`,
`BATCH_CHAIN_WS` (mainnet RPC), `BATCH_MAINNET_ASSET_ID=1011` and
`BATCH_TREASURY_ADDRESS` in `/etc/coco/batchdaddy-mainnet.env` /
`/etc/coco/batch-account-worker.env`, and is invoked from
`scripts/batch-worker-cycle.js`. It never signs chain transactions — it only
reads finalized events and credits matching deposits.
