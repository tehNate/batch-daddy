# BatchDaddy Desktop — C++/Qt6 worker, OCR, GPU backends, and LLM jobs

## Overview

BatchDaddy Desktop is the Linux/Windows worker for the BatchDaddy tracker. It
uses the same REST protocol as NPU King (register → join company → heartbeat →
next-task → result) and adds desktop capabilities:

- **OCR:** QtPdf renders PDF pages; Tesseract 5 (`eng.traineddata`) OCRs PDF/image pages. Advertises `ocr_tesseract`, `pdf_render`.
- **Qwen3.5-0.8B:** same GGUF files as NPU King (`Qwen3.5-0.8B-Q4_0.gguf`, optional `mmproj-Qwen3.5-0.8B-Q8_0.gguf`), via llama.cpp with Vulkan (default GPU) / CUDA (optional build) / CPU user-selectable.
- **Jobs:** `DOC_OCR_ANALYZE` map and reduce tasks, and `LLM_GENERATE` prompt jobs.
- **Models:** catalog `/api/models`; Hugging Face primary + GitHub release backup; SHA-256/size/GGUF verification with automatic verify/repair; custom GGUF import and optional manifest submission.

## Worker registration / heartbeat fields (desktop)

```json
{
  "platform": "linux|windows",
  "device_class": "desktop",
  "capabilities": ["ocr_tesseract","pdf_render","llm_generate","qwen_text","gpu_vulkan","cpu"],
  "app_version": "0.1.0",
  "backends": ["cpu","vulkan"],
  "hardware": {"platform":"linux","arch":"x86_64","cpu_cores":16,"ram_mb":32768,"gpus":[{"name":"...","vram_mb":8192,"backend":"vulkan"}],"backends":["cpu","vulkan"]},
  "models": [{"id":"qwen3.5-0.8b","sha256":"57d1…","quantization":"Q4_0","backend":"vulkan"}]
}
```

Document map capability requirement is now `ocr_mlkit|ocr_tesseract` + `pdf_render` (+ `qwen_text` when analysis requested). Android advertises `ocr_mlkit`; desktop advertises `ocr_tesseract`.

## Model catalog and custom models

- `GET /api/models` — active catalog seeded with `qwen3.5-0.8b` (Hugging Face + GitHub URLs, sizes, SHA-256, min RAM/VRAM, license).
- `GET /api/models/{id}` — manifest.
- `POST /api/models` — company token (pending admin approval) or admin (active); validates manifest `files[]` (https URLs, size, SHA-256).
- `POST /api/models/sync` — admin import of a `npu-king-models`-style manifest.
- `POST /api/models/{id}/approve` — admin approve/disable.
- Workers only receive tasks whose `model_id` + `model_sha256` are advertised as installed/verified in their heartbeat.
- Custom models: import a local GGUF (SHA-256 computed and stored); optionally submit a manifest with an HTTPS URL and `company_slug` using a company token. Tracker stores manifest/links, not weights by default.

## `LLM_GENERATE` jobs

`POST /api/jobs/llm` (company or admin token):

```json
{
  "company_slug": "batchdaddy-mainnet",
  "job_name": "summary-job",
  "model_id": "qwen3.5-0.8b",
  "prompt": "Say hello",
  "system_prompt": "Be brief",
  "max_tokens": 256, "temperature": 0.3, "top_p": 0.9,
  "target_workers": 1, "priority": 50, "timeout_s": 600
}
```

Result schema: `version:1`, `job_type:"LLM_GENERATE"`, `model_id`, `model_sha256`, `prompt_sha256`, `text`, token/latency metrics, `backend` (`cpu|vulkan|cuda`), `platform`, `gpu_name`, `metrics`, `npu_claimed:false`. Tracker verifies schema, model ID/SHA-256, prompt hash, non-empty text.

## Backend weighting and statistics

- Default backend multipliers for desktop/LLM jobs: `cuda: 1.0`, `vulkan: 1.0`, `cpu: 0.5` (company/job may override with `backend_weights`). Android `DOC_OCR_ANALYZE` tasks stay 1.0× CPU.
- Weighted reward = `floor(min(reward_task × weight, remaining_daily_cap) × 10^coin_decimals) / 10^coin_decimals`.
- Job budget = `total_tasks × reward_task × max(backend_weights)`; actual weighted rewards increment `budget_spent`, unspent released at completion.
- Every task stores `backend`, `platform`, `gpu_name`, `weight`, `model_id`; reward ledger stores `weight`.
- `GET /api/tracker/backend-stats` returns tasks by backend/platform/model, workers by platform/device class/backend, and default weights.

## Payouts

Same company-signed payout pipeline as existing BatchDaddy jobs. Payouts remain dry-run until explicitly approved; no live mainnet payout is broadcast by the tracker.
