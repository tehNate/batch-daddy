"""Desktop/LLM support tests: model catalog, custom models, GPU/CPU backend
weighting, LLM_GENERATE routing/verification, and OCR capability alternatives."""
import base64
import hashlib
import io
import json
import os
import sys
import tempfile
from pathlib import Path

from fastapi import FastAPI
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "cloud"))
ALICE = "5GrwvaEF5zXb26Fz9rcQpDWS57CtERHpNehXCPcNoHGKutQY"
BOB = "5FHneW46xGXgs5mUiveU4sbTyGBzmstUspZC92UhjJM694ty"
TMP = Path(tempfile.mkdtemp(prefix="batchdaddy-desktop-"))
DB = str(TMP / "tracker.db")
os.environ.setdefault("BATCHDADDY_DB", DB)
os.environ.setdefault("BATCH_ASSET_ID", "1023")
os.environ.setdefault("BATCH_TREASURY_ADDRESS", ALICE)
os.environ.setdefault("BATCHDADDY_ADMIN_TOKEN", "test-admin")
os.environ["BATCH_INPUT_DIR"] = str(TMP / "inputs")
os.environ["BATCH_DISABLE_BACKGROUND"] = "1"

import company  # noqa: E402
import documents  # noqa: E402
import llm  # noqa: E402
import tracker  # noqa: E402
from tracker import LLMJobIn, NPUIn, RegisterIn, ResultIn  # noqa: E402

QWEN = llm.default_qwen_manifest()
TEXT_SHA = llm.text_model_file(QWEN)["sha256"]


def _reset():
    tracker.DB_PATH = DB
    for s in ("", "-wal", "-shm"):
        try:
            os.remove(DB + s)
        except FileNotFoundError:
            pass
    tracker.init_db()


def _company(slug="deskco", reward=1.0):
    made = company.create_company(company.CompanyIn(
        name="Desktop Co", slug=slug, asset_id=1200, treasury_address=ALICE,
        coin_symbol="DSK", coin_decimals=2, reward_task=reward, daily_cap=100,
        max_job_budget=1000,
    ))
    return made


def _worker(device, caps, models=None, platform="linux", address=BOB):
    w = tracker.register_worker(RegisterIn(
        device_id=device, device_secret="", device_name=device, npu=NPUIn(chipset="Desktop"),
        payout_address=address, capabilities=caps, app_version="0.1.0",
        platform=platform, device_class="desktop",
        hardware={"cpu": "x86_64", "ram_mb": 32768, "gpus": []},
        backends=["vulkan", "cpu"], models=models if models is not None else [],
    ), require_secret=False)
    return w["worker_id"], w["api_token"]


def _join(slug, wid, tok):
    company.join_company(slug, company.CompanyJoinIn(worker_id=wid, token=tok, payout_address=BOB))


def _llm_result(payload, backend="vulkan", text="hello from qwen"):
    return {
        "version": 1,
        "job_type": "LLM_GENERATE",
        "model_id": payload["model_id"],
        "model_sha256": payload["model_sha256"],
        "prompt_sha256": payload["prompt_sha256"],
        "text": text,
        "prompt_tokens": 12,
        "generated_tokens": 5,
        "backend": backend,
        "platform": "linux",
        "gpu_name": "Test GPU" if backend != "cpu" else "",
        "metrics": {"prompt_ms": 10.0, "gen_ms": 20.0, "tokens_per_sec": 20.0, "total_ms": 30.0},
        "npu_claimed": False,
    }


def test_models_catalog_and_custom_model_approval():
    _reset()
    made = _company("modelsco")
    app = FastAPI()
    tracker.register_routes(app)
    client = TestClient(app)
    r = client.get("/api/models")
    assert r.status_code == 200
    ids = [m["id"] for m in r.json()["models"]]
    assert "qwen3.5-0.8b" in ids
    m = client.get("/api/models/qwen3.5-0.8b").json()
    assert m["text_model_sha256"] == TEXT_SHA
    assert len(m["manifest"]["files"]) == 2

    custom = {
        "id": "my-custom-qwen", "name": "My Custom Qwen", "family": "qwen3.5",
        "license": "Apache-2.0", "min_ram_mb": 4096,
        "files": [{"name": "custom.gguf", "role": "text_model", "size_bytes": 1000,
                   "sha256": "a" * 64, "urls": ["https://example.com/custom.gguf"]}],
        "company_slug": "modelsco",
    }
    r = client.post("/api/models", json=custom, headers={"X-Company-Token": made["admin_token"]})
    assert r.status_code == 200 and r.json()["status"] == "pending"
    assert "my-custom-qwen" not in [x["id"] for x in client.get("/api/models").json()["models"]]
    r = client.post("/api/models/my-custom-qwen/approve", json={"status": "active"},
                    headers={"X-Admin-Token": "test-admin"})
    assert r.status_code == 200 and r.json()["status"] == "active"
    assert "my-custom-qwen" in [x["id"] for x in client.get("/api/models").json()["models"]]
    # Invalid manifest rejected
    bad = dict(custom, id="bad-model")
    bad["files"] = [{"name": "x.gguf", "size_bytes": 0, "sha256": "zz", "urls": []}]
    r = client.post("/api/models", json=bad, headers={"X-Admin-Token": "test-admin"})
    assert r.status_code == 400


def test_llm_job_routing_weighting_and_stats():
    _reset()
    _company("deskco", reward=1.0)
    # worker without model cannot claim
    wid_none, tok_none = _worker("no-model", ["llm_generate", "ocr_tesseract", "pdf_render"])
    _join("deskco", wid_none, tok_none)
    job = llm.create_llm_job(LLMJobIn(
        job_name="llm-1", company_slug="deskco", model_id="qwen3.5-0.8b",
        prompt="Say hello", system_prompt="Be brief", target_workers=1,
    ), "deskco")
    assert job["model_sha256"] == TEXT_SHA
    assert job["budget_amount"] == 1.0
    assert tracker.next_task(wid_none, tok_none) is None

    models = [{"id": "qwen3.5-0.8b", "sha256": TEXT_SHA, "quantization": "Q4_0", "backend": "vulkan"}]
    wid, tok = _worker("gpu-box", ["llm_generate"], models=models)
    _join("deskco", wid, tok)
    task = tracker.next_task(wid, tok)
    assert task and task["job_type"] == "LLM_GENERATE"
    payload = json.loads(base64.b64decode(task["payload_b64"]))
    assert payload["prompt_sha256"] == hashlib.sha256(b"Say hello").hexdigest()
    # tampered prompt hash rejected
    bad = _llm_result(payload, backend="vulkan")
    bad["prompt_sha256"] = "0" * 64
    ack = tracker.complete_task(ResultIn(
        worker_id=wid, token=tok, job_id=task["job_id"], task_id=task["task_id"],
        data_b64=base64.b64encode(json.dumps(bad).encode()).decode(), compute_time_ms=30,
    ))
    assert ack["verified"] is False
    # bad result consumed task? It failed and job done/partial. Create a second job for good result.
    job2 = llm.create_llm_job(LLMJobIn(
        job_name="llm-2", company_slug="deskco", model_id="qwen3.5-0.8b",
        prompt="Say hello", target_workers=1,
    ), "deskco")
    task2 = tracker.next_task(wid, tok)
    payload2 = json.loads(base64.b64decode(task2["payload_b64"]))
    ack = tracker.complete_task(ResultIn(
        worker_id=wid, token=tok, job_id=task2["job_id"], task_id=task2["task_id"],
        data_b64=base64.b64encode(json.dumps(_llm_result(payload2, "vulkan")).encode()).decode(), compute_time_ms=30,
    ))
    assert ack["verified"] is True and ack["job_complete"] is True
    with tracker.connect() as c:
        row = c.execute("SELECT backend, weight FROM tasks WHERE task_id=?", (task2["task_id"],)).fetchone()
        rew = c.execute("SELECT amount, weight FROM reward_ledger WHERE task_id=?", (task2["task_id"],)).fetchone()
        j = c.execute("SELECT * FROM jobs WHERE job_id=?", (job2["job_id"],)).fetchone()
    assert row["backend"] == "vulkan" and row["weight"] == 1.0
    assert rew["amount"] == 1.0 and rew["weight"] == 1.0
    assert j["state"] == "COMPLETE" and j["budget_spent"] == 1.0 and j["budget_released"] == 0.0

    # CPU worker gets weighted 0.5x reward, budget is weighted max 1.0x
    wid_cpu, tok_cpu = _worker("cpu-box", ["llm_generate"], models=models, address=ALICE)
    _join("deskco", wid_cpu, tok_cpu)
    job3 = llm.create_llm_job(LLMJobIn(
        job_name="llm-3", company_slug="deskco", model_id="qwen3.5-0.8b",
        prompt="CPU test", target_workers=1, backend_weights={"cpu": 0.5, "vulkan": 1.0, "cuda": 1.0},
    ), "deskco")
    task3 = tracker.next_task(wid_cpu, tok_cpu)
    payload3 = json.loads(base64.b64decode(task3["payload_b64"]))
    ack = tracker.complete_task(ResultIn(
        worker_id=wid_cpu, token=tok_cpu, job_id=task3["job_id"], task_id=task3["task_id"],
        data_b64=base64.b64encode(json.dumps(_llm_result(payload3, "cpu")).encode()).decode(), compute_time_ms=30,
    ))
    assert ack["verified"] is True
    with tracker.connect() as c:
        row = c.execute("SELECT backend, weight FROM tasks WHERE task_id=?", (task3["task_id"],)).fetchone()
        rew = c.execute("SELECT amount, weight FROM reward_ledger WHERE task_id=?", (task3["task_id"],)).fetchone()
        j = c.execute("SELECT budget_spent, budget_released FROM jobs WHERE job_id=?", (job3["job_id"],)).fetchone()
    assert row["backend"] == "cpu" and row["weight"] == 0.5
    assert rew["amount"] == 0.5 and rew["weight"] == 0.5
    assert j["budget_spent"] == 0.5 and j["budget_released"] == 0.5
    stats = llm.backend_stats()
    assert any(r["backend"] == "cpu" and r["tasks"] >= 1 for r in stats["tasks_by_backend"])
    assert any(r["backend"] == "vulkan" for r in stats["tasks_by_backend"])
    assert stats["default_backend_weights"]["cpu"] == 0.5


def test_ocr_capability_alternatives_for_document_map_tasks():
    _reset()
    _company("ocrco", reward=0.5)
    from pypdf import PdfWriter
    pw = PdfWriter(); pw.add_blank_page(width=100, height=100); buf = io.BytesIO(); pw.write(buf)
    plan = documents.plan_document_job("ocrco", "one.pdf", buf.getvalue(), "application/pdf",
                                       analysis_mode="none", pages_per_task=2, replicas=2)
    # Desktop Tesseract worker can claim; Android ML Kit worker can claim; no-cap worker cannot
    wid_old, tok_old = _worker("old", [])
    _join("ocrco", wid_old, tok_old)
    assert tracker.next_task(wid_old, tok_old) is None
    wid_d, tok_d = _worker("desk", ["ocr_tesseract", "pdf_render"], platform="windows")
    _join("ocrco", wid_d, tok_d)
    t1 = tracker.next_task(wid_d, tok_d)
    assert t1 and t1["job_type"] == documents.DOC_JOB_TYPE
    wid_a, tok_a = _worker("android", ["ocr_mlkit", "pdf_render"], platform="android")
    _join("ocrco", wid_a, tok_a)
    t2 = tracker.next_task(wid_a, tok_a)
    assert t2 and t2["job_type"] == documents.DOC_JOB_TYPE and t2["task_id"] != t1["task_id"]
