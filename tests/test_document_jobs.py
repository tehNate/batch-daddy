"""Document OCR + Qwen job tests: planning, routing, verification, budget,
webhooks, 72h purge, and BATCH storage-credit scaffolding."""
import base64
import hashlib
import hmac
import io
import json
import os
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

from fastapi import FastAPI
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "cloud"))

ALICE = "5GrwvaEF5zXb26Fz9rcQpDWS57CtERHpNehXCPcNoHGKutQY"
BOB = "5FHneW46xGXgs5mUiveU4sbTyGBzmstUspZC92UhjJM694ty"

TMP = Path(tempfile.mkdtemp(prefix="batchdaddy-docs-"))
DB = str(TMP / "tracker.db")
os.environ.setdefault("BATCHDADDY_DB", DB)
os.environ.setdefault("BATCH_ASSET_ID", "1023")
os.environ.setdefault("BATCH_TREASURY_ADDRESS", ALICE)
os.environ.setdefault("BATCHDADDY_ADMIN_TOKEN", "test-admin")
os.environ["BATCH_INPUT_DIR"] = str(TMP / "inputs")
os.environ["BATCH_ALLOW_HTTP_WEBHOOK"] = "1"
os.environ["BATCH_DISABLE_BACKGROUND"] = "1"

import company  # noqa: E402
import documents  # noqa: E402
import tracker  # noqa: E402
from tracker import JobIn, NPUIn, RegisterIn, ResultIn  # noqa: E402


def _reset():
    tracker.DB_PATH = DB
    for suffix in ("", "-wal", "-shm"):
        try:
            os.remove(DB + suffix)
        except FileNotFoundError:
            pass
    inp = Path(os.environ["BATCH_INPUT_DIR"])
    if inp.exists():
        for p in sorted(inp.rglob("*"), reverse=True):
            try:
                p.unlink() if p.is_file() else p.rmdir()
            except OSError:
                pass
    tracker.init_db()


def _pdf(pages=5, password=None, corrupt=False):
    from pypdf import PdfWriter

    w = PdfWriter()
    for _ in range(pages):
        w.add_blank_page(width=200, height=200)
    if password:
        w.encrypt(password)
    buf = io.BytesIO()
    w.write(buf)
    raw = buf.getvalue()
    if corrupt:
        raw = raw[:20]
    return raw


def _b64(obj) -> str:
    return base64.b64encode(json.dumps(obj).encode()).decode()


def _worker(device, address=BOB, caps=()):
    w = tracker.register_worker(RegisterIn(
        device_id=device,
        device_secret="",
        device_name=device,
        npu=NPUIn(chipset="test"),
        payout_address=address,
        capabilities=list(caps),
        app_version="0.8.0",
    ), require_secret=False)
    return w["worker_id"], w["api_token"]


_TOKENS = {}


def _company(slug="docsco", reward=0.5, daily=10, decimals=2, max_budget=1000):
    made = company.create_company(company.CompanyIn(
        name="Docs Co", slug=slug, asset_id=1200, treasury_address=ALICE,
        coin_symbol="DOCS", coin_decimals=decimals, reward_task=reward,
        daily_cap=daily, max_job_budget=max_budget,
    ))
    _TOKENS[slug] = made["admin_token"]
    return made


def _join(slug, wid, token, address=BOB):
    company.join_company(slug, company.CompanyJoinIn(
        worker_id=wid, token=token, payout_address=address,
    ))


def _map_result(payload, texts, analysis=None):
    start = payload["page_start"]
    pages = [{"page": start + i, "text": t, "chars": len(t), "ocr_ms": 10.0} for i, t in enumerate(texts)]
    body = {
        "version": 1,
        "job_type": documents.DOC_JOB_TYPE,
        "stage": "map",
        "input_sha256": payload["input"]["sha256"],
        "page_start": start,
        "page_end": payload["page_end"],
        "page_count": payload["page_count"],
        "pages": pages,
        "full_text_sha256": documents.canonical_pages_hash(texts),
        "analysis": analysis,
        "engine": {"ocr": "mlkit-text-recognition-v2-latin", "pdf": "android-pdf-renderer"},
        "model": {"name": "Qwen3.5-0.8B-Q4_0.gguf", "backend": "CPU"},
        "metrics": {"ocr_ms": 10.0, "llm_ms": 20.0, "total_ms": 30.0},
    }
    return body


def _reduce_result(payload, analysis):
    return {
        "version": 1,
        "job_type": documents.DOC_JOB_TYPE,
        "stage": "reduce",
        "analysis": analysis,
        "engine": {"llm": "qwen"},
        "model": {"name": "Qwen3.5-0.8B-Q4_0.gguf", "backend": "CPU"},
        "metrics": {"llm_ms": 30.0, "total_ms": 30.0},
    }


def _submit(wid, token, task, result_obj):
    return tracker.complete_task(ResultIn(
        worker_id=wid, token=token, job_id=task["job_id"], task_id=task["task_id"],
        data_b64=_b64(result_obj), compute_time_ms=30,
    ))


def test_plan_validation_and_capability_routing():
    _reset()
    _company()
    # invalid inputs rejected
    try:
        documents.plan_document_job("docsco", "bad.pdf", _pdf(corrupt=True))
        raise AssertionError("corrupt PDF accepted")
    except ValueError:
        pass
    try:
        documents.plan_document_job("docsco", "secret.pdf", _pdf(password="hunter2"))
        raise AssertionError("encrypted PDF accepted")
    except ValueError as e:
        assert "encrypted" in str(e)
    try:
        documents.plan_document_job("docsco", "big.pdf", _pdf(pages=6), pages_per_task=2,
                                    replicas=4)
        raise AssertionError("bad replicas accepted")
    except ValueError:
        pass
    try:
        documents.plan_document_job("docsco", "x.pdf", _pdf(pages=1), analysis_mode="fields")
        raise AssertionError("fields without schema accepted")
    except ValueError as e:
        assert "fields_schema" in str(e)
    try:
        documents.plan_document_job("docsco", "y.pdf", _pdf(pages=60), pages_per_task=2)
        raise AssertionError("too many pages accepted")
    except ValueError:
        pass

    # 5-page PDF, 2 pages/task, summary -> 3 map + 1 reduce, budget 4 * 0.5
    plan = documents.plan_document_job(
        "docsco", "five.pdf", _pdf(pages=5), "application/pdf",
        job_name="five-page", analysis_mode="summary", pages_per_task=2, replicas=1,
    )
    assert plan["page_count"] == 5
    assert plan["map_tasks"] == 3 and plan["reduce_task"] is True
    assert plan["total_tasks"] == 4
    assert plan["budget_amount"] == 2.0
    with tracker.connect() as c:
        tasks = c.execute("SELECT * FROM tasks WHERE job_id=? ORDER BY rowid", (plan["job_id"],)).fetchall()
        job = c.execute("SELECT * FROM jobs WHERE job_id=?", (plan["job_id"],)).fetchone()
    assert len(tasks) == 4
    assert [(t["stage"], t["page_start"], t["page_end"]) for t in tasks[:3]] == [
        ("map", 0, 2), ("map", 2, 4), ("map", 4, 5)
    ]
    assert tasks[3]["stage"] == "reduce"
    assert json.loads(tasks[3]["depends_on"]) == [t["task_id"] for t in tasks[:3]]
    assert job["reward_per_task"] == 0.5 and job["budget_amount"] == 2.0
    assert documents.storage_backend() == "local"

    # Old worker without capabilities cannot claim DOC tasks
    wid_old, tok_old = _worker("old-phone")
    assert tracker.next_task(wid_old, tok_old) is None
    # Capable worker joined to the company can claim the first map task
    wid, tok = _worker("new-phone", caps=["ocr_mlkit", "pdf_render", "qwen_text"])
    _join("docsco", wid, tok)
    task = tracker.next_task(wid, tok)
    assert task is not None and task["job_type"] == documents.DOC_JOB_TYPE
    assert task["task_id"] == tasks[0]["task_id"]
    # The worker can fetch the input; another worker cannot.
    app = FastAPI()
    tracker.register_routes(app)
    client = TestClient(app)
    r = client.get(f"/api/worker/task-input/{task['task_id']}",
                   headers={"X-Worker-Id": wid, "X-Worker-Token": tok})
    assert r.status_code == 200
    assert r.content == _pdf(pages=5)
    assert r.headers["x-input-sha256"] == plan["input_sha256"]
    other, other_tok = _worker("other", caps=["ocr_mlkit", "pdf_render", "qwen_text"])
    _join("docsco", other, other_tok)
    r2 = client.get(f"/api/worker/task-input/{task['task_id']}",
                    headers={"X-Worker-Id": other, "X-Worker-Token": other_tok})
    assert r2.status_code == 403


def test_document_job_end_to_end_qwen_map_reduce_and_budget():
    _reset()
    _company(reward=0.5, daily=10)
    wid, tok = _worker("p1", caps=["ocr_mlkit", "pdf_render", "qwen_text"])
    _join("docsco", wid, tok)
    plan = documents.plan_document_job(
        "docsco", "five.pdf", _pdf(pages=5), "application/pdf",
        job_name="summary-job", analysis_mode="summary", pages_per_task=2, replicas=1,
    )
    job_id = plan["job_id"]
    payloads = {}
    map_count = 0
    while True:
        task = tracker.next_task(wid, tok)
        assert task is not None
        payload = json.loads(base64.b64decode(task["payload_b64"]))
        payloads[task["task_id"]] = payload
        if payload["stage"] == "map":
            start, end = payload["page_start"], payload["page_end"]
            texts = [f"Page {n} invoice total {n * 10}.00" for n in range(start, end)]
            res = _map_result(payload, texts, analysis={"text": f"chunk {start}-{end} summary"})
            ack = _submit(wid, tok, task, res)
            assert ack["verified"] is True
            map_count += 1
            if map_count < 3:
                # reduce must not be handed out before all map tasks finish
                with tracker.connect() as c:
                    assert c.execute("SELECT state FROM jobs WHERE job_id=?", (job_id,)).fetchone()["state"] == "PROCESSING"
            else:
                break
        else:
            raise AssertionError("reduce handed out too early")
    # Now reduce should be ready; task-input returns chunk results JSON
    reduce_task = tracker.next_task(wid, tok)
    assert reduce_task is not None
    assert reduce_task["task_id"] == f"{job_id}-3"
    app = FastAPI()
    tracker.register_routes(app)
    client = TestClient(app)
    r = client.get(f"/api/worker/task-input/{reduce_task['task_id']}",
                   headers={"X-Worker-Id": wid, "X-Worker-Token": tok})
    assert r.status_code == 200
    chunk_input = r.json()
    assert len(chunk_input["results"]) == 3
    payload = json.loads(base64.b64decode(reduce_task["payload_b64"]))
    ack = _submit(wid, tok, reduce_task, _reduce_result(payload, {"text": "Final five page summary"}))
    assert ack["verified"] is True
    assert ack["job_complete"] is True

    with tracker.connect() as c:
        job = c.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
        rewards = c.execute("SELECT amount, status FROM reward_ledger WHERE job_id=?", (job_id,)).fetchall()
    assert job["state"] == "COMPLETE"
    assert job["completed"] == 4 and job["failed"] == 0
    assert job["budget_spent"] == 2.0
    assert job["budget_released"] == 0.0
    assert len(rewards) == 4 and all(r["amount"] == 0.5 and r["status"] == "pending" for r in rewards)
    assert job["expires_at"] is not None and job["export_status"] == "no_webhook"

    doc = documents.get_job_document(job_id)
    assert doc["result"]["purged"] is False
    assert len(doc["result"]["pages"]) == 5
    assert doc["result"]["pages"][0]["text"].startswith("Page 0")
    assert doc["result"]["final_analysis"] == {"text": "Final five page summary"}
    doc_text = documents.get_job_document(job_id)
    assert doc_text["job"]["budget_spent"] == 2.0

    # Company spend endpoint/auth via API
    r = client.get("/api/companies/docsco/spend",
                   headers={"X-Company-Token": _company_token("docsco")})
    assert r.status_code == 200
    spend = r.json()
    assert spend["totals"]["job_budget_committed"] == 2.0
    assert spend["totals"]["job_budget_spent"] == 2.0
    assert any(j["job_id"] == job_id and j["budget_amount"] == 2.0 for j in spend["jobs"])

    # Dry-run prepare only (payout later)
    batch = company.prepare_payout("docsco")
    assert batch["count"] == 1 and batch["total"] == 2.0
    assert company.summary("docsco")["pending_company_coin"] == 2.0  # pending+prepared
    with tracker.connect() as c:
        prepared = c.execute("SELECT COALESCE(SUM(amount),0) s FROM reward_ledger WHERE job_id=? AND status='prepared'", (job_id,)).fetchone()["s"]
    assert prepared == 2.0


def _company_token(slug):
    return _TOKENS.get(slug, "")


def test_company_token_job_submission_and_rejections():
    _reset()
    made = _company(reward=0.5)
    token = made["admin_token"]
    wid, wtok = _worker("w1", caps=["ocr_mlkit", "pdf_render", "qwen_text"])
    _join("docsco", wid, wtok)
    app = FastAPI()
    tracker.register_routes(app)
    client = TestClient(app)
    # Company token can upload a doc job
    files = {"file": ("doc.pdf", _pdf(pages=2), "application/pdf")}
    data = {"company_slug": "docsco", "job_name": "api-job", "analysis_mode": "none", "pages_per_task": "2"}
    r = client.post("/api/jobs/doc", files=files, data=data, headers={"X-Company-Token": token})
    assert r.status_code == 200, r.text
    jid = r.json()["job_id"]
    # Wrong company token rejected
    r = client.post("/api/jobs/doc", files={"file": ("doc.pdf", _pdf(pages=1), "application/pdf")},
                    data={"company_slug": "docsco"}, headers={"X-Company-Token": "wrong"})
    assert r.status_code == 403
    # Company token can create a legacy JSON job for its own company
    r = client.post("/api/jobs", json={"job_name": "legacy", "company_slug": "docsco", "target_workers": 1},
                    headers={"X-Company-Token": token})
    assert r.status_code == 200
    # But cannot create for another company
    r = client.post("/api/jobs", json={"job_name": "other", "company_slug": "other", "target_workers": 1},
                    headers={"X-Company-Token": token})
    assert r.status_code == 403
    # Company auth can fetch document; no auth cannot
    assert client.get(f"/api/jobs/{jid}/document").status_code == 403
    r = client.get(f"/api/jobs/{jid}/document", headers={"X-Company-Token": token})
    assert r.status_code == 200 and r.json()["job"]["job_id"] == jid


def test_rejected_and_failed_tasks_release_budget():
    _reset()
    _company(reward=0.5)
    wid, tok = _worker("bad", caps=["ocr_mlkit", "pdf_render"])
    _join("docsco", wid, tok)
    plan = documents.plan_document_job(
        "docsco", "one.pdf", _pdf(pages=1), "application/pdf",
        analysis_mode="none", pages_per_task=2,
    )
    task = tracker.next_task(wid, tok)
    payload = json.loads(base64.b64decode(task["payload_b64"]))
    bad = _map_result(payload, ["hello"])
    bad["full_text_sha256"] = "00" * 32  # tampered result
    ack = _submit(wid, tok, task, bad)
    assert ack["verified"] is False
    with tracker.connect() as c:
        job = c.execute("SELECT * FROM jobs WHERE job_id=?", (plan["job_id"],)).fetchone()
        t = c.execute("SELECT status, verified, verification_error FROM tasks WHERE task_id=?", (task["task_id"],)).fetchone()
        rewards = c.execute("SELECT COUNT(*) n FROM reward_ledger WHERE job_id=?", (plan["job_id"],)).fetchone()["n"]
    assert t["status"] == "FAILED" and t["verified"] == 0 and "full_text_sha256" in t["verification_error"]
    assert rewards == 0
    assert job["state"] == "FAILED"
    assert job["budget_spent"] == 0.0 and job["budget_released"] == job["budget_amount"]


def test_fields_schema_validation_and_replicas_conflict():
    _reset()
    _company(reward=1.0)
    wid1, tok1 = _worker("r1", address=ALICE, caps=["ocr_mlkit", "pdf_render", "qwen_text"])
    wid2, tok2 = _worker("r2", address=BOB, caps=["ocr_mlkit", "pdf_render", "qwen_text"])
    _join("docsco", wid1, tok1, ALICE)
    _join("docsco", wid2, tok2, BOB)
    schema = {"type": "object", "required": ["total"], "properties": {"total": {"type": "number"}}}
    plan = documents.plan_document_job(
        "docsco", "fields.pdf", _pdf(pages=1), "application/pdf",
        analysis_mode="fields", fields_schema=schema, pages_per_task=2, replicas=2,
    )
    assert plan["map_tasks"] == 2 and plan["reduce_task"] is True and plan["total_tasks"] == 3
    assert plan["budget_amount"] == 3.0
    t1 = tracker.next_task(wid1, tok1)
    t2 = tracker.next_task(wid2, tok2)
    assert t1 and t2 and t1["task_id"] != t2["task_id"]
    p1 = json.loads(base64.b64decode(t1["payload_b64"]))
    # Missing required field -> rejected
    bad = _map_result(p1, ["Total 42.50"], analysis={"json": {"subtotal": 42.5}})
    ack = _submit(wid1, tok1, t1, bad)
    assert ack["verified"] is False
    good1 = _map_result(p1, ["Total 42.50"], analysis={"json": {"total": 42.5}})
    ack = _submit(wid2, tok2, t2, good1)
    assert ack["verified"] is True
    assert ack["job_complete"] is False
    # Both replicas failed on one; but one DONE exists so reduce runs
    red = tracker.next_task(wid2, tok2)
    assert red is not None
    rp = json.loads(base64.b64decode(red["payload_b64"]))
    ack = _submit(wid2, tok2, red, _reduce_result(rp, {"json": {"total": 42.5}}))
    assert ack["verified"] is True and ack["job_complete"] is True
    with tracker.connect() as c:
        job = c.execute("SELECT * FROM jobs WHERE job_id=?", (plan["job_id"],)).fetchone()
    assert job["state"] == "PARTIAL"
    assert job["completed"] == 2 and job["failed"] == 1
    assert job["budget_spent"] == 2.0 and job["budget_released"] == 1.0
    doc = documents.get_job_document(plan["job_id"])
    assert doc["result"]["pages"][0]["replicas"] == 1  # failed replica result not counted
    assert doc["result"]["final_analysis"] == {"json": {"total": 42.5}}
    _ = wid1, tok1


def test_webhook_export_hmac_and_purge_72h():
    _reset()
    _company(reward=0.5)
    received = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            n = int(self.headers.get("content-length", "0"))
            body = self.rfile.read(n)
            received.append((dict(self.headers), body))
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok")

        def log_message(self, *args):
            pass

    srv = HTTPServer(("127.0.0.1", 0), Handler)
    port = srv.server_address[1]
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        hook = documents.set_company_webhook("docsco", {"url": f"http://127.0.0.1:{port}/hook"})
        secret = hook["webhook_secret"]
        wid, tok = _worker("hook1", caps=["ocr_mlkit", "pdf_render"])
        _join("docsco", wid, tok)
        plan = documents.plan_document_job(
            "docsco", "one.pdf", _pdf(pages=1), "application/pdf",
            analysis_mode="none", pages_per_task=2,
        )
        task = tracker.next_task(wid, tok)
        payload = json.loads(base64.b64decode(task["payload_b64"]))
        ack = _submit(wid, tok, task, _map_result(payload, ["hello webhook"]))
        assert ack["verified"] is True
        with tracker.connect() as c:
            job = c.execute("SELECT * FROM jobs WHERE job_id=?", (plan["job_id"],)).fetchone()
        assert job["export_status"] == "pending"
        assert documents.process_due_deliveries() == 1
        assert len(received) == 1
        headers, body = received[0]
        lower_headers = {k.lower(): v for k, v in headers.items()}
        sig = lower_headers.get("x-batchdaddy-signature")
        assert sig == "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
        pkg = json.loads(body)
        assert pkg["event"] == "job.completed"
        assert pkg["pages"][0]["text"] == "hello webhook"
        assert pkg["source"]["api_path"] == f"/api/jobs/{plan['job_id']}/input"
        with tracker.connect() as c:
            job = c.execute("SELECT * FROM jobs WHERE job_id=?", (plan["job_id"],)).fetchone()
            delivery = c.execute("SELECT * FROM webhook_deliveries WHERE job_id=?", (plan["job_id"],)).fetchone()
        assert job["export_status"] == "delivered" and job["exported_at"]
        assert delivery["status"] == "delivered" and delivery["package_sha256"] == hashlib.sha256(body).hexdigest()

        # 72h purge: input file + OCR result content gone; ledger/metadata remain.
        local_path = Path(os.environ["BATCH_INPUT_DIR"]) / plan["job_id"] / plan["input_sha256"]
        assert local_path.is_file()
        future = time.time() + 73 * 3600
        purged = documents.purge_expired(now=future)
        assert purged["inputs_deleted"] == 1 and purged["results_purged"] == 1
        assert not local_path.exists()
        with tracker.connect() as c:
            j = c.execute("SELECT * FROM jobs WHERE job_id=?", (plan["job_id"],)).fetchone()
            t = c.execute("SELECT result_b64, result_sha256 FROM tasks WHERE job_id=?", (plan["job_id"],)).fetchone()
            inp = c.execute("SELECT * FROM job_inputs WHERE job_id=?", (plan["job_id"],)).fetchone()
            rewards = c.execute("SELECT COUNT(*) n FROM reward_ledger WHERE job_id=?", (plan["job_id"],)).fetchone()["n"]
        assert j["purged_at"] is not None
        assert t["result_b64"] is None and t["result_sha256"]
        assert inp is None and rewards == 1 and j["budget_spent"] == 0.5
        doc = documents.get_job_document(plan["job_id"])
        assert doc["result"]["purged"] is True and doc["result"]["pages"] == []
    finally:
        srv.shutdown()
        srv.server_close()


def test_storage_credits_and_webhook_config():
    _reset()
    _company(reward=0.5)
    app = FastAPI()
    tracker.register_routes(app)
    client = TestClient(app)
    token = _company_token("docsco")
    # configure webhook via API (company token)
    made = _company(slug="otherco")
    r = client.post("/api/companies/otherco/webhook", json={"url": "https://example.com/hook"},
                    headers={"X-Company-Token": made["admin_token"]})
    assert r.status_code == 200
    secret = r.json()["webhook_secret"]
    assert len(secret) == 64
    r2 = client.post("/api/companies/otherco/webhook", json={"url": "https://example.com/hook", "rotate": True},
                     headers={"X-Company-Token": made["admin_token"]})
    assert r2.json()["webhook_secret"] != secret
    r3 = client.get("/api/companies/otherco/webhook", headers={"X-Company-Token": made["admin_token"]})
    assert r3.json()["has_secret"] is True and r3.json()["webhook_url"] == "https://example.com/hook"
    assert "webhook_secret" not in company.get_company("otherco")
    r = client.post("/api/companies/otherco/webhook", json={"url": "ftp://insecure.example/hook"},
                    headers={"X-Company-Token": made["admin_token"]})
    assert r.status_code == 400
    # BATCH storage credits (admin-confirmed deposit; charging disabled)
    r = client.post("/api/companies/otherco/storage-credits",
                    json={"amount": 5.0, "tx_hash": "0xdeposit1", "note": "dry run credit"},
                    headers={"X-Admin-Token": "test-admin"})
    assert r.status_code == 200 and r.json()["storage_credit_balance"] == 5.0
    r = client.post("/api/companies/otherco/storage-credits",
                    json={"amount": 1.0, "tx_hash": "0xdeposit1"},
                    headers={"X-Admin-Token": "test-admin"})
    assert r.status_code == 400
    r = client.get("/api/companies/otherco/storage-credits",
                   headers={"X-Company-Token": made["admin_token"]})
    assert r.status_code == 200 and r.json()["balance"] == 5.0 and r.json()["archive_enabled"] is False
    r = client.get("/api/companies/otherco/storage-credits")
    assert r.status_code == 403
