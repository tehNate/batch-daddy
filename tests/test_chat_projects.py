"""BATCH-paid chat + AI BatchPlan projects tests."""
import base64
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
TMP = Path(tempfile.mkdtemp(prefix="batchdaddy-chat-"))
DB = str(TMP / "tracker.db")
os.environ.setdefault("BATCHDADDY_DB", DB)
os.environ.setdefault("BATCH_ASSET_ID", "1011")
os.environ.setdefault("BATCH_TREASURY_ADDRESS", ALICE)
os.environ.setdefault("BATCHDADDY_ADMIN_TOKEN", "test-admin")
os.environ.setdefault("BATCH_ACCOUNT_SECRET", "test-account-secret")
os.environ.setdefault("BATCH_ACCOUNT_SERVICE_TOKEN", "test-service-token")
os.environ["BATCH_INPUT_DIR"] = str(TMP / "inputs")
os.environ["BATCH_PROJECT_UPLOAD_DIR"] = str(TMP / "project_uploads")
os.environ["BATCH_DISABLE_BACKGROUND"] = "1"

import accounts  # noqa: E402
import chat  # noqa: E402
import company  # noqa: E402
import credits  # noqa: E402
import llm  # noqa: E402
import projects  # noqa: E402
import tracker  # noqa: E402
from tracker import NPUIn, RegisterIn, ResultIn  # noqa: E402

ADMIN = {"X-Admin-Token": "test-admin"}
SERVICE = {"X-Service-Token": os.environ["BATCH_ACCOUNT_SERVICE_TOKEN"]}
QWEN = llm.default_qwen_manifest()
TEXT_SHA = llm.text_model_file(QWEN)["sha256"]
BACKEND_WEIGHTS = {"cuda": 1.0, "vulkan": 1.0, "cpu": 0.5}


def _reset():
    tracker.DB_PATH = DB
    for s in ("", "-wal", "-shm"):
        try:
            os.remove(DB + s)
        except FileNotFoundError:
            pass
    tracker.init_db()


def _company(slug="batchdaddy-mainnet", reward=0.25):
    return company.create_company(company.CompanyIn(
        name="BatchDaddy Mainnet", slug=slug, asset_id=1011, treasury_address=ALICE,
        coin_symbol="BATCH", coin_decimals=2, reward_task=reward, daily_cap=100,
        max_job_budget=1000,
    ))


def _account(user_id="1", wallet=ALICE):
    return accounts.upsert_account({"site": "cocoio", "user_id": user_id,
                                    "wallet_address": wallet, "email_verified": True})


def _worker(device, caps, address=BOB, account_token=""):
    models = [{"id": "qwen3.5-0.8b", "sha256": TEXT_SHA, "quantization": "Q4_0", "backend": "vulkan"}]
    w = tracker.register_worker(RegisterIn(
        device_id=device, device_secret="", device_name=device, npu=NPUIn(chipset="Desktop"),
        payout_address=address, capabilities=caps, app_version="0.2.0",
        platform="linux", device_class="desktop",
        hardware={"cpu": "x86_64", "ram_mb": 32768, "gpus": []},
        backends=["vulkan", "cpu"], models=models, account_token=account_token,
    ), require_secret=False)
    return w["worker_id"], w["api_token"]


def _join(slug, wid, tok, address=BOB):
    company.join_company(slug, company.CompanyJoinIn(worker_id=wid, token=tok, payout_address=address))


def _client():
    app = FastAPI()
    tracker.register_routes(app)
    return TestClient(app)


def _llm_result(payload, text="hello from qwen", backend="vulkan", platform="linux"):
    return {
        "version": 1, "job_type": "LLM_GENERATE",
        "model_id": payload["model_id"], "model_sha256": payload["model_sha256"],
        "prompt_sha256": payload["prompt_sha256"], "text": text,
        "prompt_tokens": 12, "generated_tokens": 5, "backend": backend,
        "platform": platform, "gpu_name": "Test GPU" if backend != "cpu" else "",
        "metrics": {"prompt_ms": 10.0, "gen_ms": 20.0, "tokens_per_sec": 20.0, "total_ms": 30.0},
        "npu_claimed": False,
    }


def _complete_llm(wid, tok, text="hello from qwen", backend="vulkan"):
    task = tracker.next_task(wid, tok)
    assert task and task["job_type"] == "LLM_GENERATE", task
    payload = json.loads(base64.b64decode(task["payload_b64"]))
    raw = json.dumps(_llm_result(payload, text=text, backend=backend)).encode()
    ack = tracker.complete_task(ResultIn(
        worker_id=wid, token=tok, job_id=task["job_id"], task_id=task["task_id"],
        data_b64=base64.b64encode(raw).decode(), compute_time_ms=30,
    ))
    return task, payload, ack


def _deposit(account_id, amount, tx="0xtest"):
    return credits.deposit("account", account_id, amount, tx_hash=tx, note="test")


def test_credit_ledger_deposit_and_idempotency():
    _reset()
    acc = _account()
    client = _client()
    r = client.post("/api/credits/deposit", json={"owner_type": "account", "owner_id": acc["account_id"], "amount": 1.0, "tx_hash": "0xaaa"})
    assert r.status_code == 403  # needs admin/service token
    r = client.post("/api/credits/deposit", headers=ADMIN, json={
        "owner_type": "account", "owner_id": acc["account_id"], "amount": 1.0, "tx_hash": "0xaaa"})
    assert r.status_code == 200 and r.json()["balance"] == 1.0
    # idempotent by tx hash
    r = client.post("/api/credits/deposit", headers=ADMIN, json={
        "owner_type": "account", "owner_id": acc["account_id"], "amount": 1.0, "tx_hash": "0xaaa"})
    assert r.status_code == 200 and r.json()["idempotent"] is True and r.json()["balance"] == 1.0
    # from_address resolution via service token (credit scanner path)
    r = client.post("/api/credits/deposit", headers=SERVICE, json={
        "from_address": ALICE, "amount": 0.5, "tx_hash": "0xbbb", "block": "123"})
    assert r.status_code == 200 and r.json()["balance"] == 1.5
    # unknown wallet rejected
    r = client.post("/api/credits/deposit", headers=SERVICE, json={
        "from_address": BOB, "amount": 0.5, "tx_hash": "0xccc"})
    assert r.status_code == 400
    r = client.get("/api/credits/balance", headers={"X-Account-Token": acc["account_token"]})
    assert r.status_code == 200 and r.json()["balance"] == 1.5
    assert r.json()["deposit"]["asset_id"] == 1011
    r = client.get("/api/credits/ledger", headers={"X-Account-Token": acc["account_token"]})
    assert r.status_code == 200 and len(r.json()["entries"]) == 2


def test_chat_turn_paid_worker_roundtrip_and_refunds():
    _reset()
    _company()
    acc = _account()
    other = _account(user_id="2", wallet=BOB)
    client = _client()
    auth = {"X-Account-Token": acc["account_token"]}

    # insufficient credit -> 402 (no rate limits; balance is the gate)
    r = client.post("/api/chat/turns", headers=auth, json={"content": "hello"})
    assert r.status_code == 402 and r.json()["needed"] == 0.1
    assert r.json()["balance"] == 0.0 and "deposit" in r.json()
    _deposit(acc["account_id"], 1.0)

    # conversation + turn
    r = client.post("/api/chat/conversations", headers=auth, json={})
    assert r.status_code == 200
    conv_id = r.json()["id"]
    r = client.post(f"/api/chat/conversations/{conv_id}/turns", headers=auth, json={"content": "Hello BatchDaddy"})
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["price_batch"] == 0.1 and body["reward_batch"] == 0.1
    assert body["balance"] == 0.9
    assert body["assistant_message"]["status"] == "pending"
    mid, job_id = body["assistant_message"]["id"], body["job_id"]

    # private chat job is hidden from public job APIs
    assert all(j["job_id"] != job_id for j in client.get("/api/jobs").json()["jobs"])
    assert client.get(f"/api/jobs/{job_id}").status_code == 404
    assert client.get(f"/api/jobs/{job_id}", headers=ADMIN).status_code == 200

    # worker picks up the paid chat turn
    wid, tok = _worker("desk", ["llm_generate"])
    _join("batchdaddy-mainnet", wid, tok)
    task, payload, ack = _complete_llm(wid, tok, text="Hi! How can I help with your batch?")
    assert task["job_id"] == job_id and ack["verified"] is True
    assert "Hello BatchDaddy" in payload["prompt"]

    r = client.get(f"/api/chat/turns/{mid}", headers=auth)
    assert r.status_code == 200
    msg = r.json()
    assert msg["status"] == "done" and "How can I help" in msg["content"]
    assert msg["backend"] == "vulkan" and msg["stats"]["generated_tokens"] == 5
    # conversation transcript
    conv = client.get(f"/api/chat/conversations/{conv_id}", headers=auth).json()
    assert [m["role"] for m in conv["messages"]] == ["user", "assistant"]
    # other account cannot read or cancel
    other_auth = {"X-Account-Token": other["account_token"]}
    assert client.get(f"/api/chat/turns/{mid}", headers=other_auth).status_code == 404
    assert client.get(f"/api/chat/conversations/{conv_id}", headers=other_auth).status_code == 404

    # failed turn refunds the BATCH price
    r = client.post(f"/api/chat/conversations/{conv_id}/turns", headers=auth, json={"content": "Will fail"})
    assert r.status_code == 200 and r.json()["balance"] == 0.8
    mid2 = r.json()["assistant_message"]["id"]
    task2 = tracker.next_task(wid, tok)
    tracker.complete_task(ResultIn(worker_id=wid, token=tok, job_id=task2["job_id"], task_id=task2["task_id"], error="boom"))
    msg2 = client.get(f"/api/chat/turns/{mid2}", headers=auth).json()
    assert msg2["status"] == "failed" and msg2["refunded"] is True
    assert client.get("/api/credits/balance", headers=auth).json()["balance"] == 0.9

    # cancelled turn refunds too
    r = client.post(f"/api/chat/conversations/{conv_id}/turns", headers=auth, json={"content": "Cancel me"})
    assert r.status_code == 200 and r.json()["balance"] == 0.8
    mid3 = r.json()["assistant_message"]["id"]
    r = client.post(f"/api/chat/turns/{mid3}/cancel", headers=auth)
    assert r.status_code == 200 and r.json()["status"] == "cancelled" and r.json()["refunded"] is True
    assert client.get("/api/credits/balance", headers=auth).json()["balance"] == 0.9
    # second turn history included in prompt
    r = client.post(f"/api/chat/conversations/{conv_id}/turns", headers=auth, json={"content": "Follow up"})
    assert r.status_code == 200
    task3 = tracker.next_task(wid, tok)
    payload3 = json.loads(base64.b64decode(task3["payload_b64"]))
    assert "Hello BatchDaddy" in payload3["prompt"] and "How can I help" in payload3["prompt"]


def test_chat_sso_session_and_device_link():
    _reset()
    _company()
    acc = _account()
    _deposit(acc["account_id"], 2.0)
    client = _client()
    # short-lived token minted by tracker for the website SSO hand-off
    r = client.post("/api/accounts/chat-token", headers=SERVICE, json={"site": "cocoio", "user_id": "1"})
    assert r.status_code == 200, r.text
    sso_token = r.json()["account_token"]
    payload = accounts.verify_account_token(sso_token)
    assert payload["account_id"] == acc["account_id"] and payload["exp"] - payload["iat"] <= 900
    assert client.post("/api/accounts/chat-token", json={"site": "cocoio", "user_id": "1"}).status_code == 403

    r = client.post("/api/chat/session", json={"account_token": sso_token})
    assert r.status_code == 200 and r.json()["balance"] == 2.0
    assert "bd_chat_session" in r.cookies
    r = client.get("/api/chat/me")
    assert r.status_code == 200 and r.json()["account"]["account_id"] == acc["account_id"]
    assert r.json()["tariff"]["chat_turn_price"] == 0.1
    assert client.post("/api/chat/session/logout").status_code == 200
    client.cookies.clear()
    assert client.get("/api/chat/me").status_code == 401

    # device link flow
    start = client.post("/api/chat/link/start").json()
    code, secret = start["code"], start["poll_secret"]
    assert f"/link?code={code}" in start["url"]
    assert client.get(f"/api/chat/link/{code}", params={"poll_secret": secret}).json()["status"] == "pending"
    assert client.get(f"/api/chat/link/{code}", params={"poll_secret": "wrong"}).status_code == 404
    r = client.post(f"/api/chat/link/{code}/approve", headers={"X-Account-Token": acc["account_token"]})
    assert r.status_code == 200 and r.json()["status"] == "approved"
    approved = client.get(f"/api/chat/link/{code}", params={"poll_secret": secret}).json()
    assert approved["status"] == "approved" and approved["account_token"]
    assert accounts.verify_account_token(approved["account_token"])["account_id"] == acc["account_id"]
    assert client.get(f"/api/chat/link/{code}", params={"poll_secret": secret}).json()["status"] == "consumed"
    assert client.get("/api/chat/me", headers={"X-Account-Token": approved["account_token"]}).status_code == 200


def test_tariff_admin_update():
    _reset()
    _company()
    client = _client()
    assert client.put("/api/chat/tariff", json={"chat_turn_price": 0.5}).status_code in (401, 403)
    r = client.put("/api/chat/tariff", headers=ADMIN, json={"chat_turn_price": 0.25, "chat_turn_reward": 0.2})
    assert r.status_code == 200 and r.json()["chat_turn_price"] == 0.25 and r.json()["chat_turn_reward"] == 0.2
    cfg = client.get("/api/chat/config").json()
    assert cfg["tariff"]["chat_turn_price"] == 0.25 and cfg["deposit"]["asset_id"] == 1011


def _plan_two_stage():
    return {
        "version": 1,
        "title": "Ticket summaries",
        "summary": "Summarize tickets then write a report",
        "company_slug": "batchdaddy-mainnet",
        "inputs": [{"id": "tickets", "kind": "items", "label": "Support tickets"}],
        "stages": [
            {"id": "summarize", "name": "Summarize each", "job_type": "LLM_GENERATE",
             "input_ref": "tickets", "instructions": "Summarize this support ticket.",
             "max_tokens": 128, "temperature": 0.2},
            {"id": "report", "name": "Final report", "job_type": "LLM_GENERATE",
             "inputs_from": {"stage": "summarize", "wiring": "merge_text"},
             "instructions": "Write a short final report from these summaries."},
        ],
    }


def test_plan_preview_deploy_runner_and_refund():
    _reset()
    _company()
    acc = _account()
    _deposit(acc["account_id"], 5.0)
    client = _client()
    auth = {"X-Account-Token": acc["account_token"]}
    wid, tok = _worker("desk", ["llm_generate"], address=ALICE, account_token=acc["account_token"])
    _join("batchdaddy-mainnet", wid, tok, address=ALICE)

    plan = _plan_two_stage()
    # preview without items -> needs input, no errors, incomplete estimate
    r = client.post("/api/plans/validate", headers=auth, json={"plan": plan})
    assert r.status_code == 200
    prev = r.json()
    assert prev["ok"] is True and prev["needs_inputs"][0]["input_id"] == "tickets"
    assert prev["estimate"]["incomplete"] is True

    # invalid plan
    bad = json.loads(json.dumps(plan))
    bad["stages"][0]["job_type"] = "MAGIC"
    r = client.post("/api/plans/validate", headers=auth, json={"plan": bad})
    assert r.status_code == 200 and r.json()["ok"] is False and "job_type" in r.json()["errors"][0]

    # preview with items -> exact estimate 2*0.25 + 1*0.25 = 0.75
    r = client.post("/api/plans/validate", headers=auth, json={
        "plan": plan, "input_values": {"tickets": ["ticket one", "ticket two"]}})
    prev = r.json()
    assert prev["ok"] is True and prev["estimate"]["incomplete"] is False
    assert prev["estimate"]["total_batch"] == 0.75
    assert [s["expected_tasks"] for s in prev["estimate"]["stages"]] == [2, 1]

    # deploy: debit 0.75, stage 1 starts as a feed with 2 tasks
    r = client.post("/api/projects", headers=auth, json={
        "plan": plan, "input_values": {"tickets": ["ticket one", "ticket two"]}})
    assert r.status_code == 200, r.text
    proj = r.json()
    pid = proj["id"]
    assert proj["status"] == "running" and proj["price_batch"] == 0.75
    assert proj["stages"][0]["status"] == "running" and proj["stages"][0]["expected_items"] == 2
    assert proj["stages"][1]["status"] == "pending"
    assert client.get("/api/credits/balance", headers=auth).json()["balance"] == 4.25
    # project jobs are private
    job1 = proj["stages"][0]["job_ids"][0]
    assert client.get(f"/api/jobs/{job1}").status_code == 404

    # worker completes both stage-1 tasks
    t1, p1, a1 = _complete_llm(wid, tok, text="Summary A")
    t2, p2, a2 = _complete_llm(wid, tok, text="Summary B")
    assert a1["verified"] and a2["verified"]
    assert "Summarize this support ticket." in p1["prompt"] and p1["prompt"].endswith("ticket one")

    # runner advances to stage 2 (merge_text)
    assert projects.tick(pid) == 1
    mid = client.get(f"/api/projects/{pid}", headers=auth).json()
    assert mid["stages"][0]["status"] == "done" and mid["stages"][1]["status"] == "running"
    assert mid["stages"][1]["job_ids"]
    t3, p3, a3 = _complete_llm(wid, tok, text="Final report text")
    assert "Summary A" in p3["prompt"] and "Summary B" in p3["prompt"]
    assert a3["verified"]

    projects.tick(pid)
    done = client.get(f"/api/projects/{pid}", headers=auth).json()
    assert done["status"] == "complete", done
    assert done["stages"][1]["status"] == "done"
    assert "Final report text" in done["outputs"]
    assert done["spent_batch"] == 0.75 and done["refunded_batch"] == 0
    assert client.get("/api/credits/balance", headers=auth).json()["balance"] == 4.25
    # projects list + ownership
    assert any(p["id"] == pid for p in client.get("/api/projects", headers=auth).json()["projects"])
    other = _account(user_id="9", wallet="5DAAnrj7VHTznn2AWBemMuyBwZWs6FNFjdyVXUeYum3PTXFy")
    assert client.get(f"/api/projects/{pid}", headers={"X-Account-Token": other["account_token"]}).status_code == 404

    # failed stage refunds everything not spent
    one = {"version": 1, "title": "One", "company_slug": "batchdaddy-mainnet",
           "inputs": [{"id": "items", "kind": "items"}],
           "stages": [{"id": "s1", "job_type": "LLM_GENERATE", "input_ref": "items", "instructions": "Do it"}]}
    r = client.post("/api/projects", headers=auth, json={"plan": one, "input_values": {"items": ["only"]}})
    assert r.status_code == 200
    pid2 = r.json()["id"]
    assert client.get("/api/credits/balance", headers=auth).json()["balance"] == 4.0
    task = tracker.next_task(wid, tok)
    tracker.complete_task(ResultIn(worker_id=wid, token=tok, job_id=task["job_id"], task_id=task["task_id"], error="boom"))
    projects.tick(pid2)
    failed = client.get(f"/api/projects/{pid2}", headers=auth).json()
    assert failed["status"] == "failed" and failed["refunded_batch"] == 0.25
    assert client.get("/api/credits/balance", headers=auth).json()["balance"] == 4.25

    # insufficient credit -> 402
    credits.debit("account", acc["account_id"], 4.25, "adjust", ref="drain")
    r = client.post("/api/projects", headers=auth, json={"plan": one, "input_values": {"items": ["x"]}})
    assert r.status_code == 402 and r.json()["error"] == "insufficient_balance"


def test_doc_project_upload_preview_deploy_cancel():
    _reset()
    _company()
    acc = _account()
    _deposit(acc["account_id"], 5.0)
    client = _client()
    auth = {"X-Account-Token": acc["account_token"]}
    from pypdf import PdfWriter
    pw = PdfWriter()
    for _ in range(3):
        pw.add_blank_page(width=100, height=100)
    buf = io.BytesIO()
    pw.write(buf)
    r = client.post("/api/projects/uploads", headers=auth,
                    files=[("files", ("report.pdf", buf.getvalue(), "application/pdf"))])
    assert r.status_code == 200, r.text
    upload_id = r.json()["uploads"][0]["upload_id"]
    plan = {"version": 1, "title": "OCR docs", "company_slug": "batchdaddy-mainnet",
            "inputs": [{"id": "docs", "kind": "files", "label": "PDFs"}],
            "stages": [{"id": "ocr", "name": "OCR", "job_type": "DOC_OCR_ANALYZE",
                        "input_ref": "docs", "instructions": "", "pages_per_task": 2}]}
    # preview without uploads: needs input, ok
    r = client.post("/api/plans/validate", headers=auth, json={"plan": plan})
    assert r.json()["ok"] is True and r.json()["needs_inputs"][0]["kind"] == "files"
    # preview with upload: 3 pages / 2 per task = 2 map tasks, no analysis -> 2 * 0.25 = 0.5
    r = client.post("/api/plans/validate", headers=auth, json={"plan": plan, "uploads": {"docs": [upload_id]}})
    prev = r.json()
    assert prev["ok"] is True and prev["estimate"]["total_batch"] == 0.5, prev
    # deploy
    r = client.post("/api/projects", headers=auth, json={"plan": plan, "uploads": {"docs": [upload_id]}})
    assert r.status_code == 200, r.text
    proj = r.json()
    assert proj["stages"][0]["job_ids"] and proj["price_batch"] == 0.5
    assert client.get("/api/credits/balance", headers=auth).json()["balance"] == 4.5
    # another account cannot reuse the upload
    other = _account(user_id="5", wallet="5DAAnrj7VHTznn2AWBemMuyBwZWs6FNFjdyVXUeYum3PTXFy")
    r = client.post("/api/plans/validate", headers={"X-Account-Token": other["account_token"]},
                    json={"plan": plan, "uploads": {"docs": [upload_id]}})
    assert r.json()["ok"] is False or r.json()["needs_inputs"]
    # cancel refunds unused credit
    r = client.post(f"/api/projects/{proj['id']}/cancel", headers=auth)
    assert r.status_code == 200 and r.json()["status"] == "cancelled"
    assert client.get("/api/credits/balance", headers=auth).json()["balance"] == 5.0
