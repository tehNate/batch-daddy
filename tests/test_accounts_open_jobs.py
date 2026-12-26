"""Account wallets/registry, open never-timeout test job, once-per-account
1 BATCH reward, completion tracking, on-chain queue, and feed/autofeed API."""
import base64
import json
import os
import sys
import tempfile
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "cloud"))
TMP = Path(tempfile.mkdtemp(prefix="batchdaddy-open-"))
DB = str(TMP / "tracker.db")
ALICE = "5GrwvaEF5zXb26Fz9rcQpDWS57CtERHpNehXCPcNoHGKutQY"
BOB = "5FHneW46xGXgs5mUiveU4sbTyGBzmstUspZC92UhjJM694ty"
CHARLIE = "5DAAnrj7VHTznn2AWBemMuyBwZWs6FNFjdyVXUeYum3PTXFy"
DAVE = "5HGjWAeFDfFCWPsjFQdVV2Msvz2XtMktvgocEZcCj68kUMaw"

os.environ["BATCHDADDY_DB"] = DB
os.environ["BATCHDADDY_ADMIN_TOKEN"] = "test-admin"
os.environ["BATCH_ACCOUNT_SERVICE_TOKEN"] = "test-service"
os.environ["BATCH_ACCOUNT_SECRET"] = "test-account-secret"
os.environ["BATCH_WELCOME_COMPANY"] = "batchdaddy-mainnet"
os.environ["BATCH_WELCOME_AMOUNT"] = "10"
os.environ["BATCH_TEST_JOB_REWARD"] = "1"
os.environ["BATCH_INPUT_DIR"] = str(TMP / "inputs")
os.environ["BATCH_DISABLE_BACKGROUND"] = "1"

import accounts  # noqa: E402
import company  # noqa: E402
import tracker  # noqa: E402
from tracker import NPUIn, RegisterIn, ResultIn  # noqa: E402


def _reset():
    tracker.DB_PATH = DB
    for s in ("", "-wal", "-shm"):
        try:
            os.remove(DB + s)
        except FileNotFoundError:
            pass
    tracker.init_db()
    company.create_company(company.CompanyIn(
        name="BatchDaddy Mainnet", slug="batchdaddy-mainnet", asset_id=1011,
        treasury_address=ALICE, coin_symbol="BATCH", coin_decimals=2,
        reward_task=1.0, daily_cap=1000, max_job_budget=100000, network="mainnet",
    ))
    with tracker.connect() as c:
        c.execute("UPDATE companies SET status='active', verified_at=? WHERE slug='batchdaddy-mainnet'", (tracker._now(),))
        c.commit()
    tracker.ensure_open_test_job()


def _client():
    app = FastAPI()
    tracker.register_routes(app)
    return TestClient(app)


def _upsert(site, user_id, wallet):
    return accounts.upsert_account({
        "site": site, "user_id": user_id, "wallet_address": wallet, "email_verified": True,
    })


def _worker(device, address, account_token=""):
    w = tracker.register_worker(RegisterIn(
        device_id=device, device_secret="", device_name=device, npu=NPUIn(chipset="CPU"),
        payout_address=address, capabilities=[], platform="linux", device_class="desktop",
        hardware={}, backends=["cpu"], account_token=account_token,
    ), require_secret=False)
    return w


def _matmul_result(payload_b64):
    payload = json.loads(base64.b64decode(payload_b64))
    expected, _, _, _ = tracker._matmul_i32_hash(payload)
    raw = json.dumps({"sha256": expected, "m": payload["m"], "n": payload["n"], "k": payload["k"]}).encode()
    return {"sha256": expected, "data_b64": base64.b64encode(raw).decode()}


def test_account_upsert_welcome_10_batch_and_token():
    _reset()
    acc = _upsert("cocoio", "u-1", BOB)
    assert acc["account_id"] == "cocoio:u-1"
    assert acc["welcome_reward"]["amount"] == 10.0
    assert acc["welcome_reward"]["status"] == "pending"
    # idempotent repeat does not double credit
    acc2 = _upsert("cocoio", "u-1", BOB)
    assert acc2["welcome_reward"]["id"] == acc["welcome_reward"]["id"]
    with tracker.connect() as c:
        rows = c.execute("SELECT * FROM reward_ledger WHERE account_id='cocoio:u-1'").fetchall()
        assert len(rows) == 1
        assert rows[0]["kind"] == "welcome" and rows[0]["amount"] == 10.0
        assert rows[0]["asset_id"] == 1011
    # wallet cannot be reused by another account
    with pytest.raises(ValueError):
        _upsert("companycoin", "u-2", BOB)
    # signed token verifies and binds account
    payload = accounts.verify_account_token(acc["account_token"])
    assert payload["account_id"] == "cocoio:u-1" and payload["wallet"] == BOB
    tampered = acc["account_token"][:-2] + ("A" if acc["account_token"][-2] != "A" else "B") + acc["account_token"][-1]
    with pytest.raises(ValueError):
        accounts.verify_account_token(tampered)

    client = _client()
    r = client.post("/api/accounts/upsert", json={
        "site": "companycoin", "user_id": "u-3", "wallet_address": CHARLIE,
    })
    assert r.status_code == 403
    r = client.post("/api/accounts/upsert", headers={"X-Service-Token": "test-service"}, json={
        "site": "companycoin", "user_id": "u-3", "wallet_address": CHARLIE,
    })
    assert r.status_code == 200 and r.json()["welcome_reward"]["amount"] == 10.0
    # account lookup with account token
    r = client.get("/api/accounts/cocoio:u-1", headers={"X-Account-Token": acc["account_token"]})
    assert r.status_code == 200 and r.json()["wallet_address"] == BOB
    assert "account_token" not in r.json()


def test_open_test_job_never_times_out_and_pays_1_batch_once_per_account():
    _reset()
    acc = _upsert("cocoio", "u-1", BOB)
    w = _worker("test-pc", BOB)
    assert w["account_id"] == "cocoio:u-1"
    assert w["payout_address"] == BOB

    t1 = tracker.next_task(w["worker_id"], w["api_token"])
    assert t1 and t1["job_id"] == "open-test" and t1["job_type"] == "MATMUL_I32"
    assert t1["timeout_s"] == 0
    # pulling again while assigned returns the same task, no duplicate
    t1b = tracker.next_task(w["worker_id"], w["api_token"])
    assert t1b["task_id"] == t1["task_id"]

    # simulate time passing: open job/task never times out
    with tracker.connect() as c:
        c.execute("UPDATE tasks SET assigned_at=assigned_at-1000000 WHERE task_id=?", (t1["task_id"],))
        c.commit()
    assert tracker.next_task(w["worker_id"], w["api_token"])["task_id"] == t1["task_id"]

    res = _matmul_result(t1["payload_b64"])
    ack = tracker.complete_task(ResultIn(
        worker_id=w["worker_id"], token=w["api_token"], job_id=t1["job_id"],
        task_id=t1["task_id"], data_b64=res["data_b64"], compute_time_ms=12.5,
    ))
    assert ack["verified"] is True and ack["job_complete"] is False
    assert ack["account_id"] == "cocoio:u-1"
    assert ack["completion_recorded"] is True and ack["reward_amount"] == 1.0
    assert ack["already_completed"] is False

    with tracker.connect() as c:
        job = c.execute("SELECT * FROM jobs WHERE job_id='open-test'").fetchone()
        assert job["state"] == "OPEN" and job["unlimited"] == 1 and job["never_timeout"] == 1
        comps = c.execute("SELECT * FROM job_completions WHERE job_id='open-test'").fetchall()
        assert len(comps) == 1 and comps[0]["account_id"] == "cocoio:u-1"
        assert comps[0]["reward_amount"] == 1.0 and comps[0]["chain_recorded_at"] is None
        rewards = c.execute("SELECT * FROM reward_ledger WHERE job_id='open-test'").fetchall()
        assert len(rewards) == 1 and rewards[0]["amount"] == 1.0 and rewards[0]["kind"] == "job_completion"
        assert rewards[0]["asset_id"] == 1011 and rewards[0]["company_id"] == job["company_id"]

    # after completion the account is done: no more open-test tasks (prevents endless loop / extra rewards)
    t2 = tracker.next_task(w["worker_id"], w["api_token"])
    assert t2 is None
    with tracker.connect() as c:
        assert c.execute("SELECT COUNT(*) n FROM job_completions WHERE job_id='open-test'").fetchone()["n"] == 1
        assert c.execute("SELECT COUNT(*) n FROM reward_ledger WHERE job_id='open-test'").fetchone()["n"] == 1

    # another account on a different worker gets its own 1 BATCH once
    acc2 = _upsert("companycoin", "u-2", CHARLIE)
    w2 = _worker("test-pc-2", CHARLIE, account_token=acc2["account_token"])
    assert w2["account_id"] == "companycoin:u-2"
    t3 = tracker.next_task(w2["worker_id"], w2["api_token"])
    res3 = _matmul_result(t3["payload_b64"])
    ack3 = tracker.complete_task(ResultIn(
        worker_id=w2["worker_id"], token=w2["api_token"], job_id=t3["job_id"],
        task_id=t3["task_id"], data_b64=res3["data_b64"],
    ))
    assert ack3["completion_recorded"] is True and ack3["reward_amount"] == 1.0

    # completion listing and chain queue
    client = _client()
    r = client.get("/api/jobs/open-test/completions")
    assert r.status_code == 200 and len(r.json()["completions"]) == 2
    assert "wallet_address" not in r.json()["completions"][0]
    r = client.get("/api/tracker/chain-records/pending", headers={"X-Admin-Token": "test-admin"})
    assert r.status_code == 200 and len(r.json()["completions"]) == 2
    cid = r.json()["completions"][0]["id"]
    r = client.post("/api/tracker/chain-records/mark", headers={"X-Admin-Token": "test-admin"}, json={
        "entries": [{"completion_id": cid, "coin_id": 999999, "row_index": 0, "tx_hash": "0xabc", "block": "0x1"}]
    })
    assert r.status_code == 200 and r.json()["updated"] == 1
    r = client.get("/api/tracker/chain-records/pending", headers={"X-Admin-Token": "test-admin"})
    assert len(r.json()["completions"]) == 1
    assert r.json()["completions"][0]["id"] != cid

    # unlinked worker can still pull test job but gets no reward/completion
    w3 = tracker.register_worker(RegisterIn(
        device_id="anon-pc", device_secret="", device_name="anon", npu=NPUIn(),
        payout_address="", capabilities=[], hardware={}, backends=["cpu"],
    ), require_secret=False)
    t4 = tracker.next_task(w3["worker_id"], w3["api_token"])
    res4 = _matmul_result(t4["payload_b64"])
    ack4 = tracker.complete_task(ResultIn(
        worker_id=w3["worker_id"], token=w3["api_token"], job_id=t4["job_id"],
        task_id=t4["task_id"], data_b64=res4["data_b64"],
    ))
    assert ack4["verified"] is True and ack4["reward_amount"] == 0.0
    assert ack4["completion_recorded"] is False


def test_account_rewards_payout_batch():
    _reset()
    acc = _upsert("cocoio", "p1", BOB)
    w = _worker("pay-pc", BOB)
    t = tracker.next_task(w["worker_id"], w["api_token"])
    res = _matmul_result(t["payload_b64"])
    tracker.complete_task(ResultIn(
        worker_id=w["worker_id"], token=w["api_token"], job_id=t["job_id"],
        task_id=t["task_id"], data_b64=res["data_b64"],
    ))
    out = accounts.prepare_account_rewards_payout()
    assert out["batch_id"] and out["network"] == "mainnet" and out["asset_id"] == 1011
    assert out["count"] == 1 and out["total"] == 11.0
    payments = out["payments"]
    assert payments[0]["address"] == BOB and payments[0]["amount"] == 11.0
    with tracker.connect() as c:
        rows = c.execute("SELECT status FROM reward_ledger WHERE account_id='cocoio:p1'").fetchall()
        assert {r["status"] for r in rows} == {"prepared"}
    # idempotent second call has nothing left
    assert accounts.prepare_account_rewards_payout()["count"] == 0


def test_preview_create_close_and_coins():
    _reset()
    client = _client()
    body = {
        "job_name": "kat", "job_type": "MATMUL_I32", "company_slug": "batchdaddy-mainnet",
        "mode": "batch", "task_count": 3, "timeout_s": 0,
        "payload_b64": base64.b64encode(json.dumps({"m": 2, "n": 2, "k": 2, "seed": 7}).encode()).decode(),
        "idempotency_key": "kat-1",
    }
    r = client.post("/api/jobs/preview", headers={"X-Admin-Token": "test-admin"}, json=body)
    assert r.status_code == 200
    p = r.json()
    assert p["preview"] is True and p["task_count"] == 3 and p["never_timeout"] is True
    r = client.post("/api/jobs", headers={"X-Admin-Token": "test-admin"}, json=body)
    assert r.status_code == 200
    made = r.json()
    assert made["total_tasks"] == 3 and made["timeout_s"] == 0 and made["never_timeout"] is True
    # idempotent replay
    r2 = client.post("/api/jobs", headers={"X-Admin-Token": "test-admin"}, json=body)
    assert r2.status_code == 200 and r2.json()["job_id"] == made["job_id"] and r2.json().get("idempotent") is True
    # unsupported type rejected
    bad = dict(body, job_type="NOPE")
    r = client.post("/api/jobs/preview", headers={"X-Admin-Token": "test-admin"}, json=bad)
    assert r.status_code == 400
    # close job
    r = client.post(f"/api/jobs/{made['job_id']}/close", headers={"X-Admin-Token": "test-admin"})
    assert r.status_code == 200 and r.json()["state"] == "CLOSED"
    # coins/rate
    r = client.get("/api/coins")
    assert r.status_code == 200
    coins = r.json()
    batch = [x for x in coins["coins"] if x["symbol"] == "BATCH"][0]
    assert batch["asset_id"] == 1011 and batch["subcoin_of"] == "COCO"
    assert coins["rates"]["BATCH_per_COCO"] == 1000
    assert coins["rates"]["COCO_per_BATCH"] == 0.001
    assert coins["rewards"]["welcome_batch"] == 10.0


def test_feed_autofeed_llm_items_and_instructions():
    _reset()
    client = _client()
    r = client.post("/api/feeds", headers={"X-Admin-Token": "test-admin"}, json={
        "job_name": "llm-feed", "job_type": "LLM_GENERATE",
        "company_slug": "batchdaddy-mainnet", "instructions": "Extract the total.",
        "model_id": "qwen3.5-0.8b", "timeout_s": 600, "open_to_all": True,
    })
    assert r.status_code == 200, r.text
    feed = r.json()
    fid = feed["feed_id"]
    r = client.post(f"/api/feeds/{fid}/items", headers={"X-Admin-Token": "test-admin"}, json={
        "items": [
            {"key": "inv-1", "data": "Invoice total: 42 USD"},
            {"key": "inv-2", "data": "Invoice total: 99 USD", "instruction": "Return JSON."},
            {"key": "inv-3", "data": "No instruction uses feed default"},
        ]
    })
    assert r.status_code == 200, r.text
    items = r.json()["items"]
    assert len(items) == 3 and all(not i["duplicate"] for i in items)
    # idempotent item key
    r = client.post(f"/api/feeds/{fid}/items", headers={"X-Admin-Token": "test-admin"}, json={
        "items": [{"key": "inv-1", "data": "duplicate"}]
    })
    assert r.status_code == 200 and r.json()["items"][0]["duplicate"] is True

    # change instructions for future items
    r = client.put(f"/api/feeds/{fid}/instructions", headers={"X-Admin-Token": "test-admin"}, json={
        "instructions": "Extract the total and currency.", "system_prompt": "Be concise."
    })
    assert r.status_code == 200 and r.json()["instructions"].startswith("Extract the total and currency")

    # a worker with llm_generate + model claims the first item
    models = [{"id": "qwen3.5-0.8b", "sha256": tracker.llm.text_model_file(tracker.llm.default_qwen_manifest())["sha256"]}]
    w = tracker.register_worker(RegisterIn(
        device_id="llm-pc", device_secret="", device_name="llm-pc", npu=NPUIn(),
        capabilities=["llm_generate"], platform="linux", device_class="desktop",
        models=models, backends=["vulkan"],
    ), require_secret=False)
    task = tracker.next_task(w["worker_id"], w["api_token"])
    assert task and task["job_type"] == "LLM_GENERATE"
    payload = json.loads(base64.b64decode(task["payload_b64"]))
    assert payload["prompt"].startswith("Extract the total.")
    assert "Invoice total: 42 USD" in payload["prompt"]

    # feed GET includes items and statuses
    r = client.get(f"/api/feeds/{fid}")
    assert r.status_code == 200
    data = r.json()
    assert data["total_items"] == 3 and len(data["items"]) == 3
    assert data["instructions"].startswith("Extract the total and currency")
