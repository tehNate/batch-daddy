"""BatchDaddy profiles, ratings, leaderboard and job-type taxonomy tests."""
import base64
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
CHARLIE = "5DAAnrj7VHTznn2AWBemMuyBwZWs6FNFjdyVXUeYum3PTXFy"
TMP = Path(tempfile.mkdtemp(prefix="batchdaddy-profile-"))
DB = str(TMP / "tracker.db")
os.environ["BATCHDADDY_DB"] = DB
os.environ["BATCH_ASSET_ID"] = "1011"
os.environ["BATCH_TREASURY_ADDRESS"] = ALICE
os.environ["BATCHDADDY_ADMIN_TOKEN"] = "test-admin"
os.environ.setdefault("BATCH_ACCOUNT_SECRET", "test-account-secret")
os.environ["BATCH_INPUT_DIR"] = str(TMP / "inputs")
os.environ["BATCH_PROJECT_UPLOAD_DIR"] = str(TMP / "project_uploads")
os.environ["BATCH_MODELDOCK_DB"] = str(TMP / "modeldock.db")
os.environ["BATCH_MODELDOCK_DIR"] = str(TMP / "models")
os.environ["BATCH_DISABLE_BACKGROUND"] = "1"

import accounts  # noqa: E402
import company  # noqa: E402
import credits  # noqa: E402
import llm  # noqa: E402
import profiles  # noqa: E402
import tracker  # noqa: E402
from tracker import NPUIn, RegisterIn, ResultIn  # noqa: E402

QWEN = llm.default_qwen_manifest()
TEXT_SHA = llm.text_model_file(QWEN)["sha256"]


def _reset():
    tracker.DB_PATH = DB
    for s in ("", "-wal", "-shm"):
        try:
            os.remove(DB + s)
        except FileNotFoundError:
            pass
        try:
            os.remove(str(TMP / "modeldock.db") + s)
        except FileNotFoundError:
            pass
    tracker.init_db()


def _company():
    company.create_company(company.CompanyIn(
        name="BatchDaddy Mainnet", slug="batchdaddy-mainnet", asset_id=1011, treasury_address=ALICE,
        coin_symbol="BATCH", coin_decimals=2, reward_task=0.25, daily_cap=100, max_job_budget=1000,
    ))


def _account(user_id, wallet):
    return accounts.upsert_account({"site": "cocoio", "user_id": user_id, "wallet_address": wallet, "email_verified": True})


def _worker(device, address, account_token=""):
    models = [{"id": "qwen3.5-0.8b", "sha256": TEXT_SHA, "quantization": "Q4_0", "backend": "vulkan"}]
    w = tracker.register_worker(RegisterIn(
        device_id=device, device_secret="", device_name=device, npu=NPUIn(chipset="Desktop"),
        payout_address=address, capabilities=["llm_generate"], app_version="0.4.0",
        platform="linux", device_class="desktop", hardware={"cpu": "x86_64"},
        backends=["vulkan", "cpu"], models=models, account_token=account_token,
    ), require_secret=False)
    return w["worker_id"], w["api_token"]


def _client():
    app = FastAPI()
    tracker.register_routes(app)
    return TestClient(app)


def _llm_result(payload, text="Result text"):
    return {
        "version": 1, "job_type": "LLM_GENERATE", "model_id": payload["model_id"],
        "model_sha256": payload["model_sha256"], "prompt_sha256": payload["prompt_sha256"],
        "text": text, "prompt_tokens": 10, "generated_tokens": 4, "backend": "vulkan",
        "platform": "linux", "gpu_name": "Test GPU",
        "metrics": {"prompt_ms": 5.0, "gen_ms": 10.0, "tokens_per_sec": 40.0, "total_ms": 15.0},
        "npu_claimed": False,
    }


def _complete(wid, tok, text="done"):
    task = tracker.next_task(wid, tok)
    assert task is not None
    payload = json.loads(base64.b64decode(task["payload_b64"]))
    raw = json.dumps(_llm_result(payload, text=text)).encode()
    ack = tracker.complete_task(ResultIn(
        worker_id=wid, token=tok, job_id=task["job_id"], task_id=task["task_id"],
        data_b64=base64.b64encode(raw).decode(), compute_time_ms=15,
    ))
    assert ack["verified"] is True
    return task, ack


def test_categories_taxonomy():
    _reset()
    client = _client()
    r = client.get("/api/market/categories")
    assert r.status_code == 200
    cats = {c["slug"]: c for c in r.json()["categories"]}
    for slug in ("ocr", "research", "data_compilation", "crawling", "data_extraction",
                 "summarization", "classification", "translation", "model_evaluation",
                 "model_training", "general_inference", "compute_benchmark"):
        assert slug in cats and cats[slug]["label"]
    assert cats["ocr"]["default_job_type"] == "DOC_OCR_ANALYZE"
    assert "standing" in cats["research"]["automation_modes"]
    assert [m["slug"] for m in r.json()["automation_modes"]] == ["one_shot", "standing", "scheduled", "crawler"]
    assert profiles.resolve_category("Data Compilation") == "data_compilation"
    assert profiles.resolve_category("OCR") == "ocr"
    assert profiles.resolve_category("nonsense") is None
    assert profiles.default_category_for_job_type("DOC_OCR_ANALYZE") == "ocr"


def test_plan_category_automation_and_publish_validation():
    _reset()
    _company()
    owner = _account("1", ALICE)
    credits.deposit("account", owner["account_id"], 5.0, tx_hash="0xo")
    client = _client()
    auth = {"X-Account-Token": owner["account_token"]}
    plan = {
        "version": 1, "title": "Research brief", "summary": "test", "company_slug": "batchdaddy-mainnet",
        "category": "research", "automation_mode": "scheduled",
        "inputs": [{"id": "items", "kind": "items", "label": "Topics"}],
        "stages": [{"id": "s1", "name": "Research", "job_type": "LLM_GENERATE", "input_ref": "items",
                    "instructions": "Research this topic."}],
    }
    r = client.post("/api/projects", headers=auth, json={"plan": plan, "input_values": {"items": ["a"]}})
    assert r.status_code == 200, r.text
    p = r.json()
    assert p["category"] == "research" and p["automation_mode"] == "scheduled"
    with tracker.connect() as c:
        job = c.execute("SELECT category, automation_mode FROM jobs WHERE job_id=?", (p["stages"][0]["job_ids"][0],)).fetchone()
    assert job["category"] == "research" and job["automation_mode"] == "scheduled"
    # invalid category rejected by plan normalization
    bad = dict(plan, category="astrology")
    r = client.post("/api/plans/validate", headers=auth, json={"plan": bad, "input_values": {"items": ["a"]}})
    assert r.status_code == 200 and r.json()["ok"] is False
    # default automation_mode inferred from feed stage
    plan2 = {"version": 1, "title": "OCR plan", "company_slug": "batchdaddy-mainnet",
             "inputs": [{"id": "items", "kind": "items", "label": "Texts"}],
             "stages": [{"id": "s1", "job_type": "LLM_GENERATE", "input_ref": "items", "instructions": "Extract text"}]}
    r = client.post("/api/plans/validate", headers=auth, json={"plan": plan2, "input_values": {"items": ["x"]}})
    assert r.status_code == 200 and r.json()["plan"]["category"] == "general_inference"
    # publish resolves label aliases and validates automation mode
    r = client.post(f"/api/projects/{p['id']}/publish", headers=auth,
                    json={"visibility": "public", "join_policy": "open", "category": "Data Compilation"})
    assert r.status_code == 200, r.text
    assert r.json()["project"]["category"] == "data_compilation"
    r = client.post(f"/api/projects/{p['id']}/publish", headers=auth, json={"automation_mode": "always"})
    assert r.status_code == 400
    assert any(x["id"] == p["id"] for x in client.get("/api/market/projects?category=Data%20Compilation").json()["projects"])
    # generic job create accepts category + automation
    r = client.post("/api/jobs", headers={"X-Admin-Token": "test-admin"}, json={
        "job_name": "crawl feed", "job_type": "CUSTOM_BINARY", "company_slug": "batchdaddy-mainnet",
        "category": "crawling", "automation_mode": "crawler", "mode": "feed", "payload_b64": "", "input_b64": ""})
    assert r.status_code == 200 and r.json()["category"] == "crawling" and r.json()["automation_mode"] == "crawler"


def test_profiles_login_linked_ratings_and_leaderboard():
    _reset()
    _company()
    owner = _account("1", ALICE)
    worker_acc = _account("2", BOB)
    other_acc = _account("3", CHARLIE)
    credits.deposit("account", owner["account_id"], 10.0, tx_hash="0xowner")
    client = _client()
    owner_auth = {"X-Account-Token": owner["account_token"]}
    w_auth = {"X-Account-Token": worker_acc["account_token"]}
    other_auth = {"X-Account-Token": other_acc["account_token"]}

    # worker registered with account_token rolls up to worker_acc's profile
    wid, tok = _worker("gpu-box", BOB, account_token=worker_acc["account_token"])
    company.join_company("batchdaddy-mainnet", company.CompanyJoinIn(worker_id=wid, token=tok, payout_address=BOB))
    plan = {
        "version": 1, "title": "Research project", "company_slug": "batchdaddy-mainnet",
        "category": "research", "automation_mode": "one_shot",
        "inputs": [{"id": "items", "kind": "items", "label": "Topics"}],
        "stages": [{"id": "s1", "name": "Research", "job_type": "LLM_GENERATE", "input_ref": "items",
                    "instructions": "Research this."}],
    }
    r = client.post("/api/projects", headers=owner_auth, json={"plan": plan, "input_values": {"items": ["t1", "t2"]}})
    assert r.status_code == 200, r.text
    pid = r.json()["id"]
    code = client.post(f"/api/projects/{pid}/invites", headers=owner_auth, json={"label": "test"}).json()["invite"]["code"]
    r = client.post("/api/market/invites/redeem", headers={"X-Worker-Id": wid, "X-Worker-Token": tok}, json={"code": code})
    assert r.status_code == 200 and r.json()["joined"] is True
    task, ack = _complete(wid, tok, "Research result")

    # own profile (auto-created by worker link)
    r = client.get("/api/profile/me", headers=w_auth)
    assert r.status_code == 200, r.text
    me = r.json()
    handle = me["handle"]
    assert me["is_owner"] is True and len(me["display_name"]) > 0
    assert me["overall"]["tasks_done"] == 1 and me["overall"]["verified"] == 1
    assert me["overall"]["tier"] == "rising"
    assert me["overall"]["reviews"] == 0 and me["overall"]["rating"] == round(5 * 2 / 3, 2)
    assert me["skills"][0]["category"] == "research" and me["skills"][0]["tasks_done"] == 1
    assert me["models"][0]["model_id"] == "qwen3.5-0.8b" and me["models"][0]["custom"] is False
    assert isinstance(me["linked_workers"], list) and me["linked_workers"][0]["worker_id"] == wid
    # chat/worker accounts without profile get 403 for me
    assert client.get("/api/profile/me").status_code == 401

    # profile editing + validation + handle uniqueness
    r = client.put("/api/profile", headers=w_auth, json={"handle": "OCR_Wizard", "display_name": "OCRWizard",
                                                         "bio": "Custom OCR models & research", "show_earnings": True})
    assert r.status_code == 200 and r.json()["handle"] == "ocr_wizard" and r.json()["display_name"] == "OCRWizard"
    handle = "ocr_wizard"
    assert client.put("/api/profile", headers=w_auth, json={"handle": "admin"}).status_code == 400
    assert client.put("/api/profile", headers=w_auth, json={"handle": "ab"}).status_code == 400
    owner_handle = client.get("/api/profile/me", headers=owner_auth).json()["handle"]
    assert client.put("/api/profile", headers=w_auth, json={"handle": owner_handle}).status_code == 409
    # public profile without auth (earnings hidden unless show_earnings)
    r = client.get(f"/api/profiles/{handle}")
    assert r.status_code == 200
    pub = r.json()
    assert pub["is_owner"] is False and isinstance(pub["linked_workers"], int) and pub["linked_workers"] == 1
    assert pub["earnings"]["pending"] == 10.0  # welcome BATCH reward + show_earnings enabled
    # page route served
    assert client.get(f"/profile/{handle}").status_code == 200

    # ratings: only project owner can rate, score validated, duplicate prevented, self-rating blocked
    assert client.post("/api/ratings", headers=other_auth, json={"project_id": pid, "worker_id": wid, "score": 5}).status_code == 403
    assert client.post("/api/ratings", headers=w_auth, json={"project_id": pid, "worker_id": wid, "score": 5}).status_code == 403
    assert client.post("/api/ratings", headers=owner_auth, json={"project_id": pid, "worker_id": wid, "score": 9}).status_code == 400
    r = client.post("/api/ratings", headers=owner_auth, json={
        "project_id": pid, "worker_id": wid, "score": 5, "tags": ["accurate", "fast"], "comment": "Great research"})
    assert r.status_code == 200, r.text
    rated = r.json()
    assert rated["category"] == "research" and rated["score"] == 5
    prof = rated["profile"]
    skill = prof["skills"][0]
    assert skill["reviews"] == 1 and skill["review_score"] == round((4.0 * 3 + 5) / 4, 2)
    assert skill["rating"] > round(5 * 2 / 3, 2)
    assert prof["reviews_received"][0]["score"] == 5 and prof["reviews_received"][0]["comment"] == "Great research"
    assert prof["reviews_received"][0]["rater"] == owner_handle
    assert "accurate" in prof["reviews_received"][0]["tags"]
    assert client.post("/api/ratings", headers=owner_auth, json={"project_id": pid, "worker_id": wid, "score": 4}).status_code == 409
    # self-rating: owner-linked worker on own project
    wid_o, tok_o = _worker("owner-box", ALICE, account_token=owner["account_token"])
    _complete(wid_o, tok_o, "team result")
    r = client.post("/api/ratings", headers=owner_auth, json={"project_id": pid, "worker_id": wid_o, "score": 5})
    assert r.status_code == 403 and "own" in r.json()["detail"].lower()

    # leaderboard by category + overall; invalid category
    lb = client.get("/api/market/leaderboard?category=research").json()
    assert lb["category"] == "research" and any(e["handle"] == handle and e["tasks_done"] == 1 for e in lb["entries"])
    entry = next(e for e in lb["entries"] if e["handle"] == handle)
    assert entry["reviews"] == 1 and entry["top_models"][0]["model_id"] == "qwen3.5-0.8b"
    assert any(e["handle"] == handle for e in client.get("/api/market/leaderboard").json()["entries"])
    assert client.get("/api/market/leaderboard?category=bogus").json()["entries"] == []
    assert all(e["handle"] != handle for e in client.get("/api/market/leaderboard?category=ocr").json()["entries"])

    # private profile hidden from public + leaderboard; owner can still view
    assert client.put("/api/profile", headers=w_auth, json={"visibility": "private"}).status_code == 200
    assert client.get(f"/api/profiles/{handle}").status_code == 404
    assert client.get(f"/api/profiles/{handle}", headers=w_auth).status_code == 200
    assert all(e["handle"] != handle for e in client.get("/api/market/leaderboard").json()["entries"])
