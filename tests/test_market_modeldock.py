"""BatchBay (private projects + invite codes + marketplace + cart/queue) and
ModelDock (chunked registry/upload/download with visibility rules) tests."""
import base64
import hashlib
import json
import os
import shutil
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
DAVE = "5HGjWAeFDfFCWPsjFQdVV2Msvz2XtMktvgocEZcCj68kUMaw"
TMP = Path(tempfile.mkdtemp(prefix="batchdaddy-market-"))
DB = str(TMP / "tracker.db")
MD_DB = str(TMP / "modeldock.db")
MD_DIR = str(TMP / "models")
os.environ["BATCHDADDY_DB"] = DB
os.environ["BATCH_ASSET_ID"] = "1011"
os.environ["BATCH_TREASURY_ADDRESS"] = ALICE
os.environ["BATCHDADDY_ADMIN_TOKEN"] = "test-admin"
os.environ.setdefault("BATCH_ACCOUNT_SECRET", "test-account-secret")
os.environ.setdefault("BATCH_ACCOUNT_SERVICE_TOKEN", "test-service-token")
os.environ["BATCH_INPUT_DIR"] = str(TMP / "inputs")
os.environ["BATCH_PROJECT_UPLOAD_DIR"] = str(TMP / "project_uploads")
os.environ["BATCH_MODELDOCK_DB"] = MD_DB
os.environ["BATCH_MODELDOCK_DIR"] = MD_DIR
os.environ["BATCH_MODELDOCK_CHUNK_SIZE"] = "1024"
os.environ["BATCH_DISABLE_BACKGROUND"] = "1"

import accounts  # noqa: E402
import company  # noqa: E402
import credits  # noqa: E402
import llm  # noqa: E402
import market  # noqa: E402
import modeldock  # noqa: E402
import projects  # noqa: E402
import tracker  # noqa: E402
from tracker import NPUIn, RegisterIn  # noqa: E402

ADMIN = {"X-Admin-Token": "test-admin"}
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
            os.remove(MD_DB + s)
        except FileNotFoundError:
            pass
    shutil.rmtree(MD_DIR, ignore_errors=True)
    tracker.init_db()


def _mk_company(slug="batchdaddy-mainnet", reward=0.25, asset=1011):
    return company.create_company(company.CompanyIn(
        name=slug, slug=slug, asset_id=asset, treasury_address=ALICE, coin_symbol="BATCH",
        coin_decimals=2, reward_task=reward, daily_cap=100, max_job_budget=1000,
    ))


def _account(user_id="1", wallet=ALICE):
    return accounts.upsert_account({"site": "cocoio", "user_id": user_id, "wallet_address": wallet, "email_verified": True})


def _worker(device, address=BOB, caps=None, account_token=""):
    models = [{"id": "qwen3.5-0.8b", "sha256": TEXT_SHA, "quantization": "Q4_0", "backend": "vulkan"}]
    w = tracker.register_worker(RegisterIn(
        device_id=device, device_secret="", device_name=device, npu=NPUIn(chipset="Desktop"),
        payout_address=address, capabilities=caps if caps is not None else ["llm_generate"], app_version="0.3.0",
        platform="linux", device_class="desktop", hardware={"cpu": "x86_64"},
        backends=["vulkan", "cpu"], models=models, account_token=account_token,
    ), require_secret=False)
    return w["worker_id"], w["api_token"]


def _wh(wid, tok):
    return {"X-Worker-Id": wid, "X-Worker-Token": tok}


def _client():
    app = FastAPI()
    tracker.register_routes(app)
    return TestClient(app)


def _plan(title="Test plan"):
    return {
        "version": 1, "title": title, "summary": "test", "company_slug": "batchdaddy-mainnet",
        "inputs": [{"id": "items", "kind": "items", "label": "Items"}],
        "stages": [{"id": "s1", "name": "Summarize", "job_type": "LLM_GENERATE",
                    "input_ref": "items", "instructions": "Do the thing."}],
    }


def _deploy_project(client, auth, title="Test plan", items=None):
    r = client.post("/api/projects", headers=auth, json={"plan": _plan(title), "input_values": {"items": items or ["alpha"]}})
    assert r.status_code == 200, r.text
    p = r.json()
    assert p["stages"][0]["status"] == "running" and p["stages"][0]["job_ids"]
    return p


def test_private_project_invite_codes_membership_and_queue_gating():
    _reset()
    _mk_company()
    owner = _account("1", ALICE)
    other_acc = _account("2", BOB)
    credits.deposit("account", owner["account_id"], 5.0, tx_hash="0xowner")
    credits.deposit("account", other_acc["account_id"], 5.0, tx_hash="0xother")
    client = _client()
    owner_auth = {"X-Account-Token": owner["account_token"]}
    other_auth = {"X-Account-Token": other_acc["account_token"]}

    p1 = _deploy_project(client, owner_auth, "Secret pipeline", ["a"])
    pid = p1["id"]
    job1 = p1["stages"][0]["job_ids"][0]
    assert p1["visibility"] == "private" and p1["join_policy"] == "invite"
    # project job is private and tagged with project_id
    with tracker.connect() as c:
        assert c.execute("SELECT project_id, is_private FROM jobs WHERE job_id=?", (job1,)).fetchone()["project_id"] == pid
    assert client.get(f"/api/jobs/{job1}").status_code == 404

    w1, t1 = _worker("w1", BOB)
    w2, t2 = _worker("w2", CHARLIE)
    w3, t3 = _worker("w3", DAVE)
    # private project is unlisted
    assert all(p["id"] != pid for p in client.get("/api/market/projects").json()["projects"])
    assert [p["id"] for p in client.get("/api/market/projects?mine=1", headers=owner_auth).json()["projects"]] == [pid]
    assert client.get("/api/market/projects", headers=_wh(w1, t1)).json()["projects"] == []
    # non-member cannot see, join, or claim tasks
    assert client.get(f"/api/market/projects/{pid}", headers=_wh(w1, t1)).status_code == 404
    assert tracker.next_task(w1, t1) is None
    r = client.post(f"/api/market/projects/{pid}/join", headers=_wh(w1, t1), json={})
    assert r.status_code == 403 and "invite" in r.json()["detail"].lower()
    r = client.post("/api/worker/queue", headers=_wh(w1, t1), json={"project_id": pid})
    assert r.status_code == 403

    # owner generates invite codes (plaintext shown once; metadata lists omit it)
    r = client.post(f"/api/projects/{pid}/invites", headers=owner_auth, json={"label": "team", "max_uses": 2})
    assert r.status_code == 200, r.text
    code1 = r.json()["invite"]["code"]
    assert code1.startswith("BD-") and len(code1) == 12
    r = client.post(f"/api/projects/{pid}/invites", headers=owner_auth, json={"label": "revoked"})
    revoked_id = r.json()["invite"]["id"]
    r2 = client.post(f"/api/projects/{pid}/invites", headers=owner_auth, json={"label": "expired", "expires_in_s": 60})
    assert r2.status_code == 200
    inv_list = client.get(f"/api/projects/{pid}/invites", headers=owner_auth).json()["invites"]
    assert all("code" not in i for i in inv_list) and "code_hash" not in json.dumps(inv_list)
    assert client.get(f"/api/projects/{pid}/invites", headers=other_auth).status_code == 403
    assert client.delete(f"/api/projects/{pid}/invites/{revoked_id}", headers=owner_auth).json()["revoked"] is True

    # only workers can redeem; invalid code fails
    assert client.post("/api/market/invites/redeem", headers=owner_auth, json={"code": code1}).status_code == 400
    assert client.post("/api/market/invites/redeem", headers=_wh(w1, t1), json={"code": "BD-XXXX-XXXX"}).status_code == 403
    assert client.post("/api/market/invites/redeem", headers=_wh(w1, t1), json={"code": r2.json()["invite"]["code"][:-1] + "Z"}).status_code == 403
    # redeem code -> active member + automatically in the cart/queue
    r = client.post("/api/market/invites/redeem", headers=_wh(w1, t1), json={"code": code1})
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["joined"] is True and body["queued"] is True and body["joined_via"] == "invite"
    assert [q["id"] for q in body["queue"]["queue"]] == [pid]
    # member can view the project and claim its tasks
    assert client.get(f"/api/market/projects/{pid}", headers=_wh(w1, t1)).status_code == 200
    assert [p["id"] for p in client.get("/api/market/projects?mine=1", headers=_wh(w1, t1)).json()["projects"]] == [pid]
    task = tracker.next_task(w1, t1)
    assert task is not None and task["job_id"] == job1
    # max_uses=2: second redeem from w2 succeeds, third (w3) is refused
    assert client.post("/api/market/invites/redeem", headers=_wh(w2, t2), json={"code": code1}).status_code == 200
    r = client.post("/api/market/invites/redeem", headers=_wh(w3, t3), json={"code": code1})
    assert r.status_code == 403 and "maximum uses" in r.json()["detail"]
    # expired / revoked codes are rejected (generate fresh expired by setting field directly)
    with tracker.connect() as c:
        c.execute("UPDATE project_invites SET expires_at=? WHERE label='expired'", (tracker._now() - 10,))
        c.commit()
    exp_code = r2.json()["invite"]["code"]
    assert client.post("/api/market/invites/redeem", headers=_wh(w3, t3), json={"code": exp_code}).status_code == 403

    # owner sees members, approves/removes
    members = client.get(f"/api/projects/{pid}/members", headers=owner_auth).json()["members"]
    assert {m["worker_id"] for m in members if m["status"] == "active"} == {w1, w2}
    assert client.post(f"/api/projects/{pid}/members/{w2}", headers=owner_auth, json={"action": "remove"}).json()["status"] == "revoked"
    assert tracker.next_task(w2, t2) is None  # revoked member cannot claim

    # leaving removes membership + queue entry; former member can't claim
    r = client.delete(f"/api/market/projects/{pid}/join", headers=_wh(w1, t1))
    assert r.status_code == 200 and r.json()["left"] is True
    assert client.get("/api/worker/queue", headers=_wh(w1, t1)).json()["queue"] == []
    assert tracker.next_task(w1, t1) is None
    assert client.get(f"/api/market/projects/{pid}", headers=_wh(w1, t1)).status_code == 404


def test_owner_team_access_public_approval_pool_and_queue_priority():
    _reset()
    _mk_company()
    owner = _account("1", ALICE)
    credits.deposit("account", owner["account_id"], 20.0, tx_hash="0xo")
    client = _client()
    owner_auth = {"X-Account-Token": owner["account_token"]}

    # owner-linked worker is team: can claim private project tasks without invite
    wt, tt = _worker("owner-worker", ALICE, account_token=owner["account_token"])
    p_team = _deploy_project(client, owner_auth, "Own project", ["x"])
    task = tracker.next_task(wt, tt)
    assert task is not None and task["job_id"] == p_team["stages"][0]["job_ids"][0]
    tracker.complete_task(tracker.ResultIn(worker_id=wt, token=tt, job_id=task["job_id"], task_id=task["task_id"], error="stop"))

    # public open project shows in marketplace; add-to-queue auto-joins
    w1, t1 = _worker("w1", BOB)
    p2 = _deploy_project(client, owner_auth, "Public open", ["p2-task"])
    r = client.post(f"/api/projects/{p2['id']}/publish", headers=owner_auth,
                    json={"visibility": "public", "join_policy": "open", "category": "summarization", "tags": "nlp, demo"})
    assert r.status_code == 200, r.text
    pub = r.json()["project"]
    assert pub["visibility"] == "public" and pub["published"] is True and pub["category"] == "summarization"
    assert pub["automation_mode"] == "standing"
    listing = client.get("/api/market/projects").json()["projects"]
    assert any(p["id"] == p2["id"] and p["reward_per_task"] == 0.25 for p in listing)
    assert any(p["id"] == p2["id"] for p in client.get("/api/market/projects?q=public&category=summarization&pool=batchdaddy-mainnet").json()["projects"])
    assert all(p["id"] != p2["id"] for p in client.get("/api/market/projects?q=nope").json()["projects"])
    r = client.post("/api/worker/queue", headers=_wh(w1, t1), json={"project_id": p2["id"]})
    assert r.status_code == 200 and r.json()["queued"] is True
    # reject add to another private project without code
    p_priv = _deploy_project(client, owner_auth, "Private again", ["z"])
    r = client.post("/api/worker/queue", headers=_wh(w1, t1), json={"project_id": p_priv["id"]})
    assert r.status_code == 403

    # public approval project: queue add returns 202 pending; owner approves; then queue works
    p3 = _deploy_project(client, owner_auth, "Needs approval", ["p3-task"])
    client.post(f"/api/projects/{p3['id']}/publish", headers=owner_auth, json={"visibility": "public", "join_policy": "approval"})
    r = client.post("/api/worker/queue", headers=_wh(w1, t1), json={"project_id": p3["id"]})
    assert r.status_code == 202 and r.json()["queued"] is False and r.json()["status"] == "pending"
    q = client.get("/api/worker/queue", headers=_wh(w1, t1)).json()
    assert [x["project_id"] for x in q["pending"]] == [p3["id"]]
    assert all(it["id"] != p3["id"] for it in q["queue"])
    r = client.post(f"/api/projects/{p3['id']}/members/{w1}", headers=owner_auth, json={"action": "approve"})
    assert r.status_code == 200 and r.json()["status"] == "active"
    r = client.post("/api/worker/queue", headers=_wh(w1, t1), json={"project_id": p3["id"]})
    assert r.status_code == 200 and r.json()["queued"] is True

    # pool visibility: only members of the pool company see / can join
    _mk_company("poolco")
    w2, t2 = _worker("w2", CHARLIE)
    company.join_company("poolco", company.CompanyJoinIn(worker_id=w2, token=t2, payout_address=CHARLIE))
    p4 = _deploy_project(client, owner_auth, "Pool project", ["p4-task"])
    client.post(f"/api/projects/{p4['id']}/publish", headers=owner_auth, json={"visibility": "pool", "join_policy": "open", "pool_slug": "poolco"})
    assert any(p["id"] == p4["id"] for p in client.get("/api/market/projects", headers=_wh(w2, t2)).json()["projects"])
    assert all(p["id"] != p4["id"] for p in client.get("/api/market/projects", headers=_wh(w1, t1)).json()["projects"])
    r = client.post(f"/api/worker/queue", headers=_wh(w1, t1), json={"project_id": p4["id"]})
    assert r.status_code == 403 and "poolco" in r.json()["detail"]
    r = client.post("/api/worker/queue", headers=_wh(w2, t2), json={"project_id": p4["id"]})
    assert r.status_code == 200 and r.json()["queued"] is True
    pools = client.get("/api/market/pools").json()["pools"]
    assert any(p["slug"] == "poolco" and p["workers_active"] == 1 for p in pools)

    # queue reorder + priority in next_task (w1 queue currently [p2, p3]; reorder to [p3, p2])
    r = client.put("/api/worker/queue", headers=_wh(w1, t1), json={"project_ids": [p3["id"], p2["id"]]})
    assert r.status_code == 200
    order = [x["id"] for x in client.get("/api/worker/queue", headers=_wh(w1, t1)).json()["queue"]]
    assert order == [p3["id"], p2["id"]]
    task = tracker.next_task(w1, t1)
    assert task is not None and task["job_id"] == p3["stages"][0]["job_ids"][0]
    # remove from queue
    r = client.delete(f"/api/worker/queue/{p2['id']}", headers=_wh(w1, t1))
    assert r.status_code == 200 and [x["id"] for x in r.json()["queue"]["queue"]] == [p3["id"]]

    # unpublish hides it from the marketplace
    r = client.post(f"/api/projects/{p3['id']}/unpublish", headers=owner_auth)
    assert r.status_code == 200 and r.json()["project"]["visibility"] == "private"
    assert all(p["id"] != p3["id"] for p in client.get("/api/market/projects").json()["projects"])


def _gguf_bytes(seed: int = 1, length: int = 3000) -> bytes:
    body = bytes(((i * 37 + seed * 101) % 251) for i in range(length - 4))
    return b"GGUF" + body


def _modeldock_upload(client, headers, payload, data, bad_chunk=None):
    r = client.post("/api/modeldock/versions", headers=headers, json=payload)
    assert r.status_code == 200, r.text
    made = r.json()
    up = made["uploads"][0]
    for i in range(up["chunks_total"]):
        chunk = data[i * up["chunk_size"]:(i + 1) * up["chunk_size"]]
        if bad_chunk is not None and i == 0:
            chunk = bad_chunk[:len(chunk)].ljust(len(chunk), b"\x00")
        rr = client.put(f"/api/modeldock/uploads/{up['upload_id']}/chunks/{i}", headers=headers,
                        content=chunk)
        assert rr.status_code == 200, rr.text
    done = client.post(f"/api/modeldock/uploads/{up['upload_id']}/complete", headers=headers)
    return made, done


def test_modeldock_upload_publish_visibility_and_download():
    _reset()
    _mk_company()
    _mk_company("poolco")
    owner = _account("1", ALICE)
    other = _account("2", BOB)
    client = _client()
    # company token identity (use a fresh company so we have its admin token)
    made = _mk_company("compco")
    comp_headers = {"X-Company-Token": made["admin_token"], "X-Company-Slug": "compco"}
    acct_headers = {"X-Account-Token": owner["account_token"]}
    other_headers = {"X-Account-Token": other["account_token"]}

    # ── public account model: chunked upload, verification, publish, download
    data = _gguf_bytes(1, 3000)
    sha = hashlib.sha256(data).hexdigest()
    payload = {"name": "Tiny Public", "model_id": "tiny-public", "version": "1.0.0", "description": "test model",
               "license": "Apache-2.0", "base_model": "qwen3.5-0.8b", "visibility": "public",
               "files": [{"name": "tiny.gguf", "role": "text_model", "size": len(data), "sha256": sha}]}
    assert client.post("/api/modeldock/versions", json=payload).status_code == 401
    assert client.post("/api/modeldock/versions", headers={"X-Account-Token": "bad"}, json=payload).status_code == 403
    # wrong chunk size rejected
    r = client.post("/api/modeldock/versions", headers=acct_headers, json=payload)
    assert r.status_code == 200, r.text
    made = r.json()
    assert made["uploads"][0]["chunk_size"] == 1024 and made["uploads"][0]["chunks_total"] == 3
    vid, up = made["version_id"], made["uploads"][0]
    assert client.put(f"/api/modeldock/uploads/{up['upload_id']}/chunks/0", headers=acct_headers, content=b"short").status_code == 400
    # another account cannot upload into this upload
    assert client.put(f"/api/modeldock/uploads/{up['upload_id']}/chunks/0", headers=other_headers, content=data[:1024]).status_code == 403
    for i in range(3):
        chunk = data[i * 1024:(i + 1) * 1024]
        rr = client.put(f"/api/modeldock/uploads/{up['upload_id']}/chunks/{i}", headers=acct_headers, content=chunk)
        assert rr.status_code == 200, rr.text
    st = client.get(f"/api/modeldock/uploads/{up['upload_id']}", headers=acct_headers).json()
    assert st["received_count"] == 3 and st["done"] if "done" in st else st["received_count"] == 3
    # cannot publish before complete
    assert client.post(f"/api/modeldock/versions/{vid}/publish", headers=acct_headers).status_code == 400
    done = client.post(f"/api/modeldock/uploads/{up['upload_id']}/complete", headers=acct_headers)
    assert done.status_code == 200, done.text
    assert done.json()["sha256"] == sha and done.json()["version_ready"] is True
    pub = client.post(f"/api/modeldock/versions/{vid}/publish", headers=acct_headers)
    assert pub.status_code == 200, pub.text
    manifest = pub.json()["manifest"]
    assert manifest["version"] == 2 and manifest["files"][0]["sha256"] == sha and manifest["encryption"] is None
    # public catalog + download without auth and with worker auth
    lst = client.get("/api/modeldock/models").json()["models"]
    item = next(m for m in lst if m["id"] == "tiny-public")
    assert item["latest_version"] == "1.0.0" and item["size_bytes"] == len(data) and item["downloads"] == 0
    url = item["files"][0]["download_url"]
    d = client.get(url)
    assert d.status_code == 200 and d.content == data
    w_in, t_in = _worker("w-in", BOB)
    company.join_company("compco", company.CompanyJoinIn(worker_id=w_in, token=t_in, payout_address=BOB))
    assert client.get(url, headers=_wh(w_in, t_in)).content == data
    assert next(m for m in client.get("/api/modeldock/models").json()["models"] if m["id"] == "tiny-public")["downloads"] == 2
    detail = client.get("/api/modeldock/models/tiny-public").json()
    assert detail["versions_detail"][0]["manifest"]["files"][0]["sha256"] == sha

    # ── private account model: hidden from catalog, owner only
    data2 = _gguf_bytes(2, 2000)
    sha2 = hashlib.sha256(data2).hexdigest()
    p_priv = {"name": "Tiny Private", "model_id": "tiny-private", "version": "1.0.0", "visibility": "private",
              "files": [{"name": "priv.gguf", "role": "text_model", "size": len(data2), "sha256": sha2}]}
    made2, done2 = _modeldock_upload(client, acct_headers, p_priv, data2)
    assert done2.status_code == 200, done2.text
    vid2 = made2["version_id"]
    assert client.post(f"/api/modeldock/versions/{vid2}/publish", headers=acct_headers).status_code == 200
    assert client.post(f"/api/modeldock/versions/{vid2}/publish", headers=other_headers).status_code == 403
    assert all(m["id"] != "tiny-private" for m in client.get("/api/modeldock/models").json()["models"])
    assert all(m["id"] != "tiny-private" for m in client.get("/api/modeldock/models", headers=other_headers).json()["models"])
    mine = client.get("/api/modeldock/models", headers=acct_headers).json()["models"]
    priv_item = next(m for m in mine if m["id"] == "tiny-private")
    assert client.get(priv_item["files"][0]["download_url"]).status_code == 404
    assert client.get(priv_item["files"][0]["download_url"], headers=other_headers).status_code == 404
    assert client.get(priv_item["files"][0]["download_url"], headers=acct_headers).content == data2

    # ── pool model by company token: only company pool workers + company token
    data3 = _gguf_bytes(3, 2500)
    sha3 = hashlib.sha256(data3).hexdigest()
    p_pool = {"name": "Comp Pool Model", "model_id": "comp-pool", "version": "0.1.0", "visibility": "pool",
              "files": [{"name": "pool.gguf", "role": "text_model", "size": len(data3), "sha256": sha3}]}
    made3, done3 = _modeldock_upload(client, comp_headers, p_pool, data3)
    assert done3.status_code == 200, done3.text
    assert client.post(f"/api/modeldock/versions/{made3['version_id']}/publish", headers=comp_headers).status_code == 200
    assert all(m["id"] != "comp-pool" for m in client.get("/api/modeldock/models").json()["models"])
    assert all(m["id"] != "comp-pool" for m in client.get("/api/modeldock/models", headers=acct_headers).json()["models"])
    # company token sees it; member worker of compco sees it; non-member worker does not
    cm = next(m for m in client.get("/api/modeldock/models", headers=comp_headers).json()["models"] if m["id"] == "comp-pool")
    assert cm["company_slug"] == "compco" and cm["visibility"] == "pool"
    wm, tm = _worker("w-member", CHARLIE)
    company.join_company("compco", company.CompanyJoinIn(worker_id=wm, token=tm, payout_address=CHARLIE))
    wout, tout = _worker("w-out", DAVE)
    assert any(m["id"] == "comp-pool" for m in client.get("/api/modeldock/models", headers=_wh(wm, tm)).json()["models"])
    assert all(m["id"] != "comp-pool" for m in client.get("/api/modeldock/models", headers=_wh(wout, tout)).json()["models"])
    url3 = cm["files"][0]["download_url"]
    assert client.get(url3, headers=_wh(wm, tm)).content == data3
    assert client.get(url3, headers=comp_headers).content == data3
    assert client.get(url3, headers=_wh(wout, tout)).status_code == 404
    assert client.get(url3).status_code == 404
    # account identity cannot create pool models
    r = client.post("/api/modeldock/versions", headers=acct_headers, json=dict(p_pool, model_id="pool-denied"))
    assert r.status_code == 403

    # ── verification failures: sha mismatch and non-GGUF magic
    data4 = _gguf_bytes(4, 1500)
    sha4 = hashlib.sha256(data4).hexdigest()
    bad_sha = {"name": "Bad SHA", "model_id": "bad-sha", "version": "1.0.0", "visibility": "public",
               "files": [{"name": "bad.gguf", "role": "text_model", "size": len(data4), "sha256": "0" * 64}]}
    _, done_bad = _modeldock_upload(client, acct_headers, bad_sha, data4)
    assert done_bad.status_code == 400 and "sha256 mismatch" in done_bad.json()["detail"]
    not_gguf = b"NOPE" + data4[4:]
    sha_not = hashlib.sha256(not_gguf).hexdigest()
    bad_magic = {"name": "Not GGUF", "model_id": "bad-magic", "version": "1.0.0", "visibility": "public",
                 "files": [{"name": "not.gguf", "role": "text_model", "size": len(not_gguf), "sha256": sha_not}]}
    _, done_magic = _modeldock_upload(client, acct_headers, bad_magic, not_gguf)
    assert done_magic.status_code == 400 and "GGUF" in done_magic.json()["detail"]
    # schema validation: must be .gguf, exactly one text_model, duplicate version rejected
    bad_ext = dict(p_priv, model_id="bad-ext", files=[{"name": "weights.bin", "role": "text_model", "size": 10, "sha256": "a" * 64}])
    assert client.post("/api/modeldock/versions", headers=acct_headers, json=bad_ext).status_code == 400
    dup = dict(p_priv, files=[{"name": "x.gguf", "role": "text_model", "size": 10, "sha256": "a" * 64}])
    assert client.post("/api/modeldock/versions", headers=acct_headers, json=dup).status_code == 409
