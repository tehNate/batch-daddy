"""Account registry, signed account tokens, per-account job completions and
on-chain completion queue for BatchDaddy.

The website accounts live in cocoio.cc / companycoin.org MySQL databases.
Those sites upsert the account + auto-provisioned BATCH wallet here with the
service token.  The tracker stores only the public wallet address and reward /
completion index; spending keys stay on the websites and chain keys stay on
the host that runs the chain recorder / payout agent.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import time
from datetime import datetime, timezone
from typing import Any, Optional

from fastapi import Body, HTTPException, Request

SITES = ("cocoio", "companycoin")


def _now() -> float:
    return time.time()


def _iso(ts: Optional[float] = None) -> str:
    return datetime.fromtimestamp(ts or _now(), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _b64e(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64d(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def _secret() -> str:
    return (os.environ.get("BATCH_ACCOUNT_SECRET")
            or os.environ.get("BATCHDADDY_ADMIN_TOKEN")
            or "batchdaddy-dev-account-secret")


def _service_token() -> str:
    return (os.environ.get("BATCH_ACCOUNT_SERVICE_TOKEN")
            or os.environ.get("BATCHDADDY_ADMIN_TOKEN")
            or "")


def check_service_token(token: str) -> bool:
    expected = _service_token()
    return bool(expected) and hmac.compare_digest(str(token or ""), expected)


def _has_col(c, table: str, col: str) -> bool:
    return any(r[1] == col for r in c.execute(f"PRAGMA table_info({table})").fetchall())


def ensure_schema(c) -> None:
    c.executescript(
        """
        CREATE TABLE IF NOT EXISTS accounts (
          account_id TEXT PRIMARY KEY,
          site TEXT NOT NULL,
          user_id TEXT NOT NULL,
          wallet_address TEXT NOT NULL UNIQUE,
          email_verified INTEGER NOT NULL DEFAULT 0,
          created_at REAL NOT NULL,
          updated_at REAL NOT NULL,
          UNIQUE(site, user_id)
        );
        CREATE TABLE IF NOT EXISTS job_completions (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          job_id TEXT NOT NULL,
          account_id TEXT NOT NULL,
          worker_id TEXT DEFAULT '',
          task_id TEXT DEFAULT '',
          wallet_address TEXT DEFAULT '',
          result_sha256 TEXT DEFAULT '',
          model_id TEXT DEFAULT '',
          backend TEXT DEFAULT '',
          platform TEXT DEFAULT '',
          gpu_name TEXT DEFAULT '',
          reward_amount REAL NOT NULL DEFAULT 0,
          reward_ledger_id INTEGER,
          verified_at REAL NOT NULL,
          chain_coin_id INTEGER,
          chain_row_index INTEGER,
          chain_tx_hash TEXT,
          chain_block TEXT,
          chain_recorded_at REAL,
          UNIQUE(job_id, account_id)
        );
        CREATE INDEX IF NOT EXISTS idx_job_completions_job ON job_completions(job_id);
        CREATE INDEX IF NOT EXISTS idx_job_completions_account ON job_completions(account_id);
        """
    )
    for table, col, ddl in [
        ("workers", "account_id", "TEXT DEFAULT ''"),
        ("tasks", "account_id", "TEXT DEFAULT ''"),
        ("reward_ledger", "account_id", "TEXT DEFAULT ''"),
        ("reward_ledger", "idempotency_key", "TEXT"),
        ("reward_ledger", "source", "TEXT DEFAULT ''"),
    ]:
        if not _has_col(c, table, col):
            c.execute(f"ALTER TABLE {table} ADD COLUMN {col} {ddl}")
    c.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_reward_idempotency "
        "ON reward_ledger(idempotency_key) WHERE idempotency_key IS NOT NULL"
    )
    c.commit()


def get_setting(key: str) -> Optional[str]:
    import tracker
    with tracker.connect() as c:
        row = c.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
        return row["value"] if row else None


def set_setting(key: str, value: str) -> None:
    import tracker
    with tracker.connect() as c:
        c.execute(
            "INSERT INTO settings (key, value) VALUES (?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, str(value)),
        )
        c.commit()


def account_id_for(site: str, user_id: str) -> str:
    return f"{site}:{user_id}"


def sign_account_token(account: dict[str, Any], ttl_s: int = 10 * 365 * 24 * 3600) -> str:
    now = int(_now())
    payload = {
        "v": 1,
        "account_id": account["account_id"],
        "site": account["site"],
        "user_id": account["user_id"],
        "wallet": account["wallet_address"],
        "iat": now,
        "exp": now + int(ttl_s),
    }
    p_b64 = _b64e(json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8"))
    sig = hmac.new(_secret().encode("utf-8"), p_b64.encode("ascii"), hashlib.sha256).digest()
    return p_b64 + "." + _b64e(sig)


def verify_account_token(token: str) -> dict[str, Any]:
    token = str(token or "").strip()
    if "." not in token:
        raise ValueError("Invalid account token")
    p_b64, sig_b64 = token.split(".", 1)
    expected = hmac.new(_secret().encode("utf-8"), p_b64.encode("ascii"), hashlib.sha256).digest()
    try:
        got = _b64d(sig_b64)
    except Exception as exc:
        raise ValueError("Invalid account token") from exc
    if not hmac.compare_digest(expected, got):
        raise ValueError("Invalid account token signature")
    try:
        payload = json.loads(_b64d(p_b64).decode("utf-8"))
    except Exception as exc:
        raise ValueError("Invalid account token payload") from exc
    if payload.get("v") != 1 or not payload.get("account_id") or not payload.get("wallet"):
        raise ValueError("Invalid account token payload")
    if int(payload.get("exp") or 0) < int(_now()):
        raise ValueError("Account token expired")
    return payload


def _row_dict(row) -> Optional[dict[str, Any]]:
    if not row:
        return None
    return dict(row)


def upsert_account(payload: dict[str, Any]) -> dict[str, Any]:
    """Create/refresh an account from a website and ensure its 10 BATCH
    welcome reward exists exactly once."""
    import tracker

    site = str(payload.get("site") or "").strip().lower()
    user_id = str(payload.get("user_id") or "").strip()
    wallet = str(payload.get("wallet_address") or "").strip()
    if site not in SITES:
        raise ValueError("site must be cocoio or companycoin")
    if not user_id or len(user_id) > 80:
        raise ValueError("user_id required")
    if not tracker.valid_ss58(wallet):
        raise ValueError("Invalid SS58 wallet_address (prefix 42)")
    account_id = account_id_for(site, user_id)
    now = _now()
    with tracker.connect() as c:
        existing = c.execute("SELECT * FROM accounts WHERE account_id=?", (account_id,)).fetchone()
        conflict = c.execute(
            "SELECT account_id FROM accounts WHERE wallet_address=? AND account_id<>?",
            (wallet, account_id),
        ).fetchone()
        if conflict:
            raise ValueError("wallet_address already belongs to another account")
        if existing:
            c.execute(
                "UPDATE accounts SET wallet_address=?, email_verified=?, updated_at=? WHERE account_id=?",
                (wallet, 1 if payload.get("email_verified") else 0, now, account_id),
            )
        else:
            c.execute(
                """INSERT INTO accounts (account_id, site, user_id, wallet_address, email_verified, created_at, updated_at)
                   VALUES (?,?,?,?,?,?,?)""",
                (account_id, site, user_id, wallet, 1 if payload.get("email_verified") else 0, now, now),
            )
        reward = _ensure_welcome_reward(c, account_id, wallet)
        row = c.execute("SELECT * FROM accounts WHERE account_id=?", (account_id,)).fetchone()
        c.commit()
    account = dict(row)
    account["account_token"] = sign_account_token(account)
    account["welcome_reward"] = reward
    return account


def _welcome_config() -> tuple[float, str, int]:
    amount = float(os.environ.get("BATCH_WELCOME_AMOUNT", "10.0"))
    slug = os.environ.get("BATCH_WELCOME_COMPANY", "batchdaddy-mainnet")
    asset = int(os.environ.get("BATCH_WELCOME_ASSET_ID", "1011"))
    return amount, slug, asset


def _ensure_welcome_reward(c, account_id: str, wallet: str) -> dict[str, Any]:
    amount, slug, default_asset = _welcome_config()
    key = f"welcome:{account_id}"
    existing = c.execute("SELECT * FROM reward_ledger WHERE idempotency_key=?", (key,)).fetchone()
    if existing:
        return {"id": existing["id"], "amount": float(existing["amount"]), "status": existing["status"],
                "kind": existing["kind"], "tx_hash": existing["tx_hash"], "payout_id": existing["payout_id"]}
    comp = c.execute("SELECT * FROM companies WHERE slug=?", (slug,)).fetchone()
    if not comp:
        return {"id": None, "amount": amount, "status": "unconfigured", "kind": "welcome",
                "note": f"company {slug} missing"}
    asset_id = int(comp["asset_id"] or default_asset)
    cur = c.execute(
        """INSERT OR IGNORE INTO reward_ledger
           (worker_id, payout_address, kind, amount, job_id, task_id, status, created_at,
            company_id, asset_id, weight, account_id, idempotency_key, source)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (f"account:{account_id}", wallet, "welcome", amount, None, None, "pending", _iso(),
         comp["company_id"], asset_id, 1.0, account_id, key, "welcome"),
    )
    row = c.execute("SELECT * FROM reward_ledger WHERE idempotency_key=?", (key,)).fetchone()
    return {"id": row["id"] if row else None, "amount": float(row["amount"]) if row else amount,
            "status": row["status"] if row else "pending", "kind": "welcome",
            "tx_hash": row["tx_hash"] if row else None, "payout_id": row["payout_id"] if row else None}


def get_account(account_id: str) -> Optional[dict[str, Any]]:
    import tracker
    with tracker.connect() as c:
        row = c.execute("SELECT * FROM accounts WHERE account_id=?", (account_id,)).fetchone()
        if not row:
            return None
        out = dict(row)
        rewards = c.execute(
            "SELECT id, kind, amount, status, tx_hash, payout_id, created_at FROM reward_ledger WHERE account_id=? ORDER BY id",
            (account_id,),
        ).fetchall()
        out["rewards"] = [dict(r) for r in rewards]
        comps = c.execute(
            "SELECT job_id, verified_at, reward_amount, chain_coin_id, chain_row_index, chain_tx_hash, model_id, backend "
            "FROM job_completions WHERE account_id=? ORDER BY id", (account_id,),
        ).fetchall()
        out["completions"] = [dict(r) for r in comps]
        return out


def link_worker_account(c, worker_row, account_token: str = "") -> Optional[dict[str, Any]]:
    """Link a worker to an account by signed account token or by its unique
    payout address. Returns the account row if linked."""
    worker_id = worker_row["worker_id"]
    payout = (worker_row["payout_address"] or "").strip()
    account = None
    if account_token:
        payload = verify_account_token(account_token)
        account = c.execute("SELECT * FROM accounts WHERE account_id=?", (payload["account_id"],)).fetchone()
        if not account:
            raise ValueError("Account token references unknown account")
        if str(payload.get("wallet") or "") != account["wallet_address"]:
            raise ValueError("Account token wallet mismatch")
        if payout and payout != account["wallet_address"]:
            raise ValueError("Worker payout_address does not match account wallet")
        if not payout:
            c.execute("UPDATE workers SET payout_address=? WHERE worker_id=?", (account["wallet_address"], worker_id))
    if not account and payout:
        account = c.execute("SELECT * FROM accounts WHERE wallet_address=?", (payout,)).fetchone()
    if account:
        c.execute(
            "UPDATE workers SET account_id=?, payout_address=COALESCE(NULLIF(payout_address,''), ?) WHERE worker_id=?",
            (account["account_id"], account["wallet_address"], worker_id),
        )
    return dict(account) if account else None


def record_job_completion(
    c,
    job_row,
    task_row,
    worker_row,
    result_sha256: str,
    meta: Optional[dict[str, Any]] = None,
    reward_amount: float = 0.0,
) -> dict[str, Any]:
    """Idempotently record the first verified completion of a job by an account.
    If ``reward_amount > 0`` the reward ledger entry is written exactly once."""
    if not worker_row:
        return {"recorded": False, "already_completed": False}
    account_id = ""
    try:
        account_id = worker_row["account_id"] or ""
    except Exception:
        account_id = ""
    wallet = (worker_row["payout_address"] or "").strip()
    if not account_id and wallet:
        acc = c.execute("SELECT account_id FROM accounts WHERE wallet_address=?", (wallet,)).fetchone()
        if acc:
            account_id = acc["account_id"]
            c.execute("UPDATE workers SET account_id=? WHERE worker_id=?", (account_id, worker_row["worker_id"]))
    if not account_id:
        return {"recorded": False, "already_completed": False, "note": "worker not linked to an account"}
    account = c.execute("SELECT * FROM accounts WHERE account_id=?", (account_id,)).fetchone()
    if not account:
        return {"recorded": False, "already_completed": False}
    wallet = account["wallet_address"]
    meta = meta or {}
    now = _now()
    cur = c.execute(
        """INSERT OR IGNORE INTO job_completions
           (job_id, account_id, worker_id, task_id, wallet_address, result_sha256,
            model_id, backend, platform, gpu_name, reward_amount, verified_at)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
        (
            job_row["job_id"], account_id, worker_row["worker_id"], task_row["task_id"],
            wallet, result_sha256 or "", str(meta.get("model_id") or job_row["model_id"] or ""),
            str(meta.get("backend") or ""), str(meta.get("platform") or ""), str(meta.get("gpu_name") or ""),
            float(reward_amount or 0), now,
        ),
    )
    created = cur.rowcount > 0
    completion = c.execute(
        "SELECT * FROM job_completions WHERE job_id=? AND account_id=?", (job_row["job_id"], account_id),
    ).fetchone()
    reward_ledger_id = None
    if created and reward_amount and float(reward_amount) > 0:
        key = f"job:{job_row['job_id']}:{account_id}"
        comp_id = job_row["company_id"] if "company_id" in job_row.keys() else None
        asset_id = job_row["reward_asset_id"] if "reward_asset_id" in job_row.keys() else None
        if not asset_id:
            comp = c.execute("SELECT asset_id FROM companies WHERE company_id=?", (comp_id,)).fetchone() if comp_id else None
            asset_id = comp["asset_id"] if comp else None
        c.execute(
            """INSERT OR IGNORE INTO reward_ledger
               (worker_id, payout_address, kind, amount, job_id, task_id, status, created_at,
                company_id, asset_id, weight, account_id, idempotency_key, source)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (worker_row["worker_id"], wallet, "job_completion", float(reward_amount), job_row["job_id"],
             task_row["task_id"], "pending", _iso(), comp_id, asset_id, 1.0, account_id, key, "job_completion"),
        )
        rew = c.execute("SELECT id FROM reward_ledger WHERE idempotency_key=?", (key,)).fetchone()
        if rew:
            reward_ledger_id = rew["id"]
            c.execute(
                "UPDATE job_completions SET reward_ledger_id=? WHERE id=?",
                (reward_ledger_id, completion["id"]),
            )
    return {
        "recorded": bool(created),
        "already_completed": not bool(created),
        "account_id": account_id,
        "completion_id": completion["id"] if completion else None,
        "reward_amount": float(completion["reward_amount"]) if completion and created else 0.0,
        "reward_ledger_id": reward_ledger_id,
    }


def list_job_completions(job_id: str, include_private: bool = False) -> list[dict[str, Any]]:
    import tracker
    with tracker.connect() as c:
        rows = c.execute(
            "SELECT * FROM job_completions WHERE job_id=? ORDER BY id", (job_id,),
        ).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            if include_private:
                d["wallet_address"] = r["wallet_address"]
                d["worker_id"] = r["worker_id"]
                d["task_id"] = r["task_id"]
            else:
                d.pop("wallet_address", None)
                d.pop("worker_id", None)
                d.pop("task_id", None)
            out.append(d)
        return out


def _public_account(account: dict[str, Any]) -> dict[str, Any]:
    out = {
        "account_id": account["account_id"],
        "site": account["site"],
        "user_id": account["user_id"],
        "wallet_address": account["wallet_address"],
        "created_at": account["created_at"],
        "updated_at": account["updated_at"],
    }
    if account.get("rewards") is not None:
        out["rewards"] = account["rewards"]
    if account.get("completions") is not None:
        out["completions"] = account["completions"]
    return out


# ─── On-chain completion queue ────────────────────────────────────

def pending_chain_completions(limit: int = 100) -> dict[str, Any]:
    import tracker
    limit = max(1, min(int(limit or 100), 500))
    with tracker.connect() as c:
        coin = c.execute("SELECT value FROM settings WHERE key='job_completion_coin_id'").fetchone()
        rows = c.execute(
            """SELECT jc.id, jc.job_id, j.job_type, jc.account_id, jc.worker_id, jc.task_id,
                      jc.wallet_address, jc.result_sha256, jc.model_id, jc.backend,
                      jc.platform, jc.gpu_name, jc.reward_amount, jc.verified_at,
                      a.site, a.email_verified
               FROM job_completions jc
               LEFT JOIN accounts a ON a.account_id=jc.account_id
               LEFT JOIN jobs j ON j.job_id=jc.job_id
               WHERE jc.chain_recorded_at IS NULL
               ORDER BY jc.id ASC LIMIT ?""",
            (limit,),
        ).fetchall()
    return {
        "coin_id": int(coin["value"]) if coin and coin["value"] else None,
        "completions": [dict(r) for r in rows],
    }


def mark_chain_recorded(entries: list[dict[str, Any]]) -> dict[str, Any]:
    import tracker
    if not isinstance(entries, list):
        raise ValueError("entries[] required")
    now = _now()
    updated = 0
    with tracker.connect() as c:
        for e in entries:
            cid = int(e.get("completion_id") or e.get("id") or 0)
            if not cid:
                continue
            cur = c.execute(
                """UPDATE job_completions
                   SET chain_coin_id=?, chain_row_index=?, chain_tx_hash=?, chain_block=?, chain_recorded_at=?
                   WHERE id=? AND chain_recorded_at IS NULL""",
                (int(e.get("coin_id") or e.get("chain_coin_id") or 0),
                 int(e.get("row_index") if e.get("row_index") is not None else e.get("chain_row_index", 0)),
                 str(e.get("tx_hash") or e.get("chain_tx_hash") or ""),
                 str(e.get("block") or e.get("chain_block") or ""),
                 now, cid),
            )
            updated += max(0, cur.rowcount)
        if entries and entries[0].get("coin_id"):
            c.execute(
                "INSERT INTO settings (key, value) VALUES ('job_completion_coin_id', ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (str(entries[0]["coin_id"]),),
            )
        c.commit()
    return {"ok": True, "updated": updated}


def prepare_account_rewards_payout() -> dict[str, Any]:
    """Prepare one BATCH payout batch containing only account rewards
    (welcome bonus + once-per-account job completions) that are still pending."""
    import tracker
    slug = os.environ.get("BATCH_WELCOME_COMPANY", "batchdaddy-mainnet")
    batch_id = tracker.uuid.uuid4().hex[:12]
    now = tracker._iso()
    with tracker.connect() as c:
        comp = c.execute("SELECT * FROM companies WHERE slug=?", (slug,)).fetchone()
        if not comp:
            raise ValueError(f"company {slug} not found")
        pending = c.execute(
            """SELECT * FROM reward_ledger
               WHERE company_id=? AND status='pending' AND kind IN ('welcome','job_completion')
                 AND payout_address IS NOT NULL AND payout_address != ''
               ORDER BY id""",
            (comp["company_id"],),
        ).fetchall()
        if not pending:
            return {"batch_id": None, "asset_id": comp["asset_id"], "coin_decimals": comp["coin_decimals"],
                    "network": comp["network"], "total": 0, "count": 0, "payments": []}
        payments: dict[str, dict[str, Any]] = {}
        for r in pending:
            p = payments.setdefault(r["payout_address"], {"address": r["payout_address"], "amount": 0.0, "workers": []})
            p["amount"] = round(p["amount"] + float(r["amount"]), 4)
            if r["worker_id"] not in p["workers"]:
                p["workers"].append(r["worker_id"])
            c.execute("UPDATE reward_ledger SET status='prepared', payout_id=? WHERE id=?", (batch_id, r["id"]))
        for addr, p in payments.items():
            c.execute(
                "INSERT OR REPLACE INTO payout_items (payout_id, address, amount, status, updated_at) VALUES (?,?,?,?,?)",
                (batch_id, addr, p["amount"], "prepared", now),
            )
        total = round(sum(p["amount"] for p in payments.values()), 4)
        c.execute(
            """INSERT INTO payouts (payout_id, created_at, total, count, status, company_id, asset_id, network)
               VALUES (?,?,?,?,?,?,?,?)""",
            (batch_id, now, total, len(payments), "prepared", comp["company_id"], comp["asset_id"], comp["network"]),
        )
        c.commit()
        return {"batch_id": batch_id, "asset_id": comp["asset_id"], "coin_decimals": comp["coin_decimals"],
                "network": comp["network"], "total": total, "count": len(payments),
                "payments": list(payments.values())}


def register_routes(app, connect, admin_check, valid_ss58) -> None:
    """REST routes for website account sync, account lookup and chain queue."""

    def _service_allowed(request: Request) -> bool:
        token = request.headers.get("x-service-token") or request.headers.get("authorization", "").removeprefix("Bearer ").strip()
        if check_service_token(token):
            return True
        return admin_check(request)

    @app.post("/api/accounts/upsert")
    def api_account_upsert(request: Request, payload: dict = Body(...)):
        if not _service_allowed(request):
            raise HTTPException(status_code=403, detail="Service token required")
        try:
            return upsert_account(payload)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))

    @app.post("/api/accounts/chat-token")
    def api_account_chat_token(request: Request, payload: dict = Body(...)):
        """Service-only: mint a short-lived account token for batch.cocoio.cc chat SSO."""
        if not _service_allowed(request):
            raise HTTPException(status_code=403, detail="Service token required")
        site = str(payload.get("site") or "").strip().lower()
        user_id = str(payload.get("user_id") or "").strip()
        try:
            ttl = max(30, min(int(payload.get("ttl_s") or 300), 900))
        except (TypeError, ValueError):
            ttl = 300
        if site not in SITES or not user_id:
            raise HTTPException(status_code=400, detail="site and user_id required")
        account_id = account_id_for(site, user_id)
        acc = get_account(account_id)
        if not acc:
            raise HTTPException(status_code=404, detail="Account is not linked to BatchDaddy yet")
        import tracker
        with tracker.connect() as c:
            row = c.execute("SELECT * FROM accounts WHERE account_id=?", (account_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Account not found")
        token = sign_account_token(dict(row), ttl_s=ttl)
        return {
            "account_token": token,
            "account_id": account_id,
            "wallet_address": row["wallet_address"],
            "expires_in": ttl,
        }

    @app.get("/api/accounts/{account_id}")
    def api_account_get(request: Request, account_id: str):
        token = request.headers.get("x-account-token") or request.headers.get("authorization", "").removeprefix("Bearer ").strip()
        allowed = admin_check(request)
        if not allowed and token:
            try:
                payload = verify_account_token(token)
                allowed = payload.get("account_id") == account_id
            except ValueError:
                allowed = False
        if not allowed:
            raise HTTPException(status_code=403, detail="Account token or admin token required")
        acc = get_account(account_id)
        if not acc:
            raise HTTPException(status_code=404, detail="Account not found")
        return _public_account(acc)

    @app.get("/api/accounts/{account_id}/completions")
    def api_account_completions(request: Request, account_id: str):
        token = request.headers.get("x-account-token") or request.headers.get("authorization", "").removeprefix("Bearer ").strip()
        allowed = admin_check(request)
        if not allowed and token:
            try:
                payload = verify_account_token(token)
                allowed = payload.get("account_id") == account_id
            except ValueError:
                allowed = False
        if not allowed:
            raise HTTPException(status_code=403, detail="Account token or admin token required")
        acc = get_account(account_id)
        if not acc:
            raise HTTPException(status_code=404, detail="Account not found")
        return {"account_id": account_id, "completions": acc["completions"]}

    @app.get("/api/jobs/{job_id}/completions")
    def api_job_completions(request: Request, job_id: str):
        private = admin_check(request)
        return {"job_id": job_id, "completions": list_job_completions(job_id, include_private=private)}

    @app.get("/api/tracker/chain-records/pending")
    def api_chain_pending(request: Request, limit: int = 100):
        if not admin_check(request):
            raise HTTPException(status_code=403, detail="Admin token required")
        return pending_chain_completions(limit)

    @app.post("/api/tracker/chain-records/mark")
    def api_chain_mark(request: Request, payload: dict = Body(...)):
        if not admin_check(request):
            raise HTTPException(status_code=403, detail="Admin token required")
        try:
            return mark_chain_recorded(payload.get("entries") or [])
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))

    @app.post("/api/tracker/account-rewards/prepare")
    def api_prepare_account_rewards(request: Request):
        if not admin_check(request):
            raise HTTPException(status_code=403, detail="Admin token required")
        try:
            return prepare_account_rewards_payout()
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))

    @app.post("/api/tracker/chain-records/config")
    def api_chain_config(request: Request, payload: dict = Body(...)):
        if not admin_check(request):
            raise HTTPException(status_code=403, detail="Admin token required")
        coin_id = payload.get("coin_id")
        if coin_id is None:
            raise HTTPException(status_code=400, detail="coin_id required")
        set_setting("job_completion_coin_id", str(int(coin_id)))
        return {"ok": True, "coin_id": int(coin_id)}
