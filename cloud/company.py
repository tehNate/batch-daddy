"""BatchDaddy company tenants — company-owned CoCo coins.

The tracker never holds treasury keys. It records company metadata, worker
memberships, company-scoped jobs, reward accrual, and prepared payout batches;
the company signs the asset transfers with its own key.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import math
import os
import sqlite3
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone
from typing import Any, Literal, Optional

from fastapi import Body, HTTPException, Request
from pydantic import BaseModel, Field

DEFAULT_COMPANY = "batchdaddy"
PLATFORM_ASSET_ID = int(os.environ.get("BATCH_ASSET_ID", "0") or 0)
PLATFORM_TREASURY = os.environ.get("BATCH_TREASURY_ADDRESS", "")
COCO_ASSET_API = os.environ.get(
    "COCO_ASSET_API", "https://cocoio.cc/api/chain/mainnet/asset"
).rstrip("/")
COCO_ASSET_TIMEOUT = float(os.environ.get("COCO_ASSET_TIMEOUT", "10"))
NETWORKS = {"dev", "mainnet"}


def _now() -> float:
    return time.time()


def _today() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def _token_hash(token: str) -> str:
    return hashlib.sha256((token or "").encode()).hexdigest()


def _has_col(c: sqlite3.Connection, table: str, col: str) -> bool:
    return any(r[1] == col for r in c.execute(f"PRAGMA table_info({table})").fetchall())


def ensure_schema(c: sqlite3.Connection) -> None:
    c.executescript(
        """
        CREATE TABLE IF NOT EXISTS companies (
          company_id TEXT PRIMARY KEY,
          slug TEXT UNIQUE NOT NULL,
          name TEXT NOT NULL,
          asset_id INTEGER NOT NULL,
          coin_symbol TEXT,
          coin_decimals INTEGER NOT NULL DEFAULT 2,
          treasury_address TEXT NOT NULL,
          reward_task REAL NOT NULL DEFAULT 0.1,
          daily_cap REAL NOT NULL DEFAULT 50,
          status TEXT NOT NULL DEFAULT 'pending',
          admin_token_hash TEXT NOT NULL,
          verified_at REAL,
          verification_error TEXT,
          network TEXT NOT NULL DEFAULT 'dev',
          created_at REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS company_members (
          company_id TEXT NOT NULL,
          worker_id TEXT NOT NULL,
          payout_address TEXT NOT NULL,
          joined_at REAL NOT NULL,
          status TEXT NOT NULL DEFAULT 'active',
          PRIMARY KEY (company_id, worker_id)
        );
        CREATE INDEX IF NOT EXISTS idx_members_worker ON company_members(worker_id);
        """
    )
    for table, col, ddl in [
        ("jobs", "company_id", "TEXT"),
        ("jobs", "reward_asset_id", "INTEGER"),
        ("reward_ledger", "company_id", "TEXT"),
        ("reward_ledger", "asset_id", "INTEGER"),
        ("payouts", "company_id", "TEXT"),
        ("payouts", "asset_id", "INTEGER"),
        ("payouts", "signed_by", "TEXT"),
        ("payouts", "results_json", "TEXT"),
        ("payouts", "network", "TEXT"),
        ("companies", "network", "TEXT NOT NULL DEFAULT 'dev'"),
        ("companies", "verification_error", "TEXT"),
        ("companies", "export_webhook_url", "TEXT DEFAULT ''"),
        ("companies", "export_webhook_secret", "TEXT DEFAULT ''"),
        ("companies", "max_job_budget", "REAL DEFAULT 1000"),
        ("companies", "daily_spend_cap", "REAL"),
    ]:
        if not _has_col(c, table, col):
            c.execute(f"ALTER TABLE {table} ADD COLUMN {col} {ddl}")

    # Keep the existing BATCH pool working as the default tenant.
    c.execute(
        """INSERT OR IGNORE INTO companies
           (company_id, slug, name, asset_id, coin_symbol, coin_decimals,
            treasury_address, reward_task, daily_cap, status, admin_token_hash,
            verified_at, verification_error, network, created_at)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (DEFAULT_COMPANY, DEFAULT_COMPANY, "BatchDaddy", PLATFORM_ASSET_ID, "BATCH", 2,
         PLATFORM_TREASURY, 0.1, 50, "active", "", _now(), None, "dev", _now()),
    )
    c.execute("UPDATE companies SET network='mainnet' WHERE slug='batchdaddy-mainnet' AND (network IS NULL OR network='dev')")
    c.execute("UPDATE companies SET network='dev' WHERE network IS NULL OR network=''")
    c.execute("UPDATE jobs SET company_id=? WHERE company_id IS NULL", (DEFAULT_COMPANY,))
    c.execute("UPDATE reward_ledger SET company_id=? WHERE company_id IS NULL", (DEFAULT_COMPANY,))
    c.execute("UPDATE payouts SET company_id=? WHERE company_id IS NULL", (DEFAULT_COMPANY,))
    c.execute(
        """UPDATE payouts SET network=(
             SELECT network FROM companies WHERE companies.company_id=payouts.company_id
           ) WHERE network IS NULL"""
    )
    c.execute("UPDATE payouts SET network='dev' WHERE network IS NULL")
    c.commit()


def _company_by_slug(c: sqlite3.Connection, slug: str) -> Optional[sqlite3.Row]:
    return c.execute("SELECT * FROM companies WHERE slug=?", (slug,)).fetchone()


def _company_by_id(c: sqlite3.Connection, company_id: str) -> Optional[sqlite3.Row]:
    return c.execute("SELECT * FROM companies WHERE company_id=?", (company_id,)).fetchone()


def _company_token_ok(c: sqlite3.Connection, company: sqlite3.Row, token: str) -> bool:
    stored = company["admin_token_hash"] or ""
    return bool(stored) and hmac.compare_digest(stored, _token_hash(token))


def _company_auth(request: Request, c: sqlite3.Connection, slug: str) -> sqlite3.Row:
    company = _company_by_slug(c, slug)
    if not company:
        raise HTTPException(status_code=404, detail="Company not found")
    token = request.headers.get("x-company-token") or request.headers.get("authorization", "").removeprefix("Bearer ").strip()
    if not _company_token_ok(c, company, token):
        raise HTTPException(status_code=403, detail="Company token required")
    if company["status"] != "active":
        raise HTTPException(status_code=403, detail="Company is not active")
    return company


class CompanyIn(BaseModel):
    name: str
    slug: str
    asset_id: int
    treasury_address: str
    coin_symbol: str = ""
    coin_decimals: int = 2
    reward_task: float = 0.1
    daily_cap: float = 50
    max_job_budget: float = 1000
    daily_spend_cap: Optional[float] = None
    network: Literal["dev", "mainnet"] = "dev"


class CompanyJoinIn(BaseModel):
    worker_id: str
    token: str
    payout_address: str


class CompanyPayoutConfirmIn(BaseModel):
    tx_hash: Optional[str] = None
    signed_by: str = ""
    results: list[dict[str, Any]] = Field(default_factory=list)


def create_company(data: CompanyIn) -> dict[str, Any]:
    import tracker  # local import avoids a cycle at module load

    if not tracker.valid_ss58(data.treasury_address):
        raise ValueError("Invalid SS58 treasury address (prefix 42)")
    slug = data.slug.strip().lower()
    if not slug or not all(ch.isalnum() or ch in "-_" for ch in slug):
        raise ValueError("slug must be URL-safe")
    token = uuid.uuid4().hex
    company_id = uuid.uuid4().hex[:12]
    now = _now()
    network = data.network
    if network not in NETWORKS:
        raise ValueError("network must be dev or mainnet")
    status = "active" if network == "dev" else "pending"
    with tracker.connect() as c:
        if _company_by_slug(c, slug):
            raise ValueError("Company slug already exists")
        c.execute(
            """INSERT INTO companies
               (company_id, slug, name, asset_id, coin_symbol, coin_decimals,
                treasury_address, reward_task, daily_cap, max_job_budget, daily_spend_cap,
                status, admin_token_hash, verified_at, verification_error, network, created_at)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (company_id, slug, data.name.strip(), data.asset_id, data.coin_symbol or None,
             max(0, min(int(data.coin_decimals), 18)), data.treasury_address,
             data.reward_task, data.daily_cap, data.max_job_budget, data.daily_spend_cap,
             status, _token_hash(token), None, None, network, now),
        )
        c.commit()
    return {"company": {"company_id": company_id, "slug": slug, "name": data.name,
                        "asset_id": data.asset_id, "treasury_address": data.treasury_address,
                        "network": network, "status": status, "verified_at": None,
                        "verification_error": None},
            "admin_token": token}


def list_companies() -> list[dict[str, Any]]:
    import tracker
    with tracker.connect() as c:
        rows = c.execute("SELECT * FROM companies ORDER BY created_at DESC").fetchall()
        out = []
        for r in rows:
            d = dict(r)
            d.pop("admin_token_hash", None)
            out.append(d)
        return out


def get_company(slug: str) -> Optional[dict[str, Any]]:
    import tracker
    with tracker.connect() as c:
        r = _company_by_slug(c, slug)
        if not r:
            return None
        d = dict(r)
        d.pop("admin_token_hash", None)
        d.pop("export_webhook_secret", None)
        return d


def _fetch_asset(asset_id: int) -> dict[str, Any]:
    """Fetch the public CoCo asset record used to verify a company coin."""
    url = f"{COCO_ASSET_API}/{int(asset_id)}"
    request = urllib.request.Request(
        url,
        headers={
            "Accept": "application/json",
            "User-Agent": "batchdaddy-tracker/0.4.1",
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=COCO_ASSET_TIMEOUT) as response:
            if response.status != 200:
                raise ValueError(f"asset API returned HTTP {response.status}")
            return json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raise ValueError(f"asset API returned HTTP {exc.code}") from exc
    except urllib.error.URLError as exc:
        raise ValueError(f"asset API unreachable: {exc.reason}") from exc


def verify_company(slug: str) -> dict[str, Any]:
    """Verify a company's asset against the public CoCo asset endpoint.

    Mainnet companies are created as `pending` and become `active` only when
    the asset id, owner/treasury, symbol, and decimals match. Dev companies are
    local test pools and are activated without a mainnet lookup.
    """
    import tracker

    with tracker.connect() as c:
        company = _company_by_slug(c, slug)
        if not company:
            raise ValueError("Company not found")

        if company["network"] != "mainnet":
            now = _now()
            c.execute(
                "UPDATE companies SET status='active', verified_at=?, verification_error=NULL WHERE company_id=?",
                (now, company["company_id"]),
            )
            c.commit()
            return {
                "ok": True,
                "slug": slug,
                "network": company["network"],
                "status": "active",
                "skipped": True,
                "verified_at": now,
            }

        try:
            asset = _fetch_asset(company["asset_id"])
            returned_id = asset.get("assetId", asset.get("asset_id"))
            if returned_id is None or int(returned_id) != int(company["asset_id"]):
                raise ValueError(
                    f"asset id mismatch: expected {company['asset_id']}, got {returned_id}"
                )
            owner = str(asset.get("owner") or "")
            if owner != company["treasury_address"]:
                raise ValueError(
                    "asset owner does not match the company treasury address"
                )
            symbol = str(asset.get("symbol") or "").strip()
            if company["coin_symbol"] and symbol and symbol.upper() != company["coin_symbol"].upper():
                raise ValueError(
                    f"asset symbol mismatch: expected {company['coin_symbol']}, got {symbol}"
                )
            decimals = asset.get("decimals")
            if decimals is not None and int(decimals) != int(company["coin_decimals"]):
                raise ValueError(
                    f"asset decimals mismatch: expected {company['coin_decimals']}, got {decimals}"
                )
        except Exception as exc:
            message = str(exc)[:500]
            c.execute(
                "UPDATE companies SET status='pending', verification_error=? WHERE company_id=?",
                (message, company["company_id"]),
            )
            c.commit()
            return {
                "ok": False,
                "slug": slug,
                "network": "mainnet",
                "status": "pending",
                "error": message,
            }

        now = _now()
        c.execute(
            "UPDATE companies SET status='active', verified_at=?, verification_error=NULL WHERE company_id=?",
            (now, company["company_id"]),
        )
        c.commit()
        return {
            "ok": True,
            "slug": slug,
            "network": "mainnet",
            "status": "active",
            "verified_at": now,
            "asset": {
                "asset_id": int(company["asset_id"]),
                "name": asset.get("name"),
                "symbol": asset.get("symbol"),
                "decimals": asset.get("decimals"),
                "owner": asset.get("owner"),
            },
        }


def join_company(slug: str, data: CompanyJoinIn) -> dict[str, Any]:
    import tracker
    with tracker.connect() as c:
        company = _company_by_slug(c, slug)
        if not company:
            raise ValueError("Company not found")
        worker = c.execute("SELECT * FROM workers WHERE worker_id=?", (data.worker_id,)).fetchone()
        if not worker or not hmac.compare_digest(worker["api_token"] or "", data.token or ""):
            raise PermissionError("Invalid worker token")
        if not tracker.valid_ss58(data.payout_address):
            raise ValueError("Invalid SS58 payout address (prefix 42)")
        c.execute(
            """INSERT INTO company_members (company_id, worker_id, payout_address, joined_at, status)
               VALUES (?,?,?,?, 'active')
               ON CONFLICT(company_id, worker_id) DO UPDATE SET
                 payout_address=excluded.payout_address, status='active'""",
            (company["company_id"], data.worker_id, data.payout_address, _now()),
        )
        c.commit()
    return {"ok": True, "company": slug, "worker_id": data.worker_id}


def worker_company_ids(c: sqlite3.Connection, worker_id: str) -> list[str]:
    rows = c.execute(
        "SELECT company_id FROM company_members WHERE worker_id=? AND status='active'",
        (worker_id,),
    ).fetchall()
    ids = [DEFAULT_COMPANY]
    ids.extend(r["company_id"] for r in rows if r["company_id"] not in ids)
    return ids


def accrue_company_reward(c: sqlite3.Connection, worker: sqlite3.Row, data: Any, weight: float = 1.0) -> tuple[bool, float]:
    """Accrue a task reward for a company pool.

    Returns (handled, amount). ``handled`` is True when the task belongs to a
    company pool (even if the daily cap meant 0 was accrued); ``amount`` is the
    company-coin amount actually written to reward_ledger.
    """
    job = c.execute(
        "SELECT company_id, reward_asset_id, reward_per_task FROM jobs WHERE job_id=?",
        (data.job_id,),
    ).fetchone()
    if not job or not job["company_id"] or job["company_id"] == DEFAULT_COMPANY:
        return False, 0.0
    company = _company_by_id(c, job["company_id"])
    if not company:
        return True, 0.0
    member = c.execute(
        "SELECT payout_address FROM company_members WHERE company_id=? AND worker_id=? AND status='active'",
        (company["company_id"], worker["worker_id"]),
    ).fetchone()
    address = member["payout_address"] if member else worker["payout_address"]
    if not address:
        return True, 0.0
    today_total = c.execute(
        "SELECT COALESCE(SUM(amount),0) AS s FROM reward_ledger WHERE worker_id=? AND company_id=? AND substr(created_at,1,10)=?",
        (worker["worker_id"], company["company_id"], _today()),
    ).fetchone()["s"]
    remaining = max(0.0, float(company["daily_cap"] or 0) - float(today_total or 0))
    rate = float(company["reward_task"] or 0)
    if job["reward_per_task"] is not None:
        rate = float(job["reward_per_task"] or 0)
    rate = rate * max(0.0, float(weight or 1.0))
    decimals = max(0, min(int(company["coin_decimals"] or 2), 18))
    scale = 10 ** decimals
    amount = math.floor(min(rate, remaining) * scale + 1e-9) / scale
    if amount <= 0:
        return True, 0.0
    c.execute(
        """INSERT INTO reward_ledger
           (worker_id, payout_address, kind, amount, job_id, task_id, status,
            created_at, company_id, asset_id, weight)
           VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
        (worker["worker_id"], address, "task", amount, data.job_id, data.task_id,
         "pending", datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
         company["company_id"], company["asset_id"], round(float(weight or 1.0), 4)),
    )
    return True, amount


def summary(slug: str) -> dict[str, Any]:
    import tracker
    with tracker.connect() as c:
        company = _company_by_slug(c, slug)
        if not company:
            raise ValueError("Company not found")
        cid = company["company_id"]
        workers = c.execute("SELECT COUNT(*) AS n FROM company_members WHERE company_id=? AND status='active'", (cid,)).fetchone()["n"]
        jobs = c.execute("SELECT state, COUNT(*) AS n FROM jobs WHERE company_id=? GROUP BY state", (cid,)).fetchall()
        pending = c.execute("SELECT COALESCE(SUM(amount),0) AS s FROM reward_ledger WHERE company_id=? AND status IN ('pending','prepared')", (cid,)).fetchone()["s"]
        paid = c.execute("SELECT COALESCE(SUM(amount),0) AS s FROM reward_ledger WHERE company_id=? AND status='paid'", (cid,)).fetchone()["s"]
        budgets = c.execute(
            """SELECT COALESCE(SUM(budget_amount),0) AS committed,
                      COALESCE(SUM(budget_spent),0) AS spent,
                      COALESCE(SUM(budget_released),0) AS released
               FROM jobs WHERE company_id=?""",
            (cid,),
        ).fetchone()
        return {
            "company": {k: company[k] for k in ("company_id", "slug", "name", "asset_id", "coin_symbol", "coin_decimals", "treasury_address", "status", "network", "verified_at", "verification_error")},
            "workers": workers,
            "jobs_by_state": {r["state"]: r["n"] for r in jobs},
            "pending_company_coin": round(float(pending or 0), 4),
            "paid_company_coin": round(float(paid or 0), 4),
            "budget_committed": round(float(budgets["committed"] or 0), 4),
            "budget_spent": round(float(budgets["spent"] or 0), 4),
            "budget_released": round(float(budgets["released"] or 0), 4),
        }


def prepare_payout(slug: str) -> dict[str, Any]:
    import tracker
    with tracker.connect() as c:
        company = _company_by_slug(c, slug)
        if not company:
            raise ValueError("Company not found")
        cid = company["company_id"]
        batch_id = uuid.uuid4().hex[:12]
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        pending = c.execute(
            "SELECT * FROM reward_ledger WHERE company_id=? AND status='pending' AND payout_address IS NOT NULL AND payout_address != ''",
            (cid,),
        ).fetchall()
        if not pending:
            return {"batch_id": None, "asset_id": company["asset_id"], "total": 0, "count": 0, "payments": []}
        payments: dict[str, dict[str, Any]] = {}
        for r in pending:
            p = payments.setdefault(r["payout_address"], {"address": r["payout_address"], "amount": 0.0, "workers": []})
            p["amount"] = round(p["amount"] + float(r["amount"]), 4)
            if r["worker_id"] not in p["workers"]:
                p["workers"].append(r["worker_id"])
            c.execute("UPDATE reward_ledger SET status='prepared', payout_id=? WHERE id=?", (batch_id, r["id"]))
        for addr, p in payments.items():
            c.execute(
                """INSERT OR REPLACE INTO payout_items
                   (payout_id, address, amount, status, updated_at)
                   VALUES (?,?,?,?,?)""",
                (batch_id, addr, p["amount"], "prepared", now),
            )
        total = round(sum(p["amount"] for p in payments.values()), 4)
        c.execute(
            """INSERT INTO payouts (payout_id, created_at, total, count, status, company_id, asset_id, network)
               VALUES (?,?,?,?,?,?,?,?)""",
            (batch_id, now, total, len(payments), "prepared", cid, company["asset_id"], company["network"]),
        )
        c.commit()
        return {"batch_id": batch_id, "asset_id": company["asset_id"],
                "coin_decimals": company["coin_decimals"], "network": company["network"],
                "total": total, "count": len(payments), "payments": list(payments.values())}


def confirm_payout(slug: str, batch_id: str, data: CompanyPayoutConfirmIn) -> dict[str, Any]:
    import tracker
    with tracker.connect() as c:
        company = _company_by_slug(c, slug)
        if not company:
            raise ValueError("Company not found")
        payout = c.execute(
            "SELECT * FROM payouts WHERE payout_id=? AND company_id=?",
            (batch_id, company["company_id"]),
        ).fetchone()
        if not payout:
            raise ValueError("Payout batch not found for this company")
        if payout["status"] == "paid":
            return {"ok": True, "batch_id": batch_id, "status": "paid", "idempotent": True}
        if payout["status"] not in ("prepared", "partial"):
            raise ValueError("Only a prepared or partial batch can be confirmed")
        if not data.results:
            raise ValueError("per-recipient results are required to confirm a company payout")
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        paid = 0
        for r in data.results:
            addr = str(r.get("address") or "")
            tx = r.get("tx_hash")
            if not addr or not tx:
                continue
            cur = c.execute(
                """UPDATE payout_items SET status='paid', tx_hash=?, block=?, error=NULL, updated_at=?
                   WHERE payout_id=? AND address=?""",
                (tx, r.get("block"), now, batch_id, addr),
            )
            paid += max(0, cur.rowcount)
            c.execute(
                """UPDATE reward_ledger SET status='paid', tx_hash=?
                   WHERE payout_id=? AND payout_address=? AND status='prepared'""",
                (tx, batch_id, addr),
            )
        remaining = c.execute(
            "SELECT COUNT(*) AS n FROM payout_items WHERE payout_id=? AND status='prepared'",
            (batch_id,),
        ).fetchone()["n"]
        status = "paid" if remaining == 0 and paid > 0 else ("partial" if paid > 0 else "prepared")
        c.execute(
            "UPDATE payouts SET status=?, tx_hash=?, signed_by=?, results_json=? WHERE payout_id=?",
            (status, data.tx_hash, data.signed_by or None,
             json.dumps(data.results)[:100000], batch_id),
        )
        c.commit()
        return {"ok": True, "batch_id": batch_id, "status": status,
                "signed_by": data.signed_by or None, "results": len(data.results),
                "paid": paid, "remaining": remaining}


def register_routes(app, connect, admin_check) -> None:
    @app.post("/api/companies")
    def api_create_company(request: Request, data: CompanyIn):
        admin_check(request)
        try:
            result = create_company(data)
            if data.network == "mainnet":
                result["verification"] = verify_company(result["company"]["slug"])
            return result
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))

    @app.get("/api/companies")
    def api_companies():
        return {"companies": list_companies()}

    @app.get("/api/companies/{slug}")
    def api_company(slug: str):
        c = get_company(slug)
        if not c:
            raise HTTPException(status_code=404, detail="Company not found")
        return c

    @app.post("/api/companies/{slug}/verify")
    def api_verify_company(slug: str, request: Request):
        admin_check(request)
        try:
            return verify_company(slug)
        except ValueError as e:
            raise HTTPException(status_code=404, detail=str(e))

    @app.get("/api/companies/{slug}/summary")
    def api_company_summary(slug: str):
        try:
            return summary(slug)
        except ValueError as e:
            raise HTTPException(status_code=404, detail=str(e))

    @app.post("/api/companies/{slug}/join")
    def api_join(slug: str, data: CompanyJoinIn):
        try:
            return join_company(slug, data)
        except PermissionError as e:
            raise HTTPException(status_code=403, detail=str(e))
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))

    @app.post("/api/companies/{slug}/payouts/prepare")
    def api_prepare(slug: str, request: Request):
        with connect() as c:
            _company_auth(request, c, slug)
        try:
            return prepare_payout(slug)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))

    @app.post("/api/companies/{slug}/payouts/{batch_id}/confirm")
    def api_confirm(slug: str, batch_id: str, request: Request, data: CompanyPayoutConfirmIn):
        with connect() as c:
            _company_auth(request, c, slug)
        try:
            return confirm_payout(slug, batch_id, data)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))

    @app.post("/api/companies/{slug}/webhook")
    def api_set_webhook(slug: str, request: Request, data: dict = Body(...)):
        import documents
        with connect() as c:
            _company_auth(request, c, slug)
        try:
            return documents.set_company_webhook(slug, data)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))

    @app.get("/api/companies/{slug}/webhook")
    def api_get_webhook(slug: str, request: Request):
        import documents
        with connect() as c:
            _company_auth(request, c, slug)
        return documents.get_company_webhook(slug)

    @app.get("/api/companies/{slug}/spend")
    def api_company_spend(slug: str, request: Request):
        import documents
        with connect() as c:
            _company_auth(request, c, slug)
        try:
            return documents.company_spend(slug)
        except ValueError as e:
            raise HTTPException(status_code=404, detail=str(e))

    @app.get("/api/companies/{slug}/storage-credits")
    def api_storage_credits(slug: str, request: Request):
        import documents
        with connect() as c:
            _company_auth(request, c, slug)
        return documents.list_storage_credits(slug)

    @app.post("/api/companies/{slug}/storage-credits")
    def api_add_storage_credit(slug: str, request: Request, data: dict = Body(...)):
        import documents
        admin_check(request)
        try:
            return documents.add_storage_credit(slug, data)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
