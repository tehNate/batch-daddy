"""Prepaid BATCH credit ledger for tracker-dispatched chat and batch projects.

Balance model: every credit/debit is an append-only row in ``credit_ledger``.
Balances are derived as SUM(delta) per owner. Amounts are BATCH (2 decimals).
Owners are CoCo accounts (``account:<site>:<user_id>``) or companies.

Deposits arrive from the website/scanner via the admin/service token; debits
are made atomically when a chat turn or batch project is submitted; refunds
are idempotent per turn/project.
"""
from __future__ import annotations

import math
import os
import sqlite3
import time
from typing import Any, Optional

BATCH_DECIMALS = 2
KINDS = ("deposit", "admin", "chat", "project", "refund", "adjust")

_DEFAULT_PRICE = float(os.environ.get("BATCH_CHAT_TURN_PRICE", "0.10"))
_DEFAULT_REWARD = float(os.environ.get("BATCH_CHAT_TURN_REWARD", "0.10"))
_DEFAULT_FEE_PCT = float(os.environ.get("BATCH_PROJECT_FEE_PCT", "0"))
_DEFAULT_COMPANY = os.environ.get("BATCH_CHAT_COMPANY", "batchdaddy-mainnet")

# settings keys
K_PRICE = "chat_turn_price"
K_REWARD = "chat_turn_reward"
K_FEE = "project_fee_pct"
K_COMPANY = "chat_company_slug"


class InsufficientBalance(Exception):
    def __init__(self, balance: float, needed: float):
        self.balance = round(float(balance), BATCH_DECIMALS)
        self.needed = round(float(needed), BATCH_DECIMALS)
        super().__init__(f"insufficient BATCH credit: balance {self.balance}, needed {self.needed}")


def q(amount: Any) -> float:
    """Quantize a BATCH amount to 2 decimals (round half up, no float drift)."""
    try:
        v = float(amount)
    except (TypeError, ValueError) as exc:
        raise ValueError("amount must be a number") from exc
    if not math.isfinite(v):
        raise ValueError("amount must be finite")
    return math.floor(v * (10 ** BATCH_DECIMALS) + 0.5 + 1e-9) / (10 ** BATCH_DECIMALS)


def _now() -> float:
    return time.time()


def _iso(ts: Optional[float] = None) -> str:
    from datetime import datetime, timezone
    return datetime.fromtimestamp(ts if ts is not None else _now(), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def ensure_schema(c: sqlite3.Connection) -> None:
    c.executescript(
        """
        CREATE TABLE IF NOT EXISTS credit_ledger (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          owner_type TEXT NOT NULL,
          owner_id TEXT NOT NULL,
          delta REAL NOT NULL,
          kind TEXT NOT NULL,
          ref TEXT DEFAULT '',
          tx_hash TEXT DEFAULT '',
          block TEXT DEFAULT '',
          note TEXT DEFAULT '',
          created_at REAL NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_credit_owner ON credit_ledger(owner_type, owner_id);
        CREATE UNIQUE INDEX IF NOT EXISTS idx_credit_ref
          ON credit_ledger(kind, ref) WHERE ref IS NOT NULL AND ref != '';
        CREATE UNIQUE INDEX IF NOT EXISTS idx_credit_tx
          ON credit_ledger(tx_hash) WHERE tx_hash IS NOT NULL AND tx_hash != '';
        """
    )
    c.commit()


def _setting(c: sqlite3.Connection, key: str, default: Any) -> Any:
    row = c.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
    return row["value"] if row and row["value"] not in (None, "") else default


def tariff(conn: Optional[sqlite3.Connection] = None) -> dict[str, Any]:
    import tracker
    own = conn is None
    c = conn or tracker.connect()
    try:
        try:
            price = q(_setting(c, K_PRICE, _DEFAULT_PRICE))
            reward = q(_setting(c, K_REWARD, _DEFAULT_REWARD))
            fee_pct = float(_setting(c, K_FEE, _DEFAULT_FEE_PCT))
            company_slug = str(_setting(c, K_COMPANY, _DEFAULT_COMPANY) or "").strip().lower()
        except Exception:
            price, reward, fee_pct, company_slug = q(_DEFAULT_PRICE), q(_DEFAULT_REWARD), _DEFAULT_FEE_PCT, _DEFAULT_COMPANY
        return {
            "chat_turn_price": price,
            "chat_turn_reward": reward,
            "project_fee_pct": max(0.0, min(fee_pct, 50.0)),
            "chat_company_slug": company_slug,
            "asset": "BATCH",
            "asset_id": tracker.BATCH_ASSET_ID,
            "decimals": BATCH_DECIMALS,
        }
    finally:
        if own:
            c.close()


def set_tariff(payload: dict[str, Any]) -> dict[str, Any]:
    import tracker
    with tracker.connect() as c:
        updates = {}
        if payload.get("chat_turn_price") is not None:
            price = q(payload["chat_turn_price"])
            if price < 0:
                raise ValueError("chat_turn_price must be >= 0")
            updates[K_PRICE] = f"{price:.2f}"
        if payload.get("chat_turn_reward") is not None:
            reward = q(payload["chat_turn_reward"])
            if reward < 0:
                raise ValueError("chat_turn_reward must be >= 0")
            updates[K_REWARD] = f"{reward:.2f}"
        if payload.get("project_fee_pct") is not None:
            fee = float(payload["project_fee_pct"])
            if fee < 0 or fee > 50:
                raise ValueError("project_fee_pct must be 0..50")
            updates[K_FEE] = f"{fee:g}"
        if payload.get("chat_company_slug") is not None:
            slug = str(payload["chat_company_slug"] or "").strip().lower()
            if slug:
                comp = c.execute("SELECT slug FROM companies WHERE slug=?", (slug,)).fetchone()
                if not comp:
                    raise ValueError("chat_company_slug company not found")
            updates[K_COMPANY] = slug
        for k, v in updates.items():
            c.execute(
                "INSERT INTO settings (key, value) VALUES (?,?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (k, v),
            )
        c.commit()
    out = tariff()
    return out


def balance(c: sqlite3.Connection, owner_type: str, owner_id: str) -> float:
    row = c.execute(
        "SELECT COALESCE(SUM(delta),0) AS s FROM credit_ledger WHERE owner_type=? AND owner_id=?",
        (owner_type, owner_id),
    ).fetchone()
    return round(float(row["s"] or 0.0), BATCH_DECIMALS)


def _insert(c: sqlite3.Connection, owner_type: str, owner_id: str, delta: float, kind: str,
            ref: str, tx_hash: str = "", block: str = "", note: str = "") -> int:
    cur = c.execute(
        """INSERT INTO credit_ledger
           (owner_type, owner_id, delta, kind, ref, tx_hash, block, note, created_at)
           VALUES (?,?,?,?,?,?,?,?,?)""",
        (owner_type, owner_id, delta, kind, ref or "", tx_hash or "", str(block or ""), (note or "")[:400], _now()),
    )
    return int(cur.lastrowid)


def credit(owner_type: str, owner_id: str, amount: float, kind: str, ref: str = "",
           tx_hash: str = "", block: str = "", note: str = "",
           conn: Optional[sqlite3.Connection] = None) -> dict[str, Any]:
    """Add credit idempotently. If ``conn`` is given the caller commits."""
    import tracker
    amount = q(amount)
    if amount <= 0:
        raise ValueError("credit amount must be > 0")
    if kind not in KINDS:
        raise ValueError(f"invalid credit kind: {kind}")
    own = conn is None
    c = conn or tracker.connect()
    try:
        if own:
            c.execute("BEGIN IMMEDIATE")
        if ref:
            existing = c.execute(
                "SELECT * FROM credit_ledger WHERE kind=? AND ref=?", (kind, ref)
            ).fetchone()
            if existing:
                if own:
                    c.commit()
                return {"ok": True, "id": existing["id"], "idempotent": True,
                        "balance": balance(c, owner_type, owner_id), "entry": dict(existing)}
        if tx_hash:
            existing = c.execute(
                "SELECT * FROM credit_ledger WHERE tx_hash=?", (tx_hash,)
            ).fetchone()
            if existing:
                if own:
                    c.commit()
                return {"ok": True, "id": existing["id"], "idempotent": True,
                        "balance": balance(c, existing["owner_type"], existing["owner_id"]),
                        "entry": dict(existing), "owner_mismatch": (existing["owner_type"], existing["owner_id"]) != (owner_type, owner_id)}
        eid = _insert(c, owner_type, owner_id, amount, kind, ref, tx_hash, block, note)
        if own:
            c.commit()
        return {"ok": True, "id": eid, "idempotent": False,
                "balance": balance(c, owner_type, owner_id),
                "entry": dict(c.execute("SELECT * FROM credit_ledger WHERE id=?", (eid,)).fetchone())}
    except Exception:
        if own:
            c.rollback()
        raise
    finally:
        if own:
            c.close()


def debit(owner_type: str, owner_id: str, amount: float, kind: str, ref: str,
          note: str = "", conn: Optional[sqlite3.Connection] = None) -> dict[str, Any]:
    """Atomically subtract credit. Raises InsufficientBalance."""
    import tracker
    amount = q(amount)
    if amount <= 0:
        own = conn is None
        c = conn or tracker.connect()
        try:
            return {"ok": True, "amount": 0.0, "balance": balance(c, owner_type, owner_id), "idempotent": False}
        finally:
            if own:
                c.close()
    if kind not in KINDS:
        raise ValueError(f"invalid credit kind: {kind}")
    own = conn is None
    c = conn or tracker.connect()
    try:
        if own:
            c.execute("BEGIN IMMEDIATE")
        if ref:
            existing = c.execute(
                "SELECT * FROM credit_ledger WHERE kind=? AND ref=?", (kind, ref)
            ).fetchone()
            if existing:
                if own:
                    c.commit()
                return {"ok": True, "id": existing["id"], "idempotent": True,
                        "balance": balance(c, owner_type, owner_id), "entry": dict(existing)}
        bal = balance(c, owner_type, owner_id)
        if bal + 1e-9 < amount:
            raise InsufficientBalance(bal, amount)
        eid = _insert(c, owner_type, owner_id, -amount, kind, ref, note=note)
        if own:
            c.commit()
        return {"ok": True, "id": eid, "idempotent": False, "amount": amount,
                "balance": round(bal - amount, BATCH_DECIMALS),
                "entry": dict(c.execute("SELECT * FROM credit_ledger WHERE id=?", (eid,)).fetchone())}
    except Exception:
        if own:
            c.rollback()
        raise
    finally:
        if own:
            c.close()


def refund(owner_type: str, owner_id: str, amount: float, ref: str, note: str = "",
           conn: Optional[sqlite3.Connection] = None) -> dict[str, Any]:
    amount = q(amount)
    if amount <= 0:
        return {"ok": True, "amount": 0.0, "idempotent": False}
    return credit(owner_type, owner_id, amount, "refund", ref=ref, note=note, conn=conn)


def deposit(owner_type: str, owner_id: str, amount: float, tx_hash: str = "",
            block: str = "", note: str = "", kind: str = "deposit") -> dict[str, Any]:
    import tracker
    amount = q(amount)
    if amount <= 0:
        raise ValueError("deposit amount must be > 0")
    if owner_type not in ("account", "company"):
        raise ValueError("owner_type must be account or company")
    if kind not in ("deposit", "admin"):
        kind = "deposit"
    if tx_hash:
        tx_hash = str(tx_hash).strip()
        if len(tx_hash) > 120:
            raise ValueError("tx_hash too long")
    with tracker.connect() as c:
        if owner_type == "account":
            row = c.execute("SELECT account_id FROM accounts WHERE account_id=?", (owner_id,)).fetchone()
            if not row:
                raise ValueError("account not found")
        else:
            row = c.execute("SELECT company_id FROM companies WHERE company_id=? OR slug=?", (owner_id, owner_id)).fetchone()
            if not row:
                raise ValueError("company not found")
            owner_id = row["company_id"]
        c.commit()
    ref = f"tx:{tx_hash}" if tx_hash else ""
    res = credit(owner_type, owner_id, amount, kind, ref=ref, tx_hash=tx_hash, block=block, note=note)
    res["owner_type"] = owner_type
    res["owner_id"] = owner_id
    return res


def deposit_from_address(from_address: str, amount: float, tx_hash: str, block: str = "", note: str = "") -> dict[str, Any]:
    """Credit the account whose unique BATCH wallet matches ``from_address``."""
    import tracker
    wallet = str(from_address or "").strip()
    if not wallet:
        raise ValueError("from_address required")
    with tracker.connect() as c:
        row = c.execute("SELECT account_id FROM accounts WHERE wallet_address=?", (wallet,)).fetchone()
        if not row:
            raise ValueError("no account is linked to that BATCH wallet")
        account_id = row["account_id"]
        c.commit()
    return deposit("account", account_id, amount, tx_hash=tx_hash, block=block, note=note or f"on-chain deposit from {wallet}")


def ledger(owner_type: str, owner_id: str, limit: int = 100) -> dict[str, Any]:
    import tracker
    limit = max(1, min(int(limit or 100), 500))
    with tracker.connect() as c:
        rows = c.execute(
            "SELECT * FROM credit_ledger WHERE owner_type=? AND owner_id=? ORDER BY id DESC LIMIT ?",
            (owner_type, owner_id, limit),
        ).fetchall()
        return {
            "owner_type": owner_type,
            "owner_id": owner_id,
            "balance": balance(c, owner_type, owner_id),
            "entries": [{**dict(r), "created_at_iso": _iso(r["created_at"])} for r in rows],
        }


def summary(owner_type: str, owner_id: str) -> dict[str, Any]:
    import tracker
    with tracker.connect() as c:
        bal = balance(c, owner_type, owner_id)
        spent = c.execute(
            "SELECT COALESCE(-SUM(delta),0) AS s FROM credit_ledger WHERE owner_type=? AND owner_id=? AND delta < 0",
            (owner_type, owner_id),
        ).fetchone()["s"]
        deposited = c.execute(
            "SELECT COALESCE(SUM(delta),0) AS s FROM credit_ledger WHERE owner_type=? AND owner_id=? AND delta > 0",
            (owner_type, owner_id),
        ).fetchone()["s"]
    return {
        "owner_type": owner_type,
        "owner_id": owner_id,
        "balance": round(float(bal), BATCH_DECIMALS),
        "total_deposited": round(float(deposited or 0.0), BATCH_DECIMALS),
        "total_spent": round(float(spent or 0.0), BATCH_DECIMALS),
        "deposit": {
            "asset": "BATCH",
            "asset_id": tracker.BATCH_ASSET_ID,
            "decimals": BATCH_DECIMALS,
            "treasury_address": tracker.TREASURY_ADDRESS,
            "network": "mainnet",
            "note": "Send BATCH on CoCo Mainnet to the treasury address from your linked BATCH wallet; deposits credit automatically after finality.",
        },
    }
