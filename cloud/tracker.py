"""
BatchDaddy tracker — persistent SQLite store, REST API, rewards, payouts.

The FastAPI app lives in cloud/main.py. This module adds `/api/*` routes and
the dashboard static mount. The Android worker uses REST over HTTPS; the
desktop CLI can keep using gRPC (main.py wires gRPC to the same functions).

No chain keys live here. BATCH payouts are prepared here and executed by the
separate batchdaddy-payout script on the public nginx host.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import math
import os
import re
import sqlite3
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from fastapi import Body, FastAPI, File, Form, HTTPException, Request, UploadFile
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

import company
import documents
import llm

DB_PATH = os.environ.get("BATCHDADDY_DB", "/opt/batchdaddy/tracker.db")
ADMIN_TOKEN = os.environ.get("BATCHDADDY_ADMIN_TOKEN", "")
ASSET_ID = os.environ.get("BATCH_ASSET_ID", "")
TREASURY_ADDRESS = os.environ.get("BATCH_TREASURY_ADDRESS", "")
REWARD_UPTIME_PER_HOUR = float(os.environ.get("BATCH_REWARD_UPTIME_PER_HOUR", "1.0"))
REWARD_TASK = float(os.environ.get("BATCH_REWARD_TASK", "0.1"))
DAILY_CAP = float(os.environ.get("BATCH_DAILY_CAP", "50"))
ONLINE_SECONDS = int(os.environ.get("BATCHDADDY_ONLINE_SECONDS", "120"))
MAX_RESULT_BYTES = int(os.environ.get("BATCH_MAX_RESULT_BYTES", str(4 * 1024 * 1024)))
REQUIRE_VERIFIED = os.environ.get("BATCH_REQUIRE_VERIFIED", "false").lower() in ("1", "true", "yes", "on")

B58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


# ─── SQLite helpers ──────────────────────────────────────────────────

def _now() -> float:
    return time.time()


def _iso(ts: Optional[float] = None) -> str:
    return datetime.fromtimestamp(ts or _now(), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _today() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def connect() -> sqlite3.Connection:
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    c = sqlite3.connect(DB_PATH, timeout=15)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("PRAGMA busy_timeout=15000")
    return c


def init_db() -> None:
    with connect() as c:
        c.executescript(
            """
            CREATE TABLE IF NOT EXISTS workers (
              worker_id TEXT PRIMARY KEY,
              device_id TEXT UNIQUE NOT NULL,
              device_name TEXT,
              chipset TEXT,
              vendor TEXT,
              driver TEXT,
              api_level TEXT,
              compute_units REAL DEFAULT 0,
              max_memory_mb REAL DEFAULT 0,
              android_version TEXT,
              payout_address TEXT,
              api_token TEXT NOT NULL,
              registered_at REAL NOT NULL,
              last_seen REAL NOT NULL,
              status TEXT DEFAULT 'IDLE',
              battery_pct REAL DEFAULT 0,
              charging INTEGER DEFAULT 0,
              paid_active_seconds REAL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS jobs (
              job_id TEXT PRIMARY KEY,
              name TEXT NOT NULL,
              job_type TEXT DEFAULT 'TENSOR_MATMUL',
              priority INTEGER DEFAULT 50,
              target_workers INTEGER DEFAULT 1,
              state TEXT DEFAULT 'QUEUED',
              total_tasks INTEGER DEFAULT 0,
              completed INTEGER DEFAULT 0,
              failed INTEGER DEFAULT 0,
              submitter TEXT,
              created_at REAL NOT NULL,
              completed_at REAL
            );
            CREATE TABLE IF NOT EXISTS tasks (
              task_id TEXT PRIMARY KEY,
              job_id TEXT NOT NULL,
              status TEXT DEFAULT 'PENDING',
              assigned_worker TEXT,
              payload_b64 TEXT,
              input_b64 TEXT,
              timeout_s INTEGER DEFAULT 300,
              priority INTEGER DEFAULT 50,
              assigned_at REAL,
              completed_at REAL,
              compute_time_ms REAL,
              error TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_tasks_job ON tasks(job_id);
            CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status);
            CREATE TABLE IF NOT EXISTS heartbeats (
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              worker_id TEXT NOT NULL,
              ts REAL NOT NULL,
              battery_pct REAL,
              charging INTEGER,
              cpu_load REAL,
              npu_load REAL,
              memory_used_mb INTEGER,
              status TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_hb_worker_time ON heartbeats(worker_id, ts);
            CREATE TABLE IF NOT EXISTS usage_daily (
              worker_id TEXT NOT NULL,
              date TEXT NOT NULL,
              active_seconds REAL DEFAULT 0,
              charging_seconds REAL DEFAULT 0,
              tasks_completed INTEGER DEFAULT 0,
              compute_ms REAL DEFAULT 0,
              PRIMARY KEY (worker_id, date)
            );
            CREATE TABLE IF NOT EXISTS reward_ledger (
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              worker_id TEXT NOT NULL,
              payout_address TEXT,
              kind TEXT NOT NULL,
              amount REAL NOT NULL,
              job_id TEXT,
              task_id TEXT,
              status TEXT DEFAULT 'pending',
              payout_id TEXT,
              tx_hash TEXT,
              created_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_reward_worker_status ON reward_ledger(worker_id, status);
            CREATE TABLE IF NOT EXISTS payouts (
              payout_id TEXT PRIMARY KEY,
              created_at TEXT NOT NULL,
              total REAL DEFAULT 0,
              count INTEGER DEFAULT 0,
              tx_hash TEXT,
              status TEXT DEFAULT 'prepared',
              note TEXT
            );
            CREATE TABLE IF NOT EXISTS settings (
              key TEXT PRIMARY KEY,
              value TEXT
            );
            CREATE TABLE IF NOT EXISTS payout_items (
              payout_id TEXT NOT NULL,
              address TEXT NOT NULL,
              amount REAL NOT NULL,
              status TEXT NOT NULL DEFAULT 'prepared',
              tx_hash TEXT,
              block TEXT,
              error TEXT,
              updated_at TEXT,
              PRIMARY KEY (payout_id, address)
            );
            """
        )
        cols = [r[1] for r in c.execute("PRAGMA table_info(workers)").fetchall()]
        if "device_secret_hash" not in cols:
            c.execute("ALTER TABLE workers ADD COLUMN device_secret_hash TEXT DEFAULT ''")
        task_cols = [r[1] for r in c.execute("PRAGMA table_info(tasks)").fetchall()]
        for col, ddl in [
            ("result_b64", "TEXT"),
            ("result_sha256", "TEXT"),
            ("result_bytes", "INTEGER DEFAULT 0"),
            ("verified", "INTEGER DEFAULT 0"),
            ("verification_error", "TEXT"),
        ]:
            if col not in task_cols:
                c.execute(f"ALTER TABLE tasks ADD COLUMN {col} {ddl}")
        c.commit()
    company.ensure_schema(c)
    documents.ensure_schema(c)
    llm.ensure_schema(c)


# ─── SS58 validation (prefix 42) ─────────────────────────────────────

def _b58decode(s: str) -> bytes:
    num = 0
    for ch in s:
        idx = B58_ALPHABET.find(ch)
        if idx < 0:
            raise ValueError("bad base58")
        num = num * 58 + idx
    raw = num.to_bytes((num.bit_length() + 7) // 8, "big") if num else b""
    pad = 0
    for ch in s:
        if ch == "1":
            pad += 1
        else:
            break
    return b"\x00" * pad + raw


def valid_ss58(address: str) -> bool:
    try:
        raw = _b58decode((address or "").strip())
        if len(raw) != 35 or raw[0] != 42:
            return False
        checksum = hashlib.blake2b(b"SS58PRE" + raw[:33], digest_size=64).digest()[:2]
        return checksum == raw[33:35]
    except Exception:
        return False


# ─── Models ─────────────────────────────────────────────────────────

class NPUIn(BaseModel):
    chipset: str = ""
    vendor: str = ""
    driver: str = ""
    api_level: str = ""
    compute_units: float = 0
    max_memory_mb: float = 0
    supported_ops: list[str] = Field(default_factory=list)


class RegisterIn(BaseModel):
    device_id: str
    device_secret: str = ""
    device_name: str = ""
    npu: NPUIn = Field(default_factory=NPUIn)
    battery_pct: float = 0
    charging: bool = False
    android_version: str = ""
    payout_address: str = ""
    capabilities: list[str] = Field(default_factory=list)
    app_version: str = ""
    models: Any = Field(default_factory=dict)
    platform: str = ""
    device_class: str = ""
    hardware: dict[str, Any] = Field(default_factory=dict)
    backends: list[str] = Field(default_factory=list)


class HeartbeatIn(BaseModel):
    worker_id: str
    token: str = ""
    battery_pct: float = 0
    charging: bool = False
    cpu_load: float = 0
    npu_load: float = 0
    memory_used_mb: int = 0
    status: str = "IDLE"
    capabilities: list[str] = Field(default_factory=list)
    app_version: str = ""
    models: Any = Field(default_factory=dict)
    platform: str = ""
    device_class: str = ""
    hardware: dict[str, Any] = Field(default_factory=dict)
    backends: list[str] = Field(default_factory=list)


class LLMJobIn(BaseModel):
    job_name: str = "llm-job"
    company_slug: str = ""
    model_id: str = "qwen3.5-0.8b"
    model_sha256: str = ""
    prompt: str = ""
    system_prompt: str = ""
    max_tokens: int = 256
    temperature: float = 0.3
    top_p: float = 0.9
    target_workers: int = 1
    priority: int = 50
    timeout_s: int = 600
    backend_weights: Optional[dict[str, float]] = None


class NextTaskIn(BaseModel):
    worker_id: str
    token: str = ""
    max_tasks: int = 1


class ResultIn(BaseModel):
    worker_id: str
    token: str = ""
    job_id: str
    task_id: str
    data_b64: str = ""
    compute_time_ms: float = 0
    error: str = ""


class JobIn(BaseModel):
    job_name: str
    job_type: str = "TENSOR_MATMUL"
    company_slug: str = ""
    input_b64: str = ""
    payload_b64: str = ""
    target_workers: int = 1
    priority: int = 50
    submitter: str = ""


class PayoutConfirmIn(BaseModel):
    batch_id: str
    tx_hash: str
    results: list[dict[str, Any]] = Field(default_factory=list)


# ─── Workers / usage ────────────────────────────────────────────────

def _secret_hash(secret: str) -> str:
    return hashlib.sha256((secret or "").encode()).hexdigest()


def register_worker(data: RegisterIn, require_secret: bool = True) -> dict[str, Any]:
    payout = (data.payout_address or "").strip()
    if payout and not valid_ss58(payout):
        raise ValueError("Invalid SS58 payout address (prefix 42)")
    if require_secret and not data.device_secret:
        raise ValueError("device_secret required")
    secret_hash = _secret_hash(data.device_secret) if data.device_secret else ""
    now = _now()
    with connect() as c:
        row = c.execute("SELECT * FROM workers WHERE device_id = ?", (data.device_id,)).fetchone()
        if row:
            stored = row["device_secret_hash"] or ""
            if require_secret and stored and not hmac.compare_digest(stored, secret_hash):
                raise PermissionError("Device already registered with a different secret")
            worker_id = row["worker_id"]
            token = row["api_token"]
            caps_json = json.dumps(sorted({c.strip().lower() for c in data.capabilities if c.strip()}))
            models_json = json.dumps(data.models if data.models is not None else {}, separators=(",", ":"))
            c.execute(
                """UPDATE workers SET device_name=?, chipset=?, vendor=?, driver=?, api_level=?,
                   compute_units=?, max_memory_mb=?, android_version=?,
                   payout_address=COALESCE(NULLIF(?, ''), payout_address),
                   device_secret_hash=COALESCE(NULLIF(?, ''), device_secret_hash),
                   last_seen=?, battery_pct=?, charging=?, status='IDLE',
                   capabilities=?, app_version=?, models_json=?,
                   platform=COALESCE(NULLIF(?, ''), platform),
                   device_class=COALESCE(NULLIF(?, ''), device_class),
                   hardware_json=CASE WHEN ?!='' THEN ? ELSE hardware_json END,
                   backends_json=CASE WHEN ?!='' THEN ? ELSE backends_json END
                   WHERE worker_id=?""",
                (data.device_name, data.npu.chipset, data.npu.vendor, data.npu.driver,
                 data.npu.api_level, data.npu.compute_units, data.npu.max_memory_mb,
                 data.android_version, payout, secret_hash, now, data.battery_pct,
                 int(data.charging), caps_json, data.app_version or "", models_json,
                 data.platform or "", data.device_class or "",
                 json.dumps(data.hardware) if data.hardware else "", json.dumps(data.hardware) if data.hardware else "",
                 json.dumps(data.backends) if data.backends else "", json.dumps(data.backends) if data.backends else "",
                 worker_id),
            )
        else:
            worker_id = uuid.uuid4().hex[:8]
            token = uuid.uuid4().hex
            caps_json = json.dumps(sorted({c.strip().lower() for c in data.capabilities if c.strip()}))
            models_json = json.dumps(data.models if data.models is not None else {}, separators=(",", ":"))
            c.execute(
                """INSERT INTO workers
                   (worker_id, device_id, device_name, chipset, vendor, driver, api_level,
                    compute_units, max_memory_mb, android_version, payout_address, api_token,
                    device_secret_hash, registered_at, last_seen, status, battery_pct, charging,
                    capabilities, app_version, models_json, platform, device_class, hardware_json, backends_json)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (worker_id, data.device_id, data.device_name, data.npu.chipset, data.npu.vendor,
                 data.npu.driver, data.npu.api_level, data.npu.compute_units, data.npu.max_memory_mb,
                 data.android_version, payout, token, secret_hash, now, now, "IDLE",
                 data.battery_pct, int(data.charging), caps_json, data.app_version or "", models_json,
                 data.platform or "", data.device_class or "",
                 json.dumps(data.hardware) if data.hardware else "",
                 json.dumps(data.backends) if data.backends else ""),
            )
        c.commit()
    return {
        "worker_id": worker_id,
        "api_token": token,
        "heartbeat_interval_s": 30,
        "payout_address": payout or None,
        "asset_id": ASSET_ID,
    }


def _worker(c: sqlite3.Connection, worker_id: str) -> sqlite3.Row:
    row = c.execute("SELECT * FROM workers WHERE worker_id = ?", (worker_id,)).fetchone()
    if not row:
        raise ValueError("Worker not registered")
    return row


def heartbeat(data: HeartbeatIn, allow_legacy: bool = False) -> dict[str, Any]:
    now = _now()
    with connect() as c:
        row = _worker(c, data.worker_id)
        if not allow_legacy and data.token != row["api_token"]:
            raise PermissionError("Invalid worker token")
        prev = row["last_seen"] or now
        delta = now - prev
        if delta < 0 or delta > 300:
            delta = 0
        c.execute(
            """UPDATE workers SET last_seen=?, battery_pct=?, charging=?, status=? WHERE worker_id=?""",
            (now, data.battery_pct, int(data.charging), data.status or "IDLE", data.worker_id),
        )
        if data.capabilities or data.app_version or data.models or data.platform or data.device_class or data.hardware or data.backends:
            caps_json = json.dumps(sorted({c.strip().lower() for c in data.capabilities if c.strip()}))
            models_json = json.dumps(data.models if data.models is not None else {}, separators=(",", ":"))
            c.execute(
                """UPDATE workers SET capabilities=?, app_version=?, models_json=?,
                   platform=COALESCE(NULLIF(?, ''), platform),
                   device_class=COALESCE(NULLIF(?, ''), device_class),
                   hardware_json=CASE WHEN ?!='' THEN ? ELSE hardware_json END,
                   backends_json=CASE WHEN ?!='' THEN ? ELSE backends_json END
                   WHERE worker_id=?""",
                (caps_json, data.app_version or "", models_json, data.platform or "", data.device_class or "",
                 json.dumps(data.hardware) if data.hardware else "", json.dumps(data.hardware) if data.hardware else "",
                 json.dumps(data.backends) if data.backends else "", json.dumps(data.backends) if data.backends else "",
                 data.worker_id),
            )
        c.execute(
            """INSERT INTO heartbeats (worker_id, ts, battery_pct, charging, cpu_load, npu_load, memory_used_mb, status)
               VALUES (?,?,?,?,?,?,?,?)""",
            (data.worker_id, now, data.battery_pct, int(data.charging), data.cpu_load,
             data.npu_load, data.memory_used_mb, data.status or "IDLE"),
        )
        if delta > 0:
            day = _today()
            c.execute(
                """INSERT INTO usage_daily (worker_id, date, active_seconds, charging_seconds)
                   VALUES (?,?,?,?)
                   ON CONFLICT(worker_id, date) DO UPDATE SET
                     active_seconds = active_seconds + excluded.active_seconds,
                     charging_seconds = charging_seconds + excluded.charging_seconds""",
                (data.worker_id, day, delta, delta if data.charging else 0),
            )
        c.commit()
    return {"acknowledged": True, "backoff_s": 30}


# ─── Jobs / tasks ───────────────────────────────────────────────────

def create_job(data: JobIn) -> dict[str, Any]:
    job_id = uuid.uuid4().hex[:12]
    now = _now()
    with connect() as c:
        company_row = company._company_by_slug(c, data.company_slug) if data.company_slug else None
        if data.company_slug and not company_row:
            raise ValueError("Company not found")
        company_id = company_row["company_id"] if company_row else company.DEFAULT_COMPANY
        asset_id = company_row["asset_id"] if company_row else None
        if company_row:
            workers = c.execute(
                "SELECT COUNT(*) AS n FROM company_members WHERE company_id=? AND status='active'",
                (company_id,),
            ).fetchone()["n"]
        else:
            workers = c.execute("SELECT COUNT(*) AS n FROM workers").fetchone()["n"]
        n = data.target_workers or workers or 1
        n = max(0, min(n, 1000))
        c.execute(
            """INSERT INTO jobs (job_id, name, job_type, priority, target_workers, state,
               total_tasks, completed, failed, submitter, created_at, company_id, reward_asset_id)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (job_id, data.job_name, data.job_type, data.priority, n, "DISPATCHING", n, 0, 0,
             data.submitter or None, now, company_id, asset_id),
        )
        for i in range(n):
            tid = f"{job_id}-{i}"
            c.execute(
                """INSERT INTO tasks (task_id, job_id, status, payload_b64, input_b64, priority)
                   VALUES (?,?,?,?,?,?)""",
                (tid, job_id, "PENDING", data.payload_b64, data.input_b64, data.priority),
            )
        c.commit()
    return {"job_id": job_id, "accepted": True, "estimated_workers": n, "total_tasks": n}


def _caps_match(raw: Any, worker_caps: set[str]) -> bool:
    """All required capability groups must be satisfied; `a|b` means either."""
    if isinstance(raw, list):
        items = [str(x).strip().lower() for x in raw if str(x).strip()]
    else:
        text = str(raw or "").strip()
        if not text:
            return True
        try:
            val = json.loads(text)
            items = [str(x).strip().lower() for x in val if str(x).strip()] if isinstance(val, list) else [text.lower()]
        except Exception:
            items = [x.strip().lower() for x in text.split(",") if x.strip()]
    for req in items:
        alts = [a.strip() for a in req.split("|") if a.strip()]
        if alts and not any(a in worker_caps for a in alts):
            return False
    return True


def _caps_set(raw: Any) -> set[str]:
    if not raw:
        return set()
    if isinstance(raw, list):
        return {str(x).strip().lower() for x in raw if str(x).strip()}
    text = str(raw).strip()
    if not text:
        return set()
    try:
        val = json.loads(text)
        if isinstance(val, list):
            return {str(x).strip().lower() for x in val if str(x).strip()}
    except Exception:
        pass
    return {x.strip().lower() for x in text.split(",") if x.strip()}


def _fail_timed_out_task(c: sqlite3.Connection, task: sqlite3.Row, now: float) -> None:
    c.execute(
        "UPDATE tasks SET status='FAILED', completed_at=?, error=? WHERE task_id=?",
        (now, "task timed out", task["task_id"]),
    )
    c.execute("UPDATE jobs SET failed = failed + 1 WHERE job_id=?", (task["job_id"],))
    if (task["job_type"] or "") == documents.DOC_JOB_TYPE:
        documents.on_task_terminal(c, task["job_id"])
    else:
        job = c.execute("SELECT * FROM jobs WHERE job_id=?", (task["job_id"],)).fetchone()
        if job and job["completed"] + job["failed"] >= job["total_tasks"]:
            state = "COMPLETE" if job["failed"] == 0 else "FAILED"
            c.execute(
                "UPDATE jobs SET state=?, completed_at=? WHERE job_id=?",
                (state, now, task["job_id"]),
            )


def next_task(worker_id: str, token: str = "", allow_legacy: bool = False) -> Optional[dict[str, Any]]:
    with connect() as c:
        row = _worker(c, worker_id)
        if not allow_legacy and token != row["api_token"]:
            raise PermissionError("Invalid worker token")
        now = _now()
        worker_caps = _caps_set(row["capabilities"] if "capabilities" in row.keys() else "")
        worker_model_pairs, worker_model_ids = llm.parse_models_for_worker(
            row["models_json"] if "models_json" in row.keys() else ""
        )
        # Claim atomically: one task can never be handed to two workers.
        c.execute("BEGIN IMMEDIATE")
        stale = c.execute(
            """SELECT t.*, j.job_type FROM tasks t JOIN jobs j ON j.job_id=t.job_id
               WHERE t.status='ASSIGNED' AND t.assigned_at IS NOT NULL AND t.assigned_at + t.timeout_s < ?""",
            (now,),
        ).fetchall()
        for st in stale:
            attempts = int(st["attempts"] or 0)
            max_attempts = int(st["max_attempts"] or 2)
            if attempts >= max_attempts:
                _fail_timed_out_task(c, st, now)
            else:
                c.execute(
                    "UPDATE tasks SET status='PENDING', assigned_worker=NULL, assigned_at=NULL WHERE task_id=?",
                    (st["task_id"],),
                )
        company_ids = company.worker_company_ids(c, worker_id)
        placeholders = ','.join('?' for _ in company_ids)
        candidates = c.execute(
            f"""SELECT t.*, j.job_type FROM tasks t JOIN jobs j ON j.job_id = t.job_id
                WHERE t.status='PENDING'
                  AND (j.company_id IS NULL OR j.company_id IN ({placeholders}))
                ORDER BY t.priority DESC, t.rowid ASC LIMIT 200""",
            tuple(company_ids),
        ).fetchall()
        chosen = None
        for task in candidates:
            if not _caps_match(task["required_caps"] if "required_caps" in task.keys() else "", worker_caps):
                continue
            req_mid = (task["model_id"] or "").lower() if "model_id" in task.keys() and task["model_id"] else ""
            req_sha = (task["model_sha256"] or "").lower() if "model_sha256" in task.keys() and task["model_sha256"] else ""
            if req_mid:
                if req_sha:
                    if (req_mid, req_sha) not in worker_model_pairs:
                        continue
                elif req_mid not in worker_model_ids:
                    continue
            deps_raw = task["depends_on"] or ""
            if deps_raw:
                try:
                    deps = json.loads(deps_raw)
                except Exception:
                    deps = [x for x in str(deps_raw).split(",") if x]
                if deps:
                    ph = ','.join('?' for _ in deps)
                    dep_rows = c.execute(
                        f"SELECT status FROM tasks WHERE task_id IN ({ph})", tuple(deps)
                    ).fetchall()
                    statuses = {d["status"] for d in dep_rows}
                    if any(st not in ("DONE", "FAILED", "CANCELLED") for st in statuses):
                        continue
                    if "DONE" not in statuses:
                        continue
            chosen = task
            break
        if not chosen:
            c.commit()
            return None
        c.execute(
            """UPDATE tasks SET status='ASSIGNED', assigned_worker=?, assigned_at=?,
                      attempts=COALESCE(attempts,0)+1 WHERE task_id=? AND status='PENDING'""",
            (worker_id, now, chosen["task_id"]),
        )
        c.execute("UPDATE jobs SET state='PROCESSING' WHERE job_id=? AND state='DISPATCHING'", (chosen["job_id"],))
        c.commit()
        return {
            "job_id": chosen["job_id"],
            "task_id": chosen["task_id"],
            "job_type": chosen["job_type"] or "",
            "payload_b64": chosen["payload_b64"] or "",
            "input_b64": chosen["input_b64"] or "",
            "timeout_s": chosen["timeout_s"],
            "priority": chosen["priority"],
        }


def _xorshift32(seed: int):
    x = int(seed) & 0xFFFFFFFF
    if x == 0:
        x = 0x12345678
    while True:
        x ^= (x << 13) & 0xFFFFFFFF
        x ^= x >> 17
        x ^= (x << 5) & 0xFFFFFFFF
        x &= 0xFFFFFFFF
        yield x


def _signed32(v: int) -> int:
    return v - 0x100000000 if v >= 0x80000000 else v


def _matmul_i32_hash(payload: dict) -> tuple[str, int, int, int]:
    m, n, k = int(payload["m"]), int(payload["n"]), int(payload["k"])
    seed = int(payload.get("seed", 1))
    if not (1 <= m <= 192 and 1 <= n <= 192 and 1 <= k <= 192):
        raise ValueError("matmul dimensions must be 1..192")
    if m * n > 65536:
        raise ValueError("matmul output too large")
    gen = _xorshift32(seed)
    a = [_signed32(next(gen)) for _ in range(m * k)]
    b = [_signed32(next(gen)) for _ in range(k * n)]
    out = [0] * (m * n)
    for i in range(m):
        for p in range(k):
            av = a[i * k + p]
            if av == 0:
                continue
            base = p * n
            for j in range(n):
                out[i * n + j] = (out[i * n + j] + av * b[base + j]) & 0xFFFFFFFF
    raw = b"".join(v.to_bytes(4, "little") for v in out)
    return hashlib.sha256(raw).hexdigest(), m, n, k


def _decode_result(data_b64: str) -> bytes:
    raw = base64.b64decode(data_b64 or "", validate=True)
    if len(raw) > MAX_RESULT_BYTES:
        raise ValueError(f"result exceeds {MAX_RESULT_BYTES} bytes")
    return raw


def _verify_result(job_type: str, payload_b64: str, raw: bytes) -> tuple[int, str, str]:
    """Return (verified, result_sha256, error)."""
    result_sha = hashlib.sha256(raw).hexdigest()
    if job_type == "MATMUL_I32":
        payload = json.loads(base64.b64decode(payload_b64 or ""))
        expected, m, n, k = _matmul_i32_hash(payload)
        result = json.loads(raw.decode("utf-8"))
        got = str(result.get("sha256", "")).lower()
        if got != expected:
            return 0, got or result_sha, f"matmul hash mismatch (expected {expected})"
        return 1, expected, ""
    if job_type == "INFERENCE":
        result = json.loads(raw.decode("utf-8"))
        payload = json.loads(base64.b64decode(payload_b64 or "")) if payload_b64 else {}
        if payload.get("expected_top1") is not None:
            if int(result.get("top1", -1)) != int(payload["expected_top1"]):
                return 0, result_sha, f"top1 mismatch (expected {payload['expected_top1']})"
            return 1, result_sha, ""
        return 0, result_sha, "no expected_top1 in payload"
    if job_type == documents.DOC_JOB_TYPE:
        return documents.verify_document_result(payload_b64, raw)
    if job_type == llm.LLM_JOB_TYPE:
        return llm.verify_llm_result(payload_b64, raw)
    return 0, result_sha, ""


def complete_task(data: ResultIn, allow_legacy: bool = False) -> dict[str, Any]:
    with connect() as c:
        row = _worker(c, data.worker_id)
        if not allow_legacy and data.token != row["api_token"]:
            raise PermissionError("Invalid worker token")
        task = c.execute(
            """SELECT t.*, j.job_type FROM tasks t JOIN jobs j ON j.job_id=t.job_id
               WHERE t.task_id=? AND t.job_id=?""",
            (data.task_id, data.job_id),
        ).fetchone()
        if not task:
            raise ValueError("Task not found")
        if task["status"] != "ASSIGNED" or task["assigned_worker"] != data.worker_id:
            raise ValueError("Task is not assigned to this worker")

        now = _now()
        ok = not data.error
        error = data.error or None
        result_b64 = data.data_b64 or ""
        result_sha = ""
        result_bytes = 0
        verified = 0
        verification_error = None
        job_type = task["job_type"] or ""

        if ok and result_b64:
            try:
                raw = _decode_result(result_b64)
                result_bytes = len(raw)
                verified, result_sha, verification_error = _verify_result(
                    job_type, task["payload_b64"] or "", raw
                )
                if job_type in ("MATMUL_I32", "INFERENCE", documents.DOC_JOB_TYPE, llm.LLM_JOB_TYPE) and not verified:
                    ok = False
                    error = verification_error or "verification failed"
                elif REQUIRE_VERIFIED and not verified:
                    ok = False
                    error = verification_error or "result is not verified"
            except Exception as exc:
                ok = False
                error = f"result rejected: {exc}"
                verification_error = str(exc)
        elif ok and job_type in (documents.DOC_JOB_TYPE, llm.LLM_JOB_TYPE):
            ok = False
            error = "result required for verification"
            verification_error = error
        elif ok and REQUIRE_VERIFIED and job_type in ("MATMUL_I32", "INFERENCE"):
            ok = False
            error = "result required for verification"

        c.execute(
            """UPDATE tasks SET status=?, assigned_worker=?, completed_at=?, compute_time_ms=?,
               error=?, result_b64=?, result_sha256=?, result_bytes=?, verified=?,
               verification_error=? WHERE task_id=?""",
            ("DONE" if ok else "FAILED", data.worker_id, now, data.compute_time_ms,
             error, result_b64[:MAX_RESULT_BYTES], result_sha or None, result_bytes,
             verified if ok else 0, verification_error, data.task_id),
        )
        if ok:
            c.execute("UPDATE jobs SET completed = completed + 1 WHERE job_id=?", (data.job_id,))
        else:
            c.execute("UPDATE jobs SET failed = failed + 1 WHERE job_id=?", (data.job_id,))
        job = c.execute("SELECT * FROM jobs WHERE job_id=?", (data.job_id,)).fetchone()
        task_weight = 1.0
        meta = {"backend": "", "platform": "", "gpu_name": ""}
        if job_type in (llm.LLM_JOB_TYPE, documents.DOC_JOB_TYPE) and result_b64:
            try:
                meta = llm.result_meta(base64.b64decode(result_b64))
                if job_type == llm.LLM_JOB_TYPE:
                    weights = json.loads(job["backend_weights"] or "{}") if job else {}
                    task_weight = float(weights.get(meta["backend"], llm.DEFAULT_BACKEND_WEIGHTS.get(meta["backend"], 0.5)))
                else:
                    task_weight = 1.0
            except Exception:
                meta = {"backend": "cpu", "platform": "", "gpu_name": ""}
                task_weight = 0.5 if job_type == llm.LLM_JOB_TYPE else 1.0
        if job_type not in (documents.DOC_JOB_TYPE, llm.LLM_JOB_TYPE) and job and job["completed"] + job["failed"] >= job["total_tasks"]:
            state = "COMPLETE" if job["failed"] == 0 else "FAILED"
            c.execute("UPDATE jobs SET state=?, completed_at=? WHERE job_id=?", (state, now, data.job_id))
        if job_type in (llm.LLM_JOB_TYPE, documents.DOC_JOB_TYPE):
            c.execute(
                "UPDATE tasks SET backend=?, platform=?, gpu_name=?, weight=? WHERE task_id=?",
                (meta["backend"], meta["platform"], meta["gpu_name"], task_weight, data.task_id),
            )
            if meta["backend"]:
                c.execute("UPDATE workers SET last_backend=? WHERE worker_id=?", (meta["backend"], data.worker_id))
        if ok and (not REQUIRE_VERIFIED or verified):
            c.execute(
                """INSERT INTO usage_daily (worker_id, date, tasks_completed, compute_ms)
                   VALUES (?,?,1,?)
                   ON CONFLICT(worker_id, date) DO UPDATE SET
                     tasks_completed = tasks_completed + 1,
                     compute_ms = compute_ms + excluded.compute_ms""",
                (data.worker_id, _today(), data.compute_time_ms),
            )
            reward_amount = _accrue_task_reward(c, row, data, task_weight)
            if job_type in (documents.DOC_JOB_TYPE, llm.LLM_JOB_TYPE) and reward_amount and reward_amount > 0:
                c.execute(
                    "UPDATE jobs SET budget_spent = ROUND(budget_spent + ?, 6) WHERE job_id=?",
                    (reward_amount, data.job_id),
                )
        if job_type == documents.DOC_JOB_TYPE:
            documents.on_task_terminal(c, data.job_id)
            job = c.execute("SELECT * FROM jobs WHERE job_id=?", (data.job_id,)).fetchone()
            job_complete = bool(job and job["state"] in ("COMPLETE", "PARTIAL", "FAILED"))
        elif job_type == llm.LLM_JOB_TYPE:
            llm.on_task_terminal(c, data.job_id)
            job = c.execute("SELECT * FROM jobs WHERE job_id=?", (data.job_id,)).fetchone()
            job_complete = bool(job and job["state"] in ("COMPLETE", "PARTIAL", "FAILED"))
        else:
            job_complete = bool(job and job["completed"] + job["failed"] >= job["total_tasks"])
        c.commit()
    return {
        "received": True,
        "job_complete": job_complete,
        "verified": bool(verified and ok),
        "result_sha256": result_sha or None,
        "verification_error": verification_error,
    }


def _accrue_task_reward(c: sqlite3.Connection, worker: sqlite3.Row, data: ResultIn, weight: float = 1.0) -> float:
    handled, amount = company.accrue_company_reward(c, worker, data, weight)
    if handled:
        return float(amount or 0.0)
    address = worker["payout_address"]
    if not address:
        return 0.0
    today_total = c.execute(
        "SELECT COALESCE(SUM(amount),0) AS s FROM reward_ledger WHERE worker_id=? AND substr(created_at,1,10)=?",
        (worker["worker_id"], _today()),
    ).fetchone()["s"]
    remaining = max(0.0, DAILY_CAP - float(today_total or 0))
    amount = math.floor(min(REWARD_TASK * max(0.0, float(weight or 1.0)), remaining) * 100 + 1e-9) / 100
    if amount <= 0:
        return 0.0
    c.execute(
        """INSERT INTO reward_ledger (worker_id, payout_address, kind, amount, job_id, task_id, status, created_at, weight)
           VALUES (?,?,?,?,?,?,?,?,?)""",
        (worker["worker_id"], address, "task", amount, data.job_id, data.task_id, "pending", _iso(), round(float(weight or 1.0), 4)),
    )
    return amount


def get_job(job_id: str) -> Optional[dict[str, Any]]:
    with connect() as c:
        j = c.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
        if not j:
            return None
        tasks = c.execute("SELECT status, COUNT(*) AS n FROM tasks WHERE job_id=? GROUP BY status", (job_id,)).fetchall()
        return {**dict(j), "tasks_by_status": {r["status"]: r["n"] for r in tasks}}


def list_jobs(limit: int = 100) -> list[dict[str, Any]]:
    with connect() as c:
        rows = c.execute("SELECT * FROM jobs ORDER BY created_at DESC LIMIT ?", (limit,)).fetchall()
        return [dict(r) for r in rows]


def list_workers() -> list[dict[str, Any]]:
    now = _now()
    with connect() as c:
        rows = c.execute("SELECT * FROM workers ORDER BY last_seen DESC").fetchall()
        out = []
        for r in rows:
            pending = c.execute(
                "SELECT COALESCE(SUM(amount),0) AS s FROM reward_ledger WHERE worker_id=? AND status IN ('pending','prepared')",
                (r["worker_id"],),
            ).fetchone()["s"]
            usage = c.execute(
                "SELECT COALESCE(SUM(active_seconds),0) AS s FROM usage_daily WHERE worker_id=?",
                (r["worker_id"],),
            ).fetchone()["s"]
            item = dict(r)
            item.pop("api_token", None)
            item.pop("device_id", None)
            item.pop("device_secret_hash", None)
            try:
                item["hardware"] = json.loads(r["hardware_json"]) if r["hardware_json"] else {}
            except Exception:
                item["hardware"] = {}
            try:
                item["backends"] = json.loads(r["backends_json"]) if r["backends_json"] else []
            except Exception:
                item["backends"] = []
            try:
                item["models"] = json.loads(r["models_json"]) if r["models_json"] else {}
            except Exception:
                item["models"] = {}
            out.append({
                **item,
                "online": (now - float(r["last_seen"] or 0)) < ONLINE_SECONDS,
                "pending_batch": round(float(pending or 0), 4),
                "uptime_seconds": round(float(usage or 0), 1),
            })
        return out


# ─── Rewards / payouts ──────────────────────────────────────────────

def rewards(worker_id: Optional[str] = None) -> dict[str, Any]:
    with connect() as c:
        where = "WHERE worker_id=?" if worker_id else ""
        args = (worker_id,) if worker_id else ()
        rows = c.execute(
            f"""SELECT worker_id, payout_address, kind, status, ROUND(SUM(amount),2) AS amount
                FROM reward_ledger {where} GROUP BY worker_id, payout_address, kind, status""",
            args,
        ).fetchall()
        return {"rows": [dict(r) for r in rows]}


def _pending_uptime(c: sqlite3.Connection, worker: sqlite3.Row) -> tuple[float, float]:
    total = c.execute(
        "SELECT COALESCE(SUM(active_seconds),0) AS s FROM usage_daily WHERE worker_id=?",
        (worker["worker_id"],),
    ).fetchone()["s"]
    delta = max(0.0, float(total or 0) - float(worker["paid_active_seconds"] or 0))
    amount = round((delta / 3600.0) * REWARD_UPTIME_PER_HOUR, 4)
    return delta, amount


def prepare_payouts() -> dict[str, Any]:
    batch_id = uuid.uuid4().hex[:12]
    now = _iso()
    payments: dict[str, dict[str, Any]] = {}
    with connect() as c:
        workers = c.execute("SELECT * FROM workers WHERE payout_address IS NOT NULL AND payout_address != ''").fetchall()
        for w in workers:
            delta, uptime_amount = _pending_uptime(c, w)
            consumed = delta
            if uptime_amount > 0:
                today_total = c.execute(
                    "SELECT COALESCE(SUM(amount),0) AS s FROM reward_ledger WHERE worker_id=? AND substr(created_at,1,10)=?",
                    (w["worker_id"], _today()),
                ).fetchone()["s"]
                remaining_cap = max(0.0, DAILY_CAP - float(today_total or 0))
                # BATCH has 2 decimals. Floor so we never accrue a fraction the
                # chain cannot represent, and only consume the seconds paid for.
                paid_amount = math.floor(min(uptime_amount, remaining_cap) * 100 + 1e-9) / 100
                consumed = delta * (paid_amount / uptime_amount) if uptime_amount > 0 else 0.0
                if paid_amount > 0:
                    c.execute(
                        """INSERT INTO reward_ledger (worker_id, payout_address, kind, amount, status, created_at)
                           VALUES (?,?,?,?,?,?)""",
                        (w["worker_id"], w["payout_address"], "uptime", paid_amount, "pending", now),
                    )
            c.execute(
                "UPDATE workers SET paid_active_seconds=? WHERE worker_id=?",
                (float(w["paid_active_seconds"] or 0) + consumed, w["worker_id"]),
            )

        pending = c.execute(
            "SELECT * FROM reward_ledger WHERE status='pending' AND payout_address IS NOT NULL AND payout_address != ''"
        ).fetchall()
        for r in pending:
            addr = r["payout_address"]
            p = payments.setdefault(addr, {"address": addr, "amount": 0.0, "workers": []})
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
            "INSERT INTO payouts (payout_id, created_at, total, count, status) VALUES (?,?,?,?,?)",
            (batch_id, now, total, len(payments), "prepared"),
        )
        c.commit()
    return {"batch_id": batch_id, "total": total, "count": len(payments), "payments": list(payments.values())}


def confirm_payout(data: PayoutConfirmIn) -> dict[str, Any]:
    with connect() as c:
        results = data.results or []
        paid = 0
        for r in results:
            addr = str(r.get("address") or "")
            tx = r.get("tx_hash") or data.tx_hash
            if not addr or not tx:
                continue
            cur = c.execute(
                """UPDATE payout_items SET status='paid', tx_hash=?, block=?, error=NULL, updated_at=?
                   WHERE payout_id=? AND address=?""",
                (tx, r.get("block"), _iso(), data.batch_id, addr),
            )
            paid += max(0, cur.rowcount)
            c.execute(
                """UPDATE reward_ledger SET status='paid', tx_hash=?
                   WHERE payout_id=? AND payout_address=? AND status='prepared'""",
                (tx, data.batch_id, addr),
            )
        if not results:
            # Legacy single-tx confirmation: mark everything paid.
            c.execute(
                "UPDATE reward_ledger SET status='paid', tx_hash=? WHERE payout_id=? AND status='prepared'",
                (data.tx_hash, data.batch_id),
            )
            c.execute(
                "UPDATE payout_items SET status='paid', tx_hash=?, updated_at=? WHERE payout_id=? AND status='prepared'",
                (data.tx_hash, _iso(), data.batch_id),
            )
            paid = c.execute("SELECT COUNT(*) AS n FROM payout_items WHERE payout_id=?", (data.batch_id,)).fetchone()["n"]
        remaining = c.execute(
            "SELECT COUNT(*) AS n FROM payout_items WHERE payout_id=? AND status='prepared'",
            (data.batch_id,),
        ).fetchone()["n"]
        status = "paid" if remaining == 0 and (paid > 0 or not results) else ("partial" if paid > 0 else "prepared")
        c.execute(
            "UPDATE payouts SET status=?, tx_hash=?, results_json=? WHERE payout_id=?",
            (status, data.tx_hash, json.dumps(results)[:100000], data.batch_id),
        )
        c.commit()
    return {"ok": True, "batch_id": data.batch_id, "tx_hash": data.tx_hash,
            "status": status, "paid": paid, "remaining": remaining}


def list_payouts(limit: int = 100) -> list[dict[str, Any]]:
    with connect() as c:
        rows = c.execute("SELECT * FROM payouts ORDER BY created_at DESC LIMIT ?", (limit,)).fetchall()
        return [dict(r) for r in rows]


def summary() -> dict[str, Any]:
    now = _now()
    with connect() as c:
        workers = c.execute("SELECT COUNT(*) AS n FROM workers").fetchone()["n"]
        online = c.execute("SELECT COUNT(*) AS n FROM workers WHERE last_seen > ?", (now - ONLINE_SECONDS,)).fetchone()["n"]
        jobs = c.execute("SELECT state, COUNT(*) AS n FROM jobs GROUP BY state").fetchall()
        tasks = c.execute("SELECT status, COUNT(*) AS n FROM tasks GROUP BY status").fetchall()
        # The top-level cards are the platform BATCH pool only; company coins
        # are reported per company so dev BATCH and mainnet BATCH never mix.
        pending = c.execute(
            "SELECT COALESCE(SUM(amount),0) AS s FROM reward_ledger "
            "WHERE status IN ('pending','prepared') AND (company_id IS NULL OR company_id=?)",
            (company.DEFAULT_COMPANY,),
        ).fetchone()["s"]
        paid = c.execute(
            "SELECT COALESCE(SUM(amount),0) AS s FROM reward_ledger "
            "WHERE status='paid' AND (company_id IS NULL OR company_id=?)",
            (company.DEFAULT_COMPANY,),
        ).fetchone()["s"]
        uptime = c.execute("SELECT COALESCE(SUM(active_seconds),0) AS s FROM usage_daily").fetchone()["s"]
        return {
            "workers": workers,
            "online": online,
            "jobs_by_state": {r["state"]: r["n"] for r in jobs},
            "tasks_by_status": {r["status"]: r["n"] for r in tasks},
            "pending_batch": round(float(pending or 0), 4),
            "paid_batch": round(float(paid or 0), 4),
            "uptime_seconds": round(float(uptime or 0), 1),
            "asset_id": ASSET_ID or None,
            "treasury_address": TREASURY_ADDRESS or None,
            "reward_uptime_per_hour": REWARD_UPTIME_PER_HOUR,
            "reward_task": REWARD_TASK,
            "daily_cap": DAILY_CAP,
        }


# ─── FastAPI routes ────────────────────────────────────────────────

def _is_admin(request: Request) -> bool:
    if not ADMIN_TOKEN:
        return False
    token = request.headers.get("x-admin-token") or request.headers.get("authorization", "").removeprefix("Bearer ").strip()
    return hmac.compare_digest(token, ADMIN_TOKEN)


def _admin(request: Request) -> None:
    if not ADMIN_TOKEN:
        raise HTTPException(status_code=503, detail="Admin token is not configured on the tracker")
    token = request.headers.get("x-admin-token") or request.headers.get("authorization", "").removeprefix("Bearer ").strip()
    if not hmac.compare_digest(token, ADMIN_TOKEN):
        raise HTTPException(status_code=401, detail="Admin token required")


def _request_company_token(request: Request) -> str:
    return request.headers.get("x-company-token") or request.headers.get("authorization", "").removeprefix("Bearer ").strip()


def _require_company_or_admin(request: Request, slug: str) -> str:
    """Authorize a job submission: admin token, or the company's own token."""
    if _is_admin(request):
        if not slug:
            raise HTTPException(status_code=400, detail="company_slug required")
        return slug
    slug = (slug or "").strip().lower()
    token = _request_company_token(request)
    if not slug or not token:
        raise HTTPException(status_code=403, detail="Company token or admin token required")
    with connect() as c:
        comp = company._company_by_slug(c, slug)
        if not comp or not company._company_token_ok(c, comp, token):
            raise HTTPException(status_code=403, detail="Invalid company token")
        if comp["status"] != "active":
            raise HTTPException(status_code=403, detail="Company is not active")
    return slug


def _authorize_job_read(request: Request, job_id: str) -> None:
    with connect() as c:
        job = c.execute("SELECT company_id FROM jobs WHERE job_id=?", (job_id,)).fetchone()
        if not job:
            raise HTTPException(status_code=404, detail="Job not found")
        slug = None
        if job["company_id"]:
            row = c.execute("SELECT slug FROM companies WHERE company_id=?", (job["company_id"],)).fetchone()
            slug = row["slug"] if row else None
    if _is_admin(request):
        return
    token = _request_company_token(request)
    with connect() as c:
        comp = company._company_by_slug(c, slug) if slug else None
        if not comp or not company._company_token_ok(c, comp, token):
            raise HTTPException(status_code=403, detail="Company token or admin token required")
        if comp["status"] != "active":
            raise HTTPException(status_code=403, detail="Company is not active")


def register_routes(app: FastAPI) -> None:
    static_dir = Path(__file__).parent / "static"
    if static_dir.exists():
        app.mount("/static", StaticFiles(directory=str(static_dir)), name="static")
    downloads_dir = Path("/opt/batchdaddy/downloads")
    downloads_dir.mkdir(parents=True, exist_ok=True)
    app.mount("/downloads", StaticFiles(directory=str(downloads_dir)), name="downloads")

    @app.get("/")
    def dashboard():
        index = static_dir / "index.html"
        if index.exists():
            return FileResponse(str(index))
        return JSONResponse({"service": "batchdaddy-tracker", "docs": "/docs"})

    @app.get("/api/health")
    def health():
        return {"status": "ok", "service": "batchdaddy-tracker", "asset_id": ASSET_ID or None, "time": _iso()}

    @app.post("/api/worker/register")
    def api_register(data: RegisterIn):
        try:
            return register_worker(data)
        except PermissionError as e:
            raise HTTPException(status_code=409, detail=str(e))
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))

    @app.post("/api/worker/heartbeat")
    def api_heartbeat(data: HeartbeatIn):
        try:
            return heartbeat(data)
        except PermissionError as e:
            raise HTTPException(status_code=403, detail=str(e))
        except ValueError as e:
            raise HTTPException(status_code=404, detail=str(e))

    @app.post("/api/worker/next-task")
    def api_next_task(data: NextTaskIn):
        try:
            return next_task(data.worker_id, data.token) or JSONResponse({"task": None})
        except PermissionError as e:
            raise HTTPException(status_code=403, detail=str(e))
        except ValueError as e:
            raise HTTPException(status_code=404, detail=str(e))

    @app.post("/api/worker/result")
    def api_result(data: ResultIn):
        try:
            return complete_task(data)
        except PermissionError as e:
            raise HTTPException(status_code=403, detail=str(e))
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))

    @app.post("/api/jobs")
    def api_create_job(request: Request, data: JobIn):
        slug = data.company_slug.strip().lower() if data.company_slug else ""
        if not _is_admin(request):
            slug = _require_company_or_admin(request, slug)
            data = data.model_copy(update={"company_slug": slug})
        elif slug:
            data = data.model_copy(update={"company_slug": slug})
        return create_job(data)

    @app.get("/api/models")
    def api_models():
        return {"models": llm.list_models()}

    @app.get("/api/models/{model_id}")
    def api_model(model_id: str):
        m = llm.get_model(model_id)
        if not m:
            raise HTTPException(status_code=404, detail="Model not found")
        return m

    @app.post("/api/models/sync")
    def api_models_sync(request: Request, payload: dict = Body(...)):
        _admin(request)
        try:
            return llm.sync_manifest(payload)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))

    @app.post("/api/models")
    def api_register_model(request: Request, payload: dict = Body(...)):
        if _is_admin(request):
            try:
                return llm.register_model(payload, source="admin", status="active")
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))
        slug = str(payload.get("company_slug") or "").strip().lower()
        _require_company_or_admin(request, slug)
        try:
            m = llm.register_model(payload, source="custom:" + slug, status="pending")
            return {"model": m, "status": "pending", "note": "Waiting for admin approval before jobs can target it"}
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))

    @app.post("/api/models/{model_id}/approve")
    def api_approve_model(request: Request, model_id: str, payload: dict = Body(default={})):
        _admin(request)
        try:
            return llm.set_model_status(model_id, str((payload or {}).get("status") or "active"))
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))

    @app.post("/api/jobs/llm")
    def api_create_llm_job(request: Request, data: LLMJobIn):
        slug = _require_company_or_admin(request, data.company_slug)
        try:
            return llm.create_llm_job(data, slug, submitter="desktop-web")
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))

    @app.get("/api/tracker/backend-stats")
    def api_backend_stats():
        return llm.backend_stats()

    @app.post("/api/jobs/doc")
    def api_create_doc_job(
        request: Request,
        file: UploadFile = File(...),
        job_name: str = Form(""),
        company_slug: str = Form(""),
        analysis_mode: str = Form("none"),
        analysis_prompt: str = Form(""),
        fields_schema: str = Form(""),
        pages_per_task: int = Form(2),
        replicas: int = Form(1),
        priority: int = Form(50),
    ):
        slug = _require_company_or_admin(request, company_slug)
        try:
            limit = documents.max_doc_bytes()
            data = file.file.read(limit + 1)
            if len(data) > limit:
                raise ValueError(f"document exceeds {limit} bytes")
            return documents.plan_document_job(
                company_slug=slug,
                filename=file.filename or "document",
                data=data,
                mime=file.content_type or "",
                job_name=job_name,
                analysis_mode=analysis_mode,
                analysis_prompt=analysis_prompt,
                fields_schema=fields_schema or None,
                pages_per_task=pages_per_task,
                replicas=replicas,
                priority=priority,
                submitter="company",
            )
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))

    @app.get("/api/jobs")
    def api_jobs():
        return {"jobs": list_jobs()}

    @app.get("/api/jobs/{job_id}")
    def api_job(job_id: str):
        j = get_job(job_id)
        if not j:
            raise HTTPException(status_code=404, detail="Job not found")
        return j

    @app.get("/api/jobs/{job_id}/results")
    def api_job_results(request: Request, job_id: str):
        _admin(request)
        include = request.query_params.get("include_data") in ("1", "true", "yes")
        cols = ("task_id,job_id,status,assigned_worker,compute_time_ms,error,"
                "result_sha256,result_bytes,verified,verification_error,backend,platform,weight,model_id")
        if include:
            cols += ",result_b64"
        with connect() as c:
            rows = c.execute(
                f"SELECT {cols} FROM tasks WHERE job_id=? ORDER BY task_id", (job_id,)
            ).fetchall()
        return {"job_id": job_id, "tasks": [dict(r) for r in rows]}

    @app.get("/api/tasks/{task_id}/result")
    def api_task_result(request: Request, task_id: str):
        _admin(request)
        include = request.query_params.get("include_data") in ("1", "true", "yes")
        cols = ("task_id,job_id,status,assigned_worker,compute_time_ms,error,"
                "result_sha256,result_bytes,verified,verification_error,backend,platform,weight,model_id")
        if include:
            cols += ",result_b64"
        with connect() as c:
            row = c.execute(f"SELECT {cols} FROM tasks WHERE task_id=?", (task_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Task not found")
        return dict(row)

    @app.get("/api/jobs/{job_id}/document")
    def api_job_document(request: Request, job_id: str):
        _authorize_job_read(request, job_id)
        try:
            return documents.get_job_document(job_id)
        except ValueError as e:
            raise HTTPException(status_code=404, detail=str(e))

    @app.get("/api/jobs/{job_id}/input")
    def api_job_input(request: Request, job_id: str):
        _authorize_job_read(request, job_id)
        try:
            info = documents.job_input_response(job_id)
        except FileNotFoundError as e:
            raise HTTPException(status_code=410, detail=str(e))
        except ValueError as e:
            raise HTTPException(status_code=404, detail=str(e))
        if info["storage"] == "r2":
            try:
                url = documents.presigned_input_url("r2", info["storage_key"], ttl_s=3600)
            except Exception as e:
                raise HTTPException(status_code=502, detail=f"storage error: {str(e)[:120]}")
            return RedirectResponse(url, status_code=302)
        path = documents.local_input_path(info["storage"], info["storage_key"])
        if not path:
            raise HTTPException(status_code=410, detail="input purged or unavailable")
        return FileResponse(str(path), media_type=info["mime"], filename=info["filename"])

    @app.get("/api/worker/task-input/{task_id}")
    def api_worker_task_input(request: Request, task_id: str):
        worker_id = request.headers.get("x-worker-id", "")
        token = request.headers.get("x-worker-token", "")
        with connect() as c:
            row = c.execute(
                """SELECT t.*, j.job_type FROM tasks t JOIN jobs j ON j.job_id=t.job_id
                   WHERE t.task_id=?""",
                (task_id,),
            ).fetchone()
            if not row:
                raise HTTPException(status_code=404, detail="Task not found")
            if not worker_id:
                raise HTTPException(status_code=403, detail="Worker headers required")
            worker = _worker(c, worker_id)
            if not hmac.compare_digest(worker["api_token"] or "", token or ""):
                raise HTTPException(status_code=403, detail="Invalid worker token")
            if row["status"] != "ASSIGNED" or row["assigned_worker"] != worker_id:
                raise HTTPException(status_code=403, detail="Task is not assigned to this worker")
            if (row["job_type"] or "") != documents.DOC_JOB_TYPE:
                raise HTTPException(status_code=400, detail="Task has no downloadable input")
            if (row["stage"] or "map") == "reduce":
                return JSONResponse(documents.build_reduce_input(c, row))
            inp = documents.get_input_row(c, row["job_id"])
            if not inp:
                raise HTTPException(status_code=410, detail="input purged or unavailable")
            if inp["storage"] == "r2":
                try:
                    url = documents.presigned_input_url("r2", inp["storage_key"], ttl_s=600)
                except Exception as e:
                    raise HTTPException(status_code=502, detail=f"storage error: {str(e)[:120]}")
                return RedirectResponse(url, status_code=302)
            path = documents.local_input_path(inp["storage"], inp["storage_key"])
            if not path:
                raise HTTPException(status_code=410, detail="input purged or unavailable")
            headers = {"X-Input-Sha256": inp["sha256"], "X-Input-Bytes": str(inp["bytes"])}
            return FileResponse(str(path), media_type=inp["mime"], headers=headers)

    @app.get("/api/workers")
    def api_workers():
        return {"workers": list_workers()}

    @app.get("/api/workers/{worker_id}")
    def api_worker(worker_id: str):
        for w in list_workers():
            if w["worker_id"] == worker_id:
                return w
        raise HTTPException(status_code=404, detail="Worker not found")

    @app.get("/api/tracker/summary")
    def api_summary():
        return summary()

    @app.get("/api/tracker/rewards")
    def api_rewards(worker_id: Optional[str] = None):
        return rewards(worker_id)

    @app.get("/api/tracker/payouts")
    def api_payouts():
        return {"payouts": list_payouts()}

    @app.post("/api/tracker/payouts/{batch_id}/cancel")
    def api_cancel_payout(request: Request, batch_id: str):
        _admin(request)
        with connect() as c:
            payout = c.execute("SELECT * FROM payouts WHERE payout_id=?", (batch_id,)).fetchone()
            if not payout:
                raise HTTPException(status_code=404, detail="Payout batch not found")
            if payout["status"] != "prepared":
                raise HTTPException(status_code=400, detail="Only a prepared batch can be cancelled")
            c.execute(
                "UPDATE reward_ledger SET status='pending', payout_id=NULL WHERE payout_id=? AND status='prepared'",
                (batch_id,),
            )
            c.execute("UPDATE payouts SET status='cancelled' WHERE payout_id=?", (batch_id,))
            c.commit()
        return {"ok": True, "batch_id": batch_id, "status": "cancelled"}

    @app.get("/api/tracker/payouts/{batch_id}")
    def api_payout(batch_id: str):
        with connect() as c:
            payout = c.execute("SELECT * FROM payouts WHERE payout_id=?", (batch_id,)).fetchone()
            if not payout:
                raise HTTPException(status_code=404, detail="Payout batch not found")
            rows = c.execute(
                "SELECT worker_id, payout_address, kind, amount FROM reward_ledger WHERE payout_id=?",
                (batch_id,),
            ).fetchall()
            payments = {}
            for r in rows:
                p = payments.setdefault(r["payout_address"], {"address": r["payout_address"], "amount": 0.0, "workers": []})
                p["amount"] = round(p["amount"] + float(r["amount"]), 4)
                if r["worker_id"] not in p["workers"]:
                    p["workers"].append(r["worker_id"])
            items = c.execute(
                "SELECT address, amount, status, tx_hash, block, error, updated_at FROM payout_items WHERE payout_id=? ORDER BY address",
                (batch_id,),
            ).fetchall()
            return {"payout": dict(payout), "payments": list(payments.values()),
                    "items": [dict(r) for r in items]}

    @app.post("/api/tracker/payouts/prepare")
    def api_prepare(request: Request):
        _admin(request)
        return prepare_payouts()

    @app.post("/api/tracker/payouts/confirm")
    def api_confirm(request: Request, data: PayoutConfirmIn):
        _admin(request)
        return confirm_payout(data)

    company.register_routes(app, connect, _admin)
