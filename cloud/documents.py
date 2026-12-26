"""Document OCR + Qwen analysis jobs, private input storage, 72h retention,
webhook export, and BATCH storage-credit scaffolding for BatchDaddy.

This module is imported by tracker.py and company.py. It deliberately avoids
importing tracker at module load time (local imports inside functions) to keep
the FastAPI wiring simple.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import io
import json
import math
import os
import secrets
import sqlite3
import threading
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

DOC_JOB_TYPE = "DOC_OCR_ANALYZE"
JOB_TYPE = DOC_JOB_TYPE

ANALYSIS_MODES = ("none", "summary", "fields", "classify")
MAX_PAGES_PER_TASK = 4
MAX_REPLICAS = 3
TASK_TIMEOUT_S = 900
MAX_ATTEMPTS = 2
RESULT_MAX_CHARS = 100_000

_bg_lock = threading.Lock()
_bg_thread: Optional[threading.Thread] = None


# ─── config helpers ─────────────────────────────────────────────────

def _env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, str(default)))
    except ValueError:
        return default


def retention_hours() -> float:
    try:
        return float(os.environ.get("BATCH_RETENTION_HOURS", "72"))
    except ValueError:
        return 72.0


def max_doc_bytes() -> int:
    return _env_int("BATCH_MAX_DOC_BYTES", 20 * 1024 * 1024)


def max_doc_pages() -> int:
    return _env_int("BATCH_MAX_DOC_PAGES", 50)


def _now() -> float:
    return time.time()


def _today() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def _iso(ts: Optional[float] = None) -> str:
    return datetime.fromtimestamp(ts or _now(), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _today_start() -> float:
    dt = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    return dt.timestamp()


def _has_col(c: sqlite3.Connection, table: str, col: str) -> bool:
    return any(r[1] == col for r in c.execute(f"PRAGMA table_info({table})").fetchall())


def _input_dir() -> Path:
    p = Path(os.environ.get("BATCH_INPUT_DIR", "/var/lib/batchdaddy/inputs"))
    p.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(p, 0o700)
    except OSError:
        pass
    return p


# ─── schema ─────────────────────────────────────────────────────────

def ensure_schema(c: sqlite3.Connection) -> None:
    c.executescript(
        """
        CREATE TABLE IF NOT EXISTS job_inputs (
          job_id TEXT PRIMARY KEY,
          filename TEXT NOT NULL,
          mime TEXT NOT NULL,
          bytes INTEGER NOT NULL,
          sha256 TEXT NOT NULL,
          storage TEXT NOT NULL,
          storage_key TEXT NOT NULL,
          created_at REAL NOT NULL,
          expires_at REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS webhook_deliveries (
          delivery_id TEXT PRIMARY KEY,
          job_id TEXT NOT NULL,
          company_id TEXT NOT NULL,
          url TEXT NOT NULL,
          status TEXT NOT NULL DEFAULT 'pending',
          attempts INTEGER NOT NULL DEFAULT 0,
          last_status_code INTEGER,
          last_error TEXT,
          package_sha256 TEXT,
          created_at REAL NOT NULL,
          next_attempt_at REAL NOT NULL,
          delivered_at REAL
        );
        CREATE INDEX IF NOT EXISTS idx_webhook_status ON webhook_deliveries(status, next_attempt_at);
        CREATE TABLE IF NOT EXISTS storage_credits (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          company_id TEXT NOT NULL,
          asset_id INTEGER NOT NULL,
          kind TEXT NOT NULL DEFAULT 'deposit',
          amount REAL NOT NULL,
          tx_hash TEXT,
          note TEXT,
          created_at TEXT NOT NULL
        );
        CREATE UNIQUE INDEX IF NOT EXISTS idx_storage_credit_tx ON storage_credits(tx_hash) WHERE tx_hash IS NOT NULL;
        """
    )
    for col, ddl in [
        ("stage", "TEXT DEFAULT 'task'"),
        ("chunk_index", "INTEGER"),
        ("page_start", "INTEGER"),
        ("page_end", "INTEGER"),
        ("replica_index", "INTEGER DEFAULT 0"),
        ("replicas", "INTEGER DEFAULT 1"),
        ("required_caps", "TEXT DEFAULT ''"),
        ("depends_on", "TEXT DEFAULT ''"),
        ("attempts", "INTEGER DEFAULT 0"),
        ("max_attempts", "INTEGER DEFAULT 2"),
    ]:
        if not _has_col(c, "tasks", col):
            c.execute(f"ALTER TABLE tasks ADD COLUMN {col} {ddl}")
    for col, ddl in [
        ("page_count", "INTEGER"),
        ("pages_per_task", "INTEGER"),
        ("replicas", "INTEGER DEFAULT 1"),
        ("analysis_mode", "TEXT DEFAULT 'none'"),
        ("analysis_prompt", "TEXT DEFAULT ''"),
        ("fields_schema", "TEXT"),
        ("reward_per_task", "REAL"),
        ("budget_amount", "REAL DEFAULT 0"),
        ("budget_spent", "REAL DEFAULT 0"),
        ("budget_released", "REAL DEFAULT 0"),
        ("input_sha256", "TEXT"),
        ("input_mime", "TEXT"),
        ("input_bytes", "INTEGER"),
        ("input_storage", "TEXT"),
        ("input_key", "TEXT"),
        ("expires_at", "REAL"),
        ("purged_at", "REAL"),
        ("export_status", "TEXT DEFAULT ''"),
        ("export_attempts", "INTEGER DEFAULT 0"),
        ("export_last_error", "TEXT"),
        ("exported_at", "REAL"),
        ("export_sha256", "TEXT"),
    ]:
        if not _has_col(c, "jobs", col):
            c.execute(f"ALTER TABLE jobs ADD COLUMN {col} {ddl}")
    for col, ddl in [
        ("capabilities", "TEXT DEFAULT ''"),
        ("app_version", "TEXT DEFAULT ''"),
        ("models_json", "TEXT DEFAULT ''"),
    ]:
        if not _has_col(c, "workers", col):
            c.execute(f"ALTER TABLE workers ADD COLUMN {col} {ddl}")
    c.commit()


# ─── storage (Cloudflare R2 via S3 API, local private fallback) ────

def _r2_enabled() -> bool:
    return bool(
        (os.environ.get("R2_ENDPOINT") or os.environ.get("R2_ACCOUNT_ID"))
        and os.environ.get("R2_ACCESS_KEY_ID")
        and os.environ.get("R2_SECRET_ACCESS_KEY")
        and (os.environ.get("R2_BUCKET") or os.environ.get("R2_INPUT_BUCKET"))
    )


def _r2_bucket() -> str:
    return os.environ.get("R2_INPUT_BUCKET") or os.environ.get("R2_BUCKET") or ""


def _r2_client():
    import boto3
    from botocore.config import Config

    endpoint = os.environ.get("R2_ENDPOINT")
    if not endpoint:
        endpoint = f"https://{os.environ['R2_ACCOUNT_ID']}.r2.cloudflarestorage.com"
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        region_name="auto",
        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
        config=Config(signature_version="s3v4", retries={"max_attempts": 3}),
    )


def storage_backend() -> str:
    return "r2" if _r2_enabled() else "local"


def put_input(job_id: str, sha256: str, data: bytes, mime: str) -> tuple[str, str]:
    key = f"inputs/{job_id}/{sha256}"
    if _r2_enabled():
        _r2_client().put_object(
            Bucket=_r2_bucket(), Key=key, Body=data, ContentType=mime,
            Metadata={"job-id": job_id, "sha256": sha256},
        )
        return "r2", key
    root = _input_dir()
    target = root / job_id / sha256
    target.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(target.parent, 0o700)
    except OSError:
        pass
    tmp = target.with_suffix(".part")
    tmp.write_bytes(data)
    try:
        os.chmod(tmp, 0o600)
    except OSError:
        pass
    os.replace(tmp, target)
    return "local", f"{job_id}/{sha256}"


def _local_input_path(storage_key: str) -> Path:
    # storage_key is relative (<job_id>/<sha>); never allow traversal.
    rel = Path(storage_key)
    root = _input_dir().resolve()
    p = (root / rel).resolve()
    if root not in p.parents and p != root:
        raise ValueError("invalid local storage key")
    return p


def delete_input(storage: str, storage_key: str) -> bool:
    if storage == "r2":
        _r2_client().delete_object(Bucket=_r2_bucket(), Key=storage_key)
        return True
    p = _local_input_path(storage_key)
    try:
        p.unlink()
    except FileNotFoundError:
        pass
    try:
        p.parent.rmdir()
    except OSError:
        pass
    return True


def presigned_input_url(storage: str, storage_key: str, ttl_s: int = 600) -> Optional[str]:
    if storage == "r2":
        return _r2_client().generate_presigned_url(
            "get_object",
            Params={"Bucket": _r2_bucket(), "Key": storage_key},
            ExpiresIn=max(60, min(int(ttl_s), 86400)),
        )
    return None


def local_input_path(storage: str, storage_key: str) -> Optional[Path]:
    if storage != "local":
        return None
    p = _local_input_path(storage_key)
    if not p.is_file():
        return None
    return p


# ─── PDF / image validation ─────────────────────────────────────────

def _inspect_document(filename: str, mime: str, data: bytes) -> tuple[str, int]:
    """Return (resolved_mime, page_count) or raise ValueError."""
    if not data:
        raise ValueError("empty document")
    if len(data) > max_doc_bytes():
        raise ValueError(f"document exceeds {max_doc_bytes()} bytes")
    name = (filename or "").lower()
    mime = (mime or "").lower().split(";")[0].strip()
    is_pdf = name.endswith(".pdf") or mime == "application/pdf" or data[:5] == b"%PDF-"
    if is_pdf:
        from pypdf import PdfReader

        try:
            reader = PdfReader(io.BytesIO(data))
        except Exception as exc:
            raise ValueError(f"invalid PDF: {exc}") from exc
        if reader.is_encrypted:
            raise ValueError("encrypted PDFs are not supported")
        pages = len(reader.pages)
        if pages <= 0:
            raise ValueError("PDF has no pages")
        if pages > max_doc_pages():
            raise ValueError(f"PDF has {pages} pages; limit is {max_doc_pages()}")
        return "application/pdf", pages
    is_png = data[:8] == b"\x89PNG\r\n\x1a\n"
    is_jpeg = data[:3] == b"\xff\xd8\xff"
    is_webp = len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP"
    if is_png or is_jpeg or is_webp:
        resolved = "image/png" if is_png else ("image/jpeg" if is_jpeg else "image/webp")
        return resolved, 1
    raise ValueError("unsupported document type (accepts PDF, PNG, JPEG, WebP)")


# ─── jobs / planning ────────────────────────────────────────────────

def _task_payload_b64(payload: dict[str, Any]) -> str:
    raw = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return base64.b64encode(raw).decode("ascii")


def plan_document_job(
    company_slug: str,
    filename: str,
    data: bytes,
    mime: str = "",
    job_name: str = "",
    analysis_mode: str = "none",
    analysis_prompt: str = "",
    fields_schema: Any = None,
    pages_per_task: int = 2,
    replicas: int = 1,
    priority: int = 50,
    submitter: str = "",
) -> dict[str, Any]:
    import tracker

    analysis_mode = (analysis_mode or "none").lower()
    if analysis_mode not in ANALYSIS_MODES:
        raise ValueError("analysis_mode must be none/summary/fields/classify")
    try:
        pages_per_task = int(pages_per_task)
    except (TypeError, ValueError):
        raise ValueError("pages_per_task must be an integer")
    try:
        replicas = int(replicas)
    except (TypeError, ValueError):
        raise ValueError("replicas must be an integer")
    if not (1 <= pages_per_task <= MAX_PAGES_PER_TASK):
        raise ValueError(f"pages_per_task must be 1..{MAX_PAGES_PER_TASK}")
    if not (1 <= replicas <= MAX_REPLICAS):
        raise ValueError(f"replicas must be 1..{MAX_REPLICAS}")
    if isinstance(fields_schema, str) and fields_schema.strip():
        try:
            fields_schema = json.loads(fields_schema)
        except Exception as exc:
            raise ValueError(f"fields_schema is not valid JSON: {exc}") from exc
    if analysis_mode == "fields":
        if not isinstance(fields_schema, dict) or not fields_schema:
            raise ValueError("fields_schema (JSON object) is required for analysis_mode=fields")
    elif fields_schema is not None and not isinstance(fields_schema, dict):
        raise ValueError("fields_schema must be a JSON object")
    analysis_prompt = (analysis_prompt or "").strip()
    if len(analysis_prompt) > 4000:
        raise ValueError("analysis_prompt too long (max 4000 chars)")
    job_name = (job_name or "").strip() or "document-job"
    if len(job_name) > 200:
        raise ValueError("job_name too long")

    resolved_mime, page_count = _inspect_document(filename, mime, data)
    sha = hashlib.sha256(data).hexdigest()
    now = _now()
    job_id = uuid.uuid4().hex[:12]

    with tracker.connect() as c:
        comp = c.execute("SELECT * FROM companies WHERE slug=?", (company_slug,)).fetchone()
        if not comp:
            raise ValueError("Company not found")
        if comp["status"] != "active":
            raise ValueError("Company is not active")
        company_id = comp["company_id"]
        asset_id = int(comp["asset_id"])
        decimals = max(0, min(int(comp["coin_decimals"] or 2), 18))
        scale = 10 ** decimals
        per_task = math.floor(float(comp["reward_task"] or 0) * scale + 1e-9) / scale
        map_chunks = (page_count + pages_per_task - 1) // pages_per_task
        map_tasks = map_chunks * replicas
        reduce_task = 1 if analysis_mode != "none" else 0
        total_tasks = map_tasks + reduce_task
        budget = round(total_tasks * per_task, 6)

        max_budget = comp["max_job_budget"]
        if max_budget is not None and float(max_budget) > 0 and budget > float(max_budget) + 1e-9:
            raise ValueError(f"job budget {budget} exceeds company max_job_budget {max_budget}")
        daily_cap = comp["daily_spend_cap"]
        if daily_cap is not None and float(daily_cap) > 0:
            spent_today = c.execute(
                "SELECT COALESCE(SUM(amount),0) AS s FROM reward_ledger "
                "WHERE company_id=? AND kind='task' AND substr(created_at,1,10)=?",
                (company_id, _today()),
            ).fetchone()["s"]
            reserved = c.execute(
                "SELECT COALESCE(SUM(MAX(budget_amount - budget_spent, 0)),0) AS s FROM jobs "
                "WHERE company_id=? AND state IN ('DISPATCHING','PROCESSING') AND created_at>=?",
                (company_id, _today_start()),
            ).fetchone()["s"]
            if float(spent_today or 0) + float(reserved or 0) + budget > float(daily_cap) + 1e-9:
                raise ValueError("job budget would exceed company daily_spend_cap")

        storage, storage_key = put_input(job_id, sha, data, resolved_mime)
        try:
            c.execute(
                """INSERT INTO jobs
                   (job_id, name, job_type, priority, target_workers, state,
                    total_tasks, completed, failed, submitter, created_at, company_id,
                    reward_asset_id, page_count, pages_per_task, replicas, analysis_mode,
                    analysis_prompt, fields_schema, reward_per_task, budget_amount,
                    budget_spent, budget_released, input_sha256, input_mime, input_bytes,
                    input_storage, input_key, export_status)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    job_id, job_name, DOC_JOB_TYPE, int(priority), total_tasks, "DISPATCHING",
                    total_tasks, 0, 0, submitter or None, now, company_id, asset_id,
                    page_count, pages_per_task, replicas, analysis_mode, analysis_prompt,
                    json.dumps(fields_schema) if fields_schema is not None else None,
                    per_task, budget, 0, 0, sha, resolved_mime, len(data),
                    storage, storage_key, "pending" if comp["export_webhook_url"] else "no_webhook",
                ),
            )
            c.execute(
                """INSERT INTO job_inputs
                   (job_id, filename, mime, bytes, sha256, storage, storage_key, created_at, expires_at)
                   VALUES (?,?,?,?,?,?,?,?,?)""",
                (job_id, filename or "document", resolved_mime, len(data), sha, storage,
                 storage_key, now, now + retention_hours() * 3600),
            )
            map_ids: list[str] = []
            idx = 0
            common_analyze = {
                "mode": analysis_mode,
                "prompt": analysis_prompt,
                "fields_schema": fields_schema,
                "max_tokens": 200 if analysis_mode != "fields" else 256,
            }
            map_caps = ["ocr_mlkit|ocr_tesseract", "pdf_render"] + (["qwen_text"] if analysis_mode != "none" else [])
            for chunk_idx, start in enumerate(range(0, page_count, pages_per_task)):
                end = min(start + pages_per_task, page_count)
                for replica in range(replicas):
                    tid = f"{job_id}-{idx}"
                    idx += 1
                    payload = {
                        "version": 1,
                        "kind": DOC_JOB_TYPE,
                        "stage": "map",
                        "input": {"sha256": sha, "bytes": len(data), "mime": resolved_mime},
                        "page_start": start,
                        "page_end": end,
                        "page_count": page_count,
                        "replica_index": replica,
                        "replicas": replicas,
                        "ocr": {"engine": "mlkit-text-recognition-v2-latin"},
                        "analyze": common_analyze,
                        "output": {"max_chars": RESULT_MAX_CHARS},
                    }
                    c.execute(
                        """INSERT INTO tasks
                           (task_id, job_id, status, payload_b64, input_b64, timeout_s, priority,
                            stage, chunk_index, page_start, page_end, replica_index, replicas,
                            required_caps, depends_on, attempts, max_attempts)
                           VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                        (
                            tid, job_id, "PENDING", _task_payload_b64(payload), "",
                            TASK_TIMEOUT_S, int(priority), "map", chunk_idx, start, end,
                            replica, replicas, json.dumps(map_caps), "", 0, MAX_ATTEMPTS,
                        ),
                    )
                    map_ids.append(tid)
            if reduce_task:
                tid = f"{job_id}-{idx}"
                payload = {
                    "version": 1,
                    "kind": DOC_JOB_TYPE,
                    "stage": "reduce",
                    "input": {"sha256": sha, "bytes": len(data), "mime": resolved_mime},
                    "page_count": page_count,
                    "analyze": {
                        "mode": analysis_mode,
                        "prompt": analysis_prompt,
                        "fields_schema": fields_schema,
                        "max_tokens": 256,
                    },
                    "deps": map_ids,
                }
                c.execute(
                    """INSERT INTO tasks
                       (task_id, job_id, status, payload_b64, input_b64, timeout_s, priority,
                        stage, chunk_index, page_start, page_end, replica_index, replicas,
                        required_caps, depends_on, attempts, max_attempts)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        tid, job_id, "PENDING", _task_payload_b64(payload), "",
                        TASK_TIMEOUT_S, int(priority), "reduce", -1, 0, page_count,
                        0, 1, json.dumps(["qwen_text"]), json.dumps(map_ids), 0, MAX_ATTEMPTS,
                    ),
                )
            c.commit()
        except Exception:
            try:
                delete_input(storage, storage_key)
            except Exception:
                pass
            raise

    return {
        "job_id": job_id,
        "accepted": True,
        "job_type": DOC_JOB_TYPE,
        "company_slug": company_slug,
        "page_count": page_count,
        "pages_per_task": pages_per_task,
        "replicas": replicas,
        "analysis_mode": analysis_mode,
        "total_tasks": total_tasks,
        "map_tasks": map_tasks,
        "reduce_task": bool(reduce_task),
        "reward_per_task": per_task,
        "asset_id": asset_id,
        "budget_amount": budget,
        "input_sha256": sha,
        "input_bytes": len(data),
        "retention_hours": retention_hours(),
        "storage": storage,
    }


# ─── result verification ────────────────────────────────────────────

def canonical_pages_hash(texts: list[str]) -> str:
    joined = "\n\f\n".join(texts)
    return hashlib.sha256(joined.encode("utf-8")).hexdigest()


def _validate_analysis(analysis: Any, mode: str, fields_schema: Any) -> Optional[str]:
    if not isinstance(analysis, dict):
        return "analysis must be an object"
    if mode == "fields":
        obj = analysis.get("json")
        if not isinstance(obj, dict):
            return "analysis.json must be an object"
        schema = fields_schema if isinstance(fields_schema, dict) else {}
        required = schema.get("required")
        if isinstance(required, list):
            missing = [k for k in required if k not in obj]
            if missing:
                return f"analysis.json missing required fields: {', '.join(map(str, missing))}"
        props = schema.get("properties")
        if isinstance(props, dict):
            type_map = {
                "string": str, "number": (int, float), "integer": int,
                "boolean": bool, "array": list, "object": dict,
            }
            for key, spec in props.items():
                if key in obj and isinstance(spec, dict):
                    want = spec.get("type")
                    py = type_map.get(want) if isinstance(want, str) else None
                    if py and not isinstance(obj[key], py):
                        return f"analysis.json field '{key}' has wrong type"
    else:
        text = analysis.get("text")
        if not isinstance(text, str) or not text.strip():
            return "analysis.text must be a non-empty string"
    return None


def verify_document_result(payload_b64: str, raw: bytes) -> tuple[int, str, str]:
    result_sha = hashlib.sha256(raw).hexdigest()
    try:
        payload = json.loads(base64.b64decode(payload_b64 or "").decode("utf-8"))
        result = json.loads(raw.decode("utf-8"))
    except Exception as exc:
        return 0, result_sha, f"invalid JSON: {exc}"
    if not isinstance(result, dict) or not isinstance(payload, dict):
        return 0, result_sha, "result/payload must be objects"
    if result.get("job_type") != DOC_JOB_TYPE:
        return 0, result_sha, "result job_type mismatch"
    stage = payload.get("stage", "map")
    if result.get("stage") != stage:
        return 0, result_sha, "result stage mismatch"
    if result.get("version") != 1:
        return 0, result_sha, "unsupported result version"
    if stage == "map":
        inp = payload.get("input") or {}
        if str(result.get("input_sha256", "")).lower() != str(inp.get("sha256", "")).lower():
            return 0, result_sha, "input_sha256 mismatch"
        start, end, total = payload.get("page_start"), payload.get("page_end"), payload.get("page_count")
        if (result.get("page_start"), result.get("page_end"), result.get("page_count")) != (start, end, total):
            return 0, result_sha, "page range mismatch"
        pages = result.get("pages")
        if not isinstance(pages, list) or len(pages) != (int(end) - int(start)):
            return 0, result_sha, "pages count does not match page range"
        texts = []
        for i, page in enumerate(pages):
            if not isinstance(page, dict):
                return 0, result_sha, "page entry must be an object"
            if page.get("page") != int(start) + i:
                return 0, result_sha, "pages are not contiguous"
            if not isinstance(page.get("text"), str):
                return 0, result_sha, "page text must be a string"
            texts.append(page["text"])
        expected_hash = canonical_pages_hash(texts)
        if str(result.get("full_text_sha256", "")).lower() != expected_hash:
            return 0, result_sha, "full_text_sha256 mismatch"
        if not isinstance(result.get("engine"), dict):
            return 0, result_sha, "engine object required"
        if not isinstance(result.get("metrics"), dict):
            return 0, result_sha, "metrics object required"
        mode = (payload.get("analyze") or {}).get("mode", "none")
        if mode != "none":
            err = _validate_analysis(result.get("analysis"), mode, (payload.get("analyze") or {}).get("fields_schema"))
            if err:
                return 0, result_sha, err
        return 1, result_sha, ""
    if stage == "reduce":
        mode = (payload.get("analyze") or {}).get("mode", "none")
        err = _validate_analysis(result.get("analysis"), mode, (payload.get("analyze") or {}).get("fields_schema"))
        if err:
            return 0, result_sha, err
        return 1, result_sha, ""
    return 0, result_sha, "unknown document task stage"


# ─── task input access ──────────────────────────────────────────────

def get_input_row(c: sqlite3.Connection, job_id: str) -> Optional[sqlite3.Row]:
    return c.execute("SELECT * FROM job_inputs WHERE job_id=?", (job_id,)).fetchone()


def build_reduce_input(c: sqlite3.Connection, task: sqlite3.Row) -> dict[str, Any]:
    try:
        deps = json.loads(task["depends_on"] or "[]")
    except Exception:
        deps = []
    rows = []
    if deps:
        ph = ",".join("?" for _ in deps)
        for r in c.execute(
            f"""SELECT task_id, stage, page_start, page_end, replica_index, result_b64
                FROM tasks WHERE task_id IN ({ph}) AND status='DONE' ORDER BY task_id""",
            tuple(deps),
        ).fetchall():
            try:
                result = json.loads(base64.b64decode(r["result_b64"] or "").decode("utf-8"))
            except Exception:
                continue
            rows.append({
                "task_id": r["task_id"],
                "stage": r["stage"],
                "page_start": r["page_start"],
                "page_end": r["page_end"],
                "replica_index": r["replica_index"],
                "result": result,
            })
    return {"job_id": task["job_id"], "task_id": task["task_id"], "results": rows}


def job_input_response(job_id: str) -> dict[str, Any]:
    """Resolve job input for authenticated company/admin download."""
    import tracker
    with tracker.connect() as c:
        job = c.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
        if not job:
            raise ValueError("Job not found")
        inp = get_input_row(c, job_id)
        if not inp:
            raise FileNotFoundError("input purged or unavailable")
        return {
            "storage": inp["storage"],
            "storage_key": inp["storage_key"],
            "mime": inp["mime"],
            "filename": inp["filename"],
            "sha256": inp["sha256"],
            "job": dict(job),
        }


# ─── job aggregation / document result ─────────────────────────────

def _decode_task_result(row: sqlite3.Row) -> Optional[dict[str, Any]]:
    if not row["result_b64"]:
        return None
    try:
        return json.loads(base64.b64decode(row["result_b64"]).decode("utf-8"))
    except Exception:
        return None


def merge_document_results(c: sqlite3.Connection, job: sqlite3.Row) -> dict[str, Any]:
    rows = c.execute(
        """SELECT task_id, stage, chunk_index, page_start, page_end, replica_index, replicas,
                  status, compute_time_ms, result_sha256, verified, result_b64
           FROM tasks WHERE job_id=? ORDER BY COALESCE(chunk_index, 9999), replica_index, task_id""",
        (job["job_id"],),
    ).fetchall()
    page_variants: dict[int, list[tuple[str, str, str]]] = {}
    analyses: list[dict[str, Any]] = []
    final_analysis = None
    purged = bool(job["purged_at"]) or job["purged_at"] is not None
    for r in rows:
        if r["status"] != "DONE":
            continue
        result = _decode_task_result(r)
        if not result:
            continue
        if r["stage"] == "reduce":
            final_analysis = result.get("analysis")
            analyses.append({
                "task_id": r["task_id"], "stage": "reduce", "replica_index": 0,
                "analysis": result.get("analysis"),
            })
            continue
        for page in result.get("pages") or []:
            if not isinstance(page, dict) or not isinstance(page.get("page"), int):
                continue
            page_variants.setdefault(page["page"], []).append(
                (r["task_id"], r["replica_index"], page.get("text", ""))
            )
        analyses.append({
            "task_id": r["task_id"], "stage": "map",
            "page_start": r["page_start"], "page_end": r["page_end"],
            "replica_index": r["replica_index"],
            "analysis": result.get("analysis"),
        })
    pages = []
    for num in sorted(page_variants):
        variants = page_variants[num]
        chosen = variants[0]
        conflict = len({v[2] for v in variants}) > 1
        pages.append({
            "page": num, "text": chosen[2], "replica_index": chosen[1],
            "replicas": len(variants), "conflict": conflict,
        })
    inp = c.execute("SELECT * FROM job_inputs WHERE job_id=?", (job["job_id"],)).fetchone()
    source = None
    if inp and not purged:
        if inp["storage"] == "r2":
            try:
                source = presigned_input_url(
                    "r2", inp["storage_key"],
                    ttl_s=max(60, min(3600, int(float(job["expires_at"] or (time.time() + 3600)) - time.time()))),
                )
            except Exception:
                source = None
    return {
        "job_id": job["job_id"],
        "purged": purged,
        "expires_at": job["expires_at"],
        "pages": pages,
        "analyses": analyses,
        "final_analysis": final_analysis,
        "source_download_url": source,
        "source_api_path": f"/api/jobs/{job['job_id']}/input",
        "source_available": bool(inp and not purged),
    }


def get_job_document(job_id: str) -> dict[str, Any]:
    import tracker
    with tracker.connect() as c:
        job = c.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
        if not job:
            raise ValueError("Job not found")
        comp = c.execute("SELECT slug, name FROM companies WHERE company_id=?", (job["company_id"],)).fetchone()
        doc = merge_document_results(c, job)
        deliver = c.execute(
            "SELECT status, attempts, last_status_code, last_error, package_sha256, delivered_at, created_at "
            "FROM webhook_deliveries WHERE job_id=? ORDER BY created_at DESC LIMIT 1",
            (job_id,),
        ).fetchone()
        return {
            "job": {
                "job_id": job["job_id"], "name": job["name"], "job_type": job["job_type"],
                "state": job["state"], "company_slug": comp["slug"] if comp else None,
                "page_count": job["page_count"], "pages_per_task": job["pages_per_task"],
                "replicas": job["replicas"], "analysis_mode": job["analysis_mode"],
                "analysis_prompt": job["analysis_prompt"], "fields_schema": job["fields_schema"],
                "total_tasks": job["total_tasks"], "completed": job["completed"],
                "failed": job["failed"], "reward_per_task": job["reward_per_task"],
                "budget_amount": job["budget_amount"], "budget_spent": job["budget_spent"],
                "budget_released": job["budget_released"], "asset_id": job["reward_asset_id"],
                "input_sha256": job["input_sha256"], "input_bytes": job["input_bytes"],
                "input_mime": job["input_mime"], "created_at": job["created_at"],
                "completed_at": job["completed_at"], "expires_at": job["expires_at"],
                "purged_at": job["purged_at"], "export_status": job["export_status"],
                "exported_at": job["exported_at"], "export_sha256": job["export_sha256"],
            },
            "result": doc,
            "export": dict(deliver) if deliver else None,
            "retention_hours": retention_hours(),
        }


# ─── job lifecycle (called by tracker.complete_task) ────────────────

def _enqueue_export(c: sqlite3.Connection, job: sqlite3.Row, now: float) -> None:
    comp = c.execute("SELECT export_webhook_url FROM companies WHERE company_id=?", (job["company_id"],)).fetchone()
    url = (comp["export_webhook_url"] or "").strip() if comp else ""
    if not url:
        c.execute("UPDATE jobs SET export_status='no_webhook' WHERE job_id=?", (job["job_id"],))
        return
    existing = c.execute(
        "SELECT 1 FROM webhook_deliveries WHERE job_id=? AND status IN ('pending','retrying','delivered')",
        (job["job_id"],),
    ).fetchone()
    if existing:
        return
    c.execute(
        """INSERT INTO webhook_deliveries
           (delivery_id, job_id, company_id, url, status, attempts, created_at, next_attempt_at)
           VALUES (?,?,?,?,?,?,?,?)""",
        (uuid.uuid4().hex[:12], job["job_id"], job["company_id"], url, "pending", 0, now, now),
    )
    c.execute("UPDATE jobs SET export_status='pending' WHERE job_id=?", (job["job_id"],))


def on_task_terminal(c: sqlite3.Connection, job_id: str) -> Optional[str]:
    """Advance a DOC job's state after a task completes/fails/requeues.

    Returns the new job state when terminal, otherwise None.
    """
    job = c.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
    if not job or job["job_type"] != DOC_JOB_TYPE:
        return None
    rows = c.execute("SELECT task_id, stage, status, depends_on, result_b64 FROM tasks WHERE job_id=?", (job_id,)).fetchall()
    terminal = {"DONE", "FAILED", "CANCELLED"}
    map_rows = [r for r in rows if r["stage"] != "reduce"]

    if any(r["status"] not in terminal for r in map_rows):
        if job["state"] == "DISPATCHING":
            c.execute("UPDATE jobs SET state='PROCESSING' WHERE job_id=?", (job_id,))
        return None

    # Map phase is terminal. Decide whether a reduce task can run.
    reduce_rows = [r for r in rows if r["stage"] == "reduce"]
    for rr in reduce_rows:
        if rr["status"] in terminal:
            continue
        try:
            deps = json.loads(rr["depends_on"] or "[]")
        except Exception:
            deps = []
        dep_rows = c.execute(
            f"SELECT status FROM tasks WHERE task_id IN ({','.join('?' for _ in deps)})", tuple(deps)
        ).fetchall() if deps else []
        if any(d["status"] not in terminal for d in dep_rows):
            return None
        if any(d["status"] == "DONE" for d in dep_rows):
            if job["state"] == "DISPATCHING":
                c.execute("UPDATE jobs SET state='PROCESSING' WHERE job_id=?", (job_id,))
            return None
        c.execute(
            "UPDATE tasks SET status='CANCELLED', completed_at=?, error=? WHERE task_id=?",
            (_now(), "no successful map tasks to reduce", rr["task_id"]),
        )

    # Re-read statuses after any reduce cancellation.
    rows = c.execute("SELECT status FROM tasks WHERE job_id=?", (job_id,)).fetchall()
    if any(r["status"] not in terminal for r in rows):
        return None
    done = sum(1 for r in rows if r["status"] == "DONE")
    failed = sum(1 for r in rows if r["status"] == "FAILED")
    cancelled = sum(1 for r in rows if r["status"] == "CANCELLED")
    if failed == 0 and cancelled == 0:
        state = "COMPLETE"
    elif done > 0:
        state = "PARTIAL"
    else:
        state = "FAILED"
    now = _now()
    expires = (job["expires_at"] or (now + retention_hours() * 3600))
    released = round(max(0.0, float(job["budget_amount"] or 0) - float(job["budget_spent"] or 0)), 6)
    c.execute(
        """UPDATE jobs SET state=?, completed_at=?, expires_at=?, budget_released=?,
                  export_status=CASE WHEN export_status='' OR export_status IS NULL THEN 'pending' ELSE export_status END
           WHERE job_id=?""",
        (state, now, expires, released, job_id),
    )
    if done > 0:
        job = c.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
        _enqueue_export(c, job, now)
    else:
        c.execute("UPDATE jobs SET export_status='skipped' WHERE job_id=?", (job_id,))
    return state


# ─── 72h purge + webhook delivery background worker ─────────────────

def build_package(job_id: str) -> tuple[dict[str, Any], bytes]:
    import tracker
    with tracker.connect() as c:
        job = c.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
        if not job:
            raise ValueError("Job not found")
        comp = c.execute("SELECT slug, name FROM companies WHERE company_id=?", (job["company_id"],)).fetchone()
        rows = c.execute(
            """SELECT task_id, stage, chunk_index, page_start, page_end, replica_index, status,
                      compute_time_ms, result_sha256, result_b64
               FROM tasks WHERE job_id=? ORDER BY COALESCE(chunk_index, 9999), replica_index, task_id""",
            (job_id,),
        ).fetchall()
        results = []
        for r in rows:
            if r["status"] != "DONE":
                continue
            result = _decode_task_result(r)
            if result is None:
                continue
            results.append({
                "task_id": r["task_id"], "stage": r["stage"],
                "page_start": r["page_start"], "page_end": r["page_end"],
                "replica_index": r["replica_index"],
                "compute_time_ms": r["compute_time_ms"],
                "result_sha256": r["result_sha256"], "result": result,
            })
        merged = merge_document_results(c, job)
        package = {
            "event": "job.completed",
            "exported_at": _iso(),
            "company": {"slug": comp["slug"], "name": comp["name"]} if comp else None,
            "job": {
                "job_id": job["job_id"], "name": job["name"], "job_type": job["job_type"],
                "state": job["state"], "page_count": job["page_count"],
                "pages_per_task": job["pages_per_task"], "replicas": job["replicas"],
                "analysis_mode": job["analysis_mode"], "analysis_prompt": job["analysis_prompt"],
                "fields_schema": job["fields_schema"], "total_tasks": job["total_tasks"],
                "completed": job["completed"], "failed": job["failed"],
                "reward_per_task": job["reward_per_task"], "budget_amount": job["budget_amount"],
                "budget_spent": job["budget_spent"], "budget_released": job["budget_released"],
                "asset_id": job["reward_asset_id"], "input_sha256": job["input_sha256"],
                "input_bytes": job["input_bytes"], "input_mime": job["input_mime"],
                "created_at": job["created_at"], "completed_at": job["completed_at"],
                "expires_at": job["expires_at"], "retention_hours": retention_hours(),
            },
            "pages": merged["pages"],
            "analyses": merged["analyses"],
            "final_analysis": merged["final_analysis"],
            "source": {
                "download_url": merged["source_download_url"],
                "api_path": merged["source_api_path"],
                "requires_company_token": True,
                "available": merged["source_available"],
            },
            "results": results,
        }
    body = json.dumps(package, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return package, body


def _sign(secret: str, body: bytes) -> str:
    return "sha256=" + hmac.new(secret.encode("utf-8"), body, hashlib.sha256).hexdigest()


def deliver_webhook_row(delivery: sqlite3.Row) -> bool:
    import tracker
    job_id = delivery["job_id"]
    now = _now()
    with tracker.connect() as c:
        job = c.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
        comp = c.execute("SELECT export_webhook_secret, export_webhook_url FROM companies WHERE company_id=?", (delivery["company_id"],)).fetchone()
        if not job or not comp or not comp["export_webhook_url"]:
            c.execute("UPDATE webhook_deliveries SET status='failed', last_error='webhook not configured' WHERE delivery_id=?", (delivery["delivery_id"],))
            c.commit()
            return False
        if job["purged_at"] is not None:
            c.execute("UPDATE webhook_deliveries SET status='failed', last_error='retention expired before delivery' WHERE delivery_id=?", (delivery["delivery_id"],))
            c.execute("UPDATE jobs SET export_status='failed', export_last_error='retention expired' WHERE job_id=?", (job_id,))
            c.commit()
            return False
        secret = comp["export_webhook_secret"] or ""
        url = delivery["url"]
    try:
        if not secret:
            raise ValueError("webhook secret missing")
        _, body = build_package(job_id)
        sha = hashlib.sha256(body).hexdigest()
        req = urllib.request.Request(
            url, data=body, method="POST",
            headers={
                "Content-Type": "application/json",
                "User-Agent": "batchdaddy-tracker/0.5",
                "X-BatchDaddy-Event": "job.completed",
                "X-BatchDaddy-Delivery": delivery["delivery_id"],
                "X-BatchDaddy-Signature": _sign(secret, body),
            },
        )
        status = None
        error = None
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                status = resp.status
                resp.read(2048)
            ok = 200 <= int(status) < 300
            error = None if ok else f"HTTP {status}"
        except urllib.error.HTTPError as exc:
            status = exc.code
            ok = False
            error = f"HTTP {exc.code}"
        except Exception as exc:
            ok = False
            error = str(exc)[:300]
        with tracker.connect() as c:
            attempts = int(delivery["attempts"] or 0) + 1
            if ok:
                c.execute(
                    """UPDATE webhook_deliveries SET status='delivered', attempts=?, last_status_code=?,
                       last_error=NULL, package_sha256=?, delivered_at=? WHERE delivery_id=?""",
                    (attempts, status, sha, _now(), delivery["delivery_id"]),
                )
                c.execute(
                    """UPDATE jobs SET export_status='delivered', export_attempts=?, exported_at=?,
                       export_sha256=?, export_last_error=NULL WHERE job_id=?""",
                    (attempts, _now(), sha, job_id),
                )
            else:
                backoff = min(3600, 30 * (2 ** min(attempts, 7)))
                c.execute(
                    """UPDATE webhook_deliveries SET status='retrying', attempts=?, last_status_code=?,
                       last_error=?, package_sha256=?, next_attempt_at=? WHERE delivery_id=?""",
                    (attempts, status, (error or "delivery failed")[:500], sha, _now() + backoff,
                     delivery["delivery_id"]),
                )
                c.execute(
                    "UPDATE jobs SET export_status='retrying', export_attempts=?, export_last_error=? WHERE job_id=?",
                    (attempts, (error or "delivery failed")[:500], job_id),
                )
            c.commit()
        return ok
    except Exception as exc:
        with tracker.connect() as c:
            attempts = int(delivery["attempts"] or 0) + 1
            c.execute(
                """UPDATE webhook_deliveries SET status='retrying', attempts=?, last_error=?,
                   next_attempt_at=? WHERE delivery_id=?""",
                (attempts, str(exc)[:500], _now() + 60, delivery["delivery_id"]),
            )
            c.execute(
                "UPDATE jobs SET export_status='retrying', export_attempts=?, export_last_error=? WHERE job_id=?",
                (attempts, str(exc)[:500], job_id),
            )
            c.commit()
        return False


def process_due_deliveries(now: Optional[float] = None) -> int:
    import tracker
    now = now or _now()
    with tracker.connect() as c:
        rows = c.execute(
            """SELECT * FROM webhook_deliveries
               WHERE status IN ('pending','retrying') AND next_attempt_at<=?
                 AND (delivered_at IS NULL) ORDER BY next_attempt_at LIMIT 20""",
            (now,),
        ).fetchall()
    count = 0
    for r in rows:
        deliver_webhook_row(r)
        count += 1
    return count


def purge_expired(now: Optional[float] = None) -> dict[str, int]:
    import tracker
    now = now or _now()
    inputs_deleted = 0
    results_purged = 0
    with tracker.connect() as c:
        rows = c.execute("SELECT * FROM job_inputs WHERE expires_at<=?", (now,)).fetchall()
        for r in rows:
            try:
                delete_input(r["storage"], r["storage_key"])
                c.execute("UPDATE jobs SET input_key=NULL, input_storage=NULL WHERE job_id=?", (r["job_id"],))
                c.execute("DELETE FROM job_inputs WHERE job_id=?", (r["job_id"],))
                inputs_deleted += 1
            except Exception as exc:
                print(f"[purge] input delete failed for {r['job_id']}: {exc}")
        jobs = c.execute(
            "SELECT job_id FROM jobs WHERE expires_at IS NOT NULL AND expires_at<=? AND purged_at IS NULL",
            (now,),
        ).fetchall()
        for j in jobs:
            c.execute("UPDATE tasks SET result_b64=NULL WHERE job_id=?", (j["job_id"],))
            c.execute("UPDATE jobs SET purged_at=? WHERE job_id=?", (now, j["job_id"]))
            c.execute(
                """UPDATE webhook_deliveries SET status='failed', last_error='retention expired'
                   WHERE job_id=? AND status IN ('pending','retrying')""",
                (j["job_id"],),
            )
            c.execute(
                """UPDATE jobs SET export_status='failed', export_last_error='retention expired'
                   WHERE job_id=? AND export_status IN ('pending','retrying')""",
                (j["job_id"],),
            )
            results_purged += 1
        c.commit()
    return {"inputs_deleted": inputs_deleted, "results_purged": results_purged}


def maintenance(now: Optional[float] = None) -> dict[str, int]:
    purge_expired(now)
    deliveries = process_due_deliveries(now)
    return {"deliveries": deliveries}


def _bg_loop() -> None:
    while True:
        try:
            maintenance()
        except Exception as exc:
            print(f"[documents] background maintenance error: {exc}")
        time.sleep(15)


def start_background() -> None:
    if os.environ.get("BATCH_DISABLE_BACKGROUND", "").lower() in ("1", "true", "yes"):
        return
    global _bg_thread
    with _bg_lock:
        if _bg_thread and _bg_thread.is_alive():
            return
        _bg_thread = threading.Thread(target=_bg_loop, name="batchdaddy-documents", daemon=True)
        _bg_thread.start()


# ─── webhooks / spend / storage credits API helpers ─────────────────

def _company_by_slug(c: sqlite3.Connection, slug: str) -> sqlite3.Row:
    row = c.execute("SELECT * FROM companies WHERE slug=?", (slug,)).fetchone()
    if not row:
        raise ValueError("Company not found")
    return row


def set_company_webhook(slug: str, data: dict[str, Any]) -> dict[str, Any]:
    import tracker
    url = str(data.get("url") or "").strip()
    rotate = bool(data.get("rotate"))
    if url:
        if len(url) > 500:
            raise ValueError("webhook URL too long")
        allow_http = os.environ.get("BATCH_ALLOW_HTTP_WEBHOOK", "").lower() in ("1", "true", "yes")
        if not (url.startswith("https://") or (allow_http and url.startswith("http://"))):
            raise ValueError("webhook URL must be https")
    with tracker.connect() as c:
        comp = _company_by_slug(c, slug)
        existing = comp["export_webhook_secret"] or ""
        if not url:
            c.execute("UPDATE companies SET export_webhook_url='' WHERE company_id=?", (comp["company_id"],))
            c.commit()
            return {"webhook_url": "", "has_secret": bool(existing)}
        secret = existing if (existing and not rotate) else secrets.token_hex(32)
        c.execute(
            "UPDATE companies SET export_webhook_url=?, export_webhook_secret=? WHERE company_id=?",
            (url, secret, comp["company_id"]),
        )
        c.commit()
        return {"webhook_url": url, "webhook_secret": secret, "has_secret": True}


def get_company_webhook(slug: str) -> dict[str, Any]:
    import tracker
    with tracker.connect() as c:
        comp = _company_by_slug(c, slug)
        return {
            "webhook_url": comp["export_webhook_url"] or "",
            "has_secret": bool(comp["export_webhook_secret"]),
        }


def company_spend(slug: str) -> dict[str, Any]:
    import tracker
    with tracker.connect() as c:
        comp = _company_by_slug(c, slug)
        cid = comp["company_id"]
        jobs = c.execute(
            """SELECT job_id, name, job_type, state, page_count, pages_per_task, replicas,
                      analysis_mode, total_tasks, completed, failed, reward_per_task,
                      budget_amount, budget_spent, budget_released, reward_asset_id,
                      created_at, completed_at, export_status
               FROM jobs WHERE company_id=? ORDER BY created_at DESC LIMIT 200""",
            (cid,),
        ).fetchall()
        totals = c.execute(
            """SELECT COALESCE(SUM(budget_amount),0) AS committed,
                      COALESCE(SUM(budget_spent),0) AS spent,
                      COALESCE(SUM(budget_released),0) AS released
               FROM jobs WHERE company_id=?""",
            (cid,),
        ).fetchone()
        rewards = c.execute(
            """SELECT status, ROUND(SUM(amount),4) AS amount, COUNT(*) AS n
               FROM reward_ledger WHERE company_id=? GROUP BY status""",
            (cid,),
        ).fetchall()
        credit_balance = c.execute(
            "SELECT COALESCE(SUM(amount),0) AS s FROM storage_credits WHERE company_id=?",
            (cid,),
        ).fetchone()["s"]
    return {
        "company": {"slug": slug, "company_id": cid, "asset_id": int(comp["asset_id"]),
                    "coin_symbol": comp["coin_symbol"], "coin_decimals": comp["coin_decimals"]},
        "totals": {
            "job_budget_committed": round(float(totals["committed"] or 0), 4),
            "job_budget_spent": round(float(totals["spent"] or 0), 4),
            "job_budget_released": round(float(totals["released"] or 0), 4),
            "rewards": [dict(r) for r in rewards],
            "storage_credit_balance": round(float(credit_balance or 0), 4),
        },
        "jobs": [dict(r) for r in jobs],
        "storage": {
            "archive_enabled": os.environ.get("STORAGE_ARCHIVE_ENABLED", "false").lower() in ("1", "true", "yes"),
            "rate_batch_per_gb_month": float(os.environ.get("STORAGE_BATCH_PER_GB_MONTH", "0.1")),
            "retention_hours": retention_hours(),
        },
    }


def add_storage_credit(slug: str, data: dict[str, Any]) -> dict[str, Any]:
    import tracker
    try:
        amount = float(data.get("amount", 0))
    except (TypeError, ValueError):
        raise ValueError("amount must be a number")
    if amount <= 0:
        raise ValueError("amount must be positive")
    tx_hash = str(data.get("tx_hash") or "").strip() or None
    note = str(data.get("note") or "").strip()[:300] or None
    with tracker.connect() as c:
        comp = _company_by_slug(c, slug)
        if tx_hash and c.execute("SELECT 1 FROM storage_credits WHERE tx_hash=?", (tx_hash,)).fetchone():
            raise ValueError("tx_hash already recorded")
        c.execute(
            """INSERT INTO storage_credits (company_id, asset_id, kind, amount, tx_hash, note, created_at)
               VALUES (?,?,?,?,?,?,?)""",
            (comp["company_id"], int(comp["asset_id"]), "deposit", round(amount, 2), tx_hash, note, _iso()),
        )
        c.commit()
        balance = c.execute(
            "SELECT COALESCE(SUM(amount),0) AS s FROM storage_credits WHERE company_id=?",
            (comp["company_id"],),
        ).fetchone()["s"]
    return {"ok": True, "company": slug, "asset_id": int(comp["asset_id"]),
            "amount": round(amount, 2), "tx_hash": tx_hash,
            "storage_credit_balance": round(float(balance or 0), 4)}


def list_storage_credits(slug: str) -> dict[str, Any]:
    import tracker
    with tracker.connect() as c:
        comp = _company_by_slug(c, slug)
        rows = c.execute(
            """SELECT id, asset_id, kind, amount, tx_hash, note, created_at
               FROM storage_credits WHERE company_id=? ORDER BY id DESC LIMIT 200""",
            (comp["company_id"],),
        ).fetchall()
        balance = c.execute(
            "SELECT COALESCE(SUM(amount),0) AS s FROM storage_credits WHERE company_id=?",
            (comp["company_id"],),
        ).fetchone()["s"]
    return {
        "company": slug,
        "asset_id": int(comp["asset_id"]),
        "balance": round(float(balance or 0), 4),
        "entries": [dict(r) for r in rows],
        "archive_enabled": os.environ.get("STORAGE_ARCHIVE_ENABLED", "false").lower() in ("1", "true", "yes"),
        "rate_batch_per_gb_month": float(os.environ.get("STORAGE_BATCH_PER_GB_MONTH", "0.1")),
    }
