"""ModelDock — BatchDaddy's model registry and direct-download distribution.

Independent SQLite DB (``BATCH_MODELDOCK_DB``, default next to the tracker DB)
and blob directory on 110 (``BATCH_MODELDOCK_DIR``, default
``/opt/batchdaddy/models``). No external host, no GitHub/Hugging Face, no
BitTorrent: files are uploaded in chunks (below the 204 nginx 10 MB body limit),
verified (SHA-256 + GGUF magic), stored under ``<sha256>/<name>`` and served
directly through the tracker with visibility rules:

  * public  — anyone can see/download
  * pool    — only members of ``company_slug`` (worker in company pool, or the
              company token itself) plus the owner/admin
  * private — owner (account/company), the owner account's linked worker, admin

Encryption/key distribution is intentionally deferred (see BATCHDADDY_TODO).
"""
from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import secrets
import shutil
import sqlite3
import time
import uuid
from pathlib import Path
from typing import Any, Optional

from fastapi import Body, HTTPException, Request
from fastapi.responses import FileResponse

import accounts
import company

CORE_FILES = ("text_model",)
ALLOWED_ROLES = ("text_model", "vision_projector", "other")
VISIBILITIES = ("public", "pool", "private")
ID_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")
VER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._+-]{0,31}$")


def _now() -> float:
    return time.time()


def _iso(ts: Optional[float] = None) -> str:
    from datetime import datetime, timezone
    return datetime.fromtimestamp(ts if ts is not None else _now(), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _db_path() -> Path:
    env = os.environ.get("BATCH_MODELDOCK_DB")
    if env:
        return Path(env)
    import tracker
    return Path(tracker.DB_PATH).parent / "modeldock.db"


def _storage_dir() -> Path:
    env = os.environ.get("BATCH_MODELDOCK_DIR")
    return Path(env) if env else Path("/opt/batchdaddy/models")


def _chunk_size() -> int:
    try:
        v = int(os.environ.get("BATCH_MODELDOCK_CHUNK_SIZE", str(4 * 1024 * 1024)))
    except ValueError:
        v = 4 * 1024 * 1024
    return max(512, min(v, 8 * 1024 * 1024))


def _max_bytes() -> int:
    try:
        return int(os.environ.get("BATCH_MODELDOCK_MAX_BYTES", str(4 * 1024 * 1024 * 1024)))
    except ValueError:
        return 4 * 1024 * 1024 * 1024


def connect() -> sqlite3.Connection:
    path = _db_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    c = sqlite3.connect(str(path), timeout=15)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("PRAGMA busy_timeout=15000")
    return c


def ensure_schema() -> None:
    with connect() as c:
        c.executescript(
            """
            CREATE TABLE IF NOT EXISTS md_models (
              id TEXT PRIMARY KEY,
              name TEXT NOT NULL,
              family TEXT DEFAULT '',
              description TEXT DEFAULT '',
              license TEXT DEFAULT '',
              base_model TEXT DEFAULT '',
              tags TEXT DEFAULT '',
              owner_type TEXT NOT NULL,
              owner_id TEXT NOT NULL,
              company_slug TEXT DEFAULT '',
              visibility TEXT DEFAULT 'private',
              created_at REAL NOT NULL,
              updated_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS md_versions (
              id TEXT PRIMARY KEY,
              model_id TEXT NOT NULL,
              version TEXT NOT NULL,
              changelog TEXT DEFAULT '',
              status TEXT DEFAULT 'draft',
              manifest_json TEXT DEFAULT '{}',
              primary_sha256 TEXT DEFAULT '',
              total_bytes INTEGER DEFAULT 0,
              created_at REAL NOT NULL,
              published_at REAL,
              created_by TEXT DEFAULT '',
              UNIQUE(model_id, version)
            );
            CREATE TABLE IF NOT EXISTS md_files (
              id TEXT PRIMARY KEY,
              version_id TEXT NOT NULL,
              name TEXT NOT NULL,
              role TEXT DEFAULT 'text_model',
              size INTEGER NOT NULL,
              sha256 TEXT NOT NULL,
              path TEXT DEFAULT '',
              ready INTEGER DEFAULT 0,
              created_at REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_md_files_version ON md_files(version_id);
            CREATE TABLE IF NOT EXISTS md_uploads (
              id TEXT PRIMARY KEY,
              file_id TEXT NOT NULL,
              version_id TEXT NOT NULL,
              chunk_size INTEGER NOT NULL,
              chunks_total INTEGER NOT NULL,
              owner_type TEXT NOT NULL,
              owner_id TEXT NOT NULL,
              received TEXT DEFAULT '',
              created_at REAL NOT NULL,
              completed_at REAL
            );
            CREATE TABLE IF NOT EXISTS md_downloads (
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              version_id TEXT NOT NULL,
              file_id TEXT NOT NULL,
              identity_type TEXT DEFAULT 'anonymous',
              identity_id TEXT DEFAULT '',
              bytes INTEGER DEFAULT 0,
              created_at REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_md_dl_version ON md_downloads(version_id);
            """
        )
        c.commit()


# ─── auth ────────────────────────────────────────────────────────────

def _worker_identity(request: Request, body: Optional[dict[str, Any]] = None) -> Optional[dict[str, Any]]:
    import tracker
    body = body or {}
    wid = request.headers.get("x-worker-id") or str(body.get("worker_id") or "")
    tok = request.headers.get("x-worker-token") or str(body.get("token") or "")
    if not wid or not tok:
        return None
    with tracker.connect() as c:
        row = c.execute("SELECT * FROM workers WHERE worker_id=?", (wid,)).fetchone()
        if not row or not hmac.compare_digest(str(row["api_token"]), tok):
            raise HTTPException(status_code=403, detail="Invalid worker credentials")
        company_ids = company.worker_company_ids(c, wid)
        slugs: set[str] = set()
        if company_ids:
            ph = ",".join("?" for _ in company_ids)
            slugs = {r["slug"] for r in c.execute(f"SELECT slug FROM companies WHERE company_id IN ({ph})", tuple(company_ids)).fetchall()}
        return {"kind": "worker", "owner_type": "worker", "owner_id": wid, "worker_id": wid,
                "account_id": row["account_id"] or "", "company_slugs": slugs, "is_admin": False}


def _account_identity(request: Request, body: Optional[dict[str, Any]] = None) -> Optional[dict[str, Any]]:
    import tracker
    body = body or {}
    token = request.headers.get("x-account-token") or str(body.get("account_token") or "")
    if not token:
        auth = request.headers.get("authorization", "")
        if auth.startswith("Bearer "):
            token = auth[7:].strip()
    if not token:
        token = request.cookies.get("bd_chat_session") or ""
    if not token:
        return None
    try:
        try:
            import chat
            payload = chat.verify_session(token)
        except ValueError:
            payload = accounts.verify_account_token(token)
    except ValueError as exc:
        raise HTTPException(status_code=403, detail=str(exc))
    account_id = payload.get("account_id")
    with tracker.connect() as c:
        row = c.execute("SELECT * FROM accounts WHERE account_id=?", (account_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=403, detail="CoCo account is not linked to BatchDaddy yet")
    return {"kind": "account", "owner_type": "account", "owner_id": account_id, "account_id": account_id,
            "company_slugs": set(), "is_admin": False}


def _company_identity(request: Request, body: Optional[dict[str, Any]] = None) -> Optional[dict[str, Any]]:
    import tracker
    body = body or {}
    token = request.headers.get("x-company-token") or str(body.get("company_token") or "")
    slug = (request.headers.get("x-company-slug") or str(body.get("company_slug") or "")).strip().lower()
    if not token or not slug:
        return None
    with tracker.connect() as c:
        comp = company._company_by_slug(c, slug) if slug else None
        if not comp or not company._company_token_ok(c, comp, token):
            raise HTTPException(status_code=403, detail="Invalid company token")
        return {"kind": "company", "owner_type": "company", "owner_id": comp["company_id"],
                "company_slug": slug, "company": dict(comp), "company_slugs": {slug}, "is_admin": False}


def identity(request: Request, body: Optional[dict[str, Any]] = None, required: bool = False) -> Optional[dict[str, Any]]:
    import tracker
    ident = _company_identity(request, body)
    if ident:
        return ident
    ident = _worker_identity(request, body)
    if ident:
        return ident
    ident = _account_identity(request, body)
    if ident:
        return ident
    if tracker.ADMIN_TOKEN:
        tok = request.headers.get("x-admin-token") or request.headers.get("authorization", "").removeprefix("Bearer ").strip()
        if tok and hmac.compare_digest(tok, tracker.ADMIN_TOKEN):
            return {"kind": "admin", "owner_type": "admin", "owner_id": "admin", "company_slugs": set(), "is_admin": True}
    if required:
        raise HTTPException(status_code=401, detail="Authentication required (worker, account, company or admin)")
    return None


def _owner_matches(model: Any, ident: Optional[dict[str, Any]]) -> bool:
    if not ident:
        return False
    if ident.get("is_admin"):
        return True
    if ident["kind"] == "account":
        return model["owner_type"] == "account" and model["owner_id"] == ident["owner_id"]
    if ident["kind"] == "company":
        return model["owner_type"] == "company" and (
            model["owner_id"] == ident["owner_id"] or (model["company_slug"] and model["company_slug"] == ident.get("company_slug")))
    if ident["kind"] == "worker" and model["owner_type"] == "account" and ident.get("account_id"):
        return ident["account_id"] == model["owner_id"]
    return False


def _can_view(model: Any, ident: Optional[dict[str, Any]]) -> bool:
    vis = model["visibility"] or "private"
    if vis == "public":
        return True
    if _owner_matches(model, ident):
        return True
    if vis == "pool":
        slug = model["company_slug"] or ""
        if not ident or not slug:
            return False
        if ident["kind"] == "worker":
            return slug in (ident.get("company_slugs") or set())
        if ident["kind"] == "company":
            return ident.get("company_slug") == slug
    return False


def _require_owner(model: Any, ident: dict[str, Any]) -> None:
    if ident.get("is_admin"):
        return
    if not _owner_matches(model, ident):
        raise HTTPException(status_code=403, detail="Only the model owner can do that")


# ─── helpers ─────────────────────────────────────────────────────────

def _safe_name(name: str) -> str:
    base = os.path.basename(str(name or "").replace("\\", "/"))
    base = re.sub(r"[^A-Za-z0-9_.+-]", "_", base)[:120]
    if not base or not base.lower().endswith(".gguf"):
        raise ValueError("model files must be .gguf")
    return base


def _model_dict(c: sqlite3.Connection, m: sqlite3.Row, ident: Optional[dict[str, Any]], include_files: bool = True) -> dict[str, Any]:
    versions = c.execute(
        "SELECT * FROM md_versions WHERE model_id=? ORDER BY published_at DESC, created_at DESC", (m["id"],)
    ).fetchall()
    show_drafts = bool(ident and _owner_matches(m, ident))
    versions = [v for v in versions if v["status"] == "active" or show_drafts]
    latest = versions[0] if versions else None
    files = []
    downloads = 0
    if latest:
        rows = c.execute("SELECT * FROM md_files WHERE version_id=? AND ready=1 ORDER BY role='text_model' DESC, name", (latest["id"],)).fetchall()
        files = [{"file_id": r["id"], "name": r["name"], "role": r["role"], "size": r["size"],
                  "sha256": r["sha256"], "download_url": f"/api/modeldock/files/{r['id']}"} for r in rows]
        downloads = c.execute("SELECT COUNT(*) AS n FROM md_downloads WHERE version_id=?", (latest["id"],)).fetchone()["n"]
    return {
        "id": m["id"], "name": m["name"], "family": m["family"] or "", "description": m["description"] or "",
        "license": m["license"] or "", "base_model": m["base_model"] or "",
        "tags": [t for t in (m["tags"] or "").split(",") if t],
        "owner_type": m["owner_type"], "company_slug": m["company_slug"] or "",
        "visibility": m["visibility"] or "private",
        "latest_version": latest["version"] if latest else None,
        "version_id": latest["id"] if latest else None,
        "status": latest["status"] if latest else "empty",
        "size_bytes": sum(int(f["size"]) for f in files) if files else 0,
        "sha256": latest["primary_sha256"] if latest else "",
        "files": files if include_files else [],
        "downloads": downloads,
        "can_manage": bool(ident and _owner_matches(m, ident)),
        "created_at": _iso(m["created_at"]), "updated_at": _iso(m["updated_at"]),
        "versions": [
            {"version": v["version"], "status": v["status"], "size_bytes": v["total_bytes"],
             "sha256": v["primary_sha256"], "published_at": _iso(v["published_at"]) if v["published_at"] else None,
             "changelog": v["changelog"] or ""}
            for v in versions
        ],
    }


def _manifest(model: sqlite3.Row, version: sqlite3.Row, files: list[sqlite3.Row]) -> dict[str, Any]:
    return {
        "version": 2,
        "registry": "batchdaddy-modeldock",
        "id": model["id"],
        "name": model["name"],
        "family": model["family"] or "",
        "description": model["description"] or "",
        "license": model["license"] or "",
        "base_model": model["base_model"] or "",
        "release_tag": version["version"],
        "visibility": model["visibility"],
        "company_slug": model["company_slug"] or "",
        "encryption": None,  # reserved for envelope encryption (see TODO)
        "files": [
            {"file_id": f["id"], "name": f["name"], "role": f["role"], "size_bytes": f["size"],
             "sha256": f["sha256"], "download_url": f"/api/modeldock/files/{f['id']}"}
            for f in files
        ],
        "created_at": _iso(version["created_at"]),
        "published_at": _iso(version["published_at"]) if version["published_at"] else None,
    }


# ─── API logic ───────────────────────────────────────────────────────

def list_models(ident: Optional[dict[str, Any]], q: str = "", company_slug: str = "", visibility: str = "",
                limit: int = 100) -> dict[str, Any]:
    limit = max(1, min(int(limit or 100), 200))
    with connect() as c:
        rows = c.execute("SELECT * FROM md_models ORDER BY updated_at DESC LIMIT 500").fetchall()
        out = []
        ql = (q or "").strip().lower()
        comp = (company_slug or "").strip().lower()
        vis = (visibility or "").strip().lower()
        for m in rows:
            if not _can_view(m, ident):
                continue
            if comp and (m["company_slug"] or "").lower() != comp:
                continue
            if vis and (m["visibility"] or "") != vis:
                continue
            if ql and ql not in (m["name"] + " " + (m["description"] or "") + " " + m["id"]).lower():
                continue
            d = _model_dict(c, m, ident)
            if d["latest_version"] is None and not d["can_manage"]:
                continue
            out.append(d)
            if len(out) >= limit:
                break
    return {"models": out, "chunk_size": _chunk_size(), "max_bytes": _max_bytes(), "visibilities": list(VISIBILITIES)}


def get_model(ident: Optional[dict[str, Any]], model_id: str) -> dict[str, Any]:
    with connect() as c:
        m = c.execute("SELECT * FROM md_models WHERE id=?", (model_id,)).fetchone()
        if not m or not _can_view(m, ident):
            raise HTTPException(status_code=404, detail="Model not found")
        d = _model_dict(c, m, ident)
        if d["latest_version"] is None and not d["can_manage"]:
            raise HTTPException(status_code=404, detail="Model not found")
        versions = c.execute("SELECT * FROM md_versions WHERE model_id=? ORDER BY created_at DESC", (model_id,)).fetchall()
        show_drafts = bool(ident and _owner_matches(m, ident))
        vout = []
        for v in versions:
            if v["status"] != "active" and not show_drafts:
                continue
            files = c.execute("SELECT * FROM md_files WHERE version_id=? ORDER BY name", (v["id"],)).fetchall()
            vout.append({
                "version_id": v["id"], "version": v["version"], "status": v["status"],
                "changelog": v["changelog"] or "", "size_bytes": v["total_bytes"],
                "sha256": v["primary_sha256"], "manifest": json.loads(v["manifest_json"] or "{}"),
                "files": [{"file_id": f["id"], "name": f["name"], "role": f["role"], "size": f["size"],
                           "sha256": f["sha256"], "ready": bool(f["ready"])} for f in files],
                "created_at": _iso(v["created_at"]),
            })
        d["versions_detail"] = vout
        return d


def create_version(ident: Optional[dict[str, Any]], payload: dict[str, Any]) -> dict[str, Any]:
    if not ident:
        raise HTTPException(status_code=401, detail="Authentication required")
    if ident["kind"] not in ("account", "company", "admin"):
        raise HTTPException(status_code=403, detail="Company or account token required to publish models")
    name = str(payload.get("name") or "").strip()[:120]
    model_id = str(payload.get("model_id") or "").strip().lower()
    if not model_id:
        model_id = re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")[:48]
    if not ID_RE.match(model_id or ""):
        raise HTTPException(status_code=400, detail="model_id must be a-z0-9._- (max 64 chars)")
    version = str(payload.get("version") or "1.0.0").strip()
    if not VER_RE.match(version):
        raise HTTPException(status_code=400, detail="version must be alphanumeric (max 32 chars)")
    if not name:
        name = model_id
    visibility = str(payload.get("visibility") or "private").strip().lower()
    if visibility not in VISIBILITIES:
        raise HTTPException(status_code=400, detail="visibility must be public, pool or private")
    if ident["kind"] == "company":
        owner_type, owner_id, company_slug = "company", ident["owner_id"], ident.get("company_slug", "")
        if visibility == "pool" and not company_slug:
            raise HTTPException(status_code=400, detail="pool visibility requires a company")
    elif ident["kind"] == "account":
        if visibility == "pool":
            raise HTTPException(status_code=403, detail="pool visibility requires a company token")
        owner_type, owner_id, company_slug = "account", ident["owner_id"], ""
    else:  # admin
        owner_type = str(payload.get("owner_type") or "company")
        owner_id = str(payload.get("owner_id") or "").strip()
        company_slug = str(payload.get("company_slug") or "").strip().lower()
        if owner_type == "company" and not owner_id:
            raise HTTPException(status_code=400, detail="owner_id (company_id) required for admin company models")
        if owner_type == "account" and not owner_id:
            raise HTTPException(status_code=400, detail="owner_id (account_id) required for admin account models")

    raw_files = payload.get("files")
    if not isinstance(raw_files, list) or not raw_files:
        raise HTTPException(status_code=400, detail="files[] required")
    if len(raw_files) > 8:
        raise HTTPException(status_code=400, detail="at most 8 files per version")
    files: list[dict[str, Any]] = []
    seen_names: set[str] = set()
    text_models = 0
    total_bytes = 0
    max_bytes = _max_bytes()
    for i, f in enumerate(raw_files):
        if not isinstance(f, dict):
            raise HTTPException(status_code=400, detail=f"files[{i}] must be an object")
        try:
            fname = _safe_name(f.get("name", ""))
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=f"files[{i}]: {exc}")
        if fname.lower() in seen_names:
            raise HTTPException(status_code=400, detail=f"duplicate file name: {fname}")
        seen_names.add(fname.lower())
        role = str(f.get("role") or "text_model").strip().lower()
        if role not in ALLOWED_ROLES:
            raise HTTPException(status_code=400, detail=f"files[{i}].role must be one of {', '.join(ALLOWED_ROLES)}")
        if role == "text_model":
            text_models += 1
        sha = str(f.get("sha256") or "").strip().lower()
        if not re.match(r"^[0-9a-f]{64}$", sha):
            raise HTTPException(status_code=400, detail=f"files[{i}].sha256 must be 64 hex chars")
        try:
            size = int(f.get("size"))
        except (TypeError, ValueError):
            raise HTTPException(status_code=400, detail=f"files[{i}].size must be an integer")
        if size <= 0 or size > max_bytes:
            raise HTTPException(status_code=400, detail=f"files[{i}].size out of range (max {max_bytes})")
        total_bytes += size
        files.append({"name": fname, "role": role, "sha256": sha, "size": size})
    if text_models != 1:
        raise HTTPException(status_code=400, detail="exactly one file with role=text_model is required")

    now = _now()
    chunk_size = _chunk_size()
    with connect() as c:
        existing = c.execute("SELECT * FROM md_models WHERE id=?", (model_id,)).fetchone()
        if existing:
            _require_owner(existing, ident)
            if ident["kind"] == "company":
                company_slug = existing["company_slug"] or company_slug
            elif existing["owner_type"] == "account" and ident["kind"] == "account":
                company_slug = existing["company_slug"] or ""
            c.execute(
                """UPDATE md_models SET name=?, family=?, description=?, license=?, base_model=?, tags=?,
                   visibility=?, company_slug=?, updated_at=? WHERE id=?""",
                (name, str(payload.get("family") or existing["family"] or "")[:80],
                 str(payload.get("description") or existing["description"] or "")[:2000],
                 str(payload.get("license") or existing["license"] or "")[:120],
                 str(payload.get("base_model") or existing["base_model"] or "")[:120],
                 str(payload.get("tags") or existing["tags"] or "")[:400],
                 visibility, company_slug, now, model_id),
            )
        else:
            c.execute(
                """INSERT INTO md_models (id, name, family, description, license, base_model, tags,
                   owner_type, owner_id, company_slug, visibility, created_at, updated_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (model_id, name, str(payload.get("family") or "")[:80], str(payload.get("description") or "")[:2000],
                 str(payload.get("license") or "")[:120], str(payload.get("base_model") or "")[:120],
                 str(payload.get("tags") or "")[:400], owner_type, owner_id, company_slug, visibility, now, now),
            )
        dup = c.execute("SELECT id FROM md_versions WHERE model_id=? AND version=?", (model_id, version)).fetchone()
        if dup:
            raise HTTPException(status_code=409, detail=f"version {version} already exists for {model_id}")
        vid = uuid.uuid4().hex[:16]
        c.execute(
            """INSERT INTO md_versions (id, model_id, version, changelog, status, created_at, created_by)
               VALUES (?,?,?,?,?,?,?)""",
            (vid, model_id, version, str(payload.get("changelog") or "")[:2000], "draft", now,
             f"{ident['kind']}:{ident['owner_id']}"),
        )
        uploads = []
        for f in files:
            fid = uuid.uuid4().hex[:16]
            uid = uuid.uuid4().hex[:16]
            chunks_total = (f["size"] + chunk_size - 1) // chunk_size
            c.execute(
                "INSERT INTO md_files (id, version_id, name, role, size, sha256, created_at) VALUES (?,?,?,?,?,?,?)",
                (fid, vid, f["name"], f["role"], f["size"], f["sha256"], now),
            )
            c.execute(
                """INSERT INTO md_uploads (id, file_id, version_id, chunk_size, chunks_total, owner_type, owner_id, created_at)
                   VALUES (?,?,?,?,?,?,?,?)""",
                (uid, fid, vid, chunk_size, chunks_total, ident["owner_type"], ident["owner_id"], now),
            )
            uploads.append({"file_id": fid, "upload_id": uid, "name": f["name"], "role": f["role"],
                            "size": f["size"], "sha256": f["sha256"], "chunk_size": chunk_size,
                            "chunks_total": chunks_total})
        c.commit()
        model = c.execute("SELECT * FROM md_models WHERE id=?", (model_id,)).fetchone()
    return {"model": _model_dict_after(model_id, ident),
            "version_id": vid, "version": version, "status": "draft", "uploads": uploads}


def _model_dict_after(model_id: str, ident: Optional[dict[str, Any]]) -> dict[str, Any]:
    with connect() as c:
        m = c.execute("SELECT * FROM md_models WHERE id=?", (model_id,)).fetchone()
        return _model_dict(c, m, ident) if m else {}


def _upload_row(c: sqlite3.Connection, upload_id: str) -> sqlite3.Row:
    row = c.execute("SELECT * FROM md_uploads WHERE id=?", (upload_id,)).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Upload not found")
    return row


def _require_upload_owner(row: Any, ident: Optional[dict[str, Any]]) -> None:
    if not ident:
        raise HTTPException(status_code=401, detail="Authentication required")
    if ident.get("is_admin"):
        return
    if row["owner_type"] == "account" and ident["kind"] == "account" and ident["owner_id"] == row["owner_id"]:
        return
    if row["owner_type"] == "company" and ident["kind"] == "company" and ident["owner_id"] == row["owner_id"]:
        return
    raise HTTPException(status_code=403, detail="Upload belongs to another identity")


def _upload_dir(upload_id: str) -> Path:
    return _storage_dir() / ".uploads" / upload_id


def upload_status(ident: Optional[dict[str, Any]], upload_id: str) -> dict[str, Any]:
    with connect() as c:
        row = _upload_row(c, upload_id)
        _require_upload_owner(row, ident)
        received = [int(x) for x in (row["received"] or "").split(",") if x.strip() != ""]
        return {"upload_id": upload_id, "file_id": row["file_id"], "version_id": row["version_id"],
                "chunk_size": row["chunk_size"], "chunks_total": row["chunks_total"],
                "received": sorted(set(received)), "received_count": len(set(received)),
                "completed": bool(row["completed_at"])}


def put_chunk(ident: Optional[dict[str, Any]], upload_id: str, index: int, data: bytes) -> dict[str, Any]:
    with connect() as c:
        row = _upload_row(c, upload_id)
        _require_upload_owner(row, ident)
        if row["completed_at"]:
            raise HTTPException(status_code=409, detail="Upload already completed")
        if index < 0 or index >= int(row["chunks_total"]):
            raise HTTPException(status_code=400, detail="chunk index out of range")
        frow = c.execute("SELECT * FROM md_files WHERE id=?", (row["file_id"],)).fetchone()
        chunk = int(row["chunk_size"])
        expected = min(chunk, int(frow["size"]) - index * chunk)
        if len(data) != expected:
            raise HTTPException(status_code=400, detail=f"chunk {index} must be exactly {expected} bytes (got {len(data)})")
        directory = _upload_dir(upload_id)
        directory.mkdir(parents=True, exist_ok=True)
        target = directory / f"{index:06d}.part"
        tmp = directory / f"{index:06d}.part.tmp"
        tmp.write_bytes(data)
        os.replace(tmp, target)
        received = {int(x) for x in (row["received"] or "").split(",") if x.strip() != ""}
        received.add(index)
        c.execute("UPDATE md_uploads SET received=? WHERE id=?", (",".join(str(x) for x in sorted(received)), upload_id))
        c.commit()
        return {"ok": True, "upload_id": upload_id, "index": index, "received_count": len(received),
                "chunks_total": row["chunks_total"], "done": len(received) == int(row["chunks_total"])}


def complete_upload(ident: Optional[dict[str, Any]], upload_id: str) -> dict[str, Any]:
    with connect() as c:
        row = _upload_row(c, upload_id)
        _require_upload_owner(row, ident)
        frow = c.execute("SELECT * FROM md_files WHERE id=?", (row["file_id"],)).fetchone()
        version = c.execute("SELECT * FROM md_versions WHERE id=?", (row["version_id"],)).fetchone()
        if row["completed_at"] and frow["ready"]:
            return {"ok": True, "file_id": frow["id"], "sha256": frow["sha256"], "size": frow["size"],
                    "already_complete": True, "version_ready": _version_ready(c, version["id"])}
        received = {int(x) for x in (row["received"] or "").split(",") if x.strip() != ""}
        total = int(row["chunks_total"])
        if len(received) != total or any(i not in received for i in range(total)):
            missing = [i for i in range(total) if i not in received]
            raise HTTPException(status_code=400, detail=f"missing chunks: {missing[:20]}")
        directory = _upload_dir(upload_id)
        storage_root = _storage_dir()
        staging = storage_root / ".uploads" / f"{upload_id}.assembling"
        h = hashlib.sha256()
        size = 0
        magic = b""
        with open(staging, "wb") as out:
            for i in range(total):
                part = directory / f"{i:06d}.part"
                if not part.exists():
                    raise HTTPException(status_code=400, detail=f"missing chunk part {i}")
                with open(part, "rb") as pf:
                    while True:
                        buf = pf.read(1024 * 1024)
                        if not buf:
                            break
                        if len(magic) < 4:
                            magic += buf[: 4 - len(magic)]
                        h.update(buf)
                        size += len(buf)
                        out.write(buf)
        if size != int(frow["size"]):
            try:
                staging.unlink()
            except OSError:
                pass
            raise HTTPException(status_code=400, detail=f"assembled size {size} != declared {frow['size']}")
        digest = h.hexdigest()
        if digest != frow["sha256"].lower():
            try:
                staging.unlink()
            except OSError:
                pass
            raise HTTPException(status_code=400, detail=f"sha256 mismatch: expected {frow['sha256']}, got {digest}")
        if magic[:4] != b"GGUF":
            try:
                staging.unlink()
            except OSError:
                pass
            raise HTTPException(status_code=400, detail="file is not a GGUF model (bad magic)")
        final_dir = storage_root / digest
        final_dir.mkdir(parents=True, exist_ok=True)
        final_path = final_dir / frow["name"]
        if final_path.exists():
            try:
                staging.unlink()
            except OSError:
                pass
        else:
            os.replace(staging, final_path)
        shutil.rmtree(directory, ignore_errors=True)
        now = _now()
        c.execute("UPDATE md_files SET path=?, ready=1 WHERE id=?", (str(final_path), frow["id"]))
        c.execute("UPDATE md_uploads SET completed_at=? WHERE id=?", (now, upload_id))
        if frow["role"] == "text_model":
            c.execute("UPDATE md_versions SET primary_sha256=? WHERE id=?", (digest, version["id"]))
        c.execute("UPDATE md_versions SET total_bytes=(SELECT COALESCE(SUM(size),0) FROM md_files WHERE version_id=?) WHERE id=?",
                  (version["id"], version["id"]))
        c.commit()
        return {"ok": True, "file_id": frow["id"], "sha256": digest, "size": size,
                "version_ready": _version_ready(c, version["id"])}


def _version_ready(c: sqlite3.Connection, version_id: str) -> bool:
    rows = c.execute("SELECT ready FROM md_files WHERE version_id=?", (version_id,)).fetchall()
    return bool(rows) and all(int(r["ready"] or 0) == 1 for r in rows)


def publish_version(ident: Optional[dict[str, Any]], version_id: str) -> dict[str, Any]:
    with connect() as c:
        version = c.execute("SELECT * FROM md_versions WHERE id=?", (version_id,)).fetchone()
        if not version:
            raise HTTPException(status_code=404, detail="Version not found")
        model = c.execute("SELECT * FROM md_models WHERE id=?", (version["model_id"],)).fetchone()
        _require_owner(model, ident or {})
        if version["status"] == "active":
            return {"ok": True, "already_active": True, "manifest": json.loads(version["manifest_json"] or "{}")}
        if not _version_ready(c, version_id):
            raise HTTPException(status_code=400, detail="All files must be uploaded and verified before publishing")
        files = c.execute("SELECT * FROM md_files WHERE version_id=? ORDER BY name", (version_id,)).fetchall()
        now = _now()
        manifest = _manifest(model, version, files)
        manifest["published_at"] = _iso(now)
        c.execute("UPDATE md_versions SET status='active', manifest_json=?, published_at=? WHERE id=?",
                  (json.dumps(manifest), now, version_id))
        c.execute("UPDATE md_models SET updated_at=? WHERE id=?", (now, model["id"]))
        c.commit()
        return {"ok": True, "version_id": version_id, "model_id": model["id"], "version": version["version"],
                "status": "active", "manifest": manifest, "download_url": f"/api/modeldock/models/{model['id']}"}


def download_file(ident: Optional[dict[str, Any]], file_id: str):
    with connect() as c:
        f = c.execute("SELECT * FROM md_files WHERE id=?", (file_id,)).fetchone()
        if not f or not int(f["ready"] or 0):
            raise HTTPException(status_code=404, detail="File not found")
        version = c.execute("SELECT * FROM md_versions WHERE id=?", (f["version_id"],)).fetchone()
        model = c.execute("SELECT * FROM md_models WHERE id=?", (version["model_id"],)).fetchone() if version else None
        if not version or not model or version["status"] != "active" or not _can_view(model, ident):
            raise HTTPException(status_code=404, detail="File not found")
        path = Path(f["path"] or "")
        if not path.is_file():
            raise HTTPException(status_code=410, detail="File missing on storage")
        c.execute(
            "INSERT INTO md_downloads (version_id, file_id, identity_type, identity_id, bytes, created_at) VALUES (?,?,?,?,?,?)",
            (version["id"], file_id, ident["kind"] if ident else "anonymous",
             ident["owner_id"] if ident else "", int(f["size"] or 0), _now()),
        )
        c.commit()
        return FileResponse(str(path), media_type="application/octet-stream", filename=f["name"])


# ─── FastAPI routes ──────────────────────────────────────────────────

def register_routes(app: Any) -> None:
    @app.get("/api/modeldock/config")
    def md_config():
        return {"service": "batchdaddy-modeldock", "chunk_size": _chunk_size(), "max_bytes": _max_bytes(),
                "visibilities": list(VISIBILITIES), "roles": list(ALLOWED_ROLES),
                "hosting": "tracker-host disk + SQLite (no external host)"}

    @app.get("/api/modeldock/models")
    def md_models(request: Request, q: str = "", company_slug: str = "", visibility: str = "", limit: int = 100):
        ident = identity(request)
        return list_models(ident, q=q, company_slug=company_slug, visibility=visibility, limit=limit)

    @app.get("/api/modeldock/models/{model_id}")
    def md_model(request: Request, model_id: str):
        ident = identity(request)
        return get_model(ident, model_id)

    @app.post("/api/modeldock/versions")
    def md_create_version(request: Request, payload: dict = Body(...)):
        ident = identity(request, payload, required=True)
        try:
            return create_version(ident, payload)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc))

    @app.get("/api/modeldock/uploads/{upload_id}")
    def md_upload_status(request: Request, upload_id: str):
        ident = identity(request, required=True)
        return upload_status(ident, upload_id)

    @app.put("/api/modeldock/uploads/{upload_id}/chunks/{index}")
    async def md_put_chunk(request: Request, upload_id: str, index: int):
        ident = identity(request, required=True)
        data = await request.body()
        return put_chunk(ident, upload_id, index, data)

    @app.post("/api/modeldock/uploads/{upload_id}/chunks/{index}")
    async def md_post_chunk(request: Request, upload_id: str, index: int):
        ident = identity(request, required=True)
        data = await request.body()
        return put_chunk(ident, upload_id, index, data)

    @app.post("/api/modeldock/uploads/{upload_id}/complete")
    def md_complete(request: Request, upload_id: str):
        ident = identity(request, required=True)
        return complete_upload(ident, upload_id)

    @app.post("/api/modeldock/versions/{version_id}/publish")
    def md_publish(request: Request, version_id: str):
        ident = identity(request, required=True)
        return publish_version(ident, version_id)

    @app.get("/api/modeldock/files/{file_id}")
    def md_file(request: Request, file_id: str):
        ident = identity(request)
        return download_file(ident, file_id)
