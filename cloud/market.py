"""BatchBay — joinable projects marketplace, private projects with invite codes,
per-project memberships and the worker cart/queue.

Visibility:
  * public  — listed in the marketplace; join open / approval / invite
  * pool    — listed to members of ``pool_slug`` (defaults to the job company);
              joining requires being in that company pool
  * private — unlisted; join only via an invite code (or owning team)

Team auto-access: the owning account's linked workers and the owning company's
pool workers are always treated as active team members. Everyone else needs an
invite code, an open join, or owner approval.

The worker queue (cart) is stored per worker (``worker_queue``). Tasks that
belong to a project are only claimable by active project members / owning team
(enforced in ``tracker.next_task``), and queued projects are preferred.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import secrets
import sqlite3
import time
from typing import Any, Optional

from fastapi import Body, HTTPException, Request
from fastapi.responses import JSONResponse

import chat
import company

INVITE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
VISIBILITIES = ("public", "pool", "private")
JOIN_POLICIES = ("open", "approval", "invite")


def _now() -> float:
    return time.time()


def _iso(ts: Optional[float] = None) -> str:
    from datetime import datetime, timezone
    return datetime.fromtimestamp(ts if ts is not None else _now(), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def ensure_schema(c: sqlite3.Connection) -> None:
    cols = {r[1] for r in c.execute("PRAGMA table_info(projects)").fetchall()}
    for col, ddl in [
        ("visibility", "TEXT DEFAULT 'private'"),
        ("join_policy", "TEXT DEFAULT 'invite'"),
        ("pool_slug", "TEXT DEFAULT ''"),
        ("category", "TEXT DEFAULT ''"),
        ("tags", "TEXT DEFAULT ''"),
        ("published_at", "REAL"),
        ("max_workers", "INTEGER DEFAULT 0"),
        ("unpublished_at", "REAL"),
    ]:
        if col not in cols:
            c.execute(f"ALTER TABLE projects ADD COLUMN {col} {ddl}")
    job_cols = {r[1] for r in c.execute("PRAGMA table_info(jobs)").fetchall()}
    if "project_id" not in job_cols:
        c.execute("ALTER TABLE jobs ADD COLUMN project_id TEXT DEFAULT ''")
    c.execute("CREATE INDEX IF NOT EXISTS idx_jobs_project ON jobs(project_id) WHERE project_id IS NOT NULL AND project_id != ''")
    c.executescript(
        """
        CREATE TABLE IF NOT EXISTS project_invites (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          project_id TEXT NOT NULL,
          code_hash TEXT NOT NULL UNIQUE,
          label TEXT DEFAULT '',
          max_uses INTEGER DEFAULT 0,
          uses INTEGER DEFAULT 0,
          expires_at REAL,
          revoked_at REAL,
          created_at REAL NOT NULL,
          created_by TEXT DEFAULT ''
        );
        CREATE INDEX IF NOT EXISTS idx_invites_project ON project_invites(project_id);
        CREATE TABLE IF NOT EXISTS project_members (
          project_id TEXT NOT NULL,
          worker_id TEXT NOT NULL,
          account_id TEXT DEFAULT '',
          payout_address TEXT DEFAULT '',
          status TEXT DEFAULT 'active',
          joined_via TEXT DEFAULT 'open',
          created_at REAL NOT NULL,
          updated_at REAL NOT NULL,
          PRIMARY KEY (project_id, worker_id)
        );
        CREATE INDEX IF NOT EXISTS idx_pm_worker ON project_members(worker_id, status);
        CREATE TABLE IF NOT EXISTS worker_queue (
          worker_id TEXT NOT NULL,
          project_id TEXT NOT NULL,
          position INTEGER DEFAULT 0,
          added_at REAL NOT NULL,
          PRIMARY KEY (worker_id, project_id)
        );
        """
    )
    c.commit()


# ─── identity ────────────────────────────────────────────────────────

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
        company_ids = list(company.worker_company_ids(c, wid))
        slugs: set[str] = set()
        if company_ids:
            ph = ",".join("?" for _ in company_ids)
            slugs = {r["slug"] for r in c.execute(f"SELECT slug FROM companies WHERE company_id IN ({ph})", tuple(company_ids)).fetchall()}
        return {"kind": "worker", "owner_type": "worker", "owner_id": wid, "worker_id": wid,
                "account_id": row["account_id"] or "", "payout_address": row["payout_address"] or "",
                "company_ids": company_ids, "company_slugs": slugs, "is_admin": False}


def resolve_identity(request: Request, company_slug: str = "", body: Optional[dict[str, Any]] = None,
                     required: bool = False, allow_admin: bool = False) -> Optional[dict[str, Any]]:
    import tracker
    ident = _worker_identity(request, body)
    if ident:
        return ident
    tok = request.headers.get("x-admin-token") or ""
    if not tok and request.headers.get("authorization", "").startswith("Bearer "):
        tok = request.headers.get("authorization", "")[7:].strip()
    if tracker.ADMIN_TOKEN and tok and hmac.compare_digest(tok, tracker.ADMIN_TOKEN):
        return {"kind": "admin", "owner_type": "admin", "owner_id": "admin", "is_admin": True,
                "company_ids": [], "company_slugs": set()}
    has_auth = any(request.headers.get(h) for h in ("x-account-token", "authorization", "x-company-token")) or bool(request.cookies.get(chat.SESSION_COOKIE))
    if not has_auth:
        if required:
            raise HTTPException(status_code=401, detail="Authentication required")
        return None
    try:
        ident = chat.identity_from_request(request, company_slug, allow_admin=allow_admin)
    except HTTPException as exc:
        if exc.status_code == 401 and not required:
            return None
        raise
    ident.setdefault("kind", ident.get("owner_type"))
    if ident.get("kind") == "account" and not ident.get("account_id"):
        ident["account_id"] = ident.get("owner_id")
    ident.setdefault("company_ids", [])
    if not ident.get("company_slugs"):
        ident["company_slugs"] = {ident["company_slug"]} if ident.get("company_slug") else set()
    return ident


# ─── access helpers ──────────────────────────────────────────────────

def _is_owner(proj: Any, ident: Optional[dict[str, Any]]) -> bool:
    if not ident:
        return False
    if ident.get("is_admin"):
        return True
    if ident["kind"] in ("account", "company"):
        return proj["owner_type"] == ident["kind"] and proj["owner_id"] == ident["owner_id"]
    return False


def _is_team(proj: Any, ident: Optional[dict[str, Any]]) -> bool:
    if not ident:
        return False
    if ident.get("is_admin"):
        return True
    if ident["kind"] == "account":
        return proj["owner_type"] == "account" and proj["owner_id"] == ident["owner_id"]
    if ident["kind"] == "company":
        return proj["owner_type"] == "company" and proj["owner_id"] == ident["owner_id"]
    if ident["kind"] == "worker":
        if proj["owner_type"] == "account" and ident.get("account_id") and ident["account_id"] == proj["owner_id"]:
            return True
        if proj["owner_type"] == "company" and proj["owner_id"] in (ident.get("company_ids") or []):
            return True
    return False


def _member_row(c: sqlite3.Connection, project_id: str, worker_id: str) -> Optional[sqlite3.Row]:
    return c.execute("SELECT * FROM project_members WHERE project_id=? AND worker_id=?", (project_id, worker_id)).fetchone()


def _owned_project_row(c: sqlite3.Connection, ident: dict[str, Any], project_id: str) -> sqlite3.Row:
    proj = c.execute("SELECT * FROM projects WHERE id=?", (project_id,)).fetchone()
    if not proj:
        raise HTTPException(status_code=404, detail="Project not found")
    if not _is_owner(proj, ident):
        raise HTTPException(status_code=403, detail="Only the project owner can do that")
    return proj


def project_card(c: sqlite3.Connection, p: sqlite3.Row, ident: Optional[dict[str, Any]] = None,
                 detail: bool = False) -> dict[str, Any]:
    comp = c.execute("SELECT * FROM companies WHERE slug=?", (p["company_slug"] or "",)).fetchone() if p["company_slug"] else None
    pool_slug = (p["pool_slug"] or p["company_slug"] or "") if "pool_slug" in p.keys() else (p["company_slug"] or "")
    pool = c.execute("SELECT name FROM companies WHERE slug=?", (pool_slug,)).fetchone() if pool_slug else None
    tc = c.execute(
        """SELECT COUNT(*) AS total,
                  COALESCE(SUM(CASE WHEN t.status='DONE' THEN 1 ELSE 0 END),0) AS done,
                  COALESCE(SUM(CASE WHEN t.status IN ('FAILED','CANCELLED') THEN 1 ELSE 0 END),0) AS failed,
                  COALESCE(SUM(CASE WHEN t.status IN ('PENDING','ASSIGNED') THEN 1 ELSE 0 END),0) AS open
           FROM tasks t JOIN jobs j ON j.job_id=t.job_id WHERE j.project_id=?""",
        (p["id"],),
    ).fetchone()
    stages = c.execute(
        "SELECT stage_index, stage_id, spec_json, status, expected_items, done, failed FROM project_stages WHERE project_id=? ORDER BY stage_index",
        (p["id"],),
    ).fetchall()
    expected_total = sum(int(s["expected_items"] or 0) for s in stages)
    active_members = c.execute("SELECT COUNT(*) AS n FROM project_members WHERE project_id=? AND status='active'", (p["id"],)).fetchone()["n"]
    pending_members = c.execute("SELECT COUNT(*) AS n FROM project_members WHERE project_id=? AND status='pending'", (p["id"],)).fetchone()["n"]
    membership_status = None
    joined = False
    team = _is_team(p, ident)
    owner = _is_owner(p, ident)
    if ident and ident["kind"] == "worker":
        mr = _member_row(c, p["id"], ident["owner_id"])
        if mr:
            membership_status = mr["status"]
        if team:
            membership_status = "team"
            joined = membership_status in ("active", "team")
        elif membership_status == "active":
            joined = True
    elif owner:
        joined = True
        membership_status = "owner"
    reward = float(comp["reward_task"] or 0.0) if comp else 0.0
    owner_handle = ""
    if p["owner_type"] == "account":
        try:
            pr = c.execute("SELECT handle FROM profiles WHERE account_id=?", (p["owner_id"],)).fetchone()
            if pr:
                owner_handle = pr["handle"]
        except Exception:
            owner_handle = ""
    card = {
        "id": p["id"],
        "title": p["title"],
        "summary": p["summary"] or "",
        "status": p["status"],
        "visibility": (p["visibility"] or "private") if "visibility" in p.keys() else "private",
        "join_policy": (p["join_policy"] or "invite") if "join_policy" in p.keys() else "invite",
        "pool_slug": pool_slug,
        "pool_name": pool["name"] if pool else "",
        "company_slug": p["company_slug"] or "",
        "company_name": comp["name"] if comp else "",
        "category": (p["category"] or "") if "category" in p.keys() else "",
        "automation_mode": (p["automation_mode"] or "one_shot") if "automation_mode" in p.keys() else "one_shot",
        "tags": [t for t in ((p["tags"] or "") if "tags" in p.keys() else "").split(",") if t],
        "owner_type": p["owner_type"],
        "owner_handle": owner_handle,
        "coin_symbol": comp["coin_symbol"] if comp else "BATCH",
        "reward_per_task": round(reward, 4),
        "estimated_remaining_reward": round(reward * max(0, expected_total - int(tc["done"] or 0)), 4),
        "tasks_total": int(tc["total"] or 0),
        "tasks_done": int(tc["done"] or 0),
        "tasks_failed": int(tc["failed"] or 0),
        "tasks_open": int(tc["open"] or 0),
        "expected_total": expected_total,
        "stage_count": len(stages),
        "stages_done": sum(1 for s in stages if s["status"] in ("done", "partial")),
        "members_active": active_members,
        "members_pending": pending_members,
        "joined": joined,
        "membership_status": membership_status,
        "is_owner": owner,
        "is_team": team,
        "published": bool(p["published_at"]) if "published_at" in p.keys() else False,
        "published_at": _iso(p["published_at"]) if "published_at" in p.keys() and p["published_at"] else None,
        "created_at": _iso(p["created_at"]),
        "updated_at": _iso(p["updated_at"]),
        "completed_at": _iso(p["completed_at"]) if p["completed_at"] else None,
        "error": p["error"] or "",
        "price_batch": round(float(p["price_batch"] or 0.0), 2),
    }
    if detail:
        card["stages"] = [
            {"stage_index": s["stage_index"], "stage_id": s["stage_id"], "name": json.loads(s["spec_json"] or "{}").get("name", s["stage_id"]),
             "job_type": json.loads(s["spec_json"] or "{}").get("job_type", ""), "status": s["status"],
             "expected_items": s["expected_items"], "done": s["done"], "failed": s["failed"]}
            for s in stages
        ]
    return card


# ─── marketplace listing ─────────────────────────────────────────────

def _pool_member_company(c: sqlite3.Connection, pool_slug: str) -> Optional[sqlite3.Row]:
    return c.execute("SELECT * FROM companies WHERE slug=?", (pool_slug,)).fetchone()


def list_market(ident: Optional[dict[str, Any]], q: str = "", pool: str = "", visibility: str = "",
                category: str = "", mine: bool = False, limit: int = 100) -> dict[str, Any]:
    import tracker
    limit = max(1, min(int(limit or 100), 200))
    out: list[dict[str, Any]] = []
    with tracker.connect() as c:
        rows = c.execute("SELECT * FROM projects ORDER BY COALESCE(published_at, created_at) DESC LIMIT 500").fetchall()
        for p in rows:
            owner = _is_owner(p, ident)
            team = _is_team(p, ident)
            member = _member_row(c, p["id"], ident["owner_id"]) if ident and ident["kind"] == "worker" else None
            member_active = bool(member and member["status"] == "active")
            member_visible = bool(member and member["status"] in ("active", "pending"))
            vis = (p["visibility"] or "private") if "visibility" in p.keys() else "private"
            pool_slug = (p["pool_slug"] or p["company_slug"] or "") if "pool_slug" in p.keys() else (p["company_slug"] or "")
            if mine:
                if not (owner or member_visible or team):
                    continue
            else:
                if not p["published_at"] or "published_at" not in p.keys():
                    continue
                if vis == "private":
                    continue
                if vis == "pool":
                    allowed = owner or team or member_active
                    if not allowed and ident:
                        if ident["kind"] == "worker" and pool_slug in (ident.get("company_slugs") or set()):
                            allowed = True
                        elif ident["kind"] == "company" and ident.get("company_slug") == pool_slug:
                            allowed = True
                    if not allowed:
                        continue
            if visibility and vis != visibility:
                continue
            if pool and pool_slug != pool:
                continue
            if category:
                import profiles as _profiles
                want_cat = _profiles.resolve_category(category) or category.lower()
                if (p["category"] or "").lower() != want_cat:
                    continue
            if q:
                hay = (p["title"] + " " + (p["summary"] or "") + " " + (p["category"] or "") + " " + (p["tags"] or "") + " " + p["id"]).lower()
                if q.lower() not in hay:
                    continue
            out.append(project_card(c, p, ident))
            if len(out) >= limit:
                break
    return {"projects": out}


def list_pools() -> dict[str, Any]:
    import tracker
    with tracker.connect() as c:
        rows = c.execute("SELECT * FROM companies WHERE status='active' ORDER BY name").fetchall()
        out = []
        for r in rows:
            workers = c.execute("SELECT COUNT(*) AS n FROM company_members WHERE company_id=? AND status='active'", (r["company_id"],)).fetchone()["n"]
            projs = c.execute(
                "SELECT COUNT(*) AS n FROM projects WHERE published_at IS NOT NULL AND visibility IN ('public','pool') "
                "AND (pool_slug=? OR (COALESCE(pool_slug,'')='' AND company_slug=?))", (r["slug"], r["slug"]),
            ).fetchone()["n"]
            out.append({
                "slug": r["slug"], "name": r["name"], "coin_symbol": r["coin_symbol"], "asset_id": r["asset_id"],
                "network": r["network"], "reward_task": r["reward_task"], "daily_cap": r["daily_cap"],
                "decimals": r["coin_decimals"], "workers_active": workers, "open_projects": projs,
                "join": "open (POST /api/companies/{slug}/join with worker credentials + payout address)",
            })
        return {"pools": out}


def get_market_project(ident: Optional[dict[str, Any]], project_id: str) -> dict[str, Any]:
    import tracker
    with tracker.connect() as c:
        p = c.execute("SELECT * FROM projects WHERE id=?", (project_id,)).fetchone()
        if not p:
            raise HTTPException(status_code=404, detail="Project not found")
        owner = _is_owner(p, ident)
        team = _is_team(p, ident)
        member = _member_row(c, project_id, ident["owner_id"]) if ident and ident["kind"] == "worker" else None
        vis = (p["visibility"] or "private") if "visibility" in p.keys() else "private"
        pool_slug = (p["pool_slug"] or p["company_slug"] or "") if "pool_slug" in p.keys() else (p["company_slug"] or "")
        visible = owner or team or bool(member and member["status"] in ("active", "pending"))
        if not visible and p["published_at"]:
            if vis == "public":
                visible = True
            elif vis == "pool" and ident:
                if ident["kind"] == "worker" and pool_slug in (ident.get("company_slugs") or set()):
                    visible = True
                elif ident["kind"] == "company" and ident.get("company_slug") == pool_slug:
                    visible = True
        if not visible:
            raise HTTPException(status_code=404, detail="Project not found")
        card = project_card(c, p, ident, detail=True)
        return card


# ─── publish / invites / members ─────────────────────────────────────

def publish_project(ident: dict[str, Any], project_id: str, body: dict[str, Any]) -> dict[str, Any]:
    import tracker
    visibility = str(body.get("visibility") or "").strip().lower()
    with tracker.connect() as c:
        proj = _owned_project_row(c, ident, project_id)
        if not visibility:
            visibility = (proj["visibility"] if "visibility" in proj.keys() else "private") or "private"
        if visibility not in VISIBILITIES:
            raise HTTPException(status_code=400, detail="visibility must be public, pool or private")
        join_policy = str(body.get("join_policy") or "").strip().lower()
        if not join_policy:
            join_policy = "invite" if visibility == "private" else ((proj["join_policy"] if "join_policy" in proj.keys() else "") or "open")
        if join_policy not in JOIN_POLICIES:
            raise HTTPException(status_code=400, detail="join_policy must be open, approval or invite")
        if visibility == "private":
            join_policy = "invite"
        pool_slug = str(body.get("pool_slug") or "").strip().lower()
        if visibility == "pool":
            if not pool_slug:
                pool_slug = (proj["pool_slug"] if "pool_slug" in proj.keys() else "") or proj["company_slug"] or (ident.get("company_slug") or "")
            comp = c.execute("SELECT * FROM companies WHERE slug=?", (pool_slug,)).fetchone()
            if not comp or comp["status"] != "active":
                raise HTTPException(status_code=400, detail="pool_slug must be an active company")
        import profiles as _profiles
        raw_cat = body.get("category") if body.get("category") is not None else (proj["category"] if "category" in proj.keys() else "")
        category = _profiles.resolve_category(raw_cat) or ""
        if str(raw_cat or "").strip() and not category:
            raise HTTPException(status_code=400, detail="category must be one of " + ", ".join(c["slug"] for c in _profiles.JOB_CATEGORIES))
        if not category:
            category = (proj["category"] if "category" in proj.keys() else "") or "general_inference"
            if category not in [c["slug"] for c in _profiles.JOB_CATEGORIES]:
                category = _profiles.resolve_category(category) or "general_inference"
        amode = str(body.get("automation_mode") if body.get("automation_mode") is not None else (proj["automation_mode"] if "automation_mode" in proj.keys() else "one_shot")).strip().lower()
        if amode not in _profiles.AUTOMATION_MODES:
            raise HTTPException(status_code=400, detail="automation_mode must be one of " + ", ".join(_profiles.AUTOMATION_MODES))
        tags = ",".join(t.strip().lower() for t in str(body.get("tags") or (proj["tags"] if "tags" in proj.keys() else "") or "").replace(";", ",").split(",") if t.strip())[:300]
        try:
            max_workers = max(0, min(int(body.get("max_workers") if body.get("max_workers") is not None else (proj["max_workers"] or 0)), 1000))
        except (TypeError, ValueError):
            raise HTTPException(status_code=400, detail="max_workers must be an integer")
        now = _now()
        published_at = proj["published_at"] if "published_at" in proj.keys() else None
        if not published_at:
            published_at = now
        c.execute(
            """UPDATE projects SET visibility=?, join_policy=?, pool_slug=?, category=?, tags=?,
               max_workers=?, automation_mode=?, published_at=?, unpublished_at=NULL, updated_at=? WHERE id=?""",
            (visibility, join_policy, pool_slug, category, tags, max_workers, amode, published_at, now, project_id),
        )
        c.commit()
        p = c.execute("SELECT * FROM projects WHERE id=?", (project_id,)).fetchone()
        return {"ok": True, "project": project_card(c, p, ident, detail=True)}


def unpublish_project(ident: dict[str, Any], project_id: str) -> dict[str, Any]:
    import tracker
    with tracker.connect() as c:
        _owned_project_row(c, ident, project_id)
        now = _now()
        c.execute(
            "UPDATE projects SET published_at=NULL, unpublished_at=?, visibility='private', join_policy='invite', updated_at=? WHERE id=?",
            (now, now, project_id),
        )
        c.commit()
        p = c.execute("SELECT * FROM projects WHERE id=?", (project_id,)).fetchone()
        return {"ok": True, "project": project_card(c, p, ident, detail=True)}


def _hash_code(code: str) -> str:
    return hashlib.sha256(str(code or "").strip().upper().encode("utf-8")).hexdigest()


def _gen_code() -> str:
    return "BD-" + "".join(secrets.choice(INVITE_ALPHABET) for _ in range(4)) + "-" + "".join(secrets.choice(INVITE_ALPHABET) for _ in range(4))


def _invite_meta(r: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": r["id"], "project_id": r["project_id"], "label": r["label"] or "",
        "max_uses": int(r["max_uses"] or 0), "uses": int(r["uses"] or 0),
        "expires_at": _iso(r["expires_at"]) if r["expires_at"] else None,
        "revoked_at": _iso(r["revoked_at"]) if r["revoked_at"] else None,
        "created_at": _iso(r["created_at"]),
        "active": not r["revoked_at"] and (not r["expires_at"] or r["expires_at"] > _now()) and (not r["max_uses"] or int(r["uses"] or 0) < int(r["max_uses"] or 0)),
    }


def create_invite(ident: dict[str, Any], project_id: str, body: dict[str, Any]) -> dict[str, Any]:
    import tracker
    try:
        max_uses = int(body.get("max_uses") or 0)
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="max_uses must be an integer")
    if max_uses < 0 or max_uses > 1000:
        raise HTTPException(status_code=400, detail="max_uses must be 0..1000 (0 = unlimited)")
    expires_at = None
    if body.get("expires_in_s") is not None:
        try:
            ttl = int(body["expires_in_s"])
        except (TypeError, ValueError):
            raise HTTPException(status_code=400, detail="expires_in_s must be an integer")
        if ttl < 60 or ttl > 90 * 24 * 3600:
            raise HTTPException(status_code=400, detail="expires_in_s must be 60..7776000")
        expires_at = _now() + ttl
    label = str(body.get("label") or "")[:80]
    with tracker.connect() as c:
        _owned_project_row(c, ident, project_id)
        now = _now()
        code = ""
        for _ in range(10):
            candidate = _gen_code()
            if not c.execute("SELECT 1 FROM project_invites WHERE code_hash=?", (_hash_code(candidate),)).fetchone():
                code = candidate
                break
        if not code:
            raise HTTPException(status_code=500, detail="could not generate invite code")
        cur = c.execute(
            "INSERT INTO project_invites (project_id, code_hash, label, max_uses, expires_at, created_at, created_by) VALUES (?,?,?,?,?,?,?)",
            (project_id, _hash_code(code), label, max_uses, expires_at, now, f"{ident['kind']}:{ident['owner_id']}"),
        )
        c.commit()
        row = c.execute("SELECT * FROM project_invites WHERE id=?", (cur.lastrowid,)).fetchone()
        inv = _invite_meta(row)
        inv["code"] = code
        inv["share_url"] = f"https://batch.cocoio.cc/explore#invite={code}"
        return {"ok": True, "invite": inv}


def list_invites(ident: dict[str, Any], project_id: str) -> dict[str, Any]:
    import tracker
    with tracker.connect() as c:
        _owned_project_row(c, ident, project_id)
        rows = c.execute("SELECT * FROM project_invites WHERE project_id=? ORDER BY id DESC", (project_id,)).fetchall()
        return {"project_id": project_id, "invites": [_invite_meta(r) for r in rows]}


def revoke_invite(ident: dict[str, Any], project_id: str, invite_id: int) -> dict[str, Any]:
    import tracker
    with tracker.connect() as c:
        _owned_project_row(c, ident, project_id)
        row = c.execute("SELECT * FROM project_invites WHERE id=? AND project_id=?", (invite_id, project_id)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Invite not found")
        c.execute("UPDATE project_invites SET revoked_at=? WHERE id=?", (_now(), invite_id))
        c.commit()
        return {"ok": True, "id": invite_id, "revoked": True}


def list_members(ident: dict[str, Any], project_id: str) -> dict[str, Any]:
    import tracker
    with tracker.connect() as c:
        _owned_project_row(c, ident, project_id)
        rows = c.execute(
            "SELECT worker_id, account_id, payout_address, status, joined_via, created_at, updated_at FROM project_members WHERE project_id=? ORDER BY created_at ASC",
            (project_id,),
        ).fetchall()
        return {"project_id": project_id, "members": [
            {"worker_id": r["worker_id"], "account_id": r["account_id"] or "", "status": r["status"],
             "joined_via": r["joined_via"], "created_at": _iso(r["created_at"]), "updated_at": _iso(r["updated_at"])}
            for r in rows
        ]}


def member_action(ident: dict[str, Any], project_id: str, worker_id: str, body: dict[str, Any]) -> dict[str, Any]:
    import tracker
    action = str(body.get("action") or "").strip().lower()
    if action not in ("approve", "reject", "remove"):
        raise HTTPException(status_code=400, detail="action must be approve, reject or remove")
    with tracker.connect() as c:
        _owned_project_row(c, ident, project_id)
        row = _member_row(c, project_id, worker_id)
        if not row:
            raise HTTPException(status_code=404, detail="Member not found")
        now = _now()
        if action == "approve":
            if row["status"] != "pending":
                raise HTTPException(status_code=400, detail="Only pending members can be approved")
            c.execute("UPDATE project_members SET status='active', joined_via='approval', updated_at=? WHERE project_id=? AND worker_id=?", (now, project_id, worker_id))
            status = "active"
        elif action == "reject":
            c.execute("UPDATE project_members SET status='rejected', updated_at=? WHERE project_id=? AND worker_id=?", (now, project_id, worker_id))
            c.execute("DELETE FROM worker_queue WHERE worker_id=? AND project_id=?", (worker_id, project_id))
            status = "rejected"
        else:
            c.execute("UPDATE project_members SET status='revoked', updated_at=? WHERE project_id=? AND worker_id=?", (now, project_id, worker_id))
            c.execute("DELETE FROM worker_queue WHERE worker_id=? AND project_id=?", (worker_id, project_id))
            status = "revoked"
        c.commit()
        return {"ok": True, "project_id": project_id, "worker_id": worker_id, "status": status}


# ─── join / queue ────────────────────────────────────────────────────

def _invite_by_code(c: sqlite3.Connection, project_id: str, code: str) -> sqlite3.Row:
    h = _hash_code(code)
    row = c.execute("SELECT * FROM project_invites WHERE code_hash=?", (h,)).fetchone()
    if not row or row["project_id"] != project_id:
        raise HTTPException(status_code=403, detail="Invalid invite code")
    if row["revoked_at"]:
        raise HTTPException(status_code=403, detail="Invite code revoked")
    if row["expires_at"] and row["expires_at"] < _now():
        raise HTTPException(status_code=403, detail="Invite code expired")
    if row["max_uses"] and int(row["uses"] or 0) >= int(row["max_uses"] or 0):
        raise HTTPException(status_code=403, detail="Invite code has reached its maximum uses")
    return row


def _join_for_worker(c: sqlite3.Connection, proj: sqlite3.Row, ident: dict[str, Any], invite_code: str = "") -> tuple[str, str]:
    """Create/update membership for a worker identity. Returns (status, joined_via)."""
    wid = ident["worker_id"]
    now = _now()
    team = _is_team(proj, ident)
    code_row = None
    if invite_code:
        code_row = _invite_by_code(c, proj["id"], invite_code)
    if team:
        status, via = "active", "team"
    elif code_row is not None:
        c.execute("UPDATE project_invites SET uses = uses + 1 WHERE id=?", (code_row["id"],))
        status, via = "active", "invite"
    else:
        vis = (proj["visibility"] or "private") if "visibility" in proj.keys() else "private"
        policy = (proj["join_policy"] or "invite") if "join_policy" in proj.keys() else "invite"
        if not (proj["published_at"] if "published_at" in proj.keys() else None):
            raise HTTPException(status_code=403, detail="Project is not published yet — ask the owner for an invite code")
        if vis == "private" or policy == "invite":
            raise HTTPException(status_code=403, detail="invite code required")
        if vis == "pool":
            pool_slug = (proj["pool_slug"] or proj["company_slug"] or "") if "pool_slug" in proj.keys() else (proj["company_slug"] or "")
            if pool_slug not in (ident.get("company_slugs") or set()):
                raise HTTPException(status_code=403, detail=f"join company pool '{pool_slug}' first")
        if policy == "approval":
            status, via = "pending", "request"
        else:
            status, via = "active", "open"
    existing = _member_row(c, proj["id"], wid)
    if existing and existing["status"] == status and existing["status"] == "active" and via != "invite":
        return "active", existing["joined_via"]
    c.execute(
        """INSERT INTO project_members (project_id, worker_id, account_id, payout_address, status, joined_via, created_at, updated_at)
           VALUES (?,?,?,?,?,?,?,?)
           ON CONFLICT(project_id, worker_id) DO UPDATE SET
             status=excluded.status, joined_via=excluded.joined_via, account_id=excluded.account_id,
             payout_address=excluded.payout_address, updated_at=excluded.updated_at""",
        (proj["id"], wid, ident.get("account_id") or "", ident.get("payout_address") or "", status, via, now, now),
    )
    return status, via


def join_project(ident: Optional[dict[str, Any]], project_id: str, invite_code: str = "") -> dict[str, Any]:
    import tracker
    if not ident or ident["kind"] != "worker":
        raise HTTPException(status_code=400, detail="Worker credentials required (X-Worker-Id + X-Worker-Token)")
    with tracker.connect() as c:
        proj = c.execute("SELECT * FROM projects WHERE id=?", (project_id,)).fetchone()
        if not proj:
            raise HTTPException(status_code=404, detail="Project not found")
        existing = _member_row(c, project_id, ident["worker_id"])
        if existing and existing["status"] == "active" and not invite_code:
            status, via = "active", existing["joined_via"]
        else:
            status, via = _join_for_worker(c, proj, ident, invite_code)
        c.commit()
        card = project_card(c, proj, ident)
        return {"ok": True, "project_id": project_id, "status": status, "joined_via": via,
                "joined": status == "active", "project": card}


def redeem_invite(ident: Optional[dict[str, Any]], code: str, add_to_queue: bool = True) -> dict[str, Any]:
    import tracker
    if not ident or ident["kind"] != "worker":
        raise HTTPException(status_code=400, detail="Worker credentials required (X-Worker-Id + X-Worker-Token)")
    h = _hash_code(code)
    with tracker.connect() as c:
        inv = c.execute("SELECT * FROM project_invites WHERE code_hash=?", (h,)).fetchone()
        if not inv:
            raise HTTPException(status_code=403, detail="Invalid invite code")
        if inv["revoked_at"]:
            raise HTTPException(status_code=403, detail="Invite code revoked")
        if inv["expires_at"] and inv["expires_at"] < _now():
            raise HTTPException(status_code=403, detail="Invite code expired")
        if inv["max_uses"] and int(inv["uses"] or 0) >= int(inv["max_uses"] or 0):
            raise HTTPException(status_code=403, detail="Invite code has reached its maximum uses")
        proj = c.execute("SELECT * FROM projects WHERE id=?", (inv["project_id"],)).fetchone()
        if not proj:
            raise HTTPException(status_code=404, detail="Project not found")
        existing = _member_row(c, proj["id"], ident["worker_id"])
        if existing and existing["status"] == "active":
            status, via = "active", existing["joined_via"]
        else:
            status, via = _join_for_worker(c, proj, ident, code)
        queued = False
        if status == "active" and add_to_queue:
            _queue_add(c, ident["worker_id"], proj["id"])
            queued = True
        c.commit()
        card = project_card(c, proj, ident)
    out = {"ok": True, "project_id": proj["id"], "status": status, "joined_via": via,
           "joined": status == "active", "queued": queued, "project": card, "queue": queue_view(ident)}
    return out


def leave_project(ident: Optional[dict[str, Any]], project_id: str) -> dict[str, Any]:
    import tracker
    if not ident or ident["kind"] != "worker":
        raise HTTPException(status_code=400, detail="Worker credentials required")
    with tracker.connect() as c:
        proj = c.execute("SELECT * FROM projects WHERE id=?", (project_id,)).fetchone()
        if not proj:
            raise HTTPException(status_code=404, detail="Project not found")
        if _is_team(proj, ident):
            raise HTTPException(status_code=400, detail="Team projects (own account / company pool) cannot be left")
        c.execute("UPDATE project_members SET status='left', updated_at=? WHERE project_id=? AND worker_id=?",
                  (_now(), project_id, ident["worker_id"]))
        c.execute("DELETE FROM worker_queue WHERE worker_id=? AND project_id=?", (ident["worker_id"], project_id))
        c.commit()
        return {"ok": True, "project_id": project_id, "left": True}


def _queue_add(c: sqlite3.Connection, worker_id: str, project_id: str) -> None:
    existing = c.execute("SELECT 1 FROM worker_queue WHERE worker_id=? AND project_id=?", (worker_id, project_id)).fetchone()
    if existing:
        return
    pos = c.execute("SELECT COALESCE(MAX(position), -1) + 1 AS p FROM worker_queue WHERE worker_id=?", (worker_id,)).fetchone()["p"]
    c.execute("INSERT INTO worker_queue (worker_id, project_id, position, added_at) VALUES (?,?,?,?)",
              (worker_id, project_id, int(pos), _now()))


def queue_view(ident: dict[str, Any]) -> dict[str, Any]:
    import tracker
    if not ident or ident["kind"] != "worker":
        raise HTTPException(status_code=400, detail="Worker credentials required")
    wid = ident["worker_id"]
    with tracker.connect() as c:
        rows = c.execute("SELECT * FROM worker_queue WHERE worker_id=? ORDER BY position ASC, added_at ASC", (wid,)).fetchall()
        items = []
        for idx, r in enumerate(rows):
            p = c.execute("SELECT * FROM projects WHERE id=?", (r["project_id"],)).fetchone()
            if not p:
                continue
            card = project_card(c, p, ident)
            mr = _member_row(c, p["id"], wid)
            items.append({**card, "position": idx, "in_queue": True,
                          "membership_status": (mr["status"] if mr else ("team" if card["is_team"] else None)),
                          "queue_added_at": _iso(r["added_at"])})
        pending = c.execute(
            "SELECT pm.project_id, pm.joined_via, pm.created_at FROM project_members pm WHERE pm.worker_id=? AND pm.status='pending' ORDER BY pm.created_at DESC",
            (wid,),
        ).fetchall()
        pend = []
        for pr in pending:
            p = c.execute("SELECT * FROM projects WHERE id=?", (pr["project_id"],)).fetchone()
            if p:
                pend.append({"project_id": p["id"], "title": p["title"], "status": "pending",
                             "joined_via": pr["joined_via"], "created_at": _iso(pr["created_at"])})
        return {"queue": items, "pending": pend}


def queue_add(ident: dict[str, Any], project_id: str, invite_code: str = ""):
    import tracker
    if not ident or ident["kind"] != "worker":
        raise HTTPException(status_code=400, detail="Worker credentials required")
    wid = ident["worker_id"]
    with tracker.connect() as c:
        proj = c.execute("SELECT * FROM projects WHERE id=?", (project_id,)).fetchone()
        if not proj:
            raise HTTPException(status_code=404, detail="Project not found")
        existing = _member_row(c, project_id, wid)
        team = _is_team(proj, ident)
        if existing and existing["status"] == "active":
            status, via = "active", existing["joined_via"]
        elif team:
            status, via = _join_for_worker(c, proj, ident, invite_code)
        else:
            status, via = _join_for_worker(c, proj, ident, invite_code)
        if status != "active":
            c.commit()
            return JSONResponse(status_code=202, content={
                "ok": True, "queued": False, "project_id": project_id, "status": status, "joined_via": via,
                "detail": "Join request submitted — waiting for owner approval",
                "queue": queue_view(ident),
            })
        _queue_add(c, wid, project_id)
        c.commit()
        card = project_card(c, proj, ident)
    return {"ok": True, "queued": True, "project_id": project_id, "status": "active", "joined_via": via,
            "project": card, "queue": queue_view(ident)}


def queue_remove(ident: dict[str, Any], project_id: str) -> dict[str, Any]:
    import tracker
    if not ident or ident["kind"] != "worker":
        raise HTTPException(status_code=400, detail="Worker credentials required")
    with tracker.connect() as c:
        c.execute("DELETE FROM worker_queue WHERE worker_id=? AND project_id=?", (ident["worker_id"], project_id))
        c.commit()
    return {"ok": True, "removed": project_id, "queue": queue_view(ident)}


def queue_reorder(ident: dict[str, Any], project_ids: list[str]) -> dict[str, Any]:
    import tracker
    if not ident or ident["kind"] != "worker":
        raise HTTPException(status_code=400, detail="Worker credentials required")
    with tracker.connect() as c:
        rows = c.execute("SELECT project_id FROM worker_queue WHERE worker_id=?", (ident["worker_id"],)).fetchall()
        have = {r["project_id"] for r in rows}
        ordered = [pid for pid in project_ids if pid in have]
        for pid in have:
            if pid not in ordered:
                ordered.append(pid)
        now = _now()
        for pos, pid in enumerate(ordered):
            c.execute("UPDATE worker_queue SET position=? WHERE worker_id=? AND project_id=?", (pos, ident["worker_id"], pid))
        c.commit()
    return {"ok": True, "queue": queue_view(ident)}


# ─── routes ──────────────────────────────────────────────────────────

def register_routes(app: Any) -> None:
    import os as _os
    from fastapi.responses import FileResponse as _FileResponse

    @app.get("/explore")
    def explore_page():
        path = _os.path.join(_os.path.dirname(__file__), "static", "explore.html")
        if _os.path.exists(path):
            return _FileResponse(path)
        raise HTTPException(status_code=404, detail="explore page not installed")

    @app.get("/api/market/projects")
    def api_market_projects(request: Request, q: str = "", pool: str = "", visibility: str = "",
                            category: str = "", mine: int = 0, limit: int = 100):
        ident = resolve_identity(request, required=False)
        return list_market(ident, q=q, pool=pool.strip().lower(), visibility=visibility.strip().lower(),
                           category=category.strip().lower(), mine=bool(mine), limit=limit)

    @app.get("/api/market/projects/{project_id}")
    def api_market_project(request: Request, project_id: str):
        ident = resolve_identity(request, required=False)
        return get_market_project(ident, project_id)

    @app.get("/api/market/pools")
    def api_market_pools():
        return list_pools()

    @app.post("/api/market/projects/{project_id}/join")
    def api_market_join(request: Request, project_id: str, payload: dict = Body(default={})):
        ident = resolve_identity(request, body=payload, required=True)
        return join_project(ident, project_id, invite_code=str(payload.get("invite_code") or ""))

    @app.delete("/api/market/projects/{project_id}/join")
    def api_market_leave(request: Request, project_id: str):
        ident = resolve_identity(request, required=True)
        return leave_project(ident, project_id)

    @app.post("/api/market/invites/redeem")
    def api_market_redeem(request: Request, payload: dict = Body(...)):
        ident = resolve_identity(request, body=payload, required=True)
        code = str(payload.get("code") or "").strip()
        if not code:
            raise HTTPException(status_code=400, detail="code required")
        return redeem_invite(ident, code, add_to_queue=payload.get("add_to_queue", True) is not False)

    # owner endpoints
    @app.post("/api/projects/{project_id}/publish")
    def api_publish(request: Request, project_id: str, payload: dict = Body(default={})):
        ident = resolve_identity(request, company_slug=str(payload.get("company_slug") or ""), body=payload, required=True)
        return publish_project(ident, project_id, payload)

    @app.post("/api/projects/{project_id}/unpublish")
    def api_unpublish(request: Request, project_id: str):
        ident = resolve_identity(request, company_slug=request.headers.get("x-company-slug", ""), required=True)
        return unpublish_project(ident, project_id)

    @app.post("/api/projects/{project_id}/invites")
    def api_create_invite(request: Request, project_id: str, payload: dict = Body(default={})):
        ident = resolve_identity(request, company_slug=str(payload.get("company_slug") or ""), body=payload, required=True)
        return create_invite(ident, project_id, payload)

    @app.get("/api/projects/{project_id}/invites")
    def api_list_invites(request: Request, project_id: str):
        ident = resolve_identity(request, company_slug=request.headers.get("x-company-slug", ""), required=True)
        return list_invites(ident, project_id)

    @app.delete("/api/projects/{project_id}/invites/{invite_id}")
    def api_revoke_invite(request: Request, project_id: str, invite_id: int):
        ident = resolve_identity(request, company_slug=request.headers.get("x-company-slug", ""), required=True)
        return revoke_invite(ident, project_id, invite_id)

    @app.get("/api/projects/{project_id}/members")
    def api_list_members(request: Request, project_id: str):
        ident = resolve_identity(request, company_slug=request.headers.get("x-company-slug", ""), required=True)
        return list_members(ident, project_id)

    @app.post("/api/projects/{project_id}/members/{worker_id}")
    def api_member_action(request: Request, project_id: str, worker_id: str, payload: dict = Body(...)):
        ident = resolve_identity(request, company_slug=str(payload.get("company_slug") or ""), body=payload, required=True)
        return member_action(ident, project_id, worker_id, payload)

    # worker cart / queue
    @app.get("/api/worker/queue")
    def api_worker_queue(request: Request):
        ident = resolve_identity(request, required=True)
        return queue_view(ident)

    @app.post("/api/worker/queue")
    def api_worker_queue_add(request: Request, payload: dict = Body(...)):
        ident = resolve_identity(request, body=payload, required=True)
        pid = str(payload.get("project_id") or "").strip()
        if not pid:
            raise HTTPException(status_code=400, detail="project_id required")
        return queue_add(ident, pid, invite_code=str(payload.get("invite_code") or ""))

    @app.delete("/api/worker/queue/{project_id}")
    def api_worker_queue_remove(request: Request, project_id: str):
        ident = resolve_identity(request, required=True)
        return queue_remove(ident, project_id)

    @app.put("/api/worker/queue")
    def api_worker_queue_reorder(request: Request, payload: dict = Body(...)):
        ident = resolve_identity(request, body=payload, required=True)
        ids = payload.get("project_ids")
        if not isinstance(ids, list):
            raise HTTPException(status_code=400, detail="project_ids[] required")
        return queue_reorder(ident, [str(x) for x in ids])
