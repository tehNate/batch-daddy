"""BatchDaddy profiles, skill ratings and the job-type taxonomy.

Profiles are tied to CoCo accounts (the same identity as Chat SSO / account
token). Workers, tasks, ratings and ModelDock models roll up to the linked
account, producing per-job-type and per-model reputation for contributors —
so specialists using custom models for specific tasks are rated appropriately.

Ratings combine automatic signals (verified completions, success rate) with
1–5 star reviews from project/job owners, smoothed with a Bayesian prior.
"""
from __future__ import annotations

import hashlib
import json
import math
import re
import secrets
import sqlite3
import time
from typing import Any, Optional

from fastapi import Body, HTTPException, Request
from fastapi.responses import FileResponse

import accounts
import company
import market

# ─── job-type taxonomy ───────────────────────────────────────────────

AUTOMATION_MODES = ("one_shot", "standing", "scheduled", "crawler")

JOB_CATEGORIES: list[dict[str, Any]] = [
    {
        "slug": "ocr", "label": "OCR",
        "description": "Extract text, tables and fields from PDFs, scans and images.",
        "default_job_type": "DOC_OCR_ANALYZE",
        "required_caps": ["ocr_tesseract|ocr_mlkit", "pdf_render", "qwen_text"],
        "automation_modes": ["one_shot", "standing", "scheduled"],
        "aliases": ["ocr", "document ocr", "text extraction", "pdf ocr", "scan"],
    },
    {
        "slug": "research", "label": "Research",
        "description": "Gather sources, answer questions and produce cited research briefs or reports.",
        "default_job_type": "LLM_GENERATE",
        "required_caps": ["llm_generate", "qwen_text"],
        "automation_modes": ["one_shot", "standing", "scheduled"],
        "aliases": ["research", "web research", "report", "analysis", "investigation"],
    },
    {
        "slug": "data_compilation", "label": "Data Compilation",
        "description": "Merge, normalize, dedupe and enrich lists or datasets into CSV/JSON.",
        "default_job_type": "LLM_GENERATE",
        "required_caps": ["llm_generate", "qwen_text"],
        "automation_modes": ["one_shot", "standing", "scheduled"],
        "aliases": ["data compilation", "data compilation", "dataset", "merge", "normalize", "compile data"],
    },
    {
        "slug": "crawling", "label": "Crawling",
        "description": "Fetch and parse public web pages, follow links and extract site data.",
        "default_job_type": "LLM_GENERATE",
        "required_caps": ["llm_generate", "qwen_text"],
        "automation_modes": ["one_shot", "standing", "scheduled", "crawler"],
        "aliases": ["crawling", "crawl", "web crawling", "scrape", "scraping", "monitor pages"],
    },
    {
        "slug": "data_extraction", "label": "Data Extraction",
        "description": "Pull structured fields from text or documents against a JSON schema.",
        "default_job_type": "LLM_GENERATE",
        "required_caps": ["llm_generate", "qwen_text"],
        "automation_modes": ["one_shot", "standing", "scheduled"],
        "aliases": ["data extraction", "extract", "fields", "structured extraction"],
    },
    {
        "slug": "summarization", "label": "Summarization",
        "description": "Condense documents, threads, transcripts and reports.",
        "default_job_type": "LLM_GENERATE",
        "required_caps": ["llm_generate", "qwen_text"],
        "automation_modes": ["one_shot", "standing", "scheduled"],
        "aliases": ["summarization", "summary", "summarize", "tldr"],
    },
    {
        "slug": "classification", "label": "Classification",
        "description": "Label, route and categorize items with a controlled taxonomy.",
        "default_job_type": "LLM_GENERATE",
        "required_caps": ["llm_generate", "qwen_text"],
        "automation_modes": ["one_shot", "standing", "scheduled"],
        "aliases": ["classification", "classify", "labeling", "tagging", "routing"],
    },
    {
        "slug": "translation", "label": "Translation",
        "description": "Translate and localize text between languages.",
        "default_job_type": "LLM_GENERATE",
        "required_caps": ["llm_generate", "qwen_text"],
        "automation_modes": ["one_shot", "standing", "scheduled"],
        "aliases": ["translation", "translate", "localization", "localize"],
    },
    {
        "slug": "model_evaluation", "label": "Model Evaluation",
        "description": "Benchmark and evaluate a model version against a test set before publishing.",
        "default_job_type": "LLM_GENERATE",
        "required_caps": ["llm_generate", "qwen_text"],
        "automation_modes": ["one_shot", "standing"],
        "aliases": ["model evaluation", "evaluation", "eval", "benchmark", "model eval"],
    },
    {
        "slug": "model_training", "label": "Model Training",
        "description": "LoRA/fine-tuning jobs that produce new pool models for ModelDock.",
        "default_job_type": "LLM_GENERATE",
        "required_caps": ["llm_generate", "qwen_text"],
        "automation_modes": ["one_shot"],
        "aliases": ["model training", "training", "train", "fine-tune", "finetune", "lora"],
    },
    {
        "slug": "general_inference", "label": "General Inference",
        "description": "Batch LLM prompting, generation and other model inference.",
        "default_job_type": "LLM_GENERATE",
        "required_caps": ["llm_generate", "qwen_text"],
        "automation_modes": ["one_shot", "standing", "scheduled"],
        "aliases": ["general inference", "inference", "llm", "generation", "prompt"],
    },
    {
        "slug": "compute_benchmark", "label": "Compute Benchmark",
        "description": "Synthetic compute and known-answer checks (MATMUL_I32, INFERENCE).",
        "default_job_type": "MATMUL_I32",
        "required_caps": ["compute", "matmul"],
        "automation_modes": ["one_shot", "standing"],
        "aliases": ["compute benchmark", "benchmark compute", "matmul", "test job", "kat"],
    },
]

_CAT_BY_SLUG = {c["slug"]: c for c in JOB_CATEGORIES}
_ALIAS_TO_SLUG: dict[str, str] = {}
for _c in JOB_CATEGORIES:
    _ALIAS_TO_SLUG[_c["slug"]] = _c["slug"]
    _ALIAS_TO_SLUG[_c["label"].lower()] = _c["slug"]
    for _a in _c.get("aliases", []):
        _ALIAS_TO_SLUG[_a.strip().lower()] = _c["slug"]

JOB_TYPE_DEFAULT_CATEGORY = {
    "DOC_OCR_ANALYZE": "ocr",
    "LLM_GENERATE": "general_inference",
    "MATMUL_I32": "compute_benchmark",
    "TENSOR_MATMUL": "compute_benchmark",
    "INFERENCE": "compute_benchmark",
    "TEST_ECHO": "compute_benchmark",
    "CUSTOM_BINARY": "general_inference",
}


def resolve_category(value: Any) -> Optional[str]:
    """Map a slug/label/alias to a canonical category slug (or None)."""
    v = str(value or "").strip().lower().replace("-", "_")
    if not v:
        return None
    if v in _CAT_BY_SLUG:
        return v
    return _ALIAS_TO_SLUG.get(v) or _ALIAS_TO_SLUG.get(v.replace("_", " "))


def default_category_for_job_type(job_type: str) -> str:
    return JOB_TYPE_DEFAULT_CATEGORY.get(str(job_type or "").upper(), "general_inference")


def category_meta(slug: str) -> dict[str, Any]:
    c = _CAT_BY_SLUG.get(slug) or _CAT_BY_SLUG["general_inference"]
    return {k: v for k, v in c.items() if k != "aliases"}


def categories_list() -> dict[str, Any]:
    return {"categories": [category_meta(c["slug"]) for c in JOB_CATEGORIES],
            "automation_modes": [
                {"slug": "one_shot", "label": "One-shot batch"},
                {"slug": "standing", "label": "Standing feed (items added over time)"},
                {"slug": "scheduled", "label": "Scheduled / recurring (automated projects)"},
                {"slug": "crawler", "label": "Crawler / monitor refresh"},
            ]}


def job_category(row: Any) -> str:
    try:
        cat = resolve_category(row["category"] if "category" in row.keys() else "")
    except Exception:
        cat = None
    return cat or default_category_for_job_type((row["job_type"] if "job_type" in row.keys() else "") or "")


def _now() -> float:
    return time.time()


def _iso(ts: Optional[float]) -> str:
    if not ts:
        return ""
    from datetime import datetime, timezone
    return datetime.fromtimestamp(float(ts), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# ─── schema ──────────────────────────────────────────────────────────

def ensure_schema(c: sqlite3.Connection) -> None:
    def add_col(table: str, col: str, ddl: str) -> None:
        cols = {r[1] for r in c.execute(f"PRAGMA table_info({table})").fetchall()}
        if cols and col not in cols:
            c.execute(f"ALTER TABLE {table} ADD COLUMN {col} {ddl}")

    add_col("jobs", "category", "TEXT DEFAULT ''")
    add_col("jobs", "automation_mode", "TEXT DEFAULT ''")
    add_col("projects", "automation_mode", "TEXT DEFAULT 'one_shot'")
    c.executescript(
        """
        CREATE TABLE IF NOT EXISTS profiles (
          account_id TEXT PRIMARY KEY,
          handle TEXT NOT NULL UNIQUE,
          display_name TEXT DEFAULT '',
          bio TEXT DEFAULT '',
          avatar_color TEXT DEFAULT '',
          visibility TEXT DEFAULT 'public',
          show_earnings INTEGER DEFAULT 0,
          open_to_invites INTEGER DEFAULT 1,
          created_at REAL NOT NULL,
          updated_at REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS work_ratings (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          rater_account_id TEXT NOT NULL,
          ratee_account_id TEXT NOT NULL,
          ref_key TEXT NOT NULL,
          project_id TEXT DEFAULT '',
          job_id TEXT DEFAULT '',
          task_id TEXT DEFAULT '',
          category TEXT DEFAULT '',
          model_id TEXT DEFAULT '',
          model_sha256 TEXT DEFAULT '',
          score INTEGER NOT NULL,
          tags TEXT DEFAULT '',
          comment TEXT DEFAULT '',
          created_at REAL NOT NULL,
          UNIQUE(rater_account_id, ref_key)
        );
        CREATE INDEX IF NOT EXISTS idx_wr_ratee ON work_ratings(ratee_account_id, created_at);
        """
    )
    c.commit()


# ─── profile helpers ─────────────────────────────────────────────────

RESERVED_HANDLES = {"admin", "api", "batchdaddy", "chat", "explore", "link", "login", "market",
                     "me", "models", "new", "profile", "profiles", "settings", "support", "system"}
HANDLE_RE = re.compile(r"^[a-z0-9][a-z0-9_]{2,23}$")
AVATAR_COLORS = ["#f5c518", "#58a6ff", "#3fb950", "#bc8cff", "#ff7b72", "#39c5cf", "#d29922", "#db61a2"]
REVIEW_PRIOR_SCORE = 4.0
REVIEW_PRIOR_WEIGHT = 3.0


def _handle_for_account(c: sqlite3.Connection, account: sqlite3.Row) -> str:
    base = re.sub(r"[^a-z0-9_]+", "_", f"{account['site']}_{account['user_id']}".lower()).strip("_")
    base = base[:20] or "member"
    if len(base) < 3:
        base = f"member_{base}"
    candidate = base
    n = 1
    while candidate in RESERVED_HANDLES or c.execute("SELECT 1 FROM profiles WHERE handle=?", (candidate,)).fetchone():
        n += 1
        suffix = f"_{n}"
        candidate = (base[:24 - len(suffix)] + suffix)
    return candidate


def _ensure_profile(c: sqlite3.Connection, account_id: str) -> sqlite3.Row:
    row = c.execute("SELECT * FROM profiles WHERE account_id=?", (account_id,)).fetchone()
    if row:
        return row
    acc = c.execute("SELECT * FROM accounts WHERE account_id=?", (account_id,)).fetchone()
    if not acc:
        raise HTTPException(status_code=404, detail="Account not found")
    handle = _handle_for_account(c, acc)
    now = _now()
    color = AVATAR_COLORS[int(hashlib.sha256(account_id.encode()).hexdigest()[:8], 16) % len(AVATAR_COLORS)]
    display = handle.replace("_", " ").title()
    c.execute(
        """INSERT INTO profiles (account_id, handle, display_name, bio, avatar_color, visibility,
           show_earnings, open_to_invites, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)""",
        (account_id, handle, display, "", color, "public", 0, 1, now, now),
    )
    return c.execute("SELECT * FROM profiles WHERE account_id=?", (account_id,)).fetchone()


def _tier(tasks_done: int, rating: float, reviews: int) -> str:
    if tasks_done >= 25 and reviews >= 3 and rating >= 4.6:
        return "expert"
    if tasks_done >= 5 and reviews >= 1 and rating >= 4.2:
        return "skilled"
    if tasks_done >= 1 or reviews >= 1:
        return "rising"
    return "new"


def _smoothed_review(ratings: list[int]) -> Optional[float]:
    if not ratings:
        return None
    return round((REVIEW_PRIOR_SCORE * REVIEW_PRIOR_WEIGHT + sum(ratings)) / (REVIEW_PRIOR_WEIGHT + len(ratings)), 2)


def _blend(review_score: Optional[float], success_rate: float) -> float:
    auto = round(5.0 * max(0.0, min(1.0, success_rate)), 2)
    if review_score is None:
        return auto
    return round(0.7 * review_score + 0.3 * auto, 2)


def _reliability(done: int, failed: int) -> float:
    return (done + 1.0) / (done + failed + 2.0)


def _profile_view(c: sqlite3.Connection, prof: sqlite3.Row, viewer_account_id: Optional[str] = None) -> dict[str, Any]:
    account_id = prof["account_id"]
    own = bool(viewer_account_id and viewer_account_id == account_id)
    if (prof["visibility"] or "public") == "private" and not own:
        raise HTTPException(status_code=404, detail="Profile not found")
    acc = c.execute("SELECT * FROM accounts WHERE account_id=?", (account_id,)).fetchone()
    workers = c.execute(
        """SELECT worker_id, device_name, platform, device_class, last_backend, hardware_json, last_seen, payout_address
           FROM workers WHERE account_id=?""",
        (account_id,),
    ).fetchall()
    worker_ids = {w["worker_id"] for w in workers}
    task_rows = []
    for wid in worker_ids:
        rows = c.execute(
            """SELECT t.task_id, t.job_id, t.status, t.verified, t.compute_time_ms, t.model_id, t.model_sha256,
                      t.weight, t.completed_at, j.job_type, j.category AS job_category, j.name AS job_name
               FROM tasks t JOIN jobs j ON j.job_id=t.job_id
               WHERE t.assigned_worker=? AND t.status IN ('DONE','FAILED') AND COALESCE(j.submitter,'') != 'chat'""",
            (wid,),
        ).fetchall()
        task_rows.extend(rows)
    ratings = c.execute(
        "SELECT * FROM work_ratings WHERE ratee_account_id=? ORDER BY created_at DESC", (account_id,)
    ).fetchall()

    by_cat: dict[str, dict[str, Any]] = {}

    def cat_bucket(cat: str) -> dict[str, Any]:
        return by_cat.setdefault(cat, {"done": 0, "failed": 0, "verified": 0, "compute_ms": 0.0,
                                       "scores": [], "models": {}})

    for r in task_rows:
        cat = job_category({"category": r["job_category"], "job_type": r["job_type"]})
        b = cat_bucket(cat)
        if r["status"] == "DONE":
            b["done"] += 1
            if int(r["verified"] or 0):
                b["verified"] += 1
            b["compute_ms"] += float(r["compute_time_ms"] or 0.0)
            mid = (r["model_id"] or "").strip().lower()
            if mid:
                msha = (r["model_sha256"] or "").lower()
                mb = b["models"].setdefault((mid, msha), {"tasks": 0, "verified": 0, "scores": []})
                mb["tasks"] += 1
                if int(r["verified"] or 0):
                    mb["verified"] += 1
        else:
            b["failed"] += 1

    for r in ratings:
        cat = resolve_category(r["category"]) or "general_inference"
        b = cat_bucket(cat)
        b["scores"].append(int(r["score"]))
        mid = (r["model_id"] or "").strip().lower()
        if mid:
            msha = (r["model_sha256"] or "").lower()
            mb = b["models"].setdefault((mid, msha), {"tasks": 0, "verified": 0, "scores": []})
            mb["scores"].append(int(r["score"]))

    skills = []
    models_skill = []
    for cat, b in by_cat.items():
        done, failed = b["done"], b["failed"]
        rel = _reliability(done, failed)
        review = _smoothed_review(b["scores"])
        rating = _blend(review, rel)
        meta = category_meta(cat)
        skills.append({
            "category": cat, "label": meta["label"],
            "tasks_done": done, "tasks_failed": failed,
            "verified": b["verified"],
            "verified_rate": round(b["verified"] / done, 3) if done else 0.0,
            "success_rate": round(rel, 3),
            "compute_ms": round(b["compute_ms"], 1),
            "reviews": len(b["scores"]),
            "review_score": review,
            "rating": rating,
            "tier": _tier(done, rating, len(b["scores"])),
        })
        for (mid, msha), mb in b["models"].items():
            mrev = _smoothed_review(mb["scores"])
            mrating = _blend(mrev, rel if done else 1.0)
            models_skill.append({
                "category": cat, "label": meta["label"],
                "model_id": mid, "model_sha256": msha,
                "custom": mid not in ("qwen3.5-0.8b", ""),
                "tasks_done": mb["tasks"], "verified": mb["verified"],
                "reviews": len(mb["scores"]), "review_score": mrev, "rating": mrating,
                "tier": _tier(mb["tasks"], mrating, len(mb["scores"])),
            })
    skills.sort(key=lambda s: (-s["tasks_done"], -s["rating"]))
    models_skill.sort(key=lambda s: (-s["tasks_done"], -s["rating"]))

    total_done = sum(1 for r in task_rows if r["status"] == "DONE")
    total_failed = sum(1 for r in task_rows if r["status"] != "DONE")
    total_verified = sum(1 for r in task_rows if r["status"] == "DONE" and int(r["verified"] or 0))
    total_compute = sum(float(r["compute_time_ms"] or 0.0) for r in task_rows if r["status"] == "DONE")
    all_scores = [int(r["score"]) for r in ratings]
    overall_rel = _reliability(total_done, total_failed)
    overall_review = _smoothed_review(all_scores)
    overall_rating = _blend(overall_review, overall_rel)

    # projects joined + owned
    pids = set()
    for wid in worker_ids:
        for r in c.execute("SELECT project_id FROM project_members WHERE worker_id=? AND status IN ('active','pending')", (wid,)):
            pids.add(r["project_id"])
    owned_projects = c.execute("SELECT COUNT(*) AS n FROM projects WHERE owner_type='account' AND owner_id=?", (account_id,)).fetchone()["n"]
    models_published = 0
    try:
        import modeldock
        with modeldock.connect() as mc:
            models_published = mc.execute(
                "SELECT COUNT(*) AS n FROM md_models m WHERE m.owner_type='account' AND m.owner_id=? AND EXISTS "
                "(SELECT 1 FROM md_versions v WHERE v.model_id=m.id AND v.status='active')", (account_id,)
            ).fetchone()["n"]
    except Exception:
        models_published = 0

    out: dict[str, Any] = {
        "account_id": account_id,
        "handle": prof["handle"],
        "display_name": prof["display_name"] or prof["handle"],
        "bio": prof["bio"] or "",
        "avatar_color": prof["avatar_color"] or "",
        "visibility": prof["visibility"] or "public",
        "open_to_invites": bool(prof["open_to_invites"]),
        "profile_url": f"/profile/{prof['handle']}",
        "created_at": _iso(prof["created_at"]),
        "is_owner": own,
        "overall": {
            "rating": overall_rating,
            "review_score": overall_review,
            "auto_score": round(5.0 * overall_rel, 2),
            "reviews": len(all_scores),
            "tasks_done": total_done,
            "tasks_failed": total_failed,
            "verified": total_verified,
            "verified_rate": round(total_verified / total_done, 3) if total_done else 0.0,
            "success_rate": round(overall_rel, 3),
            "compute_ms": round(total_compute, 1),
            "tier": _tier(total_done, overall_rating, len(all_scores)),
        },
        "skills": skills,
        "models": models_skill[:20],
        "linked_workers": [
            {"worker_id": w["worker_id"], "device_name": w["device_name"] or "", "platform": w["platform"] or "",
             "device_class": w["device_class"] or "", "backend": w["last_backend"] or "",
             "online": bool(w["last_seen"] and _now() - float(w["last_seen"]) < 120)}
            for w in workers
        ] if own else len(workers),
        "projects_joined": len(pids),
        "projects_owned": owned_projects,
        "models_published": models_published,
        "reviews_received": [],
    }
    for r in ratings[:10]:
        rater = c.execute("SELECT handle, display_name FROM profiles WHERE account_id=?", (r["rater_account_id"],)).fetchone()
        out["reviews_received"].append({
            "score": int(r["score"]),
            "tags": [t for t in (r["tags"] or "").split(",") if t],
            "comment": r["comment"] or "",
            "category": r["category"] or "",
            "model_id": r["model_id"] or "",
            "project_id": r["project_id"] or "",
            "rater": rater["handle"] if rater else "owner",
            "created_at": _iso(r["created_at"]),
        })
    if own:
        out["show_earnings"] = bool(prof["show_earnings"])
    if own or bool(prof["show_earnings"]):
        vals = {"pending": 0.0, "paid": 0.0}
        for r in c.execute("SELECT status, COALESCE(SUM(amount),0) AS s FROM reward_ledger WHERE account_id=? GROUP BY status", (account_id,)):
            if r["status"] == "paid":
                vals["paid"] += float(r["s"] or 0.0)
            elif r["status"] in ("pending", "prepared"):
                vals["pending"] += float(r["s"] or 0.0)
        out["earnings"] = {"pending": round(vals["pending"], 4), "paid": round(vals["paid"], 4)}
    return out


# ─── API functions ───────────────────────────────────────────────────

def get_profile(ident: Optional[dict[str, Any]], handle: str) -> dict[str, Any]:
    import tracker
    key = str(handle or "").strip().lower()
    if not key:
        raise HTTPException(status_code=404, detail="Profile not found")
    with tracker.connect() as c:
        prof = c.execute("SELECT * FROM profiles WHERE handle=? OR account_id=?", (key, key)).fetchone()
        if not prof:
            raise HTTPException(status_code=404, detail="Profile not found")
        return _profile_view(c, prof, ident.get("account_id") if ident and ident.get("kind") == "account" else None)


def get_me(ident: Optional[dict[str, Any]]) -> dict[str, Any]:
    import tracker
    if not ident or ident["kind"] != "account":
        raise HTTPException(status_code=403, detail="CoCo account session required")
    with tracker.connect() as c:
        prof = _ensure_profile(c, ident["owner_id"])
        c.commit()
        return _profile_view(c, prof, ident["owner_id"])


def update_me(ident: Optional[dict[str, Any]], payload: dict[str, Any]) -> dict[str, Any]:
    import tracker
    if not ident or ident["kind"] != "account":
        raise HTTPException(status_code=403, detail="CoCo account session required")
    with tracker.connect() as c:
        prof = _ensure_profile(c, ident["owner_id"])
        handle = prof["handle"]
        if payload.get("handle") is not None:
            h = str(payload.get("handle") or "").strip().lower().lstrip("@")
            if not HANDLE_RE.match(h) or h in RESERVED_HANDLES:
                raise HTTPException(status_code=400, detail="handle must be 3-24 chars a-z0-9_ and not reserved")
            if h != handle:
                if c.execute("SELECT 1 FROM profiles WHERE handle=? AND account_id<>?", (h, ident["owner_id"])).fetchone():
                    raise HTTPException(status_code=409, detail="handle already taken")
                handle = h
        display = str(payload.get("display_name") if payload.get("display_name") is not None else prof["display_name"])[:60].strip()
        bio = str(payload.get("bio") if payload.get("bio") is not None else prof["bio"])[:400].strip()
        color = str(payload.get("avatar_color") if payload.get("avatar_color") is not None else prof["avatar_color"])[:16].strip()
        if color and not re.match(r"^#[0-9a-fA-F]{6}$", color):
            raise HTTPException(status_code=400, detail="avatar_color must be #RRGGBB")
        vis = str(payload.get("visibility") if payload.get("visibility") is not None else prof["visibility"]).strip().lower()
        if vis not in ("public", "unlisted", "private"):
            raise HTTPException(status_code=400, detail="visibility must be public, unlisted or private")
        show_earn = int(bool(payload.get("show_earnings"))) if payload.get("show_earnings") is not None else int(prof["show_earnings"] or 0)
        open_inv = int(bool(payload.get("open_to_invites"))) if payload.get("open_to_invites") is not None else int(prof["open_to_invites"] or 0)
        c.execute(
            """UPDATE profiles SET handle=?, display_name=?, bio=?, avatar_color=?, visibility=?,
               show_earnings=?, open_to_invites=?, updated_at=? WHERE account_id=?""",
            (handle, display or handle, bio, color, vis, show_earn, open_inv, _now(), ident["owner_id"]),
        )
        c.commit()
        prof = c.execute("SELECT * FROM profiles WHERE account_id=?", (ident["owner_id"],)).fetchone()
        return _profile_view(c, prof, ident["owner_id"])


def create_rating(ident: Optional[dict[str, Any]], payload: dict[str, Any]) -> dict[str, Any]:
    import tracker
    if not ident or ident.get("kind") not in ("account", "company", "admin"):
        raise HTTPException(status_code=403, detail="Account, company or admin identity required to rate")
    project_id = str(payload.get("project_id") or "").strip()
    job_id = str(payload.get("job_id") or "").strip()
    worker_id = str(payload.get("worker_id") or "").strip()
    if not worker_id:
        raise HTTPException(status_code=400, detail="worker_id required")
    if not project_id and not job_id:
        raise HTTPException(status_code=400, detail="project_id or job_id required")
    try:
        score = int(payload.get("score"))
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="score must be an integer 1..5")
    if score < 1 or score > 5:
        raise HTTPException(status_code=400, detail="score must be 1..5")
    raw_tags = payload.get("tags") or []
    if isinstance(raw_tags, str):
        raw_tags = [t.strip() for t in raw_tags.split(",")]
    tags = [re.sub(r"[^a-z0-9_-]", "", str(t).strip().lower())[:24] for t in raw_tags if str(t).strip()][:6]
    comment = str(payload.get("comment") or "")[:500].strip()

    with tracker.connect() as c:
        if project_id:
            proj = c.execute("SELECT * FROM projects WHERE id=?", (project_id,)).fetchone()
            if not proj:
                raise HTTPException(status_code=404, detail="Project not found")
            if not market._is_owner(proj, ident):
                raise HTTPException(status_code=403, detail="Only the project owner can rate contributors")
            ref_key = f"project:{project_id}:worker:{worker_id}"
        else:
            job = c.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
            if not job:
                raise HTTPException(status_code=404, detail="Job not found")
            if job["project_id"]:
                proj = c.execute("SELECT * FROM projects WHERE id=?", (job["project_id"],)).fetchone()
                if not proj or not market._is_owner(proj, ident):
                    raise HTTPException(status_code=403, detail="Only the project owner can rate contributors")
            elif not (ident.get("is_admin") or (ident["kind"] == "company" and ident["owner_id"] == job["company_id"])):
                raise HTTPException(status_code=403, detail="Only the job owner company or admin can rate contributors")
            ref_key = f"job:{job_id}:worker:{worker_id}"
        worker = c.execute("SELECT * FROM workers WHERE worker_id=?", (worker_id,)).fetchone()
        if not worker:
            raise HTTPException(status_code=404, detail="Worker not found")
        if not (worker["account_id"] or ""):
            try:
                accounts.link_worker_account(c, worker, "")
            except Exception:
                pass
            worker = c.execute("SELECT * FROM workers WHERE worker_id=?", (worker_id,)).fetchone()
        ratee = worker["account_id"] or ""
        if not ratee:
            raise HTTPException(status_code=400, detail="Contributor's worker is not linked to a CoCo account yet")
        if ident["kind"] == "account" and ident["owner_id"] == ratee:
            raise HTTPException(status_code=403, detail="You cannot rate your own work")
        # verified completed task by this worker on the project/job
        if project_id:
            task = c.execute(
                """SELECT t.*, j.job_type, j.category AS job_category FROM tasks t JOIN jobs j ON j.job_id=t.job_id
                   WHERE j.project_id=? AND t.assigned_worker=? AND t.status='DONE' ORDER BY t.completed_at DESC LIMIT 1""",
                (project_id, worker_id),
            ).fetchone()
        else:
            task = c.execute(
                """SELECT t.*, j.job_type, j.category AS job_category FROM tasks t JOIN jobs j ON j.job_id=t.job_id
                   WHERE t.job_id=? AND t.assigned_worker=? AND t.status='DONE' ORDER BY t.completed_at DESC LIMIT 1""",
                (job_id, worker_id),
            ).fetchone()
        if not task:
            raise HTTPException(status_code=400, detail="No completed task by this contributor for that project/job")
        cat = job_category({"category": task["job_category"], "job_type": task["job_type"]})
        _ensure_profile(c, ratee)
        try:
            c.execute(
                """INSERT INTO work_ratings (rater_account_id, ratee_account_id, ref_key, project_id, job_id, task_id,
                   category, model_id, model_sha256, score, tags, comment, created_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (ident["owner_id"] if ident["kind"] in ("account", "company") else "admin", ratee, ref_key,
                 project_id or "", job_id or task["job_id"] or "", task["task_id"], cat,
                 (task["model_id"] or "").lower(), (task["model_sha256"] or "").lower(),
                 score, ",".join(tags), comment, _now()),
            )
            c.commit()
        except sqlite3.IntegrityError:
            c.rollback()
            raise HTTPException(status_code=409, detail="You already rated this contributor for that project/job")
        prof = c.execute("SELECT * FROM profiles WHERE account_id=?", (ratee,)).fetchone()
        handle = prof["handle"]
    return {"ok": True, "rated_account_id": ratee, "category": cat, "score": score, "profile": get_profile(None, handle)}


def leaderboard(category: str = "", limit: int = 20) -> dict[str, Any]:
    import tracker
    limit = max(1, min(int(limit or 20), 100))
    cat = resolve_category(category) if category else None
    if category and not cat:
        return {"category": None, "entries": [], "error": f"unknown category '{category}'"}
    entries: list[dict[str, Any]] = []
    with tracker.connect() as c:
        accounts_rows = c.execute(
            """SELECT DISTINCT w.account_id FROM workers w WHERE COALESCE(w.account_id,'') != ''
               UNION SELECT DISTINCT a.account_id FROM accounts a"""
        ).fetchall()
        for ar in accounts_rows:
            acc_id = ar["account_id"]
            try:
                prof = _ensure_profile(c, acc_id)
                if (prof["visibility"] or "public") != "public":
                    continue
                view = _profile_view(c, prof, acc_id)
            except HTTPException:
                continue
            if cat:
                skill = next((s for s in view["skills"] if s["category"] == cat), None)
                if not skill:
                    continue
                entries.append({
                    "handle": view["handle"], "display_name": view["display_name"], "avatar_color": view["avatar_color"],
                    "category": cat, "label": skill["label"], "rating": skill["rating"],
                    "review_score": skill["review_score"], "reviews": skill["reviews"],
                    "tasks_done": skill["tasks_done"], "verified_rate": skill["verified_rate"],
                    "success_rate": skill["success_rate"], "tier": skill["tier"],
                    "top_models": [m for m in view["models"] if m["category"] == cat][:3],
                })
            else:
                o = view["overall"]
                if o["tasks_done"] == 0 and o["reviews"] == 0:
                    continue
                entries.append({"handle": view["handle"], "display_name": view["display_name"],
                                "avatar_color": view["avatar_color"], "category": None, "label": "Overall",
                                "rating": o["rating"], "review_score": o["review_score"], "reviews": o["reviews"],
                                "tasks_done": o["tasks_done"], "verified_rate": o["verified_rate"],
                                "success_rate": o["success_rate"], "tier": o["tier"],
                                "top_categories": [s["category"] for s in view["skills"][:3]]})
        c.commit()
    entries.sort(key=lambda e: (-e["rating"], -e["tasks_done"], -e["reviews"]))
    return {"category": cat, "entries": entries[:limit]}


# ─── routes ──────────────────────────────────────────────────────────

def register_routes(app: Any) -> None:
    import tracker
    import os as _os

    def _profile_page(handle: str = ""):
        path = _os.path.join(_os.path.dirname(__file__), "static", "profile.html")
        if _os.path.exists(path):
            return FileResponse(path)
        raise HTTPException(status_code=404, detail="profile page not installed")

    @app.get("/profile")
    def profile_own_page():
        return _profile_page()

    @app.get("/profile/{handle}")
    def profile_page(handle: str):
        return _profile_page(handle)

    @app.get("/api/market/categories")
    def api_categories():
        return categories_list()

    @app.get("/api/profile/me")
    def api_profile_me(request: Request):
        ident = market.resolve_identity(request, required=True)
        return get_me(ident)

    @app.put("/api/profile")
    def api_profile_update(request: Request, payload: dict = Body(...)):
        ident = market.resolve_identity(request, body=payload, required=True)
        return update_me(ident, payload)

    @app.get("/api/profiles/{handle}")
    def api_profile_get(request: Request, handle: str):
        ident = market.resolve_identity(request, required=False)
        return get_profile(ident, handle)

    @app.post("/api/ratings")
    def api_rating(request: Request, payload: dict = Body(...)):
        ident = market.resolve_identity(request, company_slug=str(payload.get("company_slug") or ""), body=payload, required=True)
        return create_rating(ident, payload)

    @app.get("/api/market/leaderboard")
    def api_leaderboard(category: str = "", limit: int = 20):
        return leaderboard(category, limit)
