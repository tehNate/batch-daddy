"""BatchDaddy Projects — AI BatchPlan v1 validation, paid deploy, and a small
linear stage runner that materializes plans onto existing tracker jobs.

Supported stages (v1):
  * LLM_GENERATE — feed of items (one LLM task per item) or a single batch task
    merging upstream results (``merge_text``).
  * DOC_OCR_ANALYZE — one document job per uploaded file, optional Qwen analysis.

Deploy debits the owner's prepaid BATCH credit (estimate + fee). When a project
completes/fails/cancels, unused credit is refunded idempotently.
"""
from __future__ import annotations

import base64
import json
import math
import os
import re
import sqlite3
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Optional

from fastapi import Body, File, HTTPException, Request, UploadFile
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

import chat
import company
import credits
import documents
import llm

ALLOWED_JOB_TYPES = ("LLM_GENERATE", "DOC_OCR_ANALYZE")
WIRINGS = ("each_item", "merge_text")
INPUT_KINDS = ("items", "files", "text")
MAX_STAGES = 20
MAX_PLAN_ITEMS = 1000
MAX_STAGE_CHARS = 4000
MERGE_MAX_CHARS = 12000
DEFAULT_BACKEND_WEIGHTS = {"cuda": 1.0, "vulkan": 1.0, "cpu": 0.5}
DEFAULT_MODEL = "qwen3.5-0.8b"

_bg_thread: Optional[threading.Thread] = None
_bg_lock = threading.Lock()
_tick_lock = threading.Lock()
ID_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,40}$")


def _now() -> float:
    return time.time()


def _iso(ts: Optional[float] = None) -> str:
    from datetime import datetime, timezone
    return datetime.fromtimestamp(ts if ts is not None else _now(), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def ensure_schema(c: sqlite3.Connection) -> None:
    c.executescript(
        """
        CREATE TABLE IF NOT EXISTS projects (
          id TEXT PRIMARY KEY,
          owner_type TEXT NOT NULL,
          owner_id TEXT NOT NULL,
          company_slug TEXT DEFAULT '',
          title TEXT DEFAULT '',
          summary TEXT DEFAULT '',
          spec_json TEXT NOT NULL,
          inputs_json TEXT DEFAULT '{}',
          status TEXT DEFAULT 'queued',
          stage_index INTEGER DEFAULT 0,
          price_batch REAL DEFAULT 0,
          spent_batch REAL DEFAULT 0,
          refunded_batch REAL DEFAULT 0,
          error TEXT DEFAULT '',
          created_at REAL NOT NULL,
          updated_at REAL NOT NULL,
          completed_at REAL
        );
        CREATE INDEX IF NOT EXISTS idx_projects_owner ON projects(owner_type, owner_id, created_at);
        CREATE TABLE IF NOT EXISTS project_stages (
          project_id TEXT NOT NULL,
          stage_index INTEGER NOT NULL,
          stage_id TEXT NOT NULL,
          spec_json TEXT NOT NULL,
          status TEXT DEFAULT 'pending',
          job_ids TEXT DEFAULT '[]',
          expected_items INTEGER DEFAULT 0,
          done INTEGER DEFAULT 0,
          failed INTEGER DEFAULT 0,
          error TEXT DEFAULT '',
          started_at REAL,
          completed_at REAL,
          PRIMARY KEY (project_id, stage_index)
        );
        CREATE TABLE IF NOT EXISTS project_uploads (
          id TEXT PRIMARY KEY,
          owner_type TEXT NOT NULL,
          owner_id TEXT NOT NULL,
          filename TEXT DEFAULT '',
          mime TEXT DEFAULT '',
          bytes INTEGER DEFAULT 0,
          path TEXT DEFAULT '',
          created_at REAL NOT NULL,
          used INTEGER DEFAULT 0
        );
        """
    )
    c.commit()


def _has_col(c: sqlite3.Connection, table: str, col: str) -> bool:
    return any(r[1] == col for r in c.execute(f"PRAGMA table_info({table})").fetchall())


# ─── plan normalization ──────────────────────────────────────────────

def _s(value: Any, limit: int) -> str:
    return str(value or "").strip()[:limit]


def _weights(raw: Any) -> Optional[dict[str, float]]:
    if not isinstance(raw, dict):
        return None
    out = {}
    for k, v in raw.items():
        try:
            w = float(v)
        except (TypeError, ValueError):
            continue
        if k.lower() in ("cpu", "vulkan", "cuda") and w > 0:
            out[k.lower()] = min(w, 10.0)
    return out or None


def normalize_plan(raw: Any) -> dict[str, Any]:
    """Validate/normalize a BatchPlan v1 dict. Raises ValueError."""
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except Exception as exc:
            raise ValueError(f"plan is not valid JSON: {exc}") from exc
    if not isinstance(raw, dict):
        raise ValueError("plan must be a JSON object")
    version = raw.get("version", 1)
    if int(version) != 1:
        raise ValueError("plan version must be 1")
    title = _s(raw.get("title"), 120) or "Batch project"
    summary = _s(raw.get("summary"), 1000)

    inputs: list[dict[str, Any]] = []
    seen_inputs: set[str] = set()
    raw_inputs = raw.get("inputs") or []
    if not isinstance(raw_inputs, list):
        raise ValueError("inputs must be a list")
    for i, item in enumerate(raw_inputs):
        if not isinstance(item, dict):
            raise ValueError(f"inputs[{i}] must be an object")
        iid = _s(item.get("id"), 41) or f"input{i + 1}"
        if not ID_RE.match(iid):
            raise ValueError(f"invalid input id: {iid}")
        if iid in seen_inputs:
            raise ValueError(f"duplicate input id: {iid}")
        kind = _s(item.get("kind") or "items", 10).lower()
        if kind not in INPUT_KINDS:
            raise ValueError(f"inputs[{iid}].kind must be items, files or text")
        seen_inputs.add(iid)
        inputs.append({
            "id": iid,
            "kind": kind,
            "label": _s(item.get("label"), 120) or iid,
            "hint": _s(item.get("hint"), 300),
            "accept": _s(item.get("accept"), 120),
        })

    raw_stages = raw.get("stages")
    if not isinstance(raw_stages, list) or not raw_stages:
        raise ValueError("stages must be a non-empty list")
    if len(raw_stages) > MAX_STAGES:
        raise ValueError(f"at most {MAX_STAGES} stages")

    stages: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for i, st in enumerate(raw_stages):
        if not isinstance(st, dict):
            raise ValueError(f"stages[{i}] must be an object")
        sid = _s(st.get("id"), 41) or f"stage{i + 1}"
        if not ID_RE.match(sid):
            raise ValueError(f"invalid stage id: {sid}")
        if sid in seen_ids:
            raise ValueError(f"duplicate stage id: {sid}")
        jt = _s(st.get("job_type"), 40).upper()
        if jt not in ALLOWED_JOB_TYPES:
            raise ValueError(f"stages[{sid}].job_type must be one of {', '.join(ALLOWED_JOB_TYPES)}")
        instructions = _s(st.get("instructions"), MAX_STAGE_CHARS)
        system_prompt = _s(st.get("system_prompt"), MAX_STAGE_CHARS)
        input_ref = _s(st.get("input_ref"), 41)
        items_raw = st.get("items")
        items: list[str] = []
        if items_raw is not None:
            if not isinstance(items_raw, list):
                raise ValueError(f"stages[{sid}].items must be a list of strings")
            for it in items_raw:
                if isinstance(it, dict):
                    it = it.get("data") or it.get("text") or ""
                txt = str(it or "").strip()
                if txt:
                    items.append(txt[:MAX_STAGE_CHARS])
            if len(items) > MAX_PLAN_ITEMS:
                raise ValueError(f"stages[{sid}] has too many items (max {MAX_PLAN_ITEMS})")
        from_raw = st.get("inputs_from")
        inputs_from = None
        if from_raw:
            if not isinstance(from_raw, dict):
                raise ValueError(f"stages[{sid}].inputs_from must be an object")
            src = _s(from_raw.get("stage"), 41)
            wiring = _s(from_raw.get("wiring") or "each_item", 20).lower()
            if wiring not in WIRINGS:
                raise ValueError(f"stages[{sid}].inputs_from.wiring must be each_item or merge_text")
            if not src:
                raise ValueError(f"stages[{sid}].inputs_from.stage required")
            prev_ids = [s["id"] for s in stages]
            if src not in prev_ids:
                raise ValueError(f"stages[{sid}].inputs_from.stage must reference an earlier stage")
            inputs_from = {"stage": src, "wiring": wiring}

        sources = int(bool(input_ref)) + int(bool(items)) + int(bool(inputs_from))
        if sources != 1:
            raise ValueError(f"stages[{sid}] needs exactly one source: input_ref, items or inputs_from")

        model_id = _s(st.get("model_id") or DEFAULT_MODEL, 80).lower()
        try:
            max_tokens = max(1, min(int(st.get("max_tokens") or 256), 1024))
            temperature = max(0.0, min(float(st.get("temperature") if st.get("temperature") is not None else 0.3), 2.0))
            top_p = max(0.05, min(float(st.get("top_p") if st.get("top_p") is not None else 0.9), 1.0))
            timeout_s = max(30, min(int(st.get("timeout_s") or 600), 7200))
            priority = max(1, min(int(st.get("priority") or 50), 100))
            pages_per_task = max(1, min(int(st.get("pages_per_task") or 2), int(getattr(documents, "MAX_PAGES_PER_TASK", 10))))
        except (TypeError, ValueError) as exc:
            raise ValueError(f"stages[{sid}] numeric field invalid: {exc}") from exc

        mode = "feed" if (jt == "LLM_GENERATE" and not (inputs_from and inputs_from["wiring"] == "merge_text")) else "batch"
        stage: dict[str, Any] = {
            "id": sid,
            "name": _s(st.get("name"), 120) or sid,
            "job_type": jt,
            "mode": mode,
            "input_ref": input_ref,
            "items": items,
            "inputs_from": inputs_from,
            "instructions": instructions,
            "system_prompt": system_prompt,
            "model_id": model_id,
            "max_tokens": max_tokens,
            "temperature": temperature,
            "top_p": top_p,
            "timeout_s": timeout_s,
            "priority": priority,
            "pages_per_task": pages_per_task,
            "required_caps": [str(x).strip().lower() for x in (st.get("required_caps") or []) if str(x).strip()][:12],
            "backend_weights": _weights(st.get("backend_weights")),
        }
        if jt == "LLM_GENERATE":
            if not instructions:
                raise ValueError(f"stages[{sid}] (LLM_GENERATE) requires instructions")
            if input_ref:
                inp = next((x for x in inputs if x["id"] == input_ref), None)
                if not inp:
                    raise ValueError(f"stages[{sid}].input_ref '{input_ref}' is not declared in inputs")
                if inp["kind"] == "files":
                    raise ValueError(f"stages[{sid}] LLM_GENERATE cannot take a files input; use an items input")
            if not stage["required_caps"]:
                stage["required_caps"] = ["llm_generate"]
            weights = stage["backend_weights"] or dict(DEFAULT_BACKEND_WEIGHTS)
            stage["backend_weights"] = weights
        else:  # DOC_OCR_ANALYZE
            if inputs_from:
                raise ValueError(f"stages[{sid}] DOC_OCR_ANALYZE cannot use inputs_from in v1")
            if items:
                raise ValueError(f"stages[{sid}] DOC_OCR_ANALYZE requires an input_ref of kind files")
            if not input_ref:
                raise ValueError(f"stages[{sid}] DOC_OCR_ANALYZE requires input_ref of kind files")
            inp = next((x for x in inputs if x["id"] == input_ref), None)
            if not inp or inp["kind"] != "files":
                raise ValueError(f"stages[{sid}] DOC_OCR_ANALYZE input_ref must reference a files input")
            analysis_mode = _s(st.get("analysis_mode") or ("summary" if instructions else "none"), 20).lower()
            if analysis_mode not in ("none", "summary", "classify", "fields"):
                raise ValueError(f"stages[{sid}].analysis_mode invalid")
            if analysis_mode == "fields" and not isinstance(st.get("fields_schema"), dict):
                raise ValueError(f"stages[{sid}] analysis_mode=fields requires fields_schema")
            stage["analysis_mode"] = analysis_mode
            stage["fields_schema"] = st.get("fields_schema") if analysis_mode == "fields" else None
            stage["required_caps"] = []
            stage["model_id"] = _s(st.get("model_id") or DEFAULT_MODEL, 80).lower()
        seen_ids.add(sid)
        stages.append(stage)

    import profiles
    raw_cat = raw.get("category")
    cat = profiles.resolve_category(raw_cat) if raw_cat not in (None, "") else None
    if raw_cat not in (None, "") and not cat:
        raise ValueError("category must be one of " + ", ".join(c["slug"] for c in profiles.JOB_CATEGORIES))
    if not cat:
        cat = "ocr" if any(s["job_type"] == "DOC_OCR_ANALYZE" for s in stages) else "general_inference"
    raw_auto = raw.get("automation_mode")
    auto_aliases = {"batch": "one_shot", "one-shot": "one_shot", "oneshot": "one_shot", "feed": "standing",
                    "standing_feed": "standing", "recurring": "scheduled", "crawler": "crawler"}
    if raw_auto not in (None, ""):
        amode = str(raw_auto).strip().lower().replace(" ", "_")
        amode = auto_aliases.get(amode, amode)
        if amode not in profiles.AUTOMATION_MODES:
            raise ValueError("automation_mode must be one of " + ", ".join(profiles.AUTOMATION_MODES))
    else:
        amode = "standing" if any(s["mode"] == "feed" or s.get("inputs_from") for s in stages) else "one_shot"
    return {
        "version": 1,
        "title": title,
        "summary": summary,
        "category": cat,
        "automation_mode": amode,
        "company_slug": _s(raw.get("company_slug"), 80).lower(),
        "inputs": inputs,
        "stages": stages,
    }


# ─── uploads ─────────────────────────────────────────────────────────

def _upload_dir() -> Path:
    env = os.environ.get("BATCH_PROJECT_UPLOAD_DIR")
    if env:
        return Path(env)
    import tracker
    return Path(tracker.DB_PATH).parent / "project_uploads"


def save_upload(identity: dict[str, Any], filename: str, mime: str, data: bytes) -> dict[str, Any]:
    import tracker
    limit = documents.max_doc_bytes()
    if len(data) > limit:
        raise ValueError(f"file exceeds {limit} bytes")
    if not data:
        raise ValueError("empty file")
    uid = uuid.uuid4().hex[:16]
    directory = _upload_dir()
    directory.mkdir(parents=True, exist_ok=True)
    safe_name = re.sub(r"[^A-Za-z0-9_.-]", "_", (filename or "file"))[:120] or "file"
    path = directory / f"{uid}_{safe_name}"
    path.write_bytes(data)
    with tracker.connect() as c:
        c.execute(
            """INSERT INTO project_uploads (id, owner_type, owner_id, filename, mime, bytes, path, created_at)
               VALUES (?,?,?,?,?,?,?,?)""",
            (uid, identity["owner_type"], identity["owner_id"], filename or safe_name, mime or "",
             len(data), str(path), _now()),
        )
        c.commit()
    return {"upload_id": uid, "filename": filename or safe_name, "mime": mime or "", "bytes": len(data)}


def _resolve_uploads(c: sqlite3.Connection, identity: dict[str, Any], upload_ids: list[str]) -> list[dict[str, Any]]:
    out = []
    for uid in upload_ids:
        row = c.execute("SELECT * FROM project_uploads WHERE id=?", (str(uid),)).fetchone()
        if not row or row["owner_type"] != identity["owner_type"] or row["owner_id"] != identity["owner_id"]:
            raise ValueError(f"upload not found: {uid}")
        out.append(dict(row))
    return out


# ─── validation / estimation ─────────────────────────────────────────

def _resolve_company(c: sqlite3.Connection, identity: dict[str, Any], plan_slug: str) -> dict[str, Any]:
    import tracker
    tariff = credits.tariff(c)
    slug = (plan_slug or "").strip().lower()
    if identity["owner_type"] == "company":
        own_slug = identity.get("company_slug") or slug
        if slug and own_slug and slug != own_slug:
            raise ValueError("company token can only deploy projects for its own company")
        slug = own_slug
    else:
        slug = slug or tariff["chat_company_slug"]
    comp = c.execute("SELECT * FROM companies WHERE slug=?", (slug,)).fetchone()
    if not comp:
        raise ValueError(f"company '{slug}' not found")
    if comp["status"] != "active":
        raise ValueError(f"company '{slug}' is not active")
    if int(comp["asset_id"] or 0) != int(tracker.BATCH_ASSET_ID):
        raise ValueError(f"company '{slug}' must use the BATCH asset for paid projects")
    return dict(comp)


def _input_bundle(identity: dict[str, Any], inputs: list[dict[str, Any]], input_values: dict[str, Any],
                  uploads: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]], list[str]]:
    """Validate provided input values/uploads. Returns (items_map, files_map, needs)."""
    import tracker
    items_map: dict[str, list[str]] = {}
    files_map: dict[str, list[dict[str, Any]]] = {}
    needs: list[dict[str, Any]] = []
    errors: list[str] = []
    input_values = input_values if isinstance(input_values, dict) else {}
    uploads = uploads if isinstance(uploads, dict) else {}
    with tracker.connect() as c:
        for inp in inputs:
            iid, kind = inp["id"], inp["kind"]
            if kind in ("items", "text"):
                raw = input_values.get(iid)
                if raw is None and kind == "text":
                    raw = input_values.get(iid)
                vals: list[str] = []
                if isinstance(raw, str):
                    vals = [ln.strip() for ln in raw.splitlines() if ln.strip()]
                elif isinstance(raw, list):
                    for it in raw:
                        if isinstance(it, dict):
                            it = it.get("data") or it.get("text") or ""
                        txt = str(it or "").strip()
                        if txt:
                            vals.append(txt)
                if not vals and isinstance(input_values.get(iid), str) and input_values.get(iid).strip():
                    vals = [input_values[iid].strip()]
                if not vals:
                    needs.append({"input_id": iid, "kind": kind, "label": inp["label"], "hint": inp["hint"]})
                elif len(vals) > MAX_PLAN_ITEMS:
                    errors.append(f"input '{iid}' has too many items (max {MAX_PLAN_ITEMS})")
                else:
                    items_map[iid] = [v[:MAX_STAGE_CHARS] for v in vals]
            else:  # files
                raw = uploads.get(iid) or input_values.get(iid) or []
                ids: list[str] = []
                if isinstance(raw, str):
                    ids = [raw]
                elif isinstance(raw, list):
                    for it in raw:
                        if isinstance(it, dict):
                            it = it.get("upload_id") or it.get("id") or ""
                        ids.append(str(it or ""))
                ids = [x for x in ids if x]
                try:
                    rows = _resolve_uploads(c, identity, ids) if ids else []
                except ValueError as exc:
                    errors.append(str(exc))
                    rows = []
                if not rows:
                    needs.append({"input_id": iid, "kind": kind, "label": inp["label"], "hint": inp["hint"] or "Upload files"})
                else:
                    files_map[iid] = rows
    return {"items": items_map, "files": files_map}, needs, errors


def _doc_pages(row: dict[str, Any]) -> tuple[str, int]:
    data = Path(row["path"]).read_bytes()
    mime, pages = documents._inspect_document(row["filename"], row["mime"], data)
    return mime, pages


def compute_plan(identity: dict[str, Any], plan_raw: Any, input_values: Optional[dict[str, Any]] = None,
                 uploads: Optional[dict[str, Any]] = None, for_deploy: bool = False) -> dict[str, Any]:
    """Validate + estimate a BatchPlan. Returns ok/errors/needs/estimate."""
    import tracker
    errors: list[str] = []
    try:
        plan = normalize_plan(plan_raw)
    except ValueError as exc:
        return {"ok": False, "errors": [str(exc)], "needs_inputs": [], "plan": None, "estimate": None}
    bundle, needs, input_errors = _input_bundle(identity, plan["inputs"], input_values or {}, uploads or {})
    errors.extend(input_errors)
    if for_deploy and needs:
        for n in needs:
            if n["kind"] == "files":
                errors.append(f"input '{n['input_id']}' needs uploaded files")
            else:
                errors.append(f"input '{n['input_id']}' needs items")
    with tracker.connect() as c:
        tariff = credits.tariff(c)
        try:
            comp = _resolve_company(c, identity, plan.get("company_slug") or "")
        except ValueError as exc:
            return {"ok": False, "errors": [str(exc)], "needs_inputs": needs, "plan": plan,
                    "estimate": None, "company_slug": plan.get("company_slug") or ""}
        company_slug = comp["slug"]
        reward = round(float(comp["reward_task"] or 0.0), 6)
        fee_pct = float(tariff["project_fee_pct"])

    stage_est: list[dict[str, Any]] = []
    outputs: dict[str, Optional[int]] = {}  # stage id -> expected output items (None = unknown)
    total_estimate = 0.0
    unknown_estimate = False
    for st in plan["stages"]:
        sid, jt = st["id"], st["job_type"]
        e: dict[str, Any] = {"stage_id": sid, "name": st["name"], "job_type": jt, "mode": st["mode"],
                             "expected_tasks": None, "expected_items": None, "estimate_batch": None,
                             "reward_per_task": reward}
        if jt == "LLM_GENERATE":
            weights = st.get("backend_weights") or DEFAULT_BACKEND_WEIGHTS
            max_w = max(float(v) for v in weights.values())
            count: Optional[int] = None
            if st["input_ref"]:
                vals = bundle["items"].get(st["input_ref"])
                count = len(vals) if vals else None
            elif st["items"]:
                count = len(st["items"])
            else:
                src = st["inputs_from"]["stage"]
                up = outputs.get(src)
                if st["inputs_from"]["wiring"] == "merge_text":
                    count = 1 if up is not None else None
                else:
                    count = up
            if count is not None:
                e["expected_tasks"] = count
                e["expected_items"] = count
                e["max_weight"] = max_w
                e["estimate_batch"] = round(count * reward * max_w, 2)
                total_estimate += e["estimate_batch"]
            else:
                unknown_estimate = True
            outputs[sid] = count
        else:  # DOC_OCR_ANALYZE
            rows = bundle["files"].get(st["input_ref"]) if st["input_ref"] else None
            if rows:
                tasks_total = 0
                pages_total = 0
                try:
                    for r in rows:
                        _mime, pages = _doc_pages(r)
                        pages_total += pages
                        chunks = (pages + st["pages_per_task"] - 1) // st["pages_per_task"]
                        tasks_total += chunks + (1 if st["analysis_mode"] != "none" and pages > 0 else 0)
                except Exception as exc:
                    errors.append(f"stage '{sid}' file inspect failed: {exc}")
                    rows = None
                if rows is not None:
                    e["expected_tasks"] = tasks_total
                    e["expected_items"] = len(rows)
                    e["pages"] = pages_total
                    e["estimate_batch"] = round(tasks_total * reward, 2)
                    e["reward_per_task"] = reward
                    total_estimate += e["estimate_batch"]
                    outputs[sid] = len(rows)
            if e["expected_tasks"] is None:
                unknown_estimate = True
                outputs[sid] = None
        stage_est.append(e)

    total_estimate = round(total_estimate, 2)
    fee = credits.q(total_estimate * fee_pct / 100.0) if total_estimate > 0 else 0.0
    total = credits.q(total_estimate + fee)
    ok = not errors and (not for_deploy or not needs)
    return {
        "ok": ok,
        "errors": errors,
        "needs_inputs": needs,
        "plan": plan,
        "company_slug": company_slug,
        "estimate": {
            "stages": stage_est,
            "job_budget_batch": total_estimate,
            "fee_pct": fee_pct,
            "fee_batch": fee,
            "total_batch": total,
            "incomplete": bool(unknown_estimate),
        },
        "_bundle": bundle,
    }


def preview_plan(identity: dict[str, Any], payload: dict[str, Any]) -> dict[str, Any]:
    out = compute_plan(identity, payload.get("plan"), payload.get("input_values") or {},
                       payload.get("uploads") or {}, for_deploy=False)
    out.pop("_bundle", None)
    out["balance"] = credits.summary(identity["owner_type"], identity["owner_id"])["balance"]
    if out.get("plan") and out.get("company_slug"):
        out["plan"]["company_slug"] = out["company_slug"]
    return out


# ─── stage result helpers ────────────────────────────────────────────

def _task_texts(c: sqlite3.Connection, job_id: str, limit: int = 200) -> list[tuple[str, str]]:
    rows = c.execute(
        "SELECT task_id, result_b64 FROM tasks WHERE job_id=? AND status='DONE' AND result_b64 IS NOT NULL AND result_b64 != '' ORDER BY rowid",
        (job_id,),
    ).fetchall()
    out: list[tuple[str, str]] = []
    for r in rows[:limit]:
        try:
            res = json.loads(base64.b64decode(r["result_b64"]).decode("utf-8"))
            text = str(res.get("text") or "").strip()
        except Exception:
            text = ""
        if text:
            out.append((r["task_id"], text))
    return out


def _doc_text(c: sqlite3.Connection, job: sqlite3.Row) -> str:
    try:
        merged = documents.merge_document_results(c, job)
    except Exception:
        return ""
    final = merged.get("final_analysis")
    if isinstance(final, dict):
        for key in ("summary", "text", "analysis"):
            if isinstance(final.get(key), str) and final[key].strip():
                return final[key].strip()
        if final:
            return json.dumps(final, ensure_ascii=False)
    elif isinstance(final, str) and final.strip():
        return final.strip()
    pages = merged.get("pages") or []
    return "\n\n".join(str(p.get("text") or "") for p in pages if p.get("text")).strip()


def _stage_results(c: sqlite3.Connection, job_ids: list[str]) -> list[str]:
    out: list[str] = []
    for jid in job_ids:
        job = c.execute("SELECT * FROM jobs WHERE job_id=?", (jid,)).fetchone()
        if not job:
            continue
        if (job["job_type"] or "") == documents.DOC_JOB_TYPE:
            txt = _doc_text(c, job)
            if txt:
                out.append(txt)
        else:
            out.extend(t for _, t in _task_texts(c, jid))
    return out


def _job_done_text(c: sqlite3.Connection, job: sqlite3.Row) -> str:
    if (job["job_type"] or "") == documents.DOC_JOB_TYPE:
        return _doc_text(c, job)
    texts = _task_texts(c, job["job_id"], limit=1)
    return texts[0][1] if texts else ""


# ─── stage execution ─────────────────────────────────────────────────

def _start_stage(project: dict[str, Any], stage: dict[str, Any], stage_row: dict[str, Any]) -> None:
    """Create tracker jobs/tasks for one stage and mark it running."""
    import tracker
    pid, sid = project["id"], stage["id"]
    job_company = project["company_slug"]
    import profiles as _profiles
    jcat = _profiles.resolve_category(project.get("category") or "") or "general_inference"
    amode = project.get("automation_mode") or "one_shot"
    inputs_json = json.loads(project["inputs_json"] or "{}")
    items_map = inputs_json.get("items") or {}
    files_map = inputs_json.get("files") or {}
    job_ids: list[str] = []
    expected = 0

    if stage["job_type"] == "LLM_GENERATE":
        if stage.get("inputs_from"):
            src_id = stage["inputs_from"]["stage"]
            with tracker.connect() as c:
                src_row = c.execute(
                    "SELECT job_ids FROM project_stages WHERE project_id=? AND stage_id=?", (pid, src_id)
                ).fetchone()
                src_jobs = json.loads(src_row["job_ids"] or "[]") if src_row else []
                upstream = _stage_results(c, src_jobs)
            if stage["inputs_from"]["wiring"] == "merge_text":
                merged = "\n\n---\n\n".join(upstream)
                if len(merged) > MERGE_MAX_CHARS:
                    merged = merged[:MERGE_MAX_CHARS] + "\n\n[truncated]"
                prompt = (stage["instructions"] + "\n\n" + merged).strip()
                llm_in = tracker.LLMJobIn(
                    job_name=f"project {pid[:6]} {sid}"[:120], company_slug=job_company,
                    model_id=stage["model_id"], prompt=prompt, system_prompt=stage["system_prompt"],
                    max_tokens=stage["max_tokens"], temperature=stage["temperature"], top_p=stage["top_p"],
                    target_workers=1, priority=stage["priority"], timeout_s=stage["timeout_s"],
                    backend_weights=stage["backend_weights"],
                )
                made = llm.create_llm_job(llm_in, job_company, submitter="project", is_private=True)
                with tracker.connect() as c:
                    c.execute("UPDATE jobs SET project_id=?, category=?, automation_mode=? WHERE job_id=?",
                              (pid, jcat, amode, made["job_id"]))
                    c.commit()
                job_ids = [made["job_id"]]
                expected = 1
                items: list[str] = []
            else:
                items = upstream[:MAX_PLAN_ITEMS]
                expected = len(items)
        elif stage["input_ref"]:
            items = list(items_map.get(stage["input_ref"]) or [])
            expected = len(items)
        else:
            items = list(stage.get("items") or [])
            expected = len(items)
        if stage["mode"] == "feed" and not (stage.get("inputs_from") and stage["inputs_from"]["wiring"] == "merge_text"):
            if not items:
                raise ValueError(f"stage {sid}: no items to run")
            feed = tracker.create_feed(tracker.FeedIn(
                job_name=f"project {pid[:6]} {sid}"[:120], job_type="LLM_GENERATE", company_slug=job_company,
                instructions=stage["instructions"], system_prompt=stage["system_prompt"],
                model_id=stage["model_id"], max_tokens=stage["max_tokens"],
                temperature=stage["temperature"], top_p=stage["top_p"],
                required_caps=stage["required_caps"], priority=stage["priority"],
                timeout_s=stage["timeout_s"], backend_weights=stage["backend_weights"],
                idempotency_key=f"project:{pid}:{sid}",
            ))
            job_id = feed["job_id"]
            for off in range(0, len(items), 100):
                chunk = items[off:off + 100]
                tracker.append_feed_items(job_id, {"items": [
                    {"key": f"{off + i}", "data": txt} for i, txt in enumerate(chunk)
                ]})
            with tracker.connect() as c:
                c.execute("UPDATE jobs SET is_private=1, project_id=?, category=?, automation_mode=? WHERE job_id=?",
                          (pid, jcat, amode, job_id))
                c.commit()
            job_ids = [job_id]
            expected = len(items)
        elif stage["mode"] == "feed":
            if not job_ids:
                raise ValueError(f"stage {sid}: no items to run")
    else:  # DOC_OCR_ANALYZE
        refs = list(files_map.get(stage.get("input_ref") or "") or [])
        if not refs:
            raise ValueError(f"stage {sid}: no uploaded files")
        rows = []
        with tracker.connect() as c:
            for rf in refs:
                uid = rf.get("upload_id") or rf.get("id") or ""
                up = c.execute("SELECT * FROM project_uploads WHERE id=?", (uid,)).fetchone()
                if up:
                    rows.append(dict(up))
        if not rows:
            raise ValueError(f"stage {sid}: uploaded files are missing")
        for r in rows:
            data = Path(r["path"]).read_bytes()
            made = documents.plan_document_job(
                company_slug=job_company, filename=r["filename"], data=data, mime=r.get("mime") or "",
                job_name=f"project {pid[:6]} {sid} {r['filename']}"[:200],
                analysis_mode=stage.get("analysis_mode") or "none",
                analysis_prompt=stage.get("instructions") or "",
                fields_schema=stage.get("fields_schema"),
                pages_per_task=stage.get("pages_per_task") or 2, replicas=1,
                priority=stage["priority"], submitter="project",
            )
            job_ids.append(made["job_id"])
        with tracker.connect() as c:
            for jid in job_ids:
                c.execute("UPDATE jobs SET is_private=1, project_id=?, category=?, automation_mode=? WHERE job_id=?",
                          (pid, jcat, amode, jid))
            c.commit()
        expected = len(rows)

    with tracker.connect() as c:
        c.execute(
            "UPDATE project_stages SET status='running', job_ids=?, expected_items=?, started_at=? WHERE project_id=? AND stage_index=?",
            (json.dumps(job_ids), expected, _now(), pid, stage_row["stage_index"]),
        )
        c.execute("UPDATE projects SET stage_index=?, updated_at=? WHERE id=?", (stage_row["stage_index"], _now(), pid))
        c.commit()


def _check_stage(c: sqlite3.Connection, stage: dict[str, Any], stage_row: sqlite3.Row) -> tuple[str, int, int]:
    """Return (status, done, failed) for a running stage."""
    job_ids = json.loads(stage_row["job_ids"] or "[]")
    if not job_ids:
        return "running", 0, 0
    done = failed = 0
    active = False
    any_partial = False
    any_done = False
    for jid in job_ids:
        job = c.execute("SELECT * FROM jobs WHERE job_id=?", (jid,)).fetchone()
        if not job:
            failed += 1
            continue
        jt = (job["job_type"] or "").upper()
        if jt == documents.DOC_JOB_TYPE:
            if job["state"] in ("COMPLETE",):
                done += 1
                any_done = True
            elif job["state"] in ("PARTIAL",):
                done += 1
                failed += 1
                any_done = True
                any_partial = True
            elif job["state"] in ("FAILED",):
                failed += 1
            else:
                active = True
        else:
            rows = c.execute(
                "SELECT status, COUNT(*) AS n FROM tasks WHERE job_id=? GROUP BY status", (jid,)
            ).fetchall()
            counts = {r["status"]: r["n"] for r in rows}
            active_n = counts.get("PENDING", 0) + counts.get("ASSIGNED", 0)
            d = counts.get("DONE", 0)
            f = counts.get("FAILED", 0) + counts.get("CANCELLED", 0)
            total = d + f + active_n
            expected = int(stage_row["expected_items"] or 0)
            if job["state"] in ("FAILED", "CANCELLED") and d == 0:
                failed += max(1, f)
                continue
            if active_n > 0 or (expected > 0 and total < expected):
                active = True
            else:
                done += d
                failed += f
                if d > 0:
                    any_done = True
                if d > 0 and f > 0:
                    any_partial = True
    if active:
        return "running", done, failed
    if stage["job_type"] == "LLM_GENERATE" and stage["mode"] == "feed":
        # close finished feed jobs
        for jid in job_ids:
            c.execute("UPDATE jobs SET state='CLOSED', closed_at=? WHERE job_id=? AND state='OPEN'", (_now(), jid))
    if any_done:
        return ("partial" if any_partial else "done"), done, failed
    if failed > 0:
        return "failed", done, failed
    if done > 0:
        return "done", done, failed
    return "failed", done, failed


def _spent_for_project(c: sqlite3.Connection, pid: str) -> float:
    rows = c.execute("SELECT job_ids FROM project_stages WHERE project_id=?", (pid,)).fetchall()
    spent = 0.0
    for r in rows:
        for jid in json.loads(r["job_ids"] or "[]"):
            job = c.execute("SELECT budget_spent FROM jobs WHERE job_id=?", (jid,)).fetchone()
            if job:
                spent += float(job["budget_spent"] or 0.0)
    return round(spent, 6)


def _finalize_project(c: sqlite3.Connection, proj: sqlite3.Row, status: str, error: str = "") -> None:
    pid = proj["id"]
    tariff = credits.tariff(c)
    fee_pct = float(tariff["project_fee_pct"])
    spent = _spent_for_project(c, pid)
    actual_charge = credits.q(spent + spent * fee_pct / 100.0)
    price = credits.q(proj["price_batch"])
    refund = credits.q(max(0.0, price - actual_charge))
    now = _now()
    # refund idempotently (kind=refund, ref=project id)
    if refund > 0:
        credits.refund(proj["owner_type"], proj["owner_id"], refund, ref=pid,
                       note=f"project {status} unused credit", conn=c)
        c.execute("UPDATE projects SET refunded_batch=? WHERE id=?", (refund, pid))
    c.execute(
        "UPDATE projects SET status=?, error=?, spent_batch=?, updated_at=?, completed_at=? WHERE id=?",
        (status, (error or "")[:400], spent, now, now, pid),
    )
    c.execute(
        "UPDATE project_stages SET status='skipped', completed_at=? WHERE project_id=? AND status IN ('pending','running','starting')",
        (now, pid),
    )


def tick(project_id: Optional[str] = None) -> int:
    """Advance running projects one step. Safe to call repeatedly."""
    import tracker
    if not _tick_lock.acquire(blocking=False):
        return 0
    try:
        with tracker.connect() as c:
            if project_id:
                projects = c.execute("SELECT * FROM projects WHERE status IN ('queued','running') AND id=?", (project_id,)).fetchall()
            else:
                projects = c.execute("SELECT * FROM projects WHERE status IN ('queued','running')").fetchall()
        n = 0
        for proj_row in projects:
            _tick_project(dict(proj_row))
            n += 1
        return n
    finally:
        _tick_lock.release()


def _tick_project(project: dict[str, Any]) -> None:
    import tracker
    pid = project["id"]
    # 1) refresh running stage
    to_start: Optional[tuple[dict[str, Any], dict[str, Any]]] = None
    with tracker.connect() as c:
        proj = c.execute("SELECT * FROM projects WHERE id=?", (pid,)).fetchone()
        if not proj or proj["status"] not in ("queued", "running"):
            return
        stages = c.execute("SELECT * FROM project_stages WHERE project_id=? ORDER BY stage_index", (pid,)).fetchall()
        changed = False
        running = [s for s in stages if s["status"] == "running"]
        for sr in running:
            spec = json.loads(sr["spec_json"])
            status, done, failed = _check_stage(c, spec, sr)
            if status != "running":
                c.execute(
                    "UPDATE project_stages SET status=?, done=?, failed=?, completed_at=? WHERE project_id=? AND stage_index=?",
                    (status, done, failed, _now(), pid, sr["stage_index"]),
                )
                changed = True
                if status == "failed":
                    _finalize_project(c, c.execute("SELECT * FROM projects WHERE id=?", (pid,)).fetchone(), "failed",
                                      f"stage '{sr['stage_id']}' failed")
                    c.commit()
                    return
        if changed:
            c.commit()
        # reload
        proj = c.execute("SELECT * FROM projects WHERE id=?", (pid,)).fetchone()
        if not proj or proj["status"] not in ("queued", "running"):
            return
        stages = c.execute("SELECT * FROM project_stages WHERE project_id=? ORDER BY stage_index", (pid,)).fetchall()
        pending = [s for s in stages if s["status"] == "pending"]
        running = [s for s in stages if s["status"] == "running"]
        if not pending and not running:
            statuses = [s["status"] for s in stages]
            final = "failed" if all(s == "failed" for s in statuses) else ("partial" if any(s in ("partial", "failed") for s in statuses) else "complete")
            _finalize_project(c, proj, final, "")
            c.commit()
            return
        if running:
            return
        # start next pending stage (linear: stages run in order)
        nxt = pending[0]
        prevs = [s for s in stages if s["stage_index"] < nxt["stage_index"]]
        if any(s["status"] not in ("done", "partial") for s in prevs):
            return
        c.execute(
            "UPDATE project_stages SET status='starting' WHERE project_id=? AND stage_index=?",
            (pid, nxt["stage_index"]),
        )
        c.execute("UPDATE projects SET status='running', updated_at=? WHERE id=?", (_now(), pid))
        c.commit()
        to_start = (json.loads(nxt["spec_json"]), dict(nxt), dict(proj))
    if to_start:
        spec, sr, proj = to_start
        try:
            _start_stage(proj, spec, sr)
        except Exception as exc:
            with tracker.connect() as c:
                c.execute(
                    "UPDATE project_stages SET status='failed', error=?, completed_at=? WHERE project_id=? AND stage_index=?",
                    (str(exc)[:400], _now(), pid, sr["stage_index"]),
                )
                _finalize_project(c, c.execute("SELECT * FROM projects WHERE id=?", (pid,)).fetchone(),
                                  "failed", f"stage '{spec['id']}' could not start: {exc}")
                c.commit()


# ─── project API functions ───────────────────────────────────────────

def _owned_project(c: sqlite3.Connection, identity: dict[str, Any], pid: str) -> sqlite3.Row:
    row = c.execute("SELECT * FROM projects WHERE id=?", (pid,)).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Project not found")
    if row["owner_type"] != identity["owner_type"] or row["owner_id"] != identity["owner_id"]:
        raise HTTPException(status_code=404, detail="Project not found")
    return row


def create_project(identity: dict[str, Any], payload: dict[str, Any]) -> dict[str, Any]:
    import tracker
    computed = compute_plan(identity, payload.get("plan"), payload.get("input_values") or {},
                            payload.get("uploads") or {}, for_deploy=True)
    if not computed.get("ok"):
        raise ValueError("; ".join(computed.get("errors") or ["invalid plan"]))
    plan = computed["plan"]
    company_slug = computed["company_slug"]
    plan["company_slug"] = company_slug
    total = credits.q(computed["estimate"]["total_batch"])
    pid = uuid.uuid4().hex[:12]
    owner_type, owner_id = identity["owner_type"], identity["owner_id"]
    bundle = computed.get("_bundle") or {}

    # persist uploads/files snapshot
    upload_ids = []
    for rows in (bundle.get("files") or {}).values():
        upload_ids.extend(r["id"] for r in rows)
    inputs_json = json.dumps({
        "items": bundle.get("items") or {},
        "files": {iid: [{"upload_id": r["id"], "filename": r["filename"], "mime": r["mime"], "bytes": r["bytes"]}
                        for r in rows] for iid, rows in (bundle.get("files") or {}).items()},
        "upload_ids": upload_ids,
    })

    if total > 0:
        try:
            credits.debit(owner_type, owner_id, total, "project", ref=pid, note=f"project: {plan['title']}")
        except credits.InsufficientBalance:
            raise
    now = _now()
    try:
        with tracker.connect() as c:
            c.execute(
                """INSERT INTO projects
                   (id, owner_type, owner_id, company_slug, title, summary, spec_json, inputs_json,
                    status, stage_index, price_batch, category, automation_mode, created_at, updated_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (pid, owner_type, owner_id, company_slug, plan["title"], plan["summary"],
                 json.dumps(plan), inputs_json, "queued", 0, total,
                 plan.get("category") or "general_inference", plan.get("automation_mode") or "one_shot", now, now),
            )
            for i, st in enumerate(plan["stages"]):
                c.execute(
                    """INSERT INTO project_stages (project_id, stage_index, stage_id, spec_json, status)
                       VALUES (?,?,?,?,?)""",
                    (pid, i, st["id"], json.dumps(st), "pending"),
                )
            if upload_ids:
                ph = ",".join("?" for _ in upload_ids)
                c.execute(f"UPDATE project_uploads SET used=1 WHERE id IN ({ph})", tuple(upload_ids))
            c.commit()
    except Exception:
        if total > 0:
            credits.refund(owner_type, owner_id, total, ref=pid, note="project create failed")
        raise
    tick(pid)  # start first stage immediately
    return get_project(identity, pid)


def list_projects(identity: dict[str, Any], limit: int = 50) -> dict[str, Any]:
    import tracker
    limit = max(1, min(int(limit or 50), 200))
    with tracker.connect() as c:
        rows = c.execute(
            """SELECT p.*, (SELECT COUNT(*) FROM project_stages s WHERE s.project_id=p.id) AS stage_count,
                      (SELECT COUNT(*) FROM project_stages s WHERE s.project_id=p.id AND s.status IN ('done','partial')) AS stages_complete
               FROM projects p WHERE p.owner_type=? AND p.owner_id=? ORDER BY p.created_at DESC LIMIT ?""",
            (identity["owner_type"], identity["owner_id"], limit),
        ).fetchall()
        return {"projects": [{
            "id": r["id"], "title": r["title"], "summary": r["summary"], "company_slug": r["company_slug"],
            "status": r["status"], "price_batch": round(float(r["price_batch"] or 0), 2),
            "spent_batch": round(float(r["spent_batch"] or 0), 2),
            "refunded_batch": round(float(r["refunded_batch"] or 0), 2),
            "stage_count": r["stage_count"], "stages_complete": r["stages_complete"],
            "created_at": _iso(r["created_at"]), "updated_at": _iso(r["updated_at"]),
            "completed_at": _iso(r["completed_at"]) if r["completed_at"] else None,
        } for r in rows]}


def get_project(identity: dict[str, Any], pid: str, include_results: bool = True) -> dict[str, Any]:
    import tracker
    with tracker.connect() as c:
        proj = dict(_owned_project(c, identity, pid))
        rows = c.execute(
            "SELECT * FROM project_stages WHERE project_id=? ORDER BY stage_index", (pid,)
        ).fetchall()
        stages_out = []
        for sr in rows:
            spec = json.loads(sr["spec_json"])
            job_ids = json.loads(sr["job_ids"] or "[]")
            done = failed = 0
            status = sr["status"]
            results: list[dict[str, Any]] = []
            for jid in job_ids:
                job = c.execute("SELECT * FROM jobs WHERE job_id=?", (jid,)).fetchone()
                if not job:
                    continue
                tcounts = {r["status"]: r["n"] for r in c.execute(
                    "SELECT status, COUNT(*) AS n FROM tasks WHERE job_id=? GROUP BY status", (jid,)).fetchall()}
                done += tcounts.get("DONE", 0)
                failed += tcounts.get("FAILED", 0) + tcounts.get("CANCELLED", 0)
                if include_results and status in ("done", "partial", "running"):
                    job_type = (job["job_type"] or "").upper()
                    if job_type == documents.DOC_JOB_TYPE:
                        txt = _doc_text(c, job)
                        if txt:
                            results.append({"job_id": jid, "kind": "document", "text": txt[:4000]})
                    else:
                        for tid, txt in _task_texts(c, jid, limit=20):
                            results.append({"job_id": jid, "task_id": tid, "kind": "llm", "text": txt[:1500]})
            stages_out.append({
                "stage_index": sr["stage_index"], "stage_id": sr["stage_id"], "name": spec.get("name"),
                "job_type": spec.get("job_type"), "mode": spec.get("mode"), "status": status,
                "job_ids": job_ids, "expected_items": sr["expected_items"], "done": done, "failed": failed,
                "error": sr["error"] or "",
                "results": results if include_results else [],
            })
        tariff = credits.tariff(c)
        spec = json.loads(proj["spec_json"])
        return {
            "id": proj["id"], "title": proj["title"], "summary": proj["summary"],
            "company_slug": proj["company_slug"], "status": proj["status"], "error": proj["error"] or "",
            "price_batch": round(float(proj["price_batch"] or 0), 2),
            "spent_batch": round(float(proj["spent_batch"] or 0), 2),
            "refunded_batch": round(float(proj["refunded_batch"] or 0), 2),
            "fee_pct": float(tariff["project_fee_pct"]),
            "visibility": proj.get("visibility") or "private",
            "join_policy": proj.get("join_policy") or "invite",
            "automation_mode": proj.get("automation_mode") or "one_shot",
            "pool_slug": proj.get("pool_slug") or proj.get("company_slug") or "",
            "category": proj.get("category") or "",
            "tags": [t for t in (proj.get("tags") or "").split(",") if t],
            "published_at": _iso(proj["published_at"]) if proj.get("published_at") else None,
            "plan": spec, "stages": stages_out,
            "created_at": _iso(proj["created_at"]), "updated_at": _iso(proj["updated_at"]),
            "completed_at": _iso(proj["completed_at"]) if proj["completed_at"] else None,
            "outputs": [r["text"] for st in stages_out for r in st["results"]][:40],
        }


def cancel_project(identity: dict[str, Any], pid: str) -> dict[str, Any]:
    import tracker
    with tracker.connect() as c:
        proj = _owned_project(c, identity, pid)
        if proj["status"] not in ("queued", "running"):
            return get_project(identity, pid)
        now = _now()
        for sr in c.execute("SELECT * FROM project_stages WHERE project_id=? AND status IN ('running','starting')", (pid,)).fetchall():
            for jid in json.loads(sr["job_ids"] or "[]"):
                c.execute(
                    "UPDATE tasks SET status='CANCELLED', error='project cancelled', completed_at=? WHERE job_id=? AND status IN ('PENDING','ASSIGNED')",
                    (now, jid),
                )
                c.execute("UPDATE jobs SET state='CANCELLED', closed_at=? WHERE job_id=?", (now, jid))
        c.execute(
            "UPDATE project_stages SET status='cancelled', completed_at=? WHERE project_id=? AND status IN ('pending','running','starting')",
            (now, pid),
        )
        _finalize_project(c, c.execute("SELECT * FROM projects WHERE id=?", (pid,)).fetchone(), "cancelled", "cancelled by user")
        c.commit()
    return get_project(identity, pid)


# ─── background runner ───────────────────────────────────────────────

def _bg_loop() -> None:
    while True:
        try:
            tick()
        except Exception as exc:
            print(f"[projects] background tick error: {exc}")
        time.sleep(3)


def start_background() -> None:
    if os.environ.get("BATCH_DISABLE_BACKGROUND", "").lower() in ("1", "true", "yes"):
        return
    global _bg_thread
    with _bg_lock:
        if _bg_thread and _bg_thread.is_alive():
            return
        _bg_thread = threading.Thread(target=_bg_loop, name="batchdaddy-projects", daemon=True)
        _bg_thread.start()


# ─── FastAPI models / routes ─────────────────────────────────────────

class PlanIn(BaseModel):
    plan: Any = Field(default_factory=dict)
    input_values: dict[str, Any] = Field(default_factory=dict)
    uploads: dict[str, Any] = Field(default_factory=dict)
    company_slug: str = ""


def register_routes(app: Any) -> None:
    import tracker

    @app.post("/api/plans/validate")
    def api_plan_validate(request: Request, data: PlanIn):
        ident = chat.identity_from_request(request, data.company_slug, allow_admin=bool(data.company_slug))
        return preview_plan(ident, data.model_dump())

    @app.post("/api/projects/uploads")
    async def api_project_uploads(request: Request, files: list[UploadFile] = File(...)):
        ident = chat.identity_from_request(request)
        out = []
        for f in files:
            limit = documents.max_doc_bytes()
            data = await f.read(limit + 1)
            try:
                out.append(save_upload(ident, f.filename or "file", f.content_type or "", data))
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=str(exc))
        return {"uploads": out}

    @app.get("/api/projects")
    def api_projects(request: Request, company_slug: str = ""):
        ident = chat.identity_from_request(request, company_slug, allow_admin=bool(company_slug))
        return list_projects(ident)

    @app.post("/api/projects")
    def api_create_project(request: Request, data: PlanIn):
        ident = chat.identity_from_request(request, data.company_slug, allow_admin=bool(data.company_slug))
        payload = {"plan": data.plan, "input_values": data.input_values, "uploads": data.uploads, "company_slug": data.company_slug}
        if isinstance(payload["plan"], dict) and not payload["plan"].get("company_slug") and data.company_slug:
            payload["plan"] = dict(payload["plan"], company_slug=data.company_slug)
        try:
            return create_project(ident, payload)
        except credits.InsufficientBalance as err:
            return JSONResponse(status_code=402, content={
                "error": "insufficient_balance", "detail": "Insufficient BATCH credit — top up BATCH to deploy",
                "balance": err.balance, "needed": err.needed,
            })
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc))

    @app.get("/api/projects/{project_id}")
    def api_get_project(request: Request, project_id: str, company_slug: str = ""):
        ident = chat.identity_from_request(request, company_slug, allow_admin=bool(company_slug))
        return get_project(ident, project_id)

    @app.post("/api/projects/{project_id}/cancel")
    def api_cancel_project(request: Request, project_id: str, company_slug: str = ""):
        ident = chat.identity_from_request(request, company_slug, allow_admin=bool(company_slug))
        return cancel_project(ident, project_id)
