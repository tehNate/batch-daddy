"""Desktop/LLM support for BatchDaddy: model catalog, LLM_GENERATE jobs,
backend statistics and weighted payouts."""
from __future__ import annotations

import base64
import hashlib
import json
import math
import os
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Optional

LLM_JOB_TYPE = "LLM_GENERATE"
DEFAULT_BACKEND_WEIGHTS = {"cuda": 1.0, "vulkan": 1.0, "cpu": 0.5}
VALID_BACKENDS = ("cpu", "vulkan", "cuda")


def _now() -> float:
    return time.time()


def _iso(ts: Optional[float] = None) -> str:
    return datetime.fromtimestamp(ts or _now(), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _has_col(c, table: str, col: str) -> bool:
    return any(r[1] == col for r in c.execute(f"PRAGMA table_info({table})").fetchall())


def ensure_schema(c) -> None:
    c.executescript(
        """
        CREATE TABLE IF NOT EXISTS models (
          id TEXT PRIMARY KEY,
          name TEXT NOT NULL,
          family TEXT,
          format TEXT DEFAULT 'GGUF',
          license TEXT,
          release_tag TEXT,
          manifest_json TEXT NOT NULL,
          status TEXT NOT NULL DEFAULT 'active',
          source TEXT DEFAULT 'registry',
          created_at REAL NOT NULL,
          updated_at REAL NOT NULL
        );
        """
    )
    for col, ddl in [
        ("platform", "TEXT DEFAULT ''"),
        ("device_class", "TEXT DEFAULT ''"),
        ("hardware_json", "TEXT DEFAULT ''"),
        ("backends_json", "TEXT DEFAULT ''"),
        ("last_backend", "TEXT DEFAULT ''"),
    ]:
        if not _has_col(c, "workers", col):
            c.execute(f"ALTER TABLE workers ADD COLUMN {col} {ddl}")
    for col, ddl in [
        ("required_any", "TEXT DEFAULT ''"),
        ("model_id", "TEXT DEFAULT ''"),
        ("model_sha256", "TEXT DEFAULT ''"),
        ("backend", "TEXT DEFAULT ''"),
        ("platform", "TEXT DEFAULT ''"),
        ("gpu_name", "TEXT DEFAULT ''"),
        ("weight", "REAL DEFAULT 1.0"),
    ]:
        if not _has_col(c, "tasks", col):
            c.execute(f"ALTER TABLE tasks ADD COLUMN {col} {ddl}")
    for col, ddl in [
        ("model_id", "TEXT DEFAULT ''"),
        ("model_sha256", "TEXT DEFAULT ''"),
        ("backend_weights", "TEXT DEFAULT ''"),
    ]:
        if not _has_col(c, "jobs", col):
            c.execute(f"ALTER TABLE jobs ADD COLUMN {col} {ddl}")
    for col, ddl in [
        ("weight", "REAL DEFAULT 1.0"),
        ("backend", "TEXT DEFAULT ''"),
    ]:
        if not _has_col(c, "reward_ledger", col):
            c.execute(f"ALTER TABLE reward_ledger ADD COLUMN {col} {ddl}")
    if not _has_col(c, "jobs", "is_private"):
        c.execute("ALTER TABLE jobs ADD COLUMN is_private INTEGER DEFAULT 0")
    c.commit()
    seed_default_models(c)


def default_qwen_manifest() -> dict[str, Any]:
    return {
        "id": "qwen3.5-0.8b",
        "name": "Qwen3.5-0.8B",
        "family": "qwen3.5",
        "format": "GGUF",
        "license": "Apache-2.0",
        "release_tag": "models-v1",
        "min_ram_mb": 2048,
        "min_vram_mb": 1200,
        "recommended_backends": ["vulkan", "cuda", "cpu"],
        "files": [
            {
                "name": "Qwen3.5-0.8B-Q4_0.gguf",
                "role": "text_model",
                "quantization": "Q4_0",
                "size_bytes": 563036064,
                "sha256": "57d1997790d1744fba5b40a7317df71ea5e2acee28c47e78f0cce39c0703f8cf",
                "urls": [
                    "https://huggingface.co/ggml-org/Qwen3.5-0.8B-GGUF/resolve/main/Qwen3.5-0.8B-Q4_0.gguf?download=true",
                    "https://github.com/tehNate/npu-king-models/releases/download/models-v1/Qwen3.5-0.8B-Q4_0.gguf",
                ],
            },
            {
                "name": "mmproj-Qwen3.5-0.8B-Q8_0.gguf",
                "role": "vision_projector",
                "quantization": "Q8_0",
                "optional": True,
                "size_bytes": 115923616,
                "sha256": "6c956be1be0cedf25f0c0452c0ec3d084608a5207ffca064f28ced88ace4d84d",
                "urls": [
                    "https://huggingface.co/ggml-org/Qwen3.5-0.8B-GGUF/resolve/main/mmproj-Qwen3.5-0.8B-Q8_0.gguf?download=true",
                    "https://github.com/tehNate/npu-king-models/releases/download/models-v1/mmproj-Qwen3.5-0.8B-Q8_0.gguf",
                ],
            },
        ],
    }


def seed_default_models(c) -> None:
    row = c.execute("SELECT id FROM models WHERE id=?", ("qwen3.5-0.8b",)).fetchone()
    if row:
        return
    m = default_qwen_manifest()
    now = _now()
    c.execute(
        """INSERT INTO models (id, name, family, format, license, release_tag, manifest_json,
           status, source, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
        (m["id"], m["name"], m["family"], m["format"], m["license"], m["release_tag"],
         json.dumps(m, separators=(",", ":")), "active", "default", now, now),
    )
    c.commit()


def _validate_manifest(m: Any) -> dict[str, Any]:
    if not isinstance(m, dict):
        raise ValueError("manifest must be a JSON object")
    mid = str(m.get("id") or "").strip().lower()
    if not mid or len(mid) > 80 or not all(ch.isalnum() or ch in "._-" for ch in mid):
        raise ValueError("id must be URL-safe (a-z0-9._-)")
    files = m.get("files")
    if not isinstance(files, list) or not files:
        raise ValueError("files[] required")
    norm_files = []
    for f in files:
        if not isinstance(f, dict):
            raise ValueError("each file must be an object")
        name = str(f.get("name") or "").strip()
        sha = str(f.get("sha256") or "").strip().lower()
        size = int(f.get("size_bytes") or 0)
        urls = f.get("urls")
        if not isinstance(urls, list) or not urls:
            if f.get("url"):
                urls = [f.get("url")]
            else:
                raise ValueError(f"file {name} needs urls[]")
        if not name or size <= 0 or len(sha) != 64 or any(ch not in "0123456789abcdef" for ch in sha):
            raise ValueError(f"invalid file entry {name!r} (name, size_bytes, sha256 required)")
        clean_urls = []
        for u in urls:
            u = str(u)
            if not u.startswith(("https://", "http://127.0.0.1", "http://localhost")):
                raise ValueError("file URLs must be https")
            clean_urls.append(u)
        nf = dict(f)
        nf.update({"name": name, "sha256": sha, "size_bytes": size, "urls": clean_urls})
        norm_files.append(nf)
    out = dict(m)
    out.update({"id": mid, "name": str(m.get("name") or mid), "family": str(m.get("family") or ""),
                "format": str(m.get("format") or "GGUF"), "license": str(m.get("license") or ""),
                "files": norm_files})
    if not any(str(f.get("role", "")) == "text_model" for f in norm_files):
        norm_files[0]["role"] = "text_model"
    return out


def text_model_file(manifest: dict[str, Any]) -> dict[str, Any]:
    for f in manifest.get("files", []):
        if f.get("role") == "text_model":
            return f
    return manifest["files"][0]


def list_models(include_pending: bool = False, c=None) -> list[dict[str, Any]]:
    import tracker
    with (c or tracker.connect()) as conn:
        where = "" if include_pending else "WHERE status='active'"
        rows = conn.execute(f"SELECT * FROM models {where} ORDER BY created_at ASC").fetchall()
        out = []
        for r in rows:
            try:
                man = json.loads(r["manifest_json"])
            except Exception:
                man = {}
            item = dict(r)
            item.pop("manifest_json", None)
            files = man.get("files", [])
            tf = text_model_file(man) if files else {}
            out.append({
                **item,
                "min_ram_mb": man.get("min_ram_mb"),
                "min_vram_mb": man.get("min_vram_mb"),
                "recommended_backends": man.get("recommended_backends", []),
                "text_model_sha256": tf.get("sha256", ""),
                "files": files,
            })
        return out


def get_model(model_id: str, c=None) -> Optional[dict[str, Any]]:
    import tracker
    with (c or tracker.connect()) as conn:
        r = conn.execute("SELECT * FROM models WHERE id=?", ((model_id or "").lower(),)).fetchone()
        if not r:
            return None
        man = json.loads(r["manifest_json"])
        return {"id": r["id"], "name": r["name"], "status": r["status"], "source": r["source"],
                "manifest": man, "text_model_sha256": text_model_file(man)["sha256"] if man.get("files") else ""}


def register_model(manifest: dict[str, Any], source: str = "custom", status: str = "pending") -> dict[str, Any]:
    import tracker
    m = _validate_manifest(manifest)
    now = _now()
    with tracker.connect() as c:
        existing = c.execute("SELECT * FROM models WHERE id=?", (m["id"],)).fetchone()
        if existing and existing["source"] == "default":
            raise ValueError("cannot overwrite built-in model; choose another id")
        c.execute(
            """INSERT INTO models (id, name, family, format, license, release_tag, manifest_json,
               status, source, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)
               ON CONFLICT(id) DO UPDATE SET name=excluded.name, family=excluded.family,
               format=excluded.format, license=excluded.license, release_tag=excluded.release_tag,
               manifest_json=excluded.manifest_json, status=excluded.status, source=excluded.source,
               updated_at=excluded.updated_at""",
            (m["id"], m["name"], m.get("family", ""), m.get("format", "GGUF"), m.get("license", ""),
             m.get("release_tag", ""), json.dumps(m, separators=(",", ":")), status, source, now, now),
        )
        c.commit()
    return get_model(m["id"])


def set_model_status(model_id: str, status: str) -> dict[str, Any]:
    import tracker
    if status not in ("active", "pending", "disabled"):
        raise ValueError("invalid status")
    with tracker.connect() as c:
        r = c.execute("SELECT id FROM models WHERE id=?", (model_id.lower(),)).fetchone()
        if not r:
            raise ValueError("Model not found")
        c.execute("UPDATE models SET status=?, updated_at=? WHERE id=?", (status, _now(), model_id.lower()))
        c.commit()
    return get_model(model_id)


def sync_manifest(payload: dict[str, Any]) -> dict[str, Any]:
    models = payload.get("models") if isinstance(payload, dict) else payload
    if not isinstance(models, list):
        raise ValueError("manifest must contain models[]")
    count = 0
    for raw in models:
        m = dict(raw)
        # npu-king-models MANIFEST uses files[].url; normalize to urls[]
        for f in m.get("files", []):
            if "urls" not in f and f.get("url"):
                f["urls"] = [f["url"]]
        # a manifest entry can contain multiple models? keep one id per entry
        if m.get("id") == "qwen3.5-0.8b":
            continue  # built-in
        try:
            register_model(m, source="registry", status="active")
            count += 1
        except ValueError:
            continue
    return {"ok": True, "imported": count}


def _norm_backend(b: str) -> str:
    b = (b or "").lower().strip()
    return b if b in VALID_BACKENDS else "cpu"


def backend_weights_for(data: Any) -> dict[str, float]:
    weights = dict(DEFAULT_BACKEND_WEIGHTS)
    custom = getattr(data, "backend_weights", None)
    if custom:
        for k, v in custom.items():
            try:
                w = float(v)
            except (TypeError, ValueError):
                continue
            if k.lower() in VALID_BACKENDS and w > 0:
                weights[k.lower()] = w
    return weights


def create_llm_job(data: Any, company_slug: str, submitter: str = "",
                   reward_override: Optional[float] = None,
                   is_private: bool = False) -> dict[str, Any]:
    import tracker
    if not company_slug:
        raise ValueError("company_slug required")
    model_id = (data.model_id or "").strip().lower()
    with tracker.connect() as c:
        comp = c.execute("SELECT * FROM companies WHERE slug=?", (company_slug,)).fetchone()
        if not comp:
            raise ValueError("Company not found")
        if comp["status"] != "active":
            raise ValueError("Company is not active")
        mr = c.execute("SELECT * FROM models WHERE id=?", (model_id,)).fetchone()
        if not mr or mr["status"] != "active":
            raise ValueError("Model not found or not active")
        man = json.loads(mr["manifest_json"])
        tf = text_model_file(man)
        model_sha = tf["sha256"]
        if data.model_sha256 and data.model_sha256.lower() != model_sha:
            raise ValueError("model_sha256 does not match catalog")
        prompt = data.prompt or ""
        system_prompt = data.system_prompt or ""
        if not prompt.strip():
            raise ValueError("prompt required")
        n = max(1, min(int(data.target_workers or 1), 100))
        weights = backend_weights_for(data)
        max_weight = max(weights.values())
        decimals = max(0, min(int(comp["coin_decimals"] or 2), 18))
        scale = 10 ** decimals
        per_task = math.floor(float(comp["reward_task"] or 0) * scale + 1e-9) / scale
        if reward_override is not None:
            per_task = math.floor(max(0.0, float(reward_override)) * scale + 1e-9) / scale
        reward_per_task = per_task
        budget = round(n * per_task * max_weight, 6)
        max_budget = comp["max_job_budget"]
        if max_budget is not None and float(max_budget) > 0 and budget > float(max_budget) + 1e-9:
            raise ValueError(f"job budget {budget} exceeds company max_job_budget {max_budget}")
        job_id = uuid.uuid4().hex[:12]
        now = _now()
        prompt_sha = hashlib.sha256(prompt.encode("utf-8")).hexdigest()
        payload = {
            "version": 1,
            "kind": LLM_JOB_TYPE,
            "job_type": LLM_JOB_TYPE,
            "model_id": model_id,
            "model_sha256": model_sha,
            "prompt": prompt,
            "system_prompt": system_prompt,
            "max_tokens": int(data.max_tokens or 256),
            "temperature": float(data.temperature if data.temperature is not None else 0.3),
            "top_p": float(data.top_p if data.top_p is not None else 0.9),
            "prompt_sha256": prompt_sha,
            "backend_weights": weights,
        }
        p_b64 = base64.b64encode(json.dumps(payload, separators=(",", ":")).encode()).decode()
        c.execute(
            """INSERT INTO jobs (job_id, name, job_type, priority, target_workers, state,
               total_tasks, completed, failed, submitter, created_at, company_id, reward_asset_id,
               analysis_mode, reward_per_task, budget_amount, budget_spent, budget_released,
               model_id, model_sha256, backend_weights, is_private)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (job_id, data.job_name or "llm-job", LLM_JOB_TYPE, int(data.priority or 50), n, "DISPATCHING",
             n, 0, 0, submitter or None, now, comp["company_id"], int(comp["asset_id"]),
             "llm", reward_per_task, budget, 0, 0, model_id, model_sha, json.dumps(weights),
             1 if is_private else 0),
        )
        for i in range(n):
            c.execute(
                """INSERT INTO tasks (task_id, job_id, status, payload_b64, input_b64, timeout_s,
                   priority, required_caps, attempts, max_attempts, model_id, model_sha256)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                (f"{job_id}-{i}", job_id, "PENDING", p_b64, "", int(data.timeout_s or 600),
                 int(data.priority or 50), json.dumps(["llm_generate"]), 0, 2, model_id, model_sha),
            )
        c.commit()
    return {"job_id": job_id, "accepted": True, "job_type": LLM_JOB_TYPE, "company_slug": company_slug,
            "model_id": model_id, "model_sha256": model_sha, "total_tasks": n,
            "reward_per_task": reward_per_task, "backend_weights": weights,
            "budget_amount": budget, "asset_id": int(comp["asset_id"]), "prompt_sha256": prompt_sha}


def verify_llm_result(payload_b64: str, raw: bytes) -> tuple[int, str, str]:
    result_sha = hashlib.sha256(raw).hexdigest()
    try:
        payload = json.loads(base64.b64decode(payload_b64 or "").decode("utf-8"))
        result = json.loads(raw.decode("utf-8"))
    except Exception as exc:
        return 0, result_sha, f"invalid JSON: {exc}"
    if result.get("version") != 1 or result.get("job_type") != LLM_JOB_TYPE:
        return 0, result_sha, "result job_type/version mismatch"
    if str(result.get("model_id", "")).lower() != str(payload.get("model_id", "")).lower():
        return 0, result_sha, "model_id mismatch"
    if str(result.get("model_sha256", "")).lower() != str(payload.get("model_sha256", "")).lower():
        return 0, result_sha, "model_sha256 mismatch"
    if str(result.get("prompt_sha256", "")).lower() != str(payload.get("prompt_sha256", "")).lower():
        return 0, result_sha, "prompt_sha256 mismatch"
    text = result.get("text")
    if not isinstance(text, str) or not text.strip():
        return 0, result_sha, "empty text output"
    if _norm_backend(str(result.get("backend", ""))) != str(result.get("backend", "")).lower():
        return 0, result_sha, "invalid backend"
    if not isinstance(result.get("metrics"), dict):
        return 0, result_sha, "metrics object required"
    return 1, result_sha, ""


def result_meta(raw: bytes) -> dict[str, Any]:
    try:
        r = json.loads(raw.decode("utf-8"))
    except Exception:
        return {"backend": "cpu", "platform": "", "gpu_name": ""}
    b = r.get("backend")
    return {
        "backend": _norm_backend(str(b)) if b else "cpu",
        "platform": str(r.get("platform") or ""),
        "gpu_name": str(r.get("gpu_name") or ""),
    }


def on_task_terminal(c, job_id: str) -> Optional[str]:
    job = c.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
    if not job or job["job_type"] != LLM_JOB_TYPE:
        return None
    rows = c.execute("SELECT status FROM tasks WHERE job_id=?", (job_id,)).fetchall()
    terminal = {"DONE", "FAILED", "CANCELLED"}
    if any(r["status"] not in terminal for r in rows):
        if job["state"] == "DISPATCHING":
            c.execute("UPDATE jobs SET state='PROCESSING' WHERE job_id=?", (job_id,))
        return None
    done = sum(1 for r in rows if r["status"] == "DONE")
    failed = sum(1 for r in rows if r["status"] == "FAILED")
    if failed == 0:
        state = "COMPLETE"
    elif done > 0:
        state = "PARTIAL"
    else:
        state = "FAILED"
    now = _now()
    released = round(max(0.0, float(job["budget_amount"] or 0) - float(job["budget_spent"] or 0)), 6)
    c.execute("UPDATE jobs SET state=?, completed_at=?, budget_released=? WHERE job_id=?",
              (state, now, released, job_id))
    return state


def backend_stats() -> dict[str, Any]:
    import tracker
    with tracker.connect() as c:
        rows = c.execute(
            """SELECT COALESCE(NULLIF(backend,''),'unknown') AS backend,
                      COALESCE(NULLIF(platform,''),'unknown') AS platform,
                      COUNT(*) AS tasks, COALESCE(SUM(weight),0) AS weight_sum
               FROM tasks WHERE status='DONE' GROUP BY 1,2 ORDER BY 1,2"""
        ).fetchall()
        workers = c.execute(
            """SELECT COALESCE(NULLIF(platform,''),'unknown') AS platform,
                      COALESCE(NULLIF(device_class,''),'unknown') AS device_class,
                      COALESCE(NULLIF(last_backend,''),'unknown') AS backend, COUNT(*) AS n
               FROM workers GROUP BY 1,2,3"""
        ).fetchall()
        models = c.execute(
            """SELECT COALESCE(NULLIF(model_id,''),'') AS model_id, COUNT(*) AS tasks,
                      COALESCE(SUM(weight),0) AS weight_sum
               FROM tasks WHERE model_id IS NOT NULL AND model_id != '' GROUP BY 1"""
        ).fetchall()
    return {
        "tasks_by_backend": [dict(r) for r in rows],
        "workers_by_platform": [dict(r) for r in workers],
        "tasks_by_model": [dict(r) for r in models],
        "default_backend_weights": DEFAULT_BACKEND_WEIGHTS,
    }


def parse_models_for_worker(raw: Any) -> tuple[set[tuple[str, str]], set[str]]:
    """Return ({(id, sha256)}, {id}) from desktop list/dict or Android models dict."""
    pairs: set[tuple[str, str]] = set()
    ids: set[str] = set()
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except Exception:
            return pairs, ids
    if isinstance(raw, list):
        for item in raw:
            if isinstance(item, dict):
                mid = str(item.get("id") or item.get("model_id") or "").lower().strip()
                sha = str(item.get("sha256") or item.get("model_sha256") or "").lower().strip()
                if mid:
                    ids.add(mid)
                    pairs.add((mid, sha))
    elif isinstance(raw, dict):
        for k, v in raw.items():
            if isinstance(v, dict):
                mid = str(v.get("id") or k).lower().strip()
                sha = str(v.get("sha256") or "").lower().strip()
                if mid and (sha or v.get("installed") or v.get("verified")):
                    ids.add(mid); pairs.add((mid, sha))
            elif isinstance(v, bool) and v:
                # Android capability-style models dict is not a model-id catalog
                continue
            elif isinstance(v, str) and len(v) == 64:
                mid = str(k).lower().strip()
                ids.add(mid); pairs.add((mid, v.lower()))
    return pairs, ids
