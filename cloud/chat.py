"""BatchDaddy Chat — conversations, paid tracker-dispatched turns, web SSO
sessions and device-link codes.

Modes:
  * Local chat runs on the device (desktop/Android) and never touches this API.
  * BATCH chat sends a turn to the tracker: the sender's prepaid BATCH credit
    is debited (tariff ``chat_turn_price``), a private 1-task LLM_GENERATE job
    is created in the chat company pool with reward ``chat_turn_reward``, a
    worker runs it, and the assistant reply lands back in chat_messages.

No per-day rate limits: usage is gated by the BATCH credit balance only.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import math
import os
import secrets
import sqlite3
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Optional

from fastapi import Body, HTTPException, Request, Response
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field

import accounts
import credits
import llm
import company

SESSION_COOKIE = "bd_chat_session"
SESSION_TTL = 7 * 24 * 3600
LINK_CODE_TTL = 10 * 60
LINK_TOKEN_TTL = 365 * 24 * 3600
MAX_TURN_TOKENS = 1024
HISTORY_MESSAGES = 10
HISTORY_CHARS = 6000
MAX_TURN_CHARS = 12000

PLANNER_SCHEMA = (
    "BatchPlan v1 JSON: {\"version\":1,\"title\":str,\"summary\":str,\"category\":\"ocr|research|data_compilation|crawling|data_extraction|summarization|classification|translation|model_evaluation|model_training|general_inference|compute_benchmark\",\"automation_mode\":\"one_shot|standing|scheduled|crawler\","
    "\"company_slug\":str,\"inputs\":[{\"id\":str,\"kind\":\"items\"|\"files\"|\"text\","
    "\"label\":str,\"hint\":str}],\"stages\":[{\"id\":str,\"name\":str,"
    "\"job_type\":\"LLM_GENERATE\"|\"DOC_OCR_ANALYZE\",\"mode\":\"feed\"|\"batch\","
    "\"input_ref\":str?,\"items\":[str]?,\"inputs_from\":{\"stage\":str,"
    "\"wiring\":\"each_item\"|\"merge_text\"}?,\"instructions\":str,"
    "\"system_prompt\":str?,\"model_id\":\"qwen3.5-0.8b\",\"max_tokens\":int?,"
    "\"temperature\":number?,\"top_p\":number?,\"required_caps\":[str]?,"
    "\"backend_weights\":{str:number}?,\"timeout_s\":int?}]}. "
    "Stages run in order; a stage either takes items from input_ref / items, or "
    "from the previous stage via inputs_from. DOC_OCR_ANALYZE stages need files; "
    "LLM_GENERATE stages need items (one prompt/task per item). Keep plans small, "
    "linear and concrete. Do not invent task_count or rewards (the tracker "
    "computes them). Do not include secrets."
)

DEFAULT_SYSTEM_PROMPT = (
    "You are BatchDaddy, the assistant for the BatchDaddy distributed compute "
    "network on CoCo (BATCH). Be concise, accurate and practical. "
    "When the user asks for work at scale (batch jobs, OCR or analysis of many "
    "documents, summarizing/classifying lists of items, multi-step pipelines), "
    "briefly explain your approach and include ONE fenced ```batchplan code block "
    "containing only valid JSON that follows this schema: " + PLANNER_SCHEMA + " "
    "If inputs are missing, ask for them or declare them in inputs[] instead of "
    "inventing content. For normal questions just answer without a batchplan."
)


def _now() -> float:
    return time.time()


def _iso(ts: Optional[float] = None) -> str:
    return datetime.fromtimestamp(ts if ts is not None else _now(), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _encoder() -> Any:
    return accounts


# ─── schema ──────────────────────────────────────────────────────────

def ensure_schema(c: sqlite3.Connection) -> None:
    c.executescript(
        """
        CREATE TABLE IF NOT EXISTS chat_conversations (
          id TEXT PRIMARY KEY,
          owner_type TEXT NOT NULL,
          owner_id TEXT NOT NULL,
          title TEXT DEFAULT '',
          system_prompt TEXT DEFAULT '',
          model_id TEXT DEFAULT '',
          company_slug TEXT DEFAULT '',
          created_at REAL NOT NULL,
          updated_at REAL NOT NULL,
          deleted_at REAL
        );
        CREATE INDEX IF NOT EXISTS idx_chat_conv_owner ON chat_conversations(owner_type, owner_id, updated_at);
        CREATE TABLE IF NOT EXISTS chat_messages (
          id TEXT PRIMARY KEY,
          conversation_id TEXT NOT NULL,
          role TEXT NOT NULL,
          content TEXT DEFAULT '',
          status TEXT DEFAULT 'done',
          job_id TEXT DEFAULT '',
          model_id TEXT DEFAULT '',
          backend TEXT DEFAULT '',
          stats_json TEXT DEFAULT '',
          error TEXT DEFAULT '',
          price_batch REAL DEFAULT 0,
          refunded INTEGER DEFAULT 0,
          created_at REAL NOT NULL,
          completed_at REAL
        );
        CREATE INDEX IF NOT EXISTS idx_chat_msg_conv ON chat_messages(conversation_id, created_at);
        CREATE INDEX IF NOT EXISTS idx_chat_msg_job ON chat_messages(job_id);
        CREATE TABLE IF NOT EXISTS chat_link_codes (
          code TEXT PRIMARY KEY,
          poll_secret TEXT NOT NULL,
          account_id TEXT DEFAULT '',
          status TEXT DEFAULT 'pending',
          created_at REAL NOT NULL,
          expires_at REAL NOT NULL,
          approved_at REAL,
          consumed_at REAL
        );
        """
    )
    c.commit()


# ─── sessions / identities ───────────────────────────────────────────

def _session_secret() -> str:
    return os.environ.get("BATCH_CHAT_SESSION_SECRET") or accounts._secret()


def sign_session(account_id: str, ttl_s: int = SESSION_TTL) -> str:
    enc = accounts
    now = int(_now())
    payload = {"v": 1, "typ": "chat_session", "account_id": account_id, "iat": now, "exp": now + int(ttl_s)}
    p_b64 = enc._b64e(json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8"))
    sig = hmac.new(_session_secret().encode("utf-8"), p_b64.encode("ascii"), hashlib.sha256).digest()
    return p_b64 + "." + enc._b64e(sig)


def verify_session(token: str) -> dict[str, Any]:
    enc = accounts
    token = str(token or "").strip()
    if "." not in token:
        raise ValueError("Invalid session token")
    p_b64, sig_b64 = token.split(".", 1)
    expected = hmac.new(_session_secret().encode("utf-8"), p_b64.encode("ascii"), hashlib.sha256).digest()
    try:
        got = enc._b64d(sig_b64)
    except Exception as exc:
        raise ValueError("Invalid session token") from exc
    if not hmac.compare_digest(expected, got):
        raise ValueError("Invalid session token signature")
    try:
        payload = json.loads(enc._b64d(p_b64).decode("utf-8"))
    except Exception as exc:
        raise ValueError("Invalid session payload") from exc
    if payload.get("v") != 1 or payload.get("typ") != "chat_session" or not payload.get("account_id"):
        raise ValueError("Invalid session payload")
    if int(payload.get("exp") or 0) < int(_now()):
        raise ValueError("Session expired")
    return payload


def _account_row(c: sqlite3.Connection, account_id: str) -> Optional[sqlite3.Row]:
    return c.execute("SELECT * FROM accounts WHERE account_id=?", (account_id,)).fetchone()


def _company_identity(slug: str, token: str) -> Optional[dict[str, Any]]:
    import tracker
    if not slug or not token:
        return None
    with tracker.connect() as c:
        comp = company._company_by_slug(c, slug) if slug else None
        if not comp or not company._company_token_ok(c, comp, token):
            return None
        if comp["status"] != "active":
            raise HTTPException(status_code=403, detail="Company is not active")
        return {"owner_type": "company", "owner_id": comp["company_id"], "company_slug": slug,
                "company": dict(comp), "account": None, "is_admin": False}


def identity_from_request(request: Request, company_slug: str = "", allow_admin: bool = False) -> dict[str, Any]:
    """Resolve a chat identity from company token, account token/session cookie,
    or (optionally) the admin token with a company slug."""
    import tracker
    slug = (company_slug or request.headers.get("x-company-slug") or "").strip().lower()
    ctoken = request.headers.get("x-company-token") or ""
    if ctoken and slug:
        ident = _company_identity(slug, ctoken)
        if not ident:
            raise HTTPException(status_code=403, detail="Invalid company token")
        return ident
    token = request.headers.get("x-account-token") or ""
    if not token:
        auth = request.headers.get("authorization", "")
        if auth.startswith("Bearer "):
            token = auth[7:].strip()
    if not token:
        token = request.cookies.get(SESSION_COOKIE) or ""
    if token:
        account_id = None
        err = None
        try:
            payload = verify_session(token)
            account_id = payload["account_id"]
        except ValueError as exc:
            err = exc
            try:
                payload = accounts.verify_account_token(token)
                account_id = payload["account_id"]
            except ValueError as exc2:
                raise HTTPException(status_code=403, detail=str(exc2))
        with tracker.connect() as c:
            row = _account_row(c, account_id)
            if not row:
                raise HTTPException(status_code=403, detail="CoCo account is not linked to BatchDaddy yet")
            return {"owner_type": "account", "owner_id": account_id, "account": dict(row),
                    "company_slug": "", "company": None, "is_admin": False}
    if allow_admin and tracker._is_admin(request):
        if slug:
            with tracker.connect() as c:
                comp = company._company_by_slug(c, slug)
                if not comp:
                    raise HTTPException(status_code=404, detail="Company not found")
                return {"owner_type": "company", "owner_id": comp["company_id"], "company_slug": slug,
                        "company": dict(comp), "account": None, "is_admin": True}
        raise HTTPException(status_code=400, detail="company_slug required for admin chat requests")
    raise HTTPException(status_code=401, detail="Link a CoCo account or provide a company token")


def _public_account(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "account_id": row.get("account_id"),
        "site": row.get("site"),
        "wallet_address": row.get("wallet_address"),
        "email_verified": bool(row.get("email_verified")),
    }


def _balance_info(identity: dict[str, Any]) -> dict[str, Any]:
    return credits.summary(identity["owner_type"], identity["owner_id"])


# ─── helpers ─────────────────────────────────────────────────────────

def _public_message(row: Any) -> dict[str, Any]:
    d = dict(row) if not isinstance(row, dict) else dict(row)
    stats: dict[str, Any] = {}
    try:
        stats = json.loads(d.get("stats_json") or "{}")
    except Exception:
        stats = {}
    return {
        "id": d.get("id"),
        "conversation_id": d.get("conversation_id"),
        "role": d.get("role"),
        "content": d.get("content") or "",
        "status": d.get("status") or "done",
        "job_id": d.get("job_id") or "",
        "model_id": d.get("model_id") or "",
        "backend": d.get("backend") or "",
        "stats": stats,
        "error": d.get("error") or "",
        "price_batch": round(float(d.get("price_batch") or 0.0), 2),
        "refunded": bool(d.get("refunded")),
        "created_at": _iso(d.get("created_at")),
        "completed_at": _iso(d["completed_at"]) if d.get("completed_at") else None,
    }


def _public_conversation(row: Any, messages: Optional[list[Any]] = None) -> dict[str, Any]:
    d = dict(row)
    out = {
        "id": d["id"],
        "title": d.get("title") or "New chat",
        "system_prompt": d.get("system_prompt") or "",
        "model_id": d.get("model_id") or "",
        "company_slug": d.get("company_slug") or "",
        "created_at": _iso(d.get("created_at")),
        "updated_at": _iso(d.get("updated_at")),
    }
    if messages is not None:
        out["messages"] = [_public_message(m) for m in messages]
    return out


def _owned_conversation(c: sqlite3.Connection, identity: dict[str, Any], conv_id: str) -> sqlite3.Row:
    row = c.execute("SELECT * FROM chat_conversations WHERE id=?", (conv_id,)).fetchone()
    if not row or row["deleted_at"] is not None:
        raise HTTPException(status_code=404, detail="Conversation not found")
    if row["owner_type"] != identity["owner_type"] or row["owner_id"] != identity["owner_id"]:
        raise HTTPException(status_code=404, detail="Conversation not found")
    return row


def _compose_history_prompt(prior: list[sqlite3.Row], content: str) -> str:
    usable = [m for m in prior if m["role"] in ("user", "assistant") and m["status"] == "done" and (m["content"] or "").strip()]
    usable = usable[-HISTORY_MESSAGES:]
    lines: list[str] = []
    total = 0
    for m in reversed(usable):
        text = (m["content"] or "").strip()
        if m["role"] == "assistant":
            text = text[:1200]
        else:
            text = text[:800]
        line = ("User" if m["role"] == "user" else "Assistant") + ": " + text
        if total + len(line) > HISTORY_CHARS:
            break
        lines.append(line)
        total += len(line)
    lines.reverse()
    if not lines:
        return content
    return "Conversation so far:\n" + "\n\n".join(lines) + "\n\nUser: " + content


def _clean_title(text: str) -> str:
    t = " ".join(str(text or "").split())
    return (t[:60] + "…") if len(t) > 60 else (t or "New chat")


# ─── conversations / turns ───────────────────────────────────────────

def list_conversations(identity: dict[str, Any]) -> dict[str, Any]:
    import tracker
    with tracker.connect() as c:
        rows = c.execute(
            """SELECT v.*, (SELECT COUNT(*) FROM chat_messages m WHERE m.conversation_id=v.id) AS message_count
               FROM chat_conversations v
               WHERE v.owner_type=? AND v.owner_id=? AND v.deleted_at IS NULL
               ORDER BY v.updated_at DESC LIMIT 100""",
            (identity["owner_type"], identity["owner_id"]),
        ).fetchall()
        return {"conversations": [dict(_public_conversation(r), message_count=r["message_count"]) for r in rows]}


def create_conversation(identity: dict[str, Any], data: dict[str, Any]) -> dict[str, Any]:
    import tracker
    cid = uuid.uuid4().hex[:16]
    now = _now()
    title = _clean_title(data.get("title") or "New chat")
    system_prompt = str(data.get("system_prompt") or "")[:4000]
    model_id = str(data.get("model_id") or "").strip().lower()[:80]
    slug = str(data.get("company_slug") or "").strip().lower()[:80]
    with tracker.connect() as c:
        c.execute(
            """INSERT INTO chat_conversations
               (id, owner_type, owner_id, title, system_prompt, model_id, company_slug, created_at, updated_at)
               VALUES (?,?,?,?,?,?,?,?,?)""",
            (cid, identity["owner_type"], identity["owner_id"], title, system_prompt, model_id, slug, now, now),
        )
        c.commit()
        row = c.execute("SELECT * FROM chat_conversations WHERE id=?", (cid,)).fetchone()
        return _public_conversation(row, [])


def get_conversation(identity: dict[str, Any], conv_id: str) -> dict[str, Any]:
    import tracker
    with tracker.connect() as c:
        conv = _owned_conversation(c, identity, conv_id)
        rows = c.execute(
            "SELECT * FROM chat_messages WHERE conversation_id=? ORDER BY created_at ASC, rowid ASC",
            (conv_id,),
        ).fetchall()
        changed = False
        for m in rows:
            if m["role"] == "assistant" and m["status"] == "pending":
                _finalize_message(c, m)
                changed = True
        if changed:
            c.commit()
            rows = c.execute(
                "SELECT * FROM chat_messages WHERE conversation_id=? ORDER BY created_at ASC, rowid ASC",
                (conv_id,),
            ).fetchall()
        return _public_conversation(conv, rows)


def delete_conversation(identity: dict[str, Any], conv_id: str) -> dict[str, Any]:
    import tracker
    with tracker.connect() as c:
        _owned_conversation(c, identity, conv_id)
        c.execute("UPDATE chat_conversations SET deleted_at=? WHERE id=?", (_now(), conv_id))
        c.commit()
    return {"ok": True, "id": conv_id, "deleted": True}


def _resolve_chat_company(c: sqlite3.Connection, identity: dict[str, Any], tariff: dict[str, Any]) -> dict[str, Any]:
    slug = tariff["chat_company_slug"]
    if identity["owner_type"] == "company":
        slug = identity.get("company_slug") or slug
    comp = c.execute("SELECT * FROM companies WHERE slug=?", (slug,)).fetchone()
    if not comp:
        raise ValueError(f"chat company '{slug}' is not configured")
    if comp["status"] != "active":
        raise ValueError(f"chat company '{slug}' is not active")
    if int(comp["asset_id"] or 0) != int(_bch_asset_id()):
        raise ValueError(f"chat company '{slug}' must use the BATCH asset")
    return dict(comp)


def _bch_asset_id() -> int:
    import tracker
    return int(tracker.BATCH_ASSET_ID)


class InsufficientCredit(Exception):
    def __init__(self, err: credits.InsufficientBalance):
        self.err = err
        super().__init__(str(err))


def create_turn(identity: dict[str, Any], data: dict[str, Any], conv_id: str = "") -> dict[str, Any]:
    """Create a user message + a paid tracker LLM turn. Debits BATCH credit."""
    import tracker
    content = str(data.get("content") or "").strip()
    if not content:
        raise ValueError("content required")
    if len(content) > MAX_TURN_CHARS:
        raise ValueError(f"content too long (max {MAX_TURN_CHARS} chars)")
    model_id = str(data.get("model_id") or "").strip().lower()
    if not model_id:
        model_id = "qwen3.5-0.8b"
    max_tokens = max(1, min(int(data.get("max_tokens") or 384), MAX_TURN_TOKENS))
    try:
        temperature = max(0.0, min(float(data.get("temperature") if data.get("temperature") is not None else 0.3), 2.0))
        top_p = max(0.05, min(float(data.get("top_p") if data.get("top_p") is not None else 0.9), 1.0))
    except (TypeError, ValueError) as exc:
        raise ValueError("temperature/top_p must be numbers") from exc

    with tracker.connect() as c:
        if conv_id:
            conv = _owned_conversation(c, identity, conv_id)
        else:
            cid = uuid.uuid4().hex[:16]
            now = _now()
            c.execute(
                """INSERT INTO chat_conversations
                   (id, owner_type, owner_id, title, system_prompt, model_id, company_slug, created_at, updated_at)
                   VALUES (?,?,?,?,?,?,?,?,?)""",
                (cid, identity["owner_type"], identity["owner_id"], _clean_title(content),
                 str(data.get("system_prompt") or "")[:4000], model_id,
                 str(data.get("company_slug") or "").strip().lower()[:80], now, now),
            )
            c.commit()
            conv = _owned_conversation(c, identity, cid)
        tariff = credits.tariff(c)
        chat_comp = _resolve_chat_company(c, identity, tariff)
        system_prompt = str(data.get("system_prompt") if data.get("system_prompt") is not None else (conv["system_prompt"] or ""))
        if not system_prompt.strip():
            system_prompt = DEFAULT_SYSTEM_PROMPT
        system_prompt = system_prompt[:4000]
        model_id = model_id or (conv["model_id"] or "qwen3.5-0.8b")
        prior = c.execute(
            "SELECT * FROM chat_messages WHERE conversation_id=? ORDER BY created_at ASC, rowid ASC",
            (conv["id"],),
        ).fetchall()
        prompt = _compose_history_prompt(prior, content)
        conv_id = conv["id"]

    price = credits.q(tariff["chat_turn_price"])
    reward = credits.q(tariff["chat_turn_reward"])
    owner_type, owner_id = identity["owner_type"], identity["owner_id"]
    user_mid = uuid.uuid4().hex[:16]
    asst_mid = uuid.uuid4().hex[:16]
    now = _now()

    with tracker.connect() as c:
        c.execute(
            """INSERT INTO chat_messages
               (id, conversation_id, role, content, status, model_id, created_at, completed_at)
               VALUES (?,?,?,?,?,?,?,?)""",
            (user_mid, conv_id, "user", content, "done", model_id, now, now),
        )
        c.execute(
            """INSERT INTO chat_messages
               (id, conversation_id, role, content, status, model_id, price_batch, created_at)
               VALUES (?,?,?,?,?,?,?,?)""",
            (asst_mid, conv_id, "assistant", "", "pending", model_id, price, now + 0.0001),
        )
        c.execute("UPDATE chat_conversations SET updated_at=? WHERE id=?", (now, conv_id))
        c.commit()

    if price > 0:
        try:
            credits.debit(owner_type, owner_id, price, "chat", ref=asst_mid, note="tracker chat turn")
        except credits.InsufficientBalance as err:
            with tracker.connect() as c:
                c.execute(
                    "UPDATE chat_messages SET status='failed', error=?, completed_at=? WHERE id=?",
                    ("insufficient BATCH credit", _now(), asst_mid),
                )
                c.commit()
            raise InsufficientCredit(err)

    try:
        llm_in = tracker.LLMJobIn(
            job_name="chat turn",
            company_slug=chat_comp["slug"],
            model_id=model_id,
            prompt=prompt,
            system_prompt=system_prompt,
            max_tokens=max_tokens,
            temperature=temperature,
            top_p=top_p,
            target_workers=1,
            priority=60,
            timeout_s=300,
        )
        job = llm.create_llm_job(llm_in, chat_comp["slug"], submitter="chat",
                                 reward_override=reward, is_private=True)
    except Exception as exc:
        with tracker.connect() as c:
            row = c.execute("SELECT * FROM chat_messages WHERE id=?", (asst_mid,)).fetchone()
            _fail_and_refund(c, row, f"could not create job: {exc}", cancelled=False)
            c.commit()
        raise ValueError(str(exc)) from exc

    with tracker.connect() as c:
        c.execute(
            "UPDATE chat_messages SET job_id=?, content='' WHERE id=?",
            (job["job_id"], asst_mid),
        )
        c.execute("UPDATE chat_conversations SET updated_at=? WHERE id=?", (_now(), conv_id))
        c.commit()
        asst = c.execute("SELECT * FROM chat_messages WHERE id=?", (asst_mid,)).fetchone()
        user = c.execute("SELECT * FROM chat_messages WHERE id=?", (user_mid,)).fetchone()
        bal = credits.balance(c, owner_type, owner_id)
        return {
            "conversation_id": conv_id,
            "user_message": _public_message(user),
            "assistant_message": _public_message(asst),
            "job_id": job["job_id"],
            "price_batch": price,
            "reward_batch": reward,
            "balance": round(bal, 2),
            "model_id": model_id,
        }


def _fail_and_refund(c: sqlite3.Connection, msg: Any, error: str, cancelled: bool = False) -> None:
    if not msg:
        return
    d = dict(msg)
    conv = c.execute("SELECT owner_type, owner_id FROM chat_conversations WHERE id=?", (d["conversation_id"],)).fetchone()
    now = _now()
    status = "cancelled" if cancelled else "failed"
    c.execute(
        "UPDATE chat_messages SET status=?, error=?, completed_at=? WHERE id=?",
        (status, (error or status)[:400], now, d["id"]),
    )
    price = round(float(d.get("price_batch") or 0.0), 2)
    if price > 0 and not int(d.get("refunded") or 0) and conv:
        credits.refund(conv["owner_type"], conv["owner_id"], price, ref=d["id"], note=f"refund chat turn ({status})", conn=c)
        c.execute("UPDATE chat_messages SET refunded=1 WHERE id=?", (d["id"],))


def _finalize_message(c: sqlite3.Connection, msg: Any) -> None:
    """Resolve a pending assistant message from its job/task state (in-place)."""
    d = dict(msg)
    if d.get("role") != "assistant" or d.get("status") != "pending":
        return
    job_id = d.get("job_id") or ""
    now = _now()
    job = c.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone() if job_id else None
    if not job:
        _fail_and_refund(c, d, "chat job missing")
        return
    state = job["state"] or ""
    if state in ("COMPLETE", "PARTIAL"):
        task = c.execute(
            """SELECT * FROM tasks WHERE job_id=? AND status='DONE' AND result_b64 IS NOT NULL AND result_b64 != ''
               ORDER BY completed_at ASC LIMIT 1""",
            (job_id,),
        ).fetchone()
        if task:
            text = ""
            result: dict[str, Any] = {}
            try:
                result = json.loads(base64.b64decode(task["result_b64"]).decode("utf-8"))
                text = str(result.get("text") or "").strip()
            except Exception:
                text = ""
            if text:
                stats = {k: result.get(k) for k in (
                    "prompt_tokens", "generated_tokens", "tokens_per_sec", "gen_ms", "prompt_ms",
                    "backend", "platform", "gpu_name", "model_id") if k in result}
                c.execute(
                    """UPDATE chat_messages SET content=?, status='done', backend=?,
                       model_id=COALESCE(NULLIF(?, ''), model_id), stats_json=?, error='', completed_at=?
                       WHERE id=?""",
                    (text, str(result.get("backend") or ""), str(result.get("model_id") or ""),
                     json.dumps(stats), now, d["id"]),
                )
                return
        _fail_and_refund(c, d, "worker returned no text")
    elif state in ("FAILED", "CANCELLED"):
        row = c.execute(
            "SELECT error FROM tasks WHERE job_id=? AND error IS NOT NULL AND error != '' LIMIT 1", (job_id,)
        ).fetchone()
        error = "cancelled" if state == "CANCELLED" else "no worker completed the turn"
        if state == "FAILED" and row and row["error"]:
            error = row["error"]
        _fail_and_refund(c, d, error, cancelled=(state == "CANCELLED"))
    # otherwise still DISPATCHING/PROCESSING: leave pending


def finalize_message_row(c: sqlite3.Connection, msg: Any) -> dict[str, Any]:
    _finalize_message(c, msg)
    row = c.execute("SELECT * FROM chat_messages WHERE id=?", (msg["id"],)).fetchone()
    return _public_message(row)


def on_job_terminal(c: sqlite3.Connection, job_id: str) -> Optional[str]:
    """Hook called from tracker.complete_task when a job reaches a terminal state."""
    row = c.execute(
        """SELECT m.*, v.owner_type AS _owner_type, v.owner_id AS _owner_id
           FROM chat_messages m JOIN chat_conversations v ON v.id=m.conversation_id
           WHERE m.job_id=? AND m.role='assistant'""",
        (job_id,),
    ).fetchone()
    if not row:
        return None
    if row["status"] != "pending":
        return row["status"]
    _finalize_message(c, row)
    after = c.execute("SELECT status FROM chat_messages WHERE id=?", (row["id"],)).fetchone()
    return after["status"] if after else None


def _owned_message(c: sqlite3.Connection, identity: dict[str, Any], message_id: str) -> sqlite3.Row:
    row = c.execute(
        """SELECT m.*, v.owner_type AS _owner_type, v.owner_id AS _owner_id, v.deleted_at AS _deleted_at
           FROM chat_messages m JOIN chat_conversations v ON v.id=m.conversation_id
           WHERE m.id=?""",
        (message_id,),
    ).fetchone()
    if not row or row["_deleted_at"] is not None:
        raise HTTPException(status_code=404, detail="Message not found")
    if row["_owner_type"] != identity["owner_type"] or row["_owner_id"] != identity["owner_id"]:
        raise HTTPException(status_code=404, detail="Message not found")
    return row


def get_turn(identity: dict[str, Any], message_id: str, wait_s: float = 0.0) -> dict[str, Any]:
    import tracker
    deadline = time.time() + max(0.0, min(float(wait_s or 0), 25.0))
    while True:
        with tracker.connect() as c:
            msg = _owned_message(c, identity, message_id)
            if msg["role"] == "assistant" and msg["status"] == "pending":
                _finalize_message(c, msg)
                c.commit()
                msg = _owned_message(c, identity, message_id)
            out = _public_message(msg)
        if out["status"] != "pending" or time.time() >= deadline:
            return out
        time.sleep(0.4)


def cancel_turn(identity: dict[str, Any], message_id: str) -> dict[str, Any]:
    import tracker
    with tracker.connect() as c:
        msg = _owned_message(c, identity, message_id)
        if msg["role"] != "assistant" or msg["status"] != "pending":
            return _public_message(msg)
        now = _now()
        job_id = msg["job_id"] or ""
        if job_id:
            c.execute(
                "UPDATE tasks SET status='CANCELLED', error='cancelled by user', completed_at=? WHERE job_id=? AND status IN ('PENDING','ASSIGNED')",
                (now, job_id),
            )
            c.execute("UPDATE jobs SET state='CANCELLED', closed_at=? WHERE job_id=?", (now, job_id))
        _fail_and_refund(c, msg, "cancelled by user", cancelled=True)
        c.commit()
        row = c.execute("SELECT * FROM chat_messages WHERE id=?", (message_id,)).fetchone()
        return _public_message(row)


# ─── SSO / device link ───────────────────────────────────────────────

def _public_url() -> str:
    return (os.environ.get("BATCH_CHAT_PUBLIC_URL") or "https://batch.cocoio.cc").rstrip("/")


def sso_url() -> str:
    return os.environ.get("BATCH_CHAT_SSO_URL") or "https://cocoio.cc/chat-sso.html"


def link_start() -> dict[str, Any]:
    import tracker
    alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
    now = _now()
    with tracker.connect() as c:
        for _ in range(8):
            code = "".join(secrets.choice(alphabet) for _ in range(8))
            if not c.execute("SELECT 1 FROM chat_link_codes WHERE code=?", (code,)).fetchone():
                break
        poll_secret = secrets.token_urlsafe(24)
        c.execute(
            "INSERT INTO chat_link_codes (code, poll_secret, status, created_at, expires_at) VALUES (?,?,?,?,?)",
            (code, poll_secret, "pending", now, now + LINK_CODE_TTL),
        )
        c.commit()
    return {"code": code, "poll_secret": poll_secret, "url": f"{_public_url()}/link?code={code}",
            "expires_in": LINK_CODE_TTL}


def link_poll(code: str, poll_secret: str) -> dict[str, Any]:
    import tracker
    code = str(code or "").strip().upper()
    with tracker.connect() as c:
        row = c.execute("SELECT * FROM chat_link_codes WHERE code=?", (code,)).fetchone()
        if not row or not hmac.compare_digest(str(row["poll_secret"]), str(poll_secret or "")):
            raise HTTPException(status_code=404, detail="Link code not found")
        if row["expires_at"] < _now():
            return {"status": "expired"}
        if row["status"] == "pending":
            return {"status": "pending", "expires_in": max(0, int(row["expires_at"] - _now()))}
        if row["status"] != "approved":
            return {"status": row["status"]}
        account = _account_row(c, row["account_id"])
        if not account:
            raise HTTPException(status_code=404, detail="Linked account no longer exists")
        token = accounts.sign_account_token(dict(account), ttl_s=LINK_TOKEN_TTL)
        c.execute("UPDATE chat_link_codes SET status='consumed', consumed_at=? WHERE code=?", (_now(), code))
        c.commit()
        acc = dict(account)
        return {
            "status": "approved",
            "account_token": token,
            "account": _public_account(acc),
            "account_id": acc["account_id"],
            "wallet_address": acc["wallet_address"],
            "balance": credits.balance(c, "account", acc["account_id"]),
        }


def link_approve(identity: dict[str, Any], code: str) -> dict[str, Any]:
    import tracker
    if identity["owner_type"] != "account":
        raise HTTPException(status_code=403, detail="Link approval requires a CoCo account session")
    code = str(code or "").strip().upper()
    with tracker.connect() as c:
        row = c.execute("SELECT * FROM chat_link_codes WHERE code=?", (code,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Link code not found")
        if row["status"] != "pending":
            raise HTTPException(status_code=409, detail="Link code already used")
        if row["expires_at"] < _now():
            raise HTTPException(status_code=410, detail="Link code expired")
        c.execute(
            "UPDATE chat_link_codes SET account_id=?, status='approved', approved_at=? WHERE code=?",
            (identity["owner_id"], _now(), code),
        )
        c.commit()
    return {"ok": True, "code": code, "status": "approved"}


# ─── FastAPI models / routes ─────────────────────────────────────────

class SessionIn(BaseModel):
    account_token: str = ""


class ConversationIn(BaseModel):
    title: str = ""
    system_prompt: str = ""
    model_id: str = ""
    company_slug: str = ""


class TurnIn(BaseModel):
    conversation_id: str = ""
    content: str = ""
    system_prompt: Optional[str] = None
    model_id: str = ""
    company_slug: str = ""
    max_tokens: int = 384
    temperature: float = 0.3
    top_p: float = 0.9


def _insufficient_response(err: credits.InsufficientBalance) -> JSONResponse:
    return JSONResponse(
        status_code=402,
        content={"error": "insufficient_balance", "detail": "Insufficient BATCH credit — top up BATCH to continue",
                 "balance": err.balance, "needed": err.needed,
                 "deposit": credits.summary("account", "_")["deposit"]},
    )


def register_routes(app: Any) -> None:
    import tracker

    # static pages
    @app.get("/chat")
    def chat_page():
        path = os.path.join(os.path.dirname(__file__), "static", "chat.html")
        if os.path.exists(path):
            return FileResponse(path)
        raise HTTPException(status_code=404, detail="chat page not installed")

    @app.get("/link")
    def link_page():
        path = os.path.join(os.path.dirname(__file__), "static", "link.html")
        if os.path.exists(path):
            return FileResponse(path)
        raise HTTPException(status_code=404, detail="link page not installed")

    @app.get("/api/chat/config")
    def chat_config():
        t = credits.tariff()
        return {
            "service": "batchdaddy-chat",
            "version": os.environ.get("BATCHDADDY_VERSION", "0.7.0"),
            "sso_url": sso_url(),
            "website_url": os.environ.get("BATCH_WEBSITE_URL", "https://cocoio.cc"),
            "chat_url": f"{_public_url()}/chat",
            "deposit": credits.summary("account", "_")["deposit"],
            "tariff": t,
            "max_turn_tokens": MAX_TURN_TOKENS,
            "default_model": "qwen3.5-0.8b",
        }

    @app.get("/api/chat/tariff")
    def chat_tariff_get():
        return credits.tariff()

    @app.put("/api/chat/tariff")
    def chat_tariff_put(request: Request, payload: dict = Body(...)):
        tracker._admin(request)
        try:
            return credits.set_tariff(payload)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc))

    # ── sessions ──
    @app.post("/api/chat/session")
    def chat_session(data: SessionIn, request: Request, response: Response):
        try:
            payload = accounts.verify_account_token(data.account_token)
        except ValueError as exc:
            raise HTTPException(status_code=401, detail=str(exc))
        with tracker.connect() as c:
            acc = _account_row(c, payload["account_id"])
            if not acc:
                raise HTTPException(status_code=403, detail="CoCo account is not linked to BatchDaddy yet")
            accd = dict(acc)
            bal = credits.balance(c, "account", accd["account_id"])
        token = sign_session(accd["account_id"])
        proto = (request.headers.get("x-forwarded-proto") or request.url.scheme or "").lower()
        response.set_cookie(SESSION_COOKIE, token, max_age=SESSION_TTL, httponly=True,
                            secure=proto.startswith("https"), samesite="lax", path="/")
        return {
            "ok": True,
            "account": _public_account(accd),
            "account_id": accd["account_id"],
            "balance": round(bal, 2),
            "expires_in": SESSION_TTL,
            "tariff": credits.tariff(),
            "deposit": credits.summary("account", accd["account_id"])["deposit"],
        }

    @app.post("/api/chat/session/logout")
    def chat_logout(response: Response):
        response.delete_cookie(SESSION_COOKIE, path="/")
        return {"ok": True}

    @app.get("/api/chat/me")
    def chat_me(request: Request, company_slug: str = ""):
        ident = identity_from_request(request, company_slug, allow_admin=bool(company_slug))
        out = {
            "owner_type": ident["owner_type"],
            "owner_id": ident["owner_id"],
            "account": _public_account(ident["account"]) if ident.get("account") else None,
            "company_slug": ident.get("company_slug") or "",
            "is_admin": bool(ident.get("is_admin")),
            "tariff": credits.tariff(),
            "credit": _balance_info(ident),
        }
        return out

    # ── conversations ──
    @app.get("/api/chat/conversations")
    def api_conversations(request: Request, company_slug: str = ""):
        ident = identity_from_request(request, company_slug, allow_admin=bool(company_slug))
        return list_conversations(ident)

    @app.post("/api/chat/conversations")
    def api_create_conversation(request: Request, data: ConversationIn):
        ident = identity_from_request(request, data.company_slug, allow_admin=bool(data.company_slug))
        return create_conversation(ident, data.model_dump())

    @app.get("/api/chat/conversations/{conv_id}")
    def api_get_conversation(request: Request, conv_id: str, company_slug: str = ""):
        ident = identity_from_request(request, company_slug, allow_admin=bool(company_slug))
        return get_conversation(ident, conv_id)

    @app.delete("/api/chat/conversations/{conv_id}")
    def api_delete_conversation(request: Request, conv_id: str, company_slug: str = ""):
        ident = identity_from_request(request, company_slug, allow_admin=bool(company_slug))
        return delete_conversation(ident, conv_id)

    @app.post("/api/chat/turns")
    def api_create_turn(request: Request, data: TurnIn):
        ident = identity_from_request(request, data.company_slug, allow_admin=bool(data.company_slug))
        try:
            return create_turn(ident, data.model_dump(), conv_id=data.conversation_id)
        except InsufficientCredit as exc:
            return _insufficient_response(exc.err)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc))

    @app.post("/api/chat/conversations/{conv_id}/turns")
    def api_create_conv_turn(request: Request, conv_id: str, data: TurnIn):
        ident = identity_from_request(request, data.company_slug, allow_admin=bool(data.company_slug))
        try:
            return create_turn(ident, data.model_dump(), conv_id=conv_id)
        except InsufficientCredit as exc:
            return _insufficient_response(exc.err)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc))

    @app.get("/api/chat/turns/{message_id}")
    def api_get_turn(request: Request, message_id: str, wait: float = 0, company_slug: str = ""):
        ident = identity_from_request(request, company_slug, allow_admin=bool(company_slug))
        return get_turn(ident, message_id, wait_s=wait)

    @app.post("/api/chat/turns/{message_id}/cancel")
    def api_cancel_turn(request: Request, message_id: str, company_slug: str = ""):
        ident = identity_from_request(request, company_slug, allow_admin=bool(company_slug))
        return cancel_turn(ident, message_id)

    # ── device link ──
    @app.post("/api/chat/link/start")
    def api_link_start():
        return link_start()

    @app.get("/api/chat/link/{code}")
    def api_link_poll(code: str, poll_secret: str = ""):
        return link_poll(code, poll_secret)

    @app.post("/api/chat/link/{code}/approve")
    def api_link_approve(request: Request, code: str):
        ident = identity_from_request(request)
        return link_approve(ident, code)

    # ── credits ──
    @app.get("/api/credits/balance")
    def api_credits_balance(request: Request, company_slug: str = ""):
        ident = identity_from_request(request, company_slug, allow_admin=bool(company_slug))
        out = _balance_info(ident)
        out["tariff"] = credits.tariff()
        return out

    @app.get("/api/credits/ledger")
    def api_credits_ledger(request: Request, company_slug: str = "", limit: int = 100):
        ident = identity_from_request(request, company_slug, allow_admin=bool(company_slug))
        return credits.ledger(ident["owner_type"], ident["owner_id"], limit)

    @app.post("/api/credits/deposit")
    def api_credits_deposit(request: Request, payload: dict = Body(...)):
        service = request.headers.get("x-service-token") or ""
        if not (accounts.check_service_token(service) or tracker._is_admin(request)):
            raise HTTPException(status_code=403, detail="Service token or admin token required")
        try:
            amount = credits.q(payload.get("amount"))
            tx_hash = str(payload.get("tx_hash") or "").strip()
            block = str(payload.get("block") or "")
            note = str(payload.get("note") or "")
            if payload.get("from_address") and not payload.get("owner_id"):
                return credits.deposit_from_address(str(payload["from_address"]), amount, tx_hash, block=block, note=note)
            owner_type = str(payload.get("owner_type") or "account")
            owner_id = str(payload.get("owner_id") or "").strip()
            if not owner_id:
                raise ValueError("owner_id or from_address required")
            kind = "admin" if payload.get("kind") == "admin" and not tx_hash else "deposit"
            return credits.deposit(owner_type, owner_id, amount, tx_hash=tx_hash, block=block, note=note, kind=kind)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc))
