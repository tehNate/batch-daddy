#!/usr/bin/env python3
"""
BatchDaddy REST CLI.

Works against the live tracker (default https://batch.cocoio.cc) and the local
tracker. No gRPC dependency.

Examples:
  bdcli summary
  bdcli workers
  bdcli kat --m 8 --n 8 --k 8 --seed 1234 --wait
  bdcli submit --name demo --type MATMUL_I32 --workers 3 --wait
  bdcli results <job_id>
  bdcli prepare-payout --company batchdaddy-mainnet
"""
from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

DEFAULT_TRACKER = os.environ.get("BATCHDADDY_TRACKER_URL", "https://batch.cocoio.cc")
DEFAULT_ADMIN = os.environ.get("BATCHDADDY_ADMIN_TOKEN", "")
DEFAULT_COMPANY = os.environ.get("COMPANY_SLUG", "")
DEFAULT_COMPANY_TOKEN = os.environ.get("COMPANY_TOKEN", "")


class ApiError(RuntimeError):
    pass


def http_json(method: str, path: str, body=None, headers=None, timeout=30, tracker=DEFAULT_TRACKER):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(tracker.rstrip("/") + path, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            return json.loads(raw or b"{}")
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            payload = json.loads(raw or b"{}")
        except json.JSONDecodeError:
            payload = {"detail": raw.decode(errors="replace")}
        raise ApiError(f"{exc.code}: {payload.get('detail') or payload}") from exc
    except urllib.error.URLError as exc:
        raise ApiError(f"connection failed: {exc.reason}") from exc


def emit(args, payload):
    if args.json:
        print(json.dumps(payload, indent=2))
        return
    if isinstance(payload, dict):
        for k, v in payload.items():
            if isinstance(v, (dict, list)):
                print(f"{k}: {json.dumps(v, indent=2)}")
            else:
                print(f"{k}: {v}")
    else:
        print(json.dumps(payload, indent=2))


def admin_headers(args):
    if not args.admin_token:
        raise SystemExit("admin token required: pass --admin-token or set BATCHDADDY_ADMIN_TOKEN")
    return {"X-Admin-Token": args.admin_token}


def company_headers(args):
    if not args.company_token:
        raise SystemExit("company token required: pass --company-token or set COMPANY_TOKEN")
    return {"Authorization": "Bearer " + args.company_token}


def cmd_health(args):
    emit(args, http_json("GET", "/api/health", tracker=args.tracker))


def cmd_summary(args):
    emit(args, http_json("GET", "/api/tracker/summary", tracker=args.tracker))


def cmd_workers(args):
    data = http_json("GET", "/api/workers", tracker=args.tracker)
    workers = data.get("workers", [])
    if args.json:
        print(json.dumps(data, indent=2))
        return
    if not workers:
        print("no workers")
        return
    print(f"{'WORKER':<10} {'DEVICE':<24} {'CHIPSET':<20} {'STATUS':<9} {'BAT':>4} {'PENDING':>8}  PAYOUT")
    for w in workers:
        print(f"{w.get('worker_id',''):<10} {str(w.get('device_name',''))[:23]:<24} "
              f"{str(w.get('chipset',''))[:19]:<20} {('online' if w.get('online') else 'offline'):<9} "
              f"{float(w.get('battery_pct') or 0):>3.0f}% {float(w.get('pending_batch') or 0):>8.4f}  "
              f"{w.get('payout_address') or '-'}")


def cmd_jobs(args):
    data = http_json("GET", f"/api/jobs?limit={args.limit}", tracker=args.tracker)
    jobs = data.get("jobs", [])
    if args.json:
        print(json.dumps(data, indent=2))
        return
    if not jobs:
        print("no jobs")
        return
    print(f"{'JOB':<14} {'NAME':<24} {'TYPE':<16} {'STATE':<12} {'DONE':>5} {'FAIL':>5} {'TOTAL':>5}")
    for j in jobs:
        print(f"{j.get('job_id',''):<14} {str(j.get('name',''))[:23]:<24} "
              f"{str(j.get('job_type',''))[:15]:<16} {str(j.get('state','')):<12} "
              f"{int(j.get('completed') or 0):>5} {int(j.get('failed') or 0):>5} {int(j.get('total_tasks') or 0):>5}")


def cmd_job(args):
    emit(args, http_json("GET", f"/api/jobs/{urllib.parse.quote(args.job_id)}", tracker=args.tracker))


def cmd_results(args):
    path = f"/api/jobs/{urllib.parse.quote(args.job_id)}/results"
    if args.data:
        path += "?include_data=1"
    data = http_json("GET", path, headers=admin_headers(args), tracker=args.tracker)
    tasks = data.get("tasks", [])
    if args.json:
        print(json.dumps(data, indent=2))
        return
    for t in tasks:
        print(f"{t.get('task_id')}  {t.get('status')}  verified={t.get('verified')}  "
              f"sha256={t.get('result_sha256') or '-'}  bytes={t.get('result_bytes') or 0}")
        if t.get("verification_error"):
            print(f"  error: {t['verification_error']}")
        if args.data and t.get("result_b64"):
            print("  data:", t["result_b64"])


def build_payload(args):
    if args.payload:
        if args.payload.startswith("@"):
            return json.load(open(args.payload[1:]))
        return json.loads(args.payload)
    if args.type == "MATMUL_I32":
        return {"m": args.m, "n": args.n, "k": args.k, "seed": args.seed}
    return {}


def cmd_submit(args):
    payload = build_payload(args)
    payload_b64 = base64.b64encode(json.dumps(payload).encode()).decode() if payload else ""
    input_b64 = ""
    if args.input:
        with open(args.input, "rb") as f:
            input_b64 = base64.b64encode(f.read()).decode()
    body = {
        "job_name": args.name,
        "job_type": args.type,
        "company_slug": args.company or "",
        "input_b64": input_b64,
        "payload_b64": payload_b64,
        "target_workers": args.workers,
        "priority": args.priority,
    }
    job = http_json("POST", "/api/jobs", body, headers=admin_headers(args), tracker=args.tracker)
    if args.json:
        print(json.dumps(job, indent=2))
    else:
        print(f"job {job.get('job_id')} accepted, tasks={job.get('total_tasks')}")
    if args.wait:
        wait_for_job(args, job.get("job_id"))


def wait_for_job(args, job_id):
    deadline = time.time() + args.timeout
    while time.time() < deadline:
        job = http_json("GET", f"/api/jobs/{urllib.parse.quote(job_id)}", tracker=args.tracker)
        state = job.get("state")
        if state in ("COMPLETE", "FAILED"):
            if not args.json:
                print(f"job {job_id} {state} ({job.get('completed')}/{job.get('total_tasks')})")
            cmd_results(argparse.Namespace(
                json=args.json, job_id=job_id, data=False, admin_token=args.admin_token,
                tracker=args.tracker,
            ))
            return job
        time.sleep(2)
    raise SystemExit(f"job {job_id} did not finish within {args.timeout}s")


def cmd_kat(args):
    args.type = "MATMUL_I32"
    args.payload = ""
    args.input = None
    args.name = args.name or f"kat-{args.m}x{args.n}x{args.k}-{args.seed}"
    cmd_submit(args)


def cmd_rewards(args):
    path = "/api/tracker/rewards"
    if args.worker:
        path += "?worker_id=" + urllib.parse.quote(args.worker)
    data = http_json("GET", path, tracker=args.tracker)
    if args.json:
        print(json.dumps(data, indent=2))
        return
    for r in data.get("rows", []):
        print(f"{r.get('worker_id'):<10} {r.get('payout_address') or '-':<48} "
              f"{r.get('kind'):<6} {r.get('status'):<9} {r.get('amount')}")


def cmd_payouts(args):
    data = http_json("GET", "/api/tracker/payouts", tracker=args.tracker)
    if args.json:
        print(json.dumps(data, indent=2))
        return
    for p in data.get("payouts", []):
        print(f"{p.get('payout_id')}  {p.get('status'):<9}  total={p.get('total')}  "
              f"count={p.get('count')}  company={p.get('company_id') or '-'}  tx={p.get('tx_hash') or '-'}")


def cmd_payout(args):
    emit(args, http_json("GET", f"/api/tracker/payouts/{urllib.parse.quote(args.batch_id)}", tracker=args.tracker))


def cmd_prepare(args):
    if args.company:
        headers = company_headers(args)
        path = f"/api/companies/{urllib.parse.quote(args.company)}/payouts/prepare"
        body = {}
    else:
        headers = admin_headers(args)
        path = "/api/tracker/payouts/prepare"
        body = {}
    emit(args, http_json("POST", path, body, headers=headers, tracker=args.tracker))


def cmd_cancel(args):
    emit(args, http_json("POST", f"/api/tracker/payouts/{urllib.parse.quote(args.batch_id)}/cancel",
                         {}, headers=admin_headers(args), tracker=args.tracker))


def cmd_version(args):
    print("bdcli 0.4.0 (REST)")


def add_common(p):
    p.add_argument("--tracker", default=DEFAULT_TRACKER)
    p.add_argument("--admin-token", default=DEFAULT_ADMIN)
    p.add_argument("--company", default=DEFAULT_COMPANY)
    p.add_argument("--company-token", default=DEFAULT_COMPANY_TOKEN)
    p.add_argument("--json", action="store_true")


def main(argv=None):
    parser = argparse.ArgumentParser(prog="bdcli", description="BatchDaddy REST CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    for name, fn in [
        ("health", cmd_health), ("summary", cmd_summary), ("workers", cmd_workers),
        ("jobs", cmd_jobs), ("rewards", cmd_rewards), ("payouts", cmd_payouts),
        ("version", cmd_version),
    ]:
        p = sub.add_parser(name)
        add_common(p)
        if name == "jobs":
            p.add_argument("--limit", type=int, default=50)
        if name == "rewards":
            p.add_argument("--worker", default="")
        p.set_defaults(func=fn)

    p = sub.add_parser("job"); add_common(p); p.add_argument("job_id"); p.set_defaults(func=cmd_job)
    p = sub.add_parser("results"); add_common(p); p.add_argument("job_id"); p.add_argument("--data", action="store_true"); p.set_defaults(func=cmd_results)
    p = sub.add_parser("payout"); add_common(p); p.add_argument("batch_id"); p.set_defaults(func=cmd_payout)

    p = sub.add_parser("submit"); add_common(p)
    p.add_argument("--name", required=True)
    p.add_argument("--type", default="MATMUL_I32", choices=["MATMUL_I32", "CUSTOM_BINARY", "INFERENCE", "TENSOR_MATMUL"])
    p.add_argument("--payload", default="", help="JSON string or @file")
    p.add_argument("--input", default="", help="input file")
    p.add_argument("--workers", type=int, default=1)
    p.add_argument("--priority", type=int, default=50)
    p.add_argument("--m", type=int, default=8)
    p.add_argument("--n", type=int, default=8)
    p.add_argument("--k", type=int, default=8)
    p.add_argument("--seed", type=int, default=1234)
    p.add_argument("--wait", action="store_true")
    p.add_argument("--timeout", type=int, default=120)
    p.set_defaults(func=cmd_submit)

    p = sub.add_parser("kat"); add_common(p)
    p.add_argument("--name", default="")
    p.add_argument("--m", type=int, default=8)
    p.add_argument("--n", type=int, default=8)
    p.add_argument("--k", type=int, default=8)
    p.add_argument("--seed", type=int, default=1234)
    p.add_argument("--workers", type=int, default=1)
    p.add_argument("--priority", type=int, default=50)
    p.add_argument("--wait", action="store_true")
    p.add_argument("--timeout", type=int, default=120)
    p.set_defaults(func=cmd_kat)

    p = sub.add_parser("prepare-payout"); add_common(p); p.set_defaults(func=cmd_prepare)
    p = sub.add_parser("cancel-payout"); add_common(p); p.add_argument("batch_id"); p.set_defaults(func=cmd_cancel)

    args = parser.parse_args(argv)
    try:
        args.func(args)
    except ApiError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
