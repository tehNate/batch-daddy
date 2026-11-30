#!/usr/bin/env python3
"""
End-to-end smoke test for a BatchDaddy tracker.

    python3 scripts/smoke-test.py \
      --tracker http://127.0.0.1:8001 \
      --address 5DcpbXN79cnkgjJjLmp7JxPKmBmabhBKDpYKBb1XdT1Yt6S7 \
      --admin-token "$BATCHDADDY_ADMIN_TOKEN"

Registers a throwaway worker, sends a heartbeat, creates one job, pulls and
completes one task, and prints the resulting usage/reward. It never executes a
payout. Run it against 127.0.0.1 on the tracker host for a private check, or through the
public vhost once HTTPS is live.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import time
import urllib.error
import urllib.request
import uuid


def call(base: str, method: str, path: str, body=None, admin: str = ""):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(base + path, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    if admin:
        req.add_header("X-Admin-Token", admin)
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            raw = resp.read()
            return resp.status, json.loads(raw or b"{}")
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            payload = json.loads(raw or b"{}")
        except json.JSONDecodeError:
            payload = {"detail": raw.decode(errors="replace")}
        return exc.code, payload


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


def _matmul_hash(m: int, n: int, k: int, seed: int) -> str:
    gen = _xorshift32(seed)
    a = [((v - 0x100000000) if v >= 0x80000000 else v) for v in (next(gen) for _ in range(m * k))]
    b = [((v - 0x100000000) if v >= 0x80000000 else v) for v in (next(gen) for _ in range(k * n))]
    out = [0] * (m * n)
    for i in range(m):
        for p in range(k):
            av = a[i * k + p]
            for j in range(n):
                out[i * n + j] = (out[i * n + j] + av * b[p * n + j]) & 0xFFFFFFFF
    raw = b"".join(v.to_bytes(4, "little") for v in out)
    return hashlib.sha256(raw).hexdigest()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--tracker", default="http://127.0.0.1:8001")
    ap.add_argument("--address", required=True, help="SS58 payout address (prefix 42)")
    ap.add_argument("--admin-token", default="", help="required to create the test job")
    ap.add_argument("--kat", action="store_true", help="run a verified MATMUL_I32 task")
    ap.add_argument("--m", type=int, default=8)
    ap.add_argument("--n", type=int, default=8)
    ap.add_argument("--k", type=int, default=8)
    ap.add_argument("--seed", type=int, default=1234)
    args = ap.parse_args()

    base = args.tracker.rstrip("/")
    device = "smoke-" + uuid.uuid4().hex
    secret = uuid.uuid4().hex

    status, reg = call(base, "POST", "/api/worker/register", {
        "device_id": device,
        "device_secret": secret,
        "device_name": "Smoke Test Phone",
        "npu": {
            "chipset": "Smoke NPU",
            "vendor": "test",
            "driver": "none",
            "api_level": "NNAPI 1.3",
            "compute_units": 1,
            "max_memory_mb": 512,
        },
        "battery_pct": 80,
        "charging": True,
        "android_version": "14",
        "payout_address": args.address,
    })
    if status != 200:
        print("register failed", status, reg)
        return 1
    worker_id, token = reg["worker_id"], reg["api_token"]
    print("registered", worker_id)

    time.sleep(1)
    status, hb = call(base, "POST", "/api/worker/heartbeat", {
        "worker_id": worker_id, "token": token, "battery_pct": 79,
        "charging": True, "status": "IDLE",
    })
    print("heartbeat", status, hb)
    if status != 200:
        return 1

    if args.admin_token:
        if args.kat:
            payload = {"m": args.m, "n": args.n, "k": args.k, "seed": args.seed}
            body = {
                "job_name": "smoke-kat",
                "job_type": "MATMUL_I32",
                "payload_b64": base64.b64encode(json.dumps(payload).encode()).decode(),
                "target_workers": 1,
                "priority": 50,
            }
        else:
            body = {
                "job_name": "smoke-test",
                "job_type": "CUSTOM_BINARY",
                "input_b64": base64.b64encode(b"batchdaddy-smoke").decode(),
                "target_workers": 1,
                "priority": 50,
            }
        status, job = call(base, "POST", "/api/jobs", body, admin=args.admin_token)
        print("job", status, job)
        if status != 200:
            return 1

        status, task = call(base, "POST", "/api/worker/next-task", {
            "worker_id": worker_id, "token": token,
        })
        print("task", status, task)
        if status != 200 or not task.get("task_id"):
            print("no task returned")
            return 1

        if args.kat:
            expected = _matmul_hash(args.m, args.n, args.k, args.seed)
            result_bytes = json.dumps({
                "sha256": expected, "m": args.m, "n": args.n, "k": args.k,
                "compute_ms": 1.0,
            }).encode()
        else:
            result_bytes = b"smoke-result"
        status, result = call(base, "POST", "/api/worker/result", {
            "worker_id": worker_id, "token": token,
            "job_id": task["job_id"], "task_id": task["task_id"],
            "data_b64": base64.b64encode(result_bytes).decode(),
            "compute_time_ms": 1.0,
        })
        print("result", status, result)
        if status != 200:
            return 1
        if args.kat and not result.get("verified"):
            print("KAT was not verified")
            return 1

    status, worker = call(base, "GET", "/api/workers/" + worker_id)
    print("worker", status, json.dumps(worker, indent=2))
    status, summary = call(base, "GET", "/api/tracker/summary")
    print("summary", status, json.dumps(summary, indent=2))
    return 0 if status == 200 else 1


if __name__ == "__main__":
    raise SystemExit(main())
