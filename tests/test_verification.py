"""Verification and payout-item tests for the tracker."""
import base64
import json
import os
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "cloud"))

ALICE = "5GrwvaEF5zXb26Fz9rcQpDWS57CtERHpNehXCPcNoHGKutQY"
BOB = "5FHneW46xGXgs5mUiveU4sbTyGBzmstUspZC92UhjJM694ty"

DB = str(Path(tempfile.mkdtemp(prefix="batchdaddy-verify-")) / "tracker.db")
os.environ.setdefault("BATCHDADDY_DB", DB)
os.environ.setdefault("BATCH_ASSET_ID", "1023")
os.environ.setdefault("BATCH_TREASURY_ADDRESS", ALICE)
os.environ.setdefault("BATCHDADDY_ADMIN_TOKEN", "test-admin")

import company  # noqa: E402
import tracker  # noqa: E402
from tracker import JobIn, NPUIn, RegisterIn, ResultIn  # noqa: E402


def _reset():
    tracker.DB_PATH = DB
    for suffix in ("", "-wal", "-shm"):
        try:
            os.remove(DB + suffix)
        except FileNotFoundError:
            pass
    tracker.init_db()


def _b64(obj) -> str:
    return base64.b64encode(json.dumps(obj).encode()).decode()


def _worker(device, address):
    w = tracker.register_worker(RegisterIn(
        device_id=device,
        device_secret="",
        device_name=device,
        npu=NPUIn(chipset="test"),
        payout_address=address,
    ), require_secret=False)
    return w["worker_id"], w["api_token"]


def test_matmul_known_vector():
    expected, m, n, k = tracker._matmul_i32_hash({"m": 8, "n": 8, "k": 8, "seed": 1234})
    assert (m, n, k) == (8, 8, 8)
    assert expected == "85fcdc39515470ab8c0a78718344741e7b2f0a4ce99a365931fa1c5f51fe3bb3"


def test_matmul_task_verifies_and_rewards():
    _reset()
    wid, token = _worker("kat-ok", BOB)
    payload = _b64({"m": 8, "n": 8, "k": 8, "seed": 1234})
    job = tracker.create_job(JobIn(
        job_name="kat", job_type="MATMUL_I32", payload_b64=payload, target_workers=1,
    ))
    task = tracker.next_task(wid, token)
    assert task["job_type"] == "MATMUL_I32"
    expected = tracker._matmul_i32_hash({"m": 8, "n": 8, "k": 8, "seed": 1234})[0]
    result = tracker.complete_task(ResultIn(
        worker_id=wid, token=token, job_id=task["job_id"], task_id=task["task_id"],
        data_b64=_b64({"sha256": expected, "m": 8, "n": 8, "k": 8, "compute_ms": 4}),
        compute_time_ms=4,
    ))
    assert result["verified"] is True
    with tracker.connect() as c:
        row = c.execute("SELECT status, verified, result_sha256 FROM tasks WHERE task_id=?", (task["task_id"],)).fetchone()
        reward = c.execute("SELECT COUNT(*) AS n FROM reward_ledger WHERE task_id=?", (task["task_id"],)).fetchone()["n"]
    assert row["status"] == "DONE"
    assert row["verified"] == 1
    assert row["result_sha256"] == expected
    assert reward == 1


def test_matmul_bad_hash_is_rejected():
    _reset()
    wid, token = _worker("kat-bad", BOB)
    payload = _b64({"m": 8, "n": 8, "k": 8, "seed": 1234})
    tracker.create_job(JobIn(job_name="kat", job_type="MATMUL_I32", payload_b64=payload, target_workers=1))
    task = tracker.next_task(wid, token)
    result = tracker.complete_task(ResultIn(
        worker_id=wid, token=token, job_id=task["job_id"], task_id=task["task_id"],
        data_b64=_b64({"sha256": "00" * 32, "m": 8, "n": 8, "k": 8}),
        compute_time_ms=4,
    ))
    assert result["verified"] is False
    with tracker.connect() as c:
        row = c.execute("SELECT status, verified, verification_error FROM tasks WHERE task_id=?", (task["task_id"],)).fetchone()
        reward = c.execute("SELECT COUNT(*) AS n FROM reward_ledger WHERE task_id=?", (task["task_id"],)).fetchone()["n"]
    assert row["status"] == "FAILED"
    assert row["verified"] == 0
    assert "mismatch" in row["verification_error"]
    assert reward == 0


def test_company_payout_items_partial_then_paid():
    _reset()
    made = company.create_company(company.CompanyIn(
        name="Items Co", slug="items", asset_id=1011, treasury_address=ALICE,
        coin_symbol="BATCH", coin_decimals=2, reward_task=1.0, daily_cap=10,
    ))
    assert made["admin_token"]
    for dev, addr in (("w1", BOB), ("w2", ALICE)):
        wid, token = _worker(dev, addr)
        company.join_company("items", company.CompanyJoinIn(
            worker_id=wid, token=token, payout_address=addr,
        ))
    job = tracker.create_job(JobIn(
        job_name="items-job", company_slug="items", target_workers=2,
    ))
    for i in range(2):
        wid, token = _worker(f"claim-{i}", BOB if i == 0 else ALICE)
        # ensure this worker is a member
        company.join_company("items", company.CompanyJoinIn(
            worker_id=wid, token=token, payout_address=BOB if i == 0 else ALICE,
        ))
        task = tracker.next_task(wid, token)
        tracker.complete_task(ResultIn(
            worker_id=wid, token=token, job_id=task["job_id"], task_id=task["task_id"],
            data_b64=_b64({"ok": True}), compute_time_ms=1,
        ))
    batch = company.prepare_payout("items")
    assert batch["count"] == 2
    with tracker.connect() as c:
        items = c.execute("SELECT address, status FROM payout_items WHERE payout_id=?", (batch["batch_id"],)).fetchall()
    assert len(items) == 2
    assert {r["status"] for r in items} == {"prepared"}

    addresses = [p["address"] for p in batch["payments"]]
    first = company.confirm_payout("items", batch["batch_id"], company.CompanyPayoutConfirmIn(
        tx_hash="0xfirst", signed_by=ALICE,
        results=[{"address": addresses[0], "tx_hash": "0xfirst"}],
    ))
    assert first["status"] == "partial"
    assert first["remaining"] == 1

    second = company.confirm_payout("items", batch["batch_id"], company.CompanyPayoutConfirmIn(
        tx_hash="0xsecond", signed_by=ALICE,
        results=[{"address": addresses[1], "tx_hash": "0xsecond"}],
    ))
    assert second["status"] == "paid"
    assert second["remaining"] == 0
    assert company.summary("items")["paid_company_coin"] == 2.0
