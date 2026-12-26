"""Company/tenant integration test.

Runs the real tracker functions against a temporary SQLite database. This is
the same flow the live tracker uses: create a company, join a worker, run a
company-scoped job, accrue a reward in the company's asset, prepare a payout,
confirm it, and prove tenant isolation.
"""
import os
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "cloud"))

ALICE = "5GrwvaEF5zXb26Fz9rcQpDWS57CtERHpNehXCPcNoHGKutQY"
BOB = "5FHneW46xGXgs5mUiveU4sbTyGBzmstUspZC92UhjJM694ty"

DB = str(Path(tempfile.mkdtemp(prefix="batchdaddy-test-")) / "tracker.db")
os.environ["BATCHDADDY_DB"] = DB
os.environ["BATCH_ASSET_ID"] = "1023"
os.environ["BATCH_TREASURY_ADDRESS"] = ALICE
os.environ["BATCHDADDY_ADMIN_TOKEN"] = "test-admin"

import company  # noqa: E402
import tracker  # noqa: E402
from tracker import JobIn, NPUIn, RegisterIn, ResultIn  # noqa: E402


def _reset_db():
    tracker.DB_PATH = DB
    for suffix in ("", "-wal", "-shm"):
        try:
            os.remove(DB + suffix)
        except FileNotFoundError:
            pass
    tracker.init_db()


def test_company_flow_and_tenant_isolation():
    _reset_db()

    made = company.create_company(company.CompanyIn(
        name="Acme Compute",
        slug="acme",
        asset_id=1200,
        treasury_address=ALICE,
        coin_symbol="ACME",
        coin_decimals=2,
        reward_task=0.5,
        daily_cap=10,
    ))
    assert made["company"]["slug"] == "acme"
    assert made["company"]["network"] == "dev"
    assert made["company"]["status"] == "active"
    assert made["admin_token"]
    assert "admin_token" not in str(company.list_companies())
    assert "admin_token_hash" not in str(company.list_companies())
    assert "admin_token" not in company.get_company("acme")

    worker = tracker.register_worker(RegisterIn(
        device_id="dev-1",
        device_secret="",
        device_name="test phone",
        npu=NPUIn(chipset="Test"),
        payout_address=BOB,
    ), require_secret=False)
    worker_id = worker["worker_id"]
    token = worker["api_token"]

    joined = company.join_company("acme", company.CompanyJoinIn(
        worker_id=worker_id,
        token=token,
        payout_address=BOB,
    ))
    assert joined["ok"] is True

    job = tracker.create_job(JobIn(
        job_name="acme-job",
        company_slug="acme",
        target_workers=1,
    ))
    task = tracker.next_task(worker_id, token)
    assert task is not None
    assert task["job_id"] == job["job_id"]

    result = tracker.complete_task(ResultIn(
        worker_id=worker_id,
        token=token,
        job_id=task["job_id"],
        task_id=task["task_id"],
        data_b64="",
        compute_time_ms=10,
    ))
    assert result["received"] is True

    with tracker.connect() as c:
        row = c.execute(
            "SELECT company_id, asset_id, amount, status FROM reward_ledger WHERE job_id=?",
            (job["job_id"],),
        ).fetchone()
    assert row is not None
    assert row["company_id"] == made["company"]["company_id"]
    assert row["asset_id"] == 1200
    assert row["amount"] == 0.5

    summary = company.summary("acme")
    assert summary["workers"] == 1
    assert summary["pending_company_coin"] == 0.5

    batch = company.prepare_payout("acme")
    assert batch["count"] == 1
    assert batch["asset_id"] == 1200
    assert batch["network"] == "dev"
    assert batch["total"] == 0.5
    with tracker.connect() as c:
        assert c.execute(
            "SELECT network FROM payouts WHERE payout_id=?", (batch["batch_id"],)
        ).fetchone()["network"] == "dev"

    confirmed = company.confirm_payout("acme", batch["batch_id"], company.CompanyPayoutConfirmIn(
        tx_hash="0xabc",
        signed_by=ALICE,
        results=[{"address": BOB, "tx_hash": "0xabc"}],
    ))
    assert confirmed["status"] == "paid"
    assert company.summary("acme")["paid_company_coin"] == 0.5

    # A worker that has not joined Beta must not receive Beta's job.
    company.create_company(company.CompanyIn(
        name="Beta Compute",
        slug="beta",
        asset_id=1201,
        treasury_address=ALICE,
        coin_symbol="BETA",
        coin_decimals=2,
    ))
    beta_job = tracker.create_job(JobIn(
        job_name="beta-job",
        company_slug="beta",
        target_workers=1,
    ))
    assert tracker.next_task(worker_id, token) is None, (
        "worker must not see a company it has not joined"
    )

    # The platform pool is always available to a registered worker.
    platform_job = tracker.create_job(JobIn(
        job_name="platform-job",
        target_workers=1,
    ))
    platform_task = tracker.next_task(worker_id, token)
    assert platform_task is not None
    assert platform_task["job_id"] == platform_job["job_id"]
    assert platform_task["job_id"] != beta_job["job_id"]


def test_mainnet_company_verification(monkeypatch):
    _reset_db()
    made = company.create_company(company.CompanyIn(
        name="Mainnet Compute",
        slug="mainnet-compute",
        asset_id=1300,
        treasury_address=ALICE,
        coin_symbol="MNET",
        coin_decimals=2,
        network="mainnet",
    ))
    assert made["company"]["network"] == "mainnet"
    assert made["company"]["status"] == "pending"

    monkeypatch.setattr(company, "_fetch_asset", lambda asset_id: {
        "assetId": 1300,
        "name": "Mainnet Compute",
        "symbol": "MNET",
        "decimals": 2,
        "owner": ALICE,
    })
    result = company.verify_company("mainnet-compute")
    assert result["ok"] is True
    assert result["status"] == "active"
    assert company.get_company("mainnet-compute")["status"] == "active"
    assert company.get_company("mainnet-compute")["verified_at"]

    bad = company.create_company(company.CompanyIn(
        name="Wrong Owner",
        slug="wrong-owner",
        asset_id=1301,
        treasury_address=ALICE,
        coin_symbol="BAD",
        coin_decimals=2,
        network="mainnet",
    ))
    assert bad["company"]["status"] == "pending"
    monkeypatch.setattr(company, "_fetch_asset", lambda asset_id: {
        "assetId": 1301,
        "symbol": "BAD",
        "decimals": 2,
        "owner": BOB,
    })
    rejected = company.verify_company("wrong-owner")
    assert rejected["ok"] is False
    row = company.get_company("wrong-owner")
    assert row["status"] == "pending"
    assert "owner" in row["verification_error"]
