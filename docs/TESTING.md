# BatchDaddy / NPU King testing guide

Two reward pools are live on the same tracker:

| Pool | Company slug | Asset | Chain | Use |
|---|---|---|---|---|
| Mainnet BATCH | `batchdaddy-mainnet` | **#1011** Batch/BATCH, 2 decimals | CoCo **mainnet** | Real test fleet |
| Platform dev BATCH | blank | #1023 Batch/BATCH, 2 decimals | CoCo **dev** | Legacy/dev tests |

The mainnet company pays **1 BATCH per verified task**, daily cap 10 BATCH.
The payout agent also funds 1.5 COCO to a new payout address for the
asset-account deposit.

> Mainnet companies are created `pending` and activate only after the public
> asset record matches the asset ID, owner/treasury, symbol, and decimals. Use
> the dashboard **Verify** button or `POST /api/companies/{slug}/verify` with
> the admin token. Dev pools activate immediately.

## 1. Install NPU King

Download the APK from the NPU King release (or the tracker `/downloads` link
once uploaded) and sideload it. The package is still `com.batchdaddy` so an
older 0.2.x/0.3.0 install upgrades in place.

## 2. Configure the phone

Open NPU King → **Connect**:

| Field | Value |
|---|---|
| Tracker URL | `https://batch.cocoio.cc` |
| Company pool | **`batchdaddy-mainnet`** for mainnet BATCH; blank for the dev platform pool |
| Payout address | Your SS58 address (prefix 42) |

Tap **Test** to check the tracker, then **Start worker**. The app registers,
heartbeats, and polls for tasks. The notification shows the worker ID and task
state.

> Use a payout address you control. The tracker never sees a private key. For a
> throwaway test, any valid SS58 address works; the BATCH/COCO are real mainnet
> assets even if the address is a test wallet.

## 3. Submit a compute job (operator)

On the operator host, from a checkout:

```bash
export BATCHDADDY_ADMIN_TOKEN="<tracker admin token>"

python3 desktop/bdcli/main.py kat \
  --m 64 --n 64 --k 64 --seed 1234 \
  --company batchdaddy-mainnet --workers 1 --wait
```

`--wait` polls the job and prints each task result. A correct `MATMUL_I32`
result shows `verified=1` and the server-computed SHA-256; a wrong result shows
`verified=0`, a `FAILED` task, and no reward.

Other job types:

```bash
# Custom binary / legacy
python3 desktop/bdcli/main.py submit \
  --name demo --type CUSTOM_BINARY --input ./payload.bin \
  --company batchdaddy-mainnet --workers 1

# TFLite/NNAPI inference (NPU King 0.5.0+)
python3 desktop/bdcli/main.py submit \
  --name mobilenet --type INFERENCE \
  --payload '{"model":"mobilenet_v1_0.25_224_quant","image":"test1","expected_top1":281}' \
  --company batchdaddy-mainnet --workers 1 --wait
```

Inspect results:

```bash
python3 desktop/bdcli/main.py results <job_id> \
  --admin-token "$BATCHDADDY_ADMIN_TOKEN"
```

## 4. Pay the workers

Prepare the batch first (this marks the company rewards `prepared`):

```bash
export COMPANY_TOKEN="<company admin token>"
python3 desktop/bdcli/main.py prepare-payout \
  --company batchdaddy-mainnet --company-token "$COMPANY_TOKEN"
# note the batch_id from the output
```

Dry run with the prepared batch (no chain transactions):

```bash
set -a; . /path/to/company-mainnet.env; set +a
export COCO_RPC="$BATCH_CHAIN_WS" ASSET_ID="$BATCH_ASSET_ID" \
  ASSET_DECIMALS="$BATCH_DECIMALS" COMPANY_SLUG="$COMPANY_SLUG" \
  COMPANY_TOKEN="$COMPANY_TOKEN" COMPANY_SEED_FILE="$BATCH_TREASURY_SEED_FILE" \
  FUNDER_SEED_FILE="$BATCH_FEES_SEED_FILE" NETWORK=mainnet
export BATCH_ID=<batch_id> CONFIRM=0
node chain/company-payout-agent.js
```

Pay:

```bash
BATCH_ID=<batch_id> CONFIRM=1 node chain/company-payout-agent.js
```

> Running the agent without `BATCH_ID` calls `prepare` itself. That is fine for
> a first run, but a "dry run" should use `BATCH_ID` so it does not prepare a
> second time.

The agent:

- refuses a non-mainnet RPC when `NETWORK=mainnet`;
- prepares the company batch;
- funds 1.5 COCO to recipients that need the asset-account deposit;
- transfers BATCH from the BatchDaddy treasury;
- stores per-recipient tx/block receipts in the tracker;
- confirms the batch only for the recipients that were paid.

Use `BATCH_ID=<id>` to retry a prepared or partial batch. Already-paid items are
skipped.

## 5. What “working” looks like

- Dashboard: worker online, job `COMPLETE`, reward row for the company.
- CLI: `results <job_id>` shows `verified=1`.
- Payout: batch `paid`, each recipient has a BATCH tx hash and block.
- On-chain: the recipient's BATCH balance increases by the reward.

## 6. Troubleshooting

| Symptom | Check |
|---|---|
| App shows `HTTP 403/404` | Worker token was rotated; stop/start the worker to re-register |
| App shows `HTTP 409` | Reinstall/identity mismatch; the app clears and re-registers |
| Worker online but no tasks | Wrong company slug; check `batchdaddy-mainnet` |
| Job stuck `PROCESSING` | Phone offline or task timeout; wait for requeue or submit again |
| `matmul hash mismatch` | The phone sent a wrong result; no reward. Update NPU King and retry |
| Payout says `nothing to pay` | No pending company rewards, or the previous batch already paid |
| Payout asset transfer fails | BatchDaddy BATCH balance or recipient COCO deposit; inspect the agent output |

## 7. Device matrix

| Device | SoC | Backend |
|---|---|---|
| Samsung Galaxy A55 | Exynos 1480 | NNAPI / CPU fallback |
| MediaTek Dimensity 6000/7000/8000/9000 | Dimensity | NNAPI / CPU fallback |
| Qualcomm high-end | Snapdragon 8 Gen 2/3 | NNAPI / CPU fallback |

The app reports `delegate=nnapi` only when the NNAPI delegate actually runs;
otherwise it reports `cpu`. Do not claim NPU use for a CPU fallback.

## 8. Safety

- No chain keys on phones or in the tracker.
- Mainnet BATCH is a real asset; payouts are real transactions. Test with small
  amounts and record tx hashes.
- The BatchDaddy seed controls the asset admin/issuer. Keep it on the server
  only as long as the payout agent needs it; back it up offline.
- The Taxes wallet is a reserve; move its seed offline.
