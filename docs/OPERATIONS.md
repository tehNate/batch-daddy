# BatchDaddy operations

This is the runbook for the live beta. It assumes the following host roles:

| Host | Role |
|---|---|
| Tracker host | Tracker service + SQLite |
| Public nginx host | Public nginx vhost, platform/company payout agents |
| Website host | Website; not part of the tracker |

## Service

```bash
systemctl status batchdaddy-cloud
systemctl restart batchdaddy-cloud
journalctl -u batchdaddy-cloud -n 100 --no-pager
tail -f /var/log/batchdaddy-cloud.log
```

The service runs `cloud/main.py` with the project venv. It listens on `:8001`
(REST/dashboard) and `:50051` (gRPC). UFW keeps both private; the public path is
the public nginx vhost.

## Configuration

`/etc/batchdaddy/batchdaddy.env` (mode `600`, never committed):

| Variable | Purpose |
|---|---|
| `BATCHDADDY_DB` | SQLite path (`/opt/batchdaddy/tracker.db`) |
| `BATCHDADDY_ADMIN_TOKEN` | Platform admin token |
| `BATCH_ASSET_ID` | Platform BATCH asset ID (`1023` on dev) |
| `BATCH_TREASURY_ADDRESS` | Platform BATCH treasury SS58 |
| `BATCH_REWARD_UPTIME_PER_HOUR` | Uptime reward rate |
| `BATCH_REWARD_TASK` | Per-task reward |
| `BATCH_DAILY_CAP` | Per-worker daily cap |

`/etc/batchdaddy/batchdaddy-chain.env` (mode `600`, on the payout host) holds the
platform treasury seed. It is never copied to the tracker or the phone.

## Database

```bash
sqlite3 /opt/batchdaddy/tracker.db '.tables'
sqlite3 /opt/batchdaddy/tracker.db 'SELECT COUNT(*) FROM workers;'
sqlite3 /opt/batchdaddy/tracker.db 'SELECT slug, asset_id, status FROM companies;'
```

Backups:

- Tracker host: `/opt/batchdaddy/backup-db.sh` runs daily at 03:17 UTC and writes
  `/opt/batchdaddy/backups/tracker-YYYYMMDD.db` (mode `600`, 14 days).
- Public nginx host: pulls the backups at 04:17 UTC to `/var/backups/batchdaddy-tracker/`
  and keeps 30 days.
- Take a manual backup before any schema or payout change:

```bash
/opt/batchdaddy/backup-db.sh
```

The repo copy of the backup script is `scripts/backup-db.sh`.

## Logs

- Tracker: `/var/log/batchdaddy-cloud.log`
- Logrotate: `/etc/logrotate.d/batchdaddy` (weekly, 4 rotations, compress)
- nginx: `/var/log/nginx/access.log`, `/var/log/nginx/error.log`

## TLS

`batch.cocoio.cc` resolves to the public nginx host. Enable or renew the certificate with:

```bash
certbot --nginx -d batch.cocoio.cc --redirect
```

Verify:

```bash
curl -sS https://batch.cocoio.cc/api/health
curl -sSI https://batch.cocoio.cc/ | head
```

Do not send worker tokens or payout addresses over plain HTTP. The app defaults
to HTTPS and warns on `http://`.

## Smoke test

```bash
python3 scripts/smoke-test.py \
  --tracker https://batch.cocoio.cc \
  --address 5GrwvaEF5zXb26Fz9rcQpDWS57CtERHpNehXCPcNoHGKutQY \
  --admin-token "$BATCHDADDY_ADMIN_TOKEN"
```

The script registers a throwaway worker, sends a heartbeat, creates one test
job, and completes one task. It does not execute a payout. Use a test payout
address.

## Platform BATCH payout

```bash
export NODE_PATH=/path/to/website/node_modules
node chain/create-batch-coin.js      # idempotent; BATCH asset 1023
node chain/batchdaddy-payout.js      # prepare + pay + confirm
```

Payouts are reviewed manually; there is no automatic payout cron. The platform
treasury key is read from `/etc/batchdaddy/batchdaddy-chain.env`.

## Company payout

1. Company calls `POST /api/companies/{slug}/payouts/prepare` with its bearer
   token, or the operator runs the agent.
2. The agent signs one transfer per payout address with the company's key.
3. The agent calls `confirm` with the tx hashes.
4. Verify the batch and tx links in the dashboard and on the explorer.

```bash
BATCHDADDY_URL=https://batch.cocoio.cc \
COMPANY_SLUG=acme \
COMPANY_TOKEN=... \
COCO_RPC=wss://companycoin.org/ws \
ASSET_ID=1200 \
ASSET_DECIMALS=2 \
COMPANY_SEED_FILE=/path/to/company.seed \
node chain/company-payout-agent.js
```

## Migration

The additive SQL migration is
`docs/sql/batchdaddy_companies.sql.example`. Apply it only after a backup:

```bash
/opt/batchdaddy/backup-db.sh
sqlite3 /opt/batchdaddy/tracker.db < docs/sql/batchdaddy_companies.sql.example
```

The live tracker already has the company tables. The SQL file is the reference
for a clean install.

## Incident checklist

- **Tracker down:** `systemctl status batchdaddy-cloud`; check disk, DB lock, and
  the log. Restart is safe; SQLite uses WAL.
- **DB corrupt:** stop the service, restore the latest backup, restart, then
  reconcile missing rewards from `usage_daily`/`reward_ledger`.
- **Leaked admin token:** rotate `BATCHDADDY_ADMIN_TOKEN`, restart, audit
  `POST /api/companies` and platform job creation.
- **Leaked company token:** delete/rotate the company row's token hash and issue
  a new token; the old token stops working immediately.
- **Leaked treasury key:** stop payouts, move the remaining asset balance, rotate
  the treasury account, update the env file, and re-run `create-batch-coin.js`
  only if the asset itself must be reissued.
- **Worker token leak:** `DELETE`/rotate is not implemented; clear the worker's
  `api_token` and force re-registration, or remove the worker row after
  reconciling its rewards.
