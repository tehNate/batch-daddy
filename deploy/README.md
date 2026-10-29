# BatchDaddy deployment

These files mirror the live beta. The live copies are:

| File | Host | Live path |
|---|---|---|
| `nginx-batch.cocoio.cc.conf` | Public nginx host | `/etc/nginx/sites-available/batch.cocoio.cc` → `sites-enabled` |
| `batchdaddy-cloud.service` | Tracker host | `/etc/systemd/system/batchdaddy-cloud.service` |
| `batchdaddy.env.example` | Tracker host | `/etc/batchdaddy/batchdaddy.env` (real token, `600`) |
| `batchdaddy-chain.env.example` | Public nginx host | `/etc/batchdaddy/batchdaddy-chain.env` (real seed, `600`) |
| `batchdaddy-backup.cron` | Tracker + nginx hosts | root crontab |
| `batchdaddy.logrotate` | Tracker host | `/etc/logrotate.d/batchdaddy` |

The public hostname is `batch.cocoio.cc`. It is a **separate vhost**; do not edit
the existing `cocoio.cc` / `companycoin.org` vhosts.

## 1. Tracker on the tracker host

```bash
mkdir -p /opt/batchdaddy/downloads /opt/batchdaddy/backups
cp deploy/batchdaddy.env.example /etc/batchdaddy/batchdaddy.env
chmod 600 /etc/batchdaddy/batchdaddy.env
# edit BATCHDADDY_ADMIN_TOKEN and the BATCH asset/treasury values
cp deploy/batchdaddy-cloud.service /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now batchdaddy-cloud
```

The service runs `/root/batch-daddy/cloud/main.py` with the project venv on
`:8001` (REST/dashboard) and `:50051` (gRPC relay). UFW keeps both private.

## 2. Public vhost on the public nginx host

```bash
cp deploy/nginx-batch.cocoio.cc.conf /etc/nginx/sites-available/batch.cocoio.cc
ln -sf /etc/nginx/sites-available/batch.cocoio.cc /etc/nginx/sites-enabled/batch.cocoio.cc
nginx -t && systemctl reload nginx
```

The vhost proxies to the tracker host on port 8001 and uses the shared sensitive-file deny snippet.

## 3. TLS

DNS for `batch.cocoio.cc` points at the public nginx host. Enable the certificate:

```bash
certbot --nginx -d batch.cocoio.cc --redirect
```

Verify:

```bash
curl -sS https://batch.cocoio.cc/api/health
```

## 4. Backups

Install the cron entries on the matching hosts:

```bash
crontab -e   # merge deploy/batchdaddy-backup.cron
```

- Tracker host: nightly SQLite backup, 14-day local retention.
- Public nginx host: off-box rsync at 04:17 UTC, 30-day retention in
  `/var/backups/batchdaddy-tracker/`.

Install the logrotate file:

```bash
cp deploy/batchdaddy.logrotate /etc/logrotate.d/batchdaddy
```

## 5. Payouts

Platform BATCH (public nginx host):

```bash
export NODE_PATH=/path/to/website/node_modules
node chain/create-batch-coin.js      # idempotent; BATCH asset 1023
node chain/batchdaddy-payout.js      # prepare + pay + confirm
```

Company payout (company host or the public nginx host with the company's key file):

```bash
BATCHDADDY_URL=https://batch.cocoio.cc \
COMPANY_SLUG=acme COMPANY_TOKEN=... \
COCO_RPC=wss://companycoin.org/ws ASSET_ID=1200 ASSET_DECIMALS=2 \
COMPANY_SEED_FILE=/path/to/company.seed \
node chain/company-payout-agent.js
```

No automatic payout cron is enabled. Payout batches are reviewed manually.

## 6. Smoke test

```bash
python3 scripts/smoke-test.py \
  --tracker https://batch.cocoio.cc \
  --address 5GrwvaEF5zXb26Fz9rcQpDWS57CtERHpNehXCPcNoHGKutQY \
  --admin-token "$BATCHDADDY_ADMIN_TOKEN"
```

The Android worker is distributed from the
[NPU King releases](https://github.com/tehNate/npu-king/releases), not from this
repo.
