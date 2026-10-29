#!/bin/sh
set -e
mkdir -p /opt/batchdaddy/backups
python3 - <<"PY"
import datetime, os, sqlite3
src = "/opt/batchdaddy/tracker.db"
if os.path.exists(src):
    dst = f"/opt/batchdaddy/backups/tracker-{datetime.datetime.now(datetime.UTC):%Y%m%d}.db"
    s = sqlite3.connect(src)
    d = sqlite3.connect(dst)
    s.backup(d)
    d.close(); s.close()
    os.chmod(dst, 0o600)
PY
find /opt/batchdaddy/backups -name "tracker-*.db" -mtime +14 -delete
