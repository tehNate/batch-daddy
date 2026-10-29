# Contributing

## Development setup

```bash
git clone https://github.com/tehNate/batch-daddy.git
cd batch-daddy
python3 -m venv .venv
. .venv/bin/activate
pip install -r cloud/requirements.txt -r requirements-dev.txt
```

## Tests

```bash
pytest -q
python -m compileall cloud desktop
```

The company test uses a temporary SQLite database and does not touch the live
tracker.

## Style

- Python: standard library + FastAPI/pydantic; keep the tracker importable as a
  module (`cloud/` is on `sys.path` in tests).
- SQL: additive migrations only. Never drop a live table or column.
- JavaScript (payout agents): CommonJS, explicit env validation, no secrets in
  logs.
- Dashboard: plain HTML/JS, no build step, escape user-controlled strings.

## Pull requests

1. Describe the behavior change and the tenant/security impact.
2. Add or update a test for tracker, company, or payout changes.
3. Run `pytest -q` and `python -m compileall cloud desktop`.
4. Do not commit `.env`, `*.db`, APKs, keystores, or real tokens.

## Scope

BatchDaddy owns the tracker, marketplace, payout accounting, and operations.
The Android worker lives in
[NPU King](https://github.com/tehNate/npu-king); do not add Android code here.
