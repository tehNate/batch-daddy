# Security policy

## Supported versions

The beta tracker is supported on the current `master` branch and the latest
`v0.3.x` release. Older betas are not supported.

## Reporting a vulnerability

Do not open a public issue for a secret leak, payout bug, or authentication
bypass. Report it privately to the maintainers:

- Email: `security@cocoio.cc`
- Include: affected version/commit, reproduction steps, impact, and whether any
  key or token was exposed.

We will acknowledge within 72 hours and coordinate a fix and disclosure.

## Secrets

This repository must never contain:

- treasury seeds, mnemonics, private keys, or `BATCHDADDY_CHAIN_*` values;
- real `BATCHDADDY_ADMIN_TOKEN` or company admin tokens;
- worker API tokens or device secrets;
- production database files or `.env` files.

The tracked examples are placeholders only. Live values belong in root-only
files on the deployment host:

- `/etc/batchdaddy/batchdaddy.env` (tracker, mode `600`)
- `/etc/batchdaddy/batchdaddy-chain.env` (platform payout key, mode `600`)
- company seed files owned by the company (never on the tracker host)

## Security model

- The tracker never holds company treasury keys and never signs company
  payouts.
- Platform admin routes require `X-Admin-Token`.
- Company payout routes require the company bearer token; only a SHA-256 hash is
  stored.
- Worker routes require the per-install API token; registration is bound to a
  device secret hash.
- Public worker APIs redact tokens and device identifiers.
- Payout addresses are SS58-validated (prefix 42).
- Public deployments must use TLS. Plain HTTP exposes worker tokens and payout
  addresses.

## Out of scope (beta)

- Real NPU inference proof/verification (NPU King's compute path is a labelled
  stub).
- On-chain asset verification before company activation (operator-verified in
  the beta).
- Mainnet BATCH; the platform token is a dev-chain test asset.
