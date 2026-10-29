#!/bin/bash
# Enable HTTPS for the BatchDaddy subdomain once its A record points at the server.
# Run on the public nginx host. Idempotent: certbot keeps the existing cert until expiry.
set -euo pipefail

DOMAIN="batch.cocoio.cc"
EXPECTED="${EXPECTED_IP:?set EXPECTED_IP to the public IPv4}"
IP="$(dig +short A "$DOMAIN" | tail -n1)"

if [ "$IP" != "$EXPECTED" ]; then
  echo "DNS not ready: $DOMAIN -> '${IP:-<empty>}', expected $EXPECTED" >&2
  echo "Add: A  batch  $EXPECTED  at the cocoio.cc DNS provider." >&2
  exit 1
fi

nginx -t
certbot --nginx -d "$DOMAIN" --redirect --non-interactive --agree-tos \
  --keep-until-expiring
systemctl reload nginx

echo "HTTPS check:"
curl -fsS "https://$DOMAIN/api/health"
echo
