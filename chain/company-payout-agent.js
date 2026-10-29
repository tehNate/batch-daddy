#!/usr/bin/env node
/**
 * Reference BatchDaddy company payout agent.
 *
 * The tracker prepares a company payout batch; this agent signs the company's
 * own CoCo sub-coin transfers with the company key and confirms the batch. The
 * tracker never sees the key.
 *
 *   BATCHDADDY_URL=https://batch.cocoio.cc \
 *   COMPANY_SLUG=acme COMPANY_TOKEN=... \
 *   COCO_RPC=wss://companycoin.org/ws ASSET_ID=1234 ASSET_DECIMALS=2 \
 *   COMPANY_SEED_FILE=/path/to/company.seed \
 *   node chain/company-payout-agent.js
 */
'use strict';
const fs = require('fs');
const { ApiPromise, WsProvider } = require('@polkadot/api');
const { Keyring } = require('@polkadot/keyring');
const { cryptoWaitReady } = require('@polkadot/util-crypto');

const URL = (process.env.BATCHDADDY_URL || 'https://batch.cocoio.cc').replace(/\/+$/, '');
const SLUG = process.env.COMPANY_SLUG;
const TOKEN = process.env.COMPANY_TOKEN;
const RPC = process.env.COCO_RPC || 'wss://companycoin.org/ws';
const ASSET_ID = Number(process.env.ASSET_ID || 0);
const DECIMALS = Number(process.env.ASSET_DECIMALS || 2);
const SEED_FILE = process.env.COMPANY_SEED_FILE;
const KEY_TYPE = process.env.COMPANY_KEY_TYPE || 'sr25519';

if (!SLUG || !TOKEN || !ASSET_ID || !SEED_FILE) {
  console.error('COMPANY_SLUG, COMPANY_TOKEN, ASSET_ID and COMPANY_SEED_FILE are required');
  process.exit(2);
}

const auth = { authorization: 'Bearer ' + TOKEN, 'content-type': 'application/json' };

async function apiFetch(path, opts = {}) {
  const res = await fetch(URL + path, { ...opts, headers: { ...auth, ...(opts.headers || {}) } });
  const text = await res.text();
  let body; try { body = JSON.parse(text); } catch { body = { raw: text }; }
  if (!res.ok) throw new Error(path + ' ' + res.status + ': ' + (body.error || body.detail || text));
  return body;
}

function toPlanck(amount, decimals) {
  const [whole, frac = ''] = String(amount).split('.');
  const padded = (frac + '0'.repeat(decimals)).slice(0, decimals);
  return BigInt(whole + padded);
}

async function main() {
  await cryptoWaitReady();
  const seed = fs.readFileSync(SEED_FILE, 'utf8').trim();
  const pair = new Keyring({ type: KEY_TYPE, ss58Format: 42 }).addFromUri(seed);
  const api = await ApiPromise.create({ provider: new WsProvider(RPC, 15000) });
  await api.isReady;

  const batch = await apiFetch(`/api/companies/${encodeURIComponent(SLUG)}/payouts/prepare`, {
    method: 'POST', body: '{}',
  });
  if (!batch.payments || batch.payments.length === 0) {
    console.log('nothing to pay');
    await api.disconnect();
    return;
  }
  console.log('batch', batch.batch_id, 'asset', ASSET_ID, 'payments', batch.payments.length);

  const results = [];
  for (const p of batch.payments) {
    const amount = toPlanck(p.amount, DECIMALS);
    if (amount <= 0n) continue;
    const tx = api.tx.assets.transferKeepAlive(ASSET_ID, p.address, amount);
    const receipt = await new Promise((resolve, reject) => {
      tx.signAndSend(pair, ({ status, dispatchError, txHash }) => {
        if (dispatchError) {
          let msg = dispatchError.toString();
          if (dispatchError.isModule) {
            try { const d = api.registry.findMetaError(dispatchError.asModule); msg = d.section + '.' + d.name; } catch {}
          }
          reject(new Error('payout ' + p.address + ': ' + msg));
        } else if (status.isInBlock) {
          resolve({ address: p.address, amount: p.amount, tx_hash: txHash.toHex(), block: status.asInBlock.toHex() });
        }
      }).catch(reject);
    });
    results.push(receipt);
    console.log('paid', p.address, p.amount, receipt.tx_hash);
  }

  const confirmation = await apiFetch(
    `/api/companies/${encodeURIComponent(SLUG)}/payouts/${encodeURIComponent(batch.batch_id)}/confirm`,
    {
      method: 'POST',
      body: JSON.stringify({
        signed_by: pair.address,
        tx_hash: results.length ? results[results.length - 1].tx_hash : null,
        results,
      }),
    },
  );
  console.log('confirmed', JSON.stringify(confirmation));
  await api.disconnect();
}

main().catch((e) => { console.error('FAILED:', e.message); process.exit(1); });
