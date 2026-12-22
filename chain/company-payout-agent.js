#!/usr/bin/env node
/**
 * BatchDaddy company payout agent.
 *
 * The tracker prepares a company payout batch; this agent signs the company's
 * own CoCo sub-coin transfers with the company key and confirms the batch. The
 * tracker never sees the key.
 *
 * Mainnet-safe defaults:
 *   - DRY RUN unless CONFIRM=1
 *   - refuses non-mainnet RPC when NETWORK=mainnet
 *   - MAX_TOTAL_BATCH cap
 *   - funds 1.5 COCO to recipients that need the asset-account deposit
 *
 *   BATCHDADDY_URL=https://batch.cocoio.cc \
 *   COMPANY_SLUG=acme COMPANY_TOKEN=... \
 *   COCO_RPC=wss://companycoin.org/ws ASSET_ID=1234 ASSET_DECIMALS=2 \
 *   COMPANY_SEED_FILE=/path/to/company.seed \
 *   FUNDER_SEED_FILE=/path/to/funder.seed \
 *   BATCH_ID=<prepared batch> CONFIRM=1 \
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
const FUNDER_SEED_FILE = process.env.FUNDER_SEED_FILE || '';
const KEY_TYPE = process.env.COMPANY_KEY_TYPE || 'sr25519';
const FUNDER_KEY_TYPE = process.env.FUNDER_KEY_TYPE || 'sr25519';
const BATCH_ID = process.env.BATCH_ID || '';
const CONFIRM = process.env.CONFIRM === '1';
const MAX_TOTAL_BATCH = Number(process.env.MAX_TOTAL_BATCH || '10');
const COCO_FUND = Number(process.env.COCO_FUND_AMOUNT || '1.5');
const EXPECTED_SPEC = process.env.EXPECTED_SPEC || '115';
const COCO = 10n ** 12n;
const RESULTS_FILE =
  process.env.RESULTS_FILE ||
  `${process.cwd()}/payout-results-${Date.now()}.json`;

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

function fmt(raw) {
  const s = raw.toString().padStart(13, '0');
  return `${s.slice(0, -12)}.${s.slice(-12)}`;
}

async function send(api, tx, signer, nonce, label) {
  return new Promise((resolve, reject) => {
    let done = false;
    tx.signAndSend(signer, { nonce }, ({ status, dispatchError, txHash }) => {
      if (done) return;
      if (dispatchError) {
        done = true;
        let msg = dispatchError.toString();
        if (dispatchError.isModule) {
          try { const d = api.registry.findMetaError(dispatchError.asModule); msg = d.section + '.' + d.name; } catch {}
        }
        reject(new Error(label + ': ' + msg));
      } else if (status.isInBlock) {
        done = true;
        resolve({ address: label, tx_hash: txHash.toHex(), block: status.asInBlock.toHex() });
      }
    }).catch((e) => { if (!done) { done = true; reject(e); } });
  });
}

function pairFromSeed(seed, type) {
  const keyring = new Keyring({ type, ss58Format: 42 });
  const value = seed.trim();
  return value.includes(' ') ? keyring.addFromMnemonic(value) : keyring.addFromUri(value);
}

async function main() {
  await cryptoWaitReady();
  const seed = fs.readFileSync(SEED_FILE, 'utf8').trim();
  const pair = pairFromSeed(seed, KEY_TYPE);
  const funder = FUNDER_SEED_FILE
    ? pairFromSeed(fs.readFileSync(FUNDER_SEED_FILE, 'utf8').trim(), FUNDER_KEY_TYPE)
    : null;

  const api = await ApiPromise.create({ provider: new WsProvider(RPC, 15000), noInitWarn: true });
  await api.isReady;
  const chain = (await api.rpc.system.chain()).toString();
  const spec = api.runtimeVersion.specVersion.toString();
  const header = await api.rpc.chain.getHeader();
  const health = await api.rpc.system.health();
  console.log('chain', chain, 'spec', spec, 'block', header.number.toString());
  if (process.env.NETWORK === 'mainnet') {
    if (!/mainnet/i.test(chain)) throw new Error('refusing non-mainnet chain: ' + chain);
    if (spec !== EXPECTED_SPEC) throw new Error('unexpected spec ' + spec + ' (expected ' + EXPECTED_SPEC + ')');
    if (header.number.toNumber() === 0) throw new Error('chain head is block 0');
    if (Number(health.peers.toString()) < 1) throw new Error('no peers');
  }

  let batch;
  if (BATCH_ID) {
    const got = await apiFetch('/api/tracker/payouts/' + encodeURIComponent(BATCH_ID));
    let payments = got.payments || [];
    const items = got.items || [];
    if (items.length) {
      const prepared = new Set(items.filter((i) => i.status === 'prepared').map((i) => i.address));
      payments = payments.filter((p) => prepared.has(p.address));
    }
    batch = {
      batch_id: got.payout.payout_id,
      asset_id: got.payout.asset_id,
      total: payments.reduce((a, p) => a + Number(p.amount), 0),
      payments,
    };
    if (got.payout.status === 'paid') throw new Error('batch already paid');
    if (!['prepared', 'partial'].includes(got.payout.status)) {
      throw new Error('batch is not prepared/partial: ' + got.payout.status);
    }
  } else {
    batch = await apiFetch(`/api/companies/${encodeURIComponent(SLUG)}/payouts/prepare`, { method: 'POST', body: '{}' });
  }
  if (!batch.payments || batch.payments.length === 0) {
    console.log('nothing to pay');
    await api.disconnect();
    return;
  }
  if (Number(batch.total) > MAX_TOTAL_BATCH) throw new Error(`batch total ${batch.total} exceeds cap ${MAX_TOTAL_BATCH}`);

  const assetAcct = await api.query.assets.account(ASSET_ID, pair.address);
  const assetBal = assetAcct.isSome ? BigInt(assetAcct.unwrap().balance.toString()) : 0n;
  const totalRaw = batch.payments.reduce((a, p) => a + toPlanck(p.amount, DECIMALS), 0n);
  console.log('batch', batch.batch_id, 'asset', ASSET_ID, 'payments', batch.payments.length, 'total', batch.total);
  console.log('signer', pair.address, 'BATCH balance', assetBal.toString(), 'need', totalRaw.toString());
  if (assetBal < totalRaw) throw new Error('signer BATCH balance too low');

  let assetNonce = await api.rpc.system.accountNextIndex(pair.address);
  let funderNonce = funder ? await api.rpc.system.accountNextIndex(funder.address) : null;
  const results = [];
  const cocoFunding = [];
  const now = Date.now();

  for (const p of batch.payments) {
    const amount = toPlanck(p.amount, DECIMALS);
    if (amount <= 0n) continue;

    if (funder) {
      const acc = await api.query.system.account(p.address);
      const free = BigInt(acc.data.free.toString());
      const fundRaw = BigInt(Math.round(COCO_FUND * 1e6)) * 10n ** 6n;
      if (free < fundRaw) {
        const need = fundRaw - free;
        if (!CONFIRM) {
          console.log('[dry] fund', p.address, fmt(need), 'COCO');
        } else {
          const r = await send(api, api.tx.balances.transferKeepAlive(p.address, need), funder, funderNonce++, 'fund ' + p.address);
          console.log('fund', p.address, fmt(need), r.tx_hash, r.block);
          cocoFunding.push({ address: p.address, amount: COCO_FUND, amount_planck: need.toString(), tx_hash: r.tx_hash, block: r.block });
        }
      }
    }

    if (!CONFIRM) {
      console.log('[dry] pay', p.address, p.amount, 'asset', ASSET_ID);
      continue;
    }
    const r = await send(api, api.tx.assets.transferKeepAlive(ASSET_ID, p.address, amount), pair, assetNonce++, 'pay ' + p.address);
    console.log('paid', p.address, p.amount, r.tx_hash, r.block);
    results.push({ address: p.address, amount: p.amount, tx_hash: r.tx_hash, block: r.block });
  }

  if (!CONFIRM) {
    console.log('dry run only; nothing signed');
    await api.disconnect();
    return;
  }
  if (!results.length) throw new Error('no payments submitted');

  const confirmation = await apiFetch(
    `/api/companies/${encodeURIComponent(SLUG)}/payouts/${encodeURIComponent(batch.batch_id)}/confirm`,
    {
      method: 'POST',
      body: JSON.stringify({
        signed_by: pair.address,
        tx_hash: results[results.length - 1].tx_hash,
        results,
      }),
    },
  );
  console.log('confirmed', JSON.stringify(confirmation));

  const balances = [];
  for (const r of results) {
    const a = await api.query.assets.account(ASSET_ID, r.address);
    const c = await api.query.system.account(r.address);
    const b = a.isSome ? a.unwrap().balance.toString() : '0';
    balances.push({ address: r.address, batch_raw: b, coco_planck: c.data.free.toString() });
    console.log('balance', r.address, 'BATCH', b, 'COCO', fmt(BigInt(c.data.free.toString())));
  }

  const out = {
    network: process.env.NETWORK || 'unknown',
    chain,
    spec,
    rpc: RPC,
    company: SLUG,
    asset_id: ASSET_ID,
    asset_decimals: DECIMALS,
    batch_id: batch.batch_id,
    signed_by: pair.address,
    funder: funder ? funder.address : null,
    approval_ref: process.env.APPROVAL_REF || '',
    created_at: new Date(now).toISOString(),
    results,
    coco_funding: cocoFunding,
    balances,
    confirmation,
  };
  fs.writeFileSync(RESULTS_FILE, JSON.stringify(out, null, 2) + '\n', { mode: 0o600 });
  fs.chmodSync(RESULTS_FILE, 0o600);
  console.log('results', RESULTS_FILE);
  await api.disconnect();
}

main().catch((e) => { console.error('FAILED:', e.message); process.exit(1); });
