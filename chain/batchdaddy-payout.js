#!/usr/bin/env node
/**
 * Execute a prepared BATCH payout batch on the CoCo dev chain.
 *
 *   BATCH_ID=<id> node chain/batchdaddy-payout.js
 *
 * Without BATCH_ID it asks the tracker to prepare a fresh batch.
 * The treasury key lives in /etc/batchdaddy/batchdaddy-chain.env (mode 600).
 * First funds 1.5 COCO to recipients that have no COCO (asset-account deposit),
 * then transfers BATCH sequentially (the runtime has no utility pallet).
 */
const fs = require('fs');
const { ApiPromise, WsProvider } = require('@polkadot/api');
const { Keyring } = require('@polkadot/keyring');
const { cryptoWaitReady } = require('@polkadot/util-crypto');

const ENV_PATH = process.env.BATCHDADDY_CHAIN_ENV || '/etc/batchdaddy/batchdaddy-chain.env';
const env = {};
for (const line of fs.readFileSync(ENV_PATH, 'utf8').split('\n')) {
  if (!line || line.startsWith('#')) continue;
  const i = line.indexOf('=');
  if (i > 0) env[line.slice(0, i)] = line.slice(i + 1);
}
const WS = env.BATCH_CHAIN_WS || 'ws://127.0.0.1:9933';
const TRACKER = (env.BATCHDADDY_TRACKER_URL || 'http://127.0.0.1:8001').replace(/\/+$/, '');
const ADMIN = env.BATCHDADDY_ADMIN_TOKEN || '';
const ASSET_ID = parseInt(env.BATCH_ASSET_ID || '0', 10);
const DECIMALS = parseInt(env.BATCH_DECIMALS || '2', 10);
const COCO = 10n ** 12n;

async function tracker(method, path, body) {
  const r = await fetch(TRACKER + path, {
    method,
    headers: { 'Content-Type': 'application/json', 'X-Admin-Token': ADMIN },
    body: body ? JSON.stringify(body) : undefined,
  });
  const data = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(`tracker ${path}: ${data.detail || data.error || r.status}`);
  return data;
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
        resolve({ txHash: txHash.toHex(), block: status.asInBlock.toHex() });
      }
    }).catch(e => { if (!done) { done = true; reject(e); } });
  });
}

(async () => {
  if (!ASSET_ID) throw new Error('BATCH_ASSET_ID missing (run create-batch-coin.js first)');
  if (!env.BATCH_TREASURY_MNEMONIC) throw new Error('BATCH_TREASURY_MNEMONIC missing');

  let batch;
  let batchId = process.env.BATCH_ID || '';
  if (batchId) {
    batch = await tracker('GET', '/api/tracker/payouts/' + encodeURIComponent(batchId));
    batchId = batch.payout.payout_id;
  } else {
    batch = await tracker('POST', '/api/tracker/payouts/prepare', {});
    batchId = batch.batch_id;
  }
  const payments = batch.payments || [];
  console.log('batch', batchId, 'payments', payments.length, 'total', batch.total ?? batch.payout?.total);
  if (!payments.length) {
    console.log('nothing to pay');
    return;
  }

  await cryptoWaitReady();
  const keyring = new Keyring({ type: 'sr25519', ss58Format: 42 });
  const treasury = keyring.addFromUri(env.BATCH_TREASURY_MNEMONIC);
  const api = await ApiPromise.create({ provider: new WsProvider(WS, 15000), noInitWarn: true });
  await api.isReady;

  // The runtime has no utility.batchAll, so send sequentially with explicit nonces.
  const calls = [];
  const results = [];
  for (const p of payments) {
    const address = p.address;
    const amount = Number(p.amount || 0);
    const amountRaw = BigInt(Math.round(amount * 10 ** DECIMALS));
    if (!address || amountRaw <= 0n) continue;

    const acc = await api.query.system.account(address);
    const free = BigInt(acc.data.free.toString());
    let funded = 0n;
    if (free < COCO * 3n / 2n) {
      funded = COCO * 3n / 2n - free; // 1.5 COCO for the asset-account deposit
      calls.push({ tx: api.tx.balances.transferKeepAlive(address, funded), label: 'fund COCO ' + address });
    }
    calls.push({ tx: api.tx.assets.transferKeepAlive(ASSET_ID, address, amountRaw), label: 'pay BATCH ' + address });
    results.push({ address, amount, amount_raw: amountRaw.toString(), coco_funded: funded.toString() });
    console.log('pay', address, amount, 'BATCH', funded > 0n ? '(+1.5 COCO deposit)' : '');
  }
  if (!calls.length) {
    console.log('no payable calls');
    await api.disconnect();
    return;
  }

  let nonce = await api.rpc.system.accountNextIndex(treasury.address);
  let last = null;
  for (const c of calls) {
    last = await send(api, c.tx, treasury, nonce++, c.label);
    console.log(c.label, last.txHash);
  }
  const out = last;
  console.log('submitted', out);

  const confirm = await tracker('POST', '/api/tracker/payouts/confirm', {
    batch_id: batchId,
    tx_hash: out.txHash,
    results,
  });
  console.log('confirmed', confirm);

  // Verification snapshot
  for (const r of results) {
    const a = await api.query.assets.account(ASSET_ID, r.address);
    const acc = await api.query.system.account(r.address);
    const bal = a.isSome ? a.unwrap().balance.toString() : '0';
    console.log('balance', r.address, 'BATCH', bal, 'COCO', acc.data.free.toString());
  }
  await api.disconnect();
})().catch(e => { console.error('FAILED', e.message); process.exit(1); });
