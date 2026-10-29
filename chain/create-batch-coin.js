#!/usr/bin/env node
/**
 * Create the BATCH sub-coin on the CoCo dev chain.
 * Reads /etc/batchdaddy/batchdaddy-chain.env (treasury mnemonic + admin token).
 * No secrets are printed. Updates BATCH_ASSET_ID in the env file.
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
const DECIMALS = parseInt(env.BATCH_DECIMALS || '2', 10);
const SUPPLY = BigInt(env.BATCH_SUPPLY || '100000000');
const FUNDER_SEED = env.BATCH_COCO_FUNDER_SEED || '//Alice';
const COCO = 10n ** 12n;

function saveEnv(patch) {
  const lines = fs.readFileSync(ENV_PATH, 'utf8').split('\n');
  const out = [];
  const seen = new Set();
  for (const line of lines) {
    const i = line.indexOf('=');
    const key = i > 0 ? line.slice(0, i) : null;
    if (key && Object.prototype.hasOwnProperty.call(patch, key)) {
      out.push(key + '=' + patch[key]);
      seen.add(key);
    } else {
      out.push(line);
    }
  }
  for (const [k, v] of Object.entries(patch)) if (!seen.has(k)) out.push(k + '=' + v);
  fs.writeFileSync(ENV_PATH, out.join('\n'), { mode: 0o600 });
}

async function send(api, tx, signer, label) {
  return new Promise((resolve, reject) => {
    let done = false;
    tx.signAndSend(signer, ({ status, dispatchError, events }) => {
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
        resolve({ block: status.asInBlock.toHex(), events: (events || []).map(e => ({
          section: e.event.section, method: e.event.method, data: e.event.data.toJSON(),
        })) });
      }
    }).catch(e => { if (!done) { done = true; reject(e); } });
  });
}

(async () => {
  await cryptoWaitReady();
  if (!env.BATCH_TREASURY_MNEMONIC) throw new Error('BATCH_TREASURY_MNEMONIC missing');
  const keyring = new Keyring({ type: 'sr25519', ss58Format: 42 });
  const treasury = keyring.addFromUri(env.BATCH_TREASURY_MNEMONIC);
  const alice = keyring.addFromUri(FUNDER_SEED);
  const api = await ApiPromise.create({ provider: new WsProvider(WS, 15000), noInitWarn: true });
  await api.isReady;
  console.log('chain', (await api.rpc.system.chain()).toString(), 'treasury', treasury.address);

  let assetId = env.BATCH_ASSET_ID ? parseInt(env.BATCH_ASSET_ID, 10) : 0;
  if (!assetId) {
    assetId = 1000;
    while (!(await api.query.assets.asset(assetId)).isEmpty) assetId++;
  }
  const existing = await api.query.assets.asset(assetId);

  // Fund only what this run needs: 250 COCO for the one-time 100 COCO asset
  // deposit + 20 COCO metadata deposit + fees, or a small fee buffer if the
  // asset already exists. Re-running must not top the treasury up again.
  const acc = await api.query.system.account(treasury.address);
  const free = BigInt(acc.data.free.toString());
  const target = existing.isEmpty ? 250n * COCO : 5n * COCO;
  if (free < target) {
    const need = target - free;
    console.log('funding treasury with', (Number(need) / 1e12).toFixed(2), 'dev COCO from', FUNDER_SEED);
    await send(api, api.tx.balances.transferKeepAlive(treasury.address, need), alice, 'fund treasury');
  } else {
    console.log('treasury COCO balance', (Number(free) / 1e12).toFixed(2));
  }

  if (!existing.isEmpty) {
    const md = await api.query.assets.metadata(assetId);
    const human = md.toHuman() || {};
    console.log('asset already exists', assetId, JSON.stringify(human));
    saveEnv({ BATCH_ASSET_ID: String(assetId), BATCH_TREASURY_ADDRESS: treasury.address });
    await api.disconnect();
    return;
  }

  console.log('creating asset #' + assetId + ' BATCH on', WS);
  await send(api, api.tx.assets.create(assetId, treasury.address, 1), treasury, 'assets.create');
  await send(api, api.tx.assets.setMetadata(assetId, 'Batch', 'BATCH', DECIMALS), treasury, 'assets.setMetadata');
  const rawSupply = SUPPLY * (10n ** BigInt(DECIMALS));
  await send(api, api.tx.assets.mint(assetId, treasury.address, rawSupply), treasury, 'assets.mint');

  saveEnv({ BATCH_ASSET_ID: String(assetId), BATCH_TREASURY_ADDRESS: treasury.address });
  const md = (await api.query.assets.metadata(assetId)).toHuman() || {};
  console.log(JSON.stringify({ asset_id: assetId, treasury: treasury.address, supply: SUPPLY.toString(), decimals: DECIMALS, metadata: md }, null, 2));
  await api.disconnect();
})().catch(e => { console.error('FAILED', e.message); process.exit(1); });
