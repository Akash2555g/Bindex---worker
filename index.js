const express = require('express');
const admin = require('firebase-admin');
const { getFirestore } = require('firebase-admin/firestore');
const WebSocket = require('ws');

admin.initializeApp({ credential: admin.credential.cert(JSON.parse(process.env.FIREBASE_SERVICE_ACCOUNT)) });
const db = getFirestore('ai-studio-android-bindex-1e33cd18-1f09-4250-8694-9f6a38206f1a');
const app = express();

const spotOrders = new Map(), futOrders = new Map(), futPos = new Map(), locks = new Set();
const spotPrices = new Map(), futPrices = new Map();
let lastErr = 'None', lastAction = 'None';

function listen(col, map, statuses) {
  db.collectionGroup(col).onSnapshot(snap => {
    snap.docChanges().forEach(c => {
      const d = c.doc.data(), st = (d.status || '').toUpperCase();
      if (c.type !== 'removed' && statuses.includes(st)) map.set(c.doc.ref.path, { ref: c.doc.ref, data: d });
      else map.delete(c.doc.ref.path);
    });
  }, e => { lastErr = col + ':' + e.message; });
}

listen('spot_orders', spotOrders, ['OPEN', 'PENDING']);
listen('futures_orders', futOrders, ['OPEN', 'PENDING']);
listen('futures_positions', futPos, ['OPEN']);

async function updateWallet(t, uid, type, asset, availDelta, lockDelta) {
  const ref = db.collection('users').doc(uid).collection('wallets');
  const snap = await t.get(ref.where('accountType', '==', type).where('asset', '==', asset).limit(1));
  const now = admin.firestore.FieldValue.serverTimestamp();
  if (!snap.empty) {
    const d = snap.docs[0].data();
    t.update(snap.docs[0].ref, {
      availableStr: Math.max(0, parseFloat(d.availableStr || 0) + availDelta).toFixed(8),
      lockedStr: Math.max(0, parseFloat(d.lockedStr || 0) + lockDelta).toFixed(8),
      updatedAt: now
    });
  } else {
    t.set(ref.doc(`${type}_${asset}`), {
      userId: uid, accountType: type, asset,
      availableStr: Math.max(0, availDelta).toFixed(8),
      lockedStr: Math.max(0, lockDelta).toFixed(8),
      createdAt: now, updatedAt: now
    });
  }
}

async function execSpot(path, ref, o) {
  if (locks.has(path)) return; locks.add(path);
  try {
    await db.runTransaction(async t => {
      const f = await t.get(ref);
      if (!f.exists || !['OPEN', 'PENDING'].includes((f.data().status || '').toUpperCase())) return;
      const qty = parseFloat(o.quantityStr || 0), tot = parseFloat(o.totalStr || 0), fee = parseFloat(o.feeStr || 0);
      if ((o.side || '').toUpperCase() === 'BUY') {
        await updateWallet(t, o.userId, 'SPOT', o.quoteAsset, 0, -tot);
        await updateWallet(t, o.userId, 'SPOT', o.baseAsset, Math.max(0, qty - fee), 0);
      } else {
        await updateWallet(t, o.userId, 'SPOT', o.baseAsset, 0, -qty);
        await updateWallet(t, o.userId, 'SPOT', o.quoteAsset, Math.max(0, tot - fee), 0);
      }
      t.update(ref, { status: 'FILLED', filledQuantityStr: String(qty), updatedAt: admin.firestore.FieldValue.serverTimestamp() });
    });
    spotOrders.delete(path);
    lastAction = `Spot:${o.symbol}`;
  } catch (e) { lastErr = 'Spot:' + e.message; } finally { locks.delete(path); }
}

async function execFutOrder(path, ref, o) {
  if (locks.has(path)) return; locks.add(path);
  try {
    await db.runTransaction(async t => {
      const f = await t.get(ref);
      if (!f.exists || !['OPEN', 'PENDING'].includes((f.data().status || '').toUpperCase())) return;
      const now = admin.firestore.FieldValue.serverTimestamp(), price = parseFloat(o.priceStr || 0);
      const side = (o.side || '').toUpperCase() === 'BUY' ? 'LONG' : 'SHORT';
      const margin = parseFloat(o.marginStr || 0), qty = parseFloat(o.quantityStr || 0), lev = o.leverage || 1;
      await updateWallet(t, o.userId, 'FUTURES', 'USDT', 0, -margin);
      const liq = side === 'LONG' ? price * (1 - 0.9 / lev) : price * (1 + 0.9 / lev);
      const posData = {
        userId: o.userId, symbol: o.symbol, contractType: o.contractType || 'USDM', side,
        marginMode: o.marginMode || 'ISOLATED', leverage: lev, entryPriceStr: price.toFixed(6),
        quantityStr: qty.toFixed(6), marginStr: margin.toFixed(6), liquidationPriceStr: Math.max(0, liq).toFixed(6),
        realizedPnlStr: '0', status: 'OPEN', createdAt: now, updatedAt: now
      };
      if (o.tpPriceStr) posData.tpPriceStr = o.tpPriceStr;
      if (o.slPriceStr) posData.slPriceStr = o.slPriceStr;
      t.set(db.collection('users').doc(o.userId).collection('futures_positions').doc(), posData);
      t.update(ref, { status: 'FILLED', updatedAt: now });
    });
    futOrders.delete(path);
    lastAction = `Fut:${o.symbol}`;
  } catch (e) { lastErr = 'Fut:' + e.message; } finally { locks.delete(path); }
}

async function closePos(path, ref, p, closePrice) {
  if (locks.has(path)) return; locks.add(path);
  try {
    await db.runTransaction(async t => {
      const f = await t.get(ref);
      if (!f.exists || (f.data().status || '').toUpperCase() !== 'OPEN') return;
      const entry = parseFloat(p.entryPriceStr || 0), qty = parseFloat(p.quantityStr || 0), margin = parseFloat(p.marginStr || 0);
      const pnl = (p.side || '').toUpperCase() === 'LONG' ? (closePrice - entry) * qty : (entry - closePrice) * qty;
      await updateWallet(t, p.userId, 'FUTURES', 'USDT', Math.max(0, margin + pnl), 0);
      t.update(ref, { status: 'CLOSED', realizedPnlStr: pnl.toFixed(6), updatedAt: admin.firestore.FieldValue.serverTimestamp() });
    });
    futPos.delete(path);
    lastAction = `Pos:${p.symbol}`;
  } catch (e) { lastErr = 'Pos:' + e.message; } finally { locks.delete(path); }
}

function evaluateAll() {
  for (const [path, { ref, data: o }] of spotOrders) {
    if ((o.orderType || '').toUpperCase() !== 'LIMIT') continue;
    const sym = (o.symbol || '').replace('/', '').toUpperCase();
    const lp = spotPrices.get(sym) || futPrices.get(sym), tp = parseFloat(o.priceStr || 0), s = (o.side || '').toUpperCase();
    if (lp && ((s === 'BUY' && lp <= tp) || (s === 'SELL' && lp >= tp))) execSpot(path, ref, o);
  }
  for (const [path, { ref, data: o }] of futOrders) {
    if ((o.orderType || '').toUpperCase() !== 'LIMIT') continue;
    const sym = (o.symbol || '').replace('/', '').toUpperCase();
    const lp = futPrices.get(sym) || spotPrices.get(sym), tp = parseFloat(o.priceStr || 0), s = (o.side || '').toUpperCase();
    if (lp && ((s === 'BUY' && lp <= tp) || (s === 'SELL' && lp >= tp))) execFutOrder(path, ref, o);
  }
  for (const [path, { ref, data: p }] of futPos) {
    const sym = (p.symbol || '').replace('/', '').toUpperCase();
    const lp = futPrices.get(sym) || spotPrices.get(sym);
    if (!lp) continue;
    const tp = parseFloat(p.tpPriceStr || 0), sl = parseFloat(p.slPriceStr || 0), s = (p.side || '').toUpperCase();
    if (s === 'LONG') {
      if (tp > 0 && lp >= tp) closePos(path, ref, p, tp);
      else if (sl > 0 && lp <= sl) closePos(path, ref, p, sl);
    } else if (s === 'SHORT') {
      if (tp > 0 && lp <= tp) closePos(path, ref, p, tp);
      else if (sl > 0 && lp >= sl) closePos(path, ref, p, sl);
    }
  }
}

function connectSpotWs() {
  const ws = new WebSocket('wss://data-stream.' + 'binance.vision/ws/!miniTicker@arr');
  ws.on('message', raw => {
    try {
      for (const t of JSON.parse(raw)) spotPrices.set(t.s, parseFloat(t.c));
      evaluateAll();
    } catch (e) {}
  });
  ws.on('close', () => setTimeout(connectSpotWs, 2000));
  ws.on('error', () => {});
}

setInterval(async () => {
  const syms = new Set(['BTCUSDT', 'STARUSDT']);
  futOrders.forEach(v => syms.add((v.data.symbol || '').replace('/', '').toUpperCase()));
  futPos.forEach(v => syms.add((v.data.symbol || '').replace('/', '').toUpperCase()));
  spotOrders.forEach(v => syms.add((v.data.symbol || '').replace('/', '').toUpperCase()));

  const mexcUrl = 'https://contract.' + 'mexc' + '.com/api/v1/contract/ticker?symbol=';
  const gateUrl = 'https://api.' + 'gateio' + '.ws/api/v4/futures/usdt/tickers?contract=';
  const visionUrl = 'https://data-api.' + 'binance.vision/api/v3/ticker/price?symbol=';

  await Promise.all([...syms].map(async s => {
    const u = s.endsWith('USDT') ? s.replace('USDT', '_USDT') : s;
    try {
      const r1 = await fetch(mexcUrl + u);
      const d1 = await r1.json();
      if (d1?.data?.lastPrice) { futPrices.set(s, parseFloat(d1.data.lastPrice)); return; }
    } catch (e) {}
    try {
      const r2 = await fetch(gateUrl + u);
      const d2 = await r2.json();
      if (Array.isArray(d2) && d2[0]?.last) { futPrices.set(s, parseFloat(d2[0].last)); return; }
    } catch (e) {}
    try {
      const r3 = await fetch(visionUrl + s);
      const d3 = await r3.json();
      if (d3?.price) spotPrices.set(s, parseFloat(d3.price));
    } catch (e) {}
  }));
  evaluateAll();
}, 700);

connectSpotWs();

app.get('/ping', (req, res) => res.status(200).send('OK'));

app.get('/', (req, res) => {
  res.send(`OK | BTC:${futPrices.get('BTCUSDT') || 'N/A'} | Spot:${spotOrders.size} Fut:${futOrders.size} Pos:${futPos.size} | Act:${lastAction} | Err:${lastErr}`);
});
app.listen(process.env.PORT || 3000);
