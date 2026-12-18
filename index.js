const express = require('express');
const admin = require('firebase-admin');

const serviceAccount = JSON.parse(process.env.FIREBASE_SERVICE_ACCOUNT);
admin.initializeApp({
  credential: admin.credential.cert(serviceAccount)
});
const { getFirestore } = require('firebase-admin/firestore');
const db = getFirestore('ai-studio-android-bindex-1e33cd18-1f09-4250-8694-9f6a38206f1a');

const app = express();
const PORT = process.env.PORT || 3000;

async function getMarketData(symbol, isFutures = false) {
  const pair = symbol.replace('/', '').toUpperCase();
  const sub = isFutures ? 'fapi' : 'api';
  const domain = sub + '.binance' + '.com';
  const baseUrl = 'https://' + domain + (isFutures ? '/fapi/v1/klines' : '/api/v3/klines');

  try {
    const res = await fetch(`${baseUrl}?symbol=${pair}&interval=1m&limit=1`);
    const data = await res.json();
    if (!Array.isArray(data) || !data[0]) return null;
    return {
      high: parseFloat(data[0][2]),
      low: parseFloat(data[0][3]),
      close: parseFloat(data[0][4])
    };
  } catch (e) {
    return null;
  }
}

async function updateWalletBalance(t, userId, accountType, asset, availableDelta, lockedDelta) {
  const walletsRef = db.collection('users').doc(userId).collection('wallets');
  const snap = await t.get(
    walletsRef.where('accountType', '==', accountType).where('asset', '==', asset).limit(1)
  );

  const now = admin.firestore.FieldValue.serverTimestamp();

  if (!snap.empty) {
    const doc = snap.docs[0];
    const data = doc.data();
    const newAvail = Math.max(0, parseFloat(data.availableStr || '0') + availableDelta);
    const newLocked = Math.max(0, parseFloat(data.lockedStr || '0') + lockedDelta);
    t.update(doc.ref, {
      availableStr: newAvail.toFixed(8),
      lockedStr: newLocked.toFixed(8),
      updatedAt: now
    });
    return newAvail;
  } else {
    const newDocRef = walletsRef.doc(`${accountType}_${asset}`);
    const newAvail = Math.max(0, availableDelta);
    t.set(newDocRef, {
      userId,
      accountType,
      asset,
      availableStr: newAvail.toFixed(8),
      lockedStr: Math.max(0, lockedDelta).toFixed(8),
      createdAt: now,
      updatedAt: now
    });
    return newAvail;
  }
}

async function runAutoTrader() {
  try {
    const [spotOrdersSnap, futuresOrdersSnap, futuresPosSnap] = await Promise.all([
      db.collectionGroup('spot_orders').where('status', '==', 'OPEN').get(),
      db.collectionGroup('futures_orders').where('status', '==', 'OPEN').get(),
      db.collectionGroup('futures_positions').where('status', '==', 'OPEN').get()
    ]);

    const spotSymbols = new Set();
    const futuresSymbols = new Set();

    spotOrdersSnap.forEach(d => spotSymbols.add(d.data().symbol));
    futuresOrdersSnap.forEach(d => futuresSymbols.add(d.data().symbol));
    futuresPosSnap.forEach(d => futuresSymbols.add(d.data().symbol));

    const spotCache = {};
    const futuresCache = {};

    for (const sym of spotSymbols) spotCache[sym] = await getMarketData(sym, false);
    for (const sym of futuresSymbols) futuresCache[sym] = await getMarketData(sym, true);

    // SPOT LIMIT ORDERS
    for (const doc of spotOrdersSnap.docs) {
      const order = doc.data();
      if (order.orderType !== 'LIMIT') continue;
      const market = spotCache[order.symbol];
      if (!market) continue;

      const targetPrice = parseFloat(order.priceStr);
      const isBuyHit = order.side === 'BUY' && market.low <= targetPrice;
      const isSellHit = order.side === 'SELL' && market.high >= targetPrice;

      if (isBuyHit || isSellHit) {
        await db.runTransaction(async (t) => {
          const fresh = await t.get(doc.ref);
          if (!fresh.exists || fresh.data().status !== 'OPEN') return;

          const qty = parseFloat(order.quantityStr);
          const total = parseFloat(order.totalStr);
          const fee = parseFloat(order.feeStr || '0');
          const now = admin.firestore.FieldValue.serverTimestamp();

          if (order.side === 'BUY') {
            await updateWalletBalance(t, order.userId, 'SPOT', order.quoteAsset, 0, -total);
            await updateWalletBalance(t, order.userId, 'SPOT', order.baseAsset, Math.max(0, qty - fee), 0);
          } else {
            await updateWalletBalance(t, order.userId, 'SPOT', order.baseAsset, 0, -qty);
            await updateWalletBalance(t, order.userId, 'SPOT', order.quoteAsset, Math.max(0, total - fee), 0);
          }

          t.update(doc.ref, {
            status: 'FILLED',
            filledQuantityStr: order.quantityStr,
            updatedAt: now
          });
        });
      }
    }

    // FUTURES LIMIT ORDERS
    for (const doc of futuresOrdersSnap.docs) {
      const order = doc.data();
      if (order.orderType !== 'LIMIT') continue;
      const market = futuresCache[order.symbol];
      if (!market) continue;

      const targetPrice = parseFloat(order.priceStr);
      const isBuyHit = order.side === 'BUY' && market.low <= targetPrice;
      const isSellHit = order.side === 'SELL' && market.high >= targetPrice;

      if (isBuyHit || isSellHit) {
        await db.runTransaction(async (t) => {
          const fresh = await t.get(doc.ref);
          if (!fresh.exists || fresh.data().status !== 'OPEN') return;

          const now = admin.firestore.FieldValue.serverTimestamp();
          const posSide = order.side === 'BUY' ? 'LONG' : 'SHORT';
          const margin = parseFloat(order.marginStr);
          const qty = parseFloat(order.quantityStr);
          const lev = order.leverage || 1;

          await updateWalletBalance(t, order.userId, 'FUTURES', 'USDT', 0, -margin);

          const liqPrice = posSide === 'LONG'
            ? targetPrice * (1 - (0.9 / lev))
            : targetPrice * (1 + (0.9 / lev));

          const posRef = db.collection('users').doc(order.userId).collection('futures_positions').doc();
          const posData = {
            userId: order.userId,
            symbol: order.symbol,
            contractType: order.contractType || 'USDM',
            side: posSide,
            marginMode: order.marginMode || 'ISOLATED',
            leverage: lev,
            entryPriceStr: targetPrice.toFixed(6),
            quantityStr: qty.toFixed(6),
            marginStr: margin.toFixed(6),
            liquidationPriceStr: Math.max(0, liqPrice).toFixed(6),
            realizedPnlStr: '0',
            status: 'OPEN',
            createdAt: now,
            updatedAt: now
          };
          if (order.tpPriceStr) posData.tpPriceStr = order.tpPriceStr;
          if (order.slPriceStr) posData.slPriceStr = order.slPriceStr;

          t.set(posRef, posData);
          t.update(doc.ref, { status: 'FILLED', updatedAt: now });
        });
      }
    }

    // FUTURES POSITIONS (TP & SL)
    for (const doc of futuresPosSnap.docs) {
      const pos = doc.data();
      const market = futuresCache[pos.symbol];
      if (!market) continue;

      const tp = pos.tpPriceStr ? parseFloat(pos.tpPriceStr) : null;
      const sl = pos.slPriceStr ? parseFloat(pos.slPriceStr) : null;
      let hitType = null;
      let closePrice = null;

      if (pos.side === 'LONG') {
        if (tp && tp > 0 && market.high >= tp) { hitType = 'TP'; closePrice = tp; }
        else if (sl && sl > 0 && market.low <= sl) { hitType = 'SL'; closePrice = sl; }
      } else if (pos.side === 'SHORT') {
        if (tp && tp > 0 && market.low <= tp) { hitType = 'TP'; closePrice = tp; }
        else if (sl && sl > 0 && market.high >= sl) { hitType = 'SL'; closePrice = sl; }
      }

      if (hitType && closePrice) {
        await db.runTransaction(async (t) => {
          const fresh = await t.get(doc.ref);
          if (!fresh.exists || fresh.data().status !== 'OPEN') return;

          const now = admin.firestore.FieldValue.serverTimestamp();
          const entry = parseFloat(pos.entryPriceStr);
          const qty = parseFloat(pos.quantityStr);
          const margin = parseFloat(pos.marginStr);

          const pnl = pos.side === 'LONG'
            ? (closePrice - entry) * qty
            : (entry - closePrice) * qty;

          const returnAmount = Math.max(0, margin + pnl);

          await updateWalletBalance(t, pos.userId, 'FUTURES', 'USDT', returnAmount, 0);

          t.update(doc.ref, {
            status: 'CLOSED',
            realizedPnlStr: pnl.toFixed(6),
            updatedAt: now
          });
        });
      }
    }
  } catch (err) {
    console.error('Worker Error:', err.message);
  }
}

setInterval(runAutoTrader, 5000);

app.get('/', (req, res) => {
  res.send('Bindex 24/7 Auto-Trader Active');
});

app.listen(PORT, () => console.log(`Bindex Worker running on port ${PORT}`));
