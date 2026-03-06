// 一次性脚本：用SEC官方数据重建数据库，含MARA + MSTR mNAV对比
const Database = require('better-sqlite3');
const path = require('path');
const https = require('https');

const db = new Database(path.join(__dirname, 'data.db'));
db.pragma('journal_mode = WAL');

db.exec(`DROP TABLE IF EXISTS snapshots`);
db.exec(`
  CREATE TABLE snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    time TEXT NOT NULL,
    btc_price REAL,
    ibit_btc_holdings REAL, ibit_shares REAL, ibit_price REAL, ibit_bps REAL,
    mara_btc_holdings REAL, mara_shares REAL, mara_price REAL, mara_bps REAL,
    mara_debt REAL, mara_cash REAL, premium REAL, hedge_ratio REAL,
    mstr_btc_holdings REAL, mstr_shares REAL, mstr_price REAL, mstr_bps REAL,
    mstr_debt REAL, mstr_cash REAL, mstr_mnav REAL
  );
  CREATE INDEX idx_time ON snapshots(time);
`);

// ========== MARA 数据 ==========
const MARA_SHARES = [
  { date: '2023-11-06', v: 222625063 },
  { date: '2024-02-21', v: 267639590 },
  { date: '2024-05-03', v: 272956165 },
  { date: '2024-07-25', v: 294474622 },
  { date: '2024-11-05', v: 321831487 },
  { date: '2025-02-21', v: 345816827 },
  { date: '2025-04-30', v: 351927748 },
  { date: '2025-07-22', v: 370457880 },
  { date: '2025-10-28', v: 378184353 },
  { date: '2026-02-19', v: 380234635 },
];
const MARA_BTC = [
  { date: '2024-08-31', v: 25945 }, { date: '2024-09-30', v: 26842 },
  { date: '2024-10-31', v: 27562 }, { date: '2024-11-30', v: 34959 },
  { date: '2024-12-31', v: 44893 }, { date: '2025-01-31', v: 45659 },
  { date: '2025-02-28', v: 46374 }, { date: '2025-03-31', v: 47531 },
  { date: '2025-04-30', v: 48237 }, { date: '2025-05-31', v: 49179 },
  { date: '2025-06-30', v: 49940 }, { date: '2025-07-31', v: 50639 },
  { date: '2025-08-31', v: 52477 }, { date: '2025-09-30', v: 52850 },
  { date: '2026-02-26', v: 46376 },
];
const MARA_DEBT = [
  { date: '2024-06-30', v: 256e6 }, { date: '2024-09-30', v: 619e6 },
  { date: '2024-12-31', v: 2447e6 }, { date: '2025-03-31', v: 2299e6 },
  { date: '2025-06-30', v: 2251e6 }, { date: '2025-09-30', v: 3248e6 },
  { date: '2025-12-31', v: 3600e6 },
];
const MARA_CASH = [
  { date: '2024-06-30', v: 256e6 }, { date: '2024-09-30', v: 164e6 },
  { date: '2024-12-31', v: 392e6 }, { date: '2025-03-31', v: 196e6 },
  { date: '2025-06-30', v: 109e6 }, { date: '2025-09-30', v: 826e6 },
  { date: '2025-12-31', v: 547e6 },
];

// ========== MSTR 数据 (SEC 10-Q/10-K) ==========
const MSTR_SHARES = [
  // 2024-08-07 做了10:1拆股, 拆前~19.4M → 拆后~194M
  { date: '2024-08-07', v: 194320700 },
  { date: '2024-10-31', v: 202644230 },  // 10-Q Q3 cover
  { date: '2024-12-31', v: 257351857 },  // 10-K FY24 cover
  { date: '2025-03-31', v: 273403303 },  // 10-Q Q1 cover
  { date: '2025-06-30', v: 283552947 },  // 10-Q Q2 cover
  { date: '2025-09-30', v: 287353735 },  // 10-Q Q3 cover
  { date: '2025-12-31', v: 333752708 },  // 10-K FY25 cover: 314M A + 19.6M B
];
const MSTR_BTC = [
  { date: '2024-09-30', v: 252220 },   // 10-Q
  { date: '2024-12-31', v: 447470 },   // 10-K
  { date: '2025-03-31', v: 555450 },   // 10-Q
  { date: '2025-06-30', v: 628791 },   // 10-Q
  { date: '2025-09-30', v: 641167 },   // 10-Q
  { date: '2025-12-31', v: 672500 },   // 10-K
  { date: '2026-02-13', v: 717131 },   // 10-K cover
];
const MSTR_DEBT = [
  { date: '2024-09-30', v: 4212e6 },
  { date: '2024-12-31', v: 7192e6 },
  { date: '2025-03-31', v: 8141e6 },
  { date: '2025-06-30', v: 8163e6 },
  { date: '2025-09-30', v: 8174e6 },
  { date: '2025-12-31', v: 8190e6 },
];
const MSTR_CASH = [
  { date: '2024-09-30', v: 46e6 },
  { date: '2024-12-31', v: 38e6 },
  { date: '2025-03-31', v: 60e6 },
  { date: '2025-06-30', v: 50e6 },
  { date: '2025-09-30', v: 54e6 },
  { date: '2025-12-31', v: 2301e6 },
];

// ========== IBIT ==========
const IBIT_DATA = [
  { date: '2024-09-30', btc: 366000, shares: 834000000 },
  { date: '2024-12-31', btc: 530000, shares: 1170000000 },
  { date: '2025-03-31', btc: 568000, shares: 1270000000 },
  { date: '2025-06-30', btc: 573000, shares: 1363000000 },
  { date: '2025-09-30', btc: 575000, shares: 1370000000 },
  { date: '2025-12-31', btc: 578000, shares: 1375000000 },
  { date: '2026-03-06', btc: 573394, shares: 1363200000 },
];

function interp(data, dateStr) {
  const d = new Date(dateStr).getTime();
  let before = null, after = null;
  for (const item of data) {
    const t = new Date(item.date).getTime();
    if (t <= d) before = { t, val: item.v || item.btc || item.shares };
    if (t >= d && !after) after = { t, val: item.v || item.btc || item.shares };
  }
  if (!before && after) return after.val;
  if (before && !after) return before.val;
  if (!before && !after) return null;
  if (before.t === after.t) return before.val;
  return before.val + (after.val - before.val) * (d - before.t) / (after.t - before.t);
}

function interpField(data, dateStr, field) {
  const d = new Date(dateStr).getTime();
  let before = null, after = null;
  for (const item of data) {
    const t = new Date(item.date).getTime();
    if (t <= d) before = { t, val: item[field] };
    if (t >= d && !after) after = { t, val: item[field] };
  }
  if (!before && after) return after.val;
  if (before && !after) return before.val;
  if (!before && !after) return null;
  if (before.t === after.t) return before.val;
  return before.val + (after.val - before.val) * (d - before.t) / (after.t - before.t);
}

function httpGet(url) {
  return new Promise((resolve, reject) => {
    const req = https.get(url, { headers: { 'User-Agent': 'Mozilla/5.0' } }, res => {
      if (res.statusCode !== 200) { res.resume(); return reject(new Error(`HTTP ${res.statusCode}`)); }
      let data = '';
      res.on('data', chunk => data += chunk);
      res.on('end', () => resolve(data));
    });
    req.on('error', reject);
    req.setTimeout(30000, () => { req.destroy(); reject(new Error('timeout')); });
  });
}

async function fetchYahooHistory(ticker, period1, period2) {
  const url = `https://query1.finance.yahoo.com/v8/finance/chart/${ticker}?period1=${period1}&period2=${period2}&interval=1d`;
  const raw = await httpGet(url);
  const data = JSON.parse(raw);
  const result = data?.chart?.result?.[0];
  if (!result) throw new Error(`No data for ${ticker}`);
  const timestamps = result.timestamp;
  const closes = result.indicators.quote[0].close;
  const prices = {};
  for (let i = 0; i < timestamps.length; i++) {
    if (closes[i] != null) {
      const date = new Date(timestamps[i] * 1000).toISOString().split('T')[0];
      prices[date] = closes[i];
    }
  }
  return prices;
}

async function main() {
  console.log('获取Yahoo Finance历史价格...');
  const start = Math.floor(new Date('2024-10-01').getTime() / 1000);
  const end = Math.floor(Date.now() / 1000);

  const [btcPrices, ibitPrices, maraPrices, mstrPrices] = await Promise.all([
    fetchYahooHistory('BTC-USD', start, end),
    fetchYahooHistory('IBIT', start, end),
    fetchYahooHistory('MARA', start, end),
    fetchYahooHistory('MSTR', start, end),
  ]);

  console.log(`BTC: ${Object.keys(btcPrices).length}天, IBIT: ${Object.keys(ibitPrices).length}天, MARA: ${Object.keys(maraPrices).length}天, MSTR: ${Object.keys(mstrPrices).length}天`);

  const insert = db.prepare(`
    INSERT INTO snapshots (time, btc_price, ibit_btc_holdings, ibit_shares, ibit_price, ibit_bps,
      mara_btc_holdings, mara_shares, mara_price, mara_bps, mara_debt, mara_cash, premium, hedge_ratio,
      mstr_btc_holdings, mstr_shares, mstr_price, mstr_bps, mstr_debt, mstr_cash, mstr_mnav)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `);

  const startDate = new Date('2024-10-01');
  const endDate = new Date('2026-03-06');
  let count = 0;
  let lastBtc = null, lastIbit = null, lastMara = null, lastMstr = null;

  for (let d = new Date(startDate); d <= endDate; d.setDate(d.getDate() + 1)) {
    const ds = d.toISOString().split('T')[0];
    const btcP = btcPrices[ds] || lastBtc;
    const ibitP = ibitPrices[ds] || lastIbit;
    const maraP = maraPrices[ds] || lastMara;
    const mstrP = mstrPrices[ds] || lastMstr;
    if (!btcP || !maraP) continue;
    lastBtc = btcP; lastIbit = ibitP; lastMara = maraP; lastMstr = mstrP;

    const maraShares = interp(MARA_SHARES, ds);
    const maraBtc = interp(MARA_BTC, ds);
    const ibitBtc = interpField(IBIT_DATA, ds, 'btc');
    const ibitShares = interpField(IBIT_DATA, ds, 'shares');
    const maraDebt = interp(MARA_DEBT, ds);
    const maraCash = interp(MARA_CASH, ds);
    if (!maraShares || !maraBtc || !ibitBtc || !ibitShares) continue;

    const ibitBps = ibitBtc / ibitShares;
    const maraBps = maraBtc / maraShares;
    const maraEV = maraP * maraShares + (maraDebt || 0) - (maraCash || 0);
    const maraMnav = maraEV / (maraBtc * btcP);
    const hedgeRatio = maraBps / ibitBps;

    // MSTR
    const mstrShares = interp(MSTR_SHARES, ds);
    const mstrBtc = interp(MSTR_BTC, ds);
    const mstrDebt = interp(MSTR_DEBT, ds);
    const mstrCash = interp(MSTR_CASH, ds);
    let mstrBps = null, mstrMnav = null;
    if (mstrShares && mstrBtc && mstrP) {
      mstrBps = mstrBtc / mstrShares;
      const mstrEV = mstrP * mstrShares + (mstrDebt || 0) - (mstrCash || 0);
      mstrMnav = mstrEV / (mstrBtc * btcP);
    }

    insert.run(
      ds + 'T12:00:00.000Z',
      btcP, Math.round(ibitBtc), Math.round(ibitShares), ibitP, ibitBps,
      Math.round(maraBtc), Math.round(maraShares), maraP, maraBps, maraDebt, maraCash, maraMnav, hedgeRatio,
      mstrBtc ? Math.round(mstrBtc) : null, mstrShares ? Math.round(mstrShares) : null,
      mstrP, mstrBps, mstrDebt, mstrCash, mstrMnav
    );
    count++;
  }

  console.log(`\n写入 ${count} 条记录`);
  const stats = db.prepare('SELECT MIN(time) as first, MAX(time) as last, COUNT(*) as total FROM snapshots').get();
  console.log(`范围: ${stats.first} → ${stats.last}, 共 ${stats.total} 条`);

  // 对比关键日期
  const samples = db.prepare(`
    SELECT time, btc_price, premium, mstr_mnav, mara_price, mstr_price
    FROM snapshots WHERE time LIKE '%-01T%' OR time LIKE '%-15T%' ORDER BY time
  `).all();

  console.log('\n日期          | BTC价格  | MARA mNAV | MSTR mNAV | MARA价格 | MSTR价格');
  for (const s of samples) {
    const date = s.time.split('T')[0];
    console.log(`${date} | $${s.btc_price.toFixed(0).padStart(6)} |   ${s.premium?.toFixed(3) || 'N/A'}x  |   ${s.mstr_mnav?.toFixed(3) || 'N/A'}x  | $${s.mara_price?.toFixed(2).padStart(6)} | $${s.mstr_price?.toFixed(2).padStart(7)}`);
  }

  // Oct 14 验证
  const oct14 = db.prepare("SELECT * FROM snapshots WHERE time LIKE '2025-10-14%'").get();
  if (oct14) {
    console.log(`\n=== Oct 14, 2025 ===`);
    console.log(`MARA mNAV: ${oct14.premium?.toFixed(3)}x`);
    console.log(`MSTR mNAV: ${oct14.mstr_mnav?.toFixed(3)}x`);
  }

  db.close();
}

main().catch(e => { console.error(e); process.exit(1); });
