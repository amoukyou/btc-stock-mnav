const express = require('express');
const Database = require('better-sqlite3');
const path = require('path');
const https = require('https');
const http = require('http');

const app = express();
const PORT = 3456;

// ========== 交易时间判断 (美东时间) ==========
function isMarketHours() {
  // 获取美东时间
  const now = new Date();
  const et = new Date(now.toLocaleString('en-US', { timeZone: 'America/New_York' }));
  const day = et.getDay(); // 0=周日, 6=周六
  const h = et.getHours();
  const m = et.getMinutes();
  const mins = h * 60 + m;
  // 周末不算
  if (day === 0 || day === 6) return false;
  // 盘前 4:00 ~ 盘后 20:00 (美东)
  return mins >= 240 && mins <= 1200;
}

function getInterval() {
  return isMarketHours() ? 60 * 1000 : 10 * 60 * 1000; // 开盘1分钟, 非开盘10分钟
}

let fetchTimer = null;
function scheduleNext() {
  if (fetchTimer) clearTimeout(fetchTimer);
  const interval = getInterval();
  fetchTimer = setTimeout(async () => {
    await fetchAndStore();
    scheduleNext();
  }, interval);
}

// ========== 数据库 ==========
const db = new Database(path.join(__dirname, 'data.db'));
db.pragma('journal_mode = WAL');

// 确保表有所有需要的列（兼容旧表）
db.exec(`
  CREATE TABLE IF NOT EXISTS snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    time TEXT NOT NULL,
    btc_price REAL,
    ibit_btc_holdings REAL, ibit_shares REAL, ibit_price REAL, ibit_bps REAL,
    mara_btc_holdings REAL, mara_shares REAL, mara_price REAL, mara_bps REAL,
    mara_debt REAL, mara_cash REAL, premium REAL, hedge_ratio REAL,
    mstr_btc_holdings REAL, mstr_shares REAL, mstr_price REAL, mstr_bps REAL,
    mstr_debt REAL, mstr_cash REAL, mstr_mnav REAL
  );
  CREATE INDEX IF NOT EXISTS idx_time ON snapshots(time);
`);

// 自动补列（如果旧表缺列）
const cols = db.prepare("PRAGMA table_info(snapshots)").all().map(c => c.name);
for (const col of ['mara_debt','mara_cash','mstr_btc_holdings','mstr_shares','mstr_price','mstr_bps','mstr_debt','mstr_cash','mstr_mnav']) {
  if (!cols.includes(col)) db.exec(`ALTER TABLE snapshots ADD COLUMN ${col} REAL`);
}

let latestCache = null;

// ========== HTTP请求工具 ==========
function httpGet(url) {
  return new Promise((resolve, reject) => {
    const mod = url.startsWith('https') ? https : http;
    const req = mod.get(url, { headers: { 'User-Agent': 'Mozilla/5.0' } }, res => {
      if (res.statusCode >= 300 && res.statusCode < 400 && res.headers.location) {
        return httpGet(res.headers.location).then(resolve).catch(reject);
      }
      if (res.statusCode !== 200) { res.resume(); return reject(new Error(`HTTP ${res.statusCode}`)); }
      let data = '';
      res.on('data', chunk => data += chunk);
      res.on('end', () => resolve(data));
    });
    req.on('error', reject);
    req.setTimeout(15000, () => { req.destroy(); reject(new Error('超时')); });
  });
}

// ========== 数据源 ==========
async function fetchBtcPrice() {
  try {
    const raw = await httpGet('https://api.coingecko.com/api/v3/simple/price?ids=bitcoin&vs_currencies=usd');
    const data = JSON.parse(raw);
    if (data.bitcoin?.usd) { console.log(`[CoinGecko] BTC = $${data.bitcoin.usd}`); return data.bitcoin.usd; }
  } catch (e) { console.error('[CoinGecko] 失败:', e.message); }
  return null;
}

async function fetchIbitHoldings() {
  const result = { btcHoldings: null, shares: null };
  try {
    const csv = await httpGet('https://www.blackrock.com/us/individual/products/333011/fund/1464253357814.ajax?fileType=csv&fileName=IBIT_holdings&dataType=fund');
    for (const line of csv.split('\n')) {
      if (line.includes('BTC') && /bitcoin/i.test(line)) {
        const nums = line.match(/[\d,]+\.?\d*/g);
        if (nums) for (const n of nums) { const v = parseFloat(n.replace(/,/g, '')); if (v > 10000 && v < 5000000) { result.btcHoldings = v; break; } }
      }
    }
    console.log(`[贝莱德] IBIT BTC持仓: ${result.btcHoldings}`);
  } catch (e) { console.error('[贝莱德] CSV获取失败:', e.message); }
  try {
    const html = await httpGet('https://www.blackrock.com/us/individual/products/333011/ishares-bitcoin-trust');
    const m = html.match(/Shares\s*Outstanding[\s\S]*?([\d,]{8,})/i);
    if (m) { result.shares = parseFloat(m[1].replace(/,/g, '')); console.log(`[贝莱德] IBIT 流通股: ${result.shares}`); }
  } catch (e) { console.error('[贝莱德] 页面获取失败:', e.message); }
  return result;
}

async function fetchYahooPrice(ticker) {
  try {
    const raw = await httpGet(`https://query1.finance.yahoo.com/v8/finance/chart/${ticker}?interval=1d&range=5d`);
    const data = JSON.parse(raw);
    const res = data?.chart?.result?.[0];
    if (!res) return null;
    const closes = res.indicators?.quote?.[0]?.close;
    if (closes) for (let i = closes.length - 1; i >= 0; i--) if (closes[i] != null) { console.log(`[Yahoo] ${ticker} = $${closes[i].toFixed(2)}`); return closes[i]; }
    const fb = res.meta?.previousClose || res.meta?.regularMarketPrice;
    if (fb) console.log(`[Yahoo] ${ticker} = $${fb} (fallback)`);
    return fb || null;
  } catch (e) { console.error(`[Yahoo] ${ticker} 失败:`, e.message); return null; }
}

async function fetchMaraHoldings() {
  try {
    const html = await httpGet('https://bitcointreasuries.net/');
    const idx = html.indexOf('MARA');
    if (idx > -1) {
      const chunk = html.substring(idx, idx + 3000);
      const nums = chunk.match(/>([\d,]{4,7})</g);
      if (nums) for (const n of nums) { const v = parseFloat(n.replace(/[>,]/g, '')); if (v > 10000 && v < 500000) { console.log(`[BitcoinTreasuries] MARA BTC: ${v}`); return v; } }
    }
  } catch (e) { console.error('[BitcoinTreasuries] 失败:', e.message); }
  return null;
}

async function fetchMaraShares() {
  try {
    const raw = await httpGet('https://query1.finance.yahoo.com/v10/finance/quoteSummary/MARA?modules=defaultKeyStatistics');
    const data = JSON.parse(raw);
    const shares = data?.quoteSummary?.result?.[0]?.defaultKeyStatistics?.sharesOutstanding?.raw;
    if (shares) { console.log(`[Yahoo] MARA 流通股: ${shares}`); return shares; }
  } catch (e) { console.error('[Yahoo] MARA股数获取失败:', e.message); }
  return null;
}

// ========== 获取 + 存库 ==========
function getLastValid() {
  return db.prepare('SELECT * FROM snapshots ORDER BY id DESC LIMIT 1').get();
}

async function fetchAndStore() {
  console.log(`\n===== 数据刷新 ${new Date().toLocaleString('zh-CN')} =====`);
  const prev = getLastValid();

  const [btcPrice, ibitData, ibitPrice, maraPrice, mstrPrice, maraBtc, maraShares] = await Promise.all([
    fetchBtcPrice(),
    fetchIbitHoldings(),
    fetchYahooPrice('IBIT'),
    fetchYahooPrice('MARA'),
    fetchYahooPrice('MSTR'),
    fetchMaraHoldings(),
    fetchMaraShares()
  ]);

  const snap = {
    btcPrice: btcPrice || prev?.btc_price || 87000,
    ibitBtc: ibitData.btcHoldings || prev?.ibit_btc_holdings || 573394,
    ibitShares: ibitData.shares || prev?.ibit_shares || 1363200000,
    ibitPrice: ibitPrice || prev?.ibit_price || 40.34,
    maraBtc: maraBtc || prev?.mara_btc_holdings || 46376,
    maraShares: maraShares || prev?.mara_shares || 380234635,
    maraPrice: maraPrice || prev?.mara_price || 14.50,
    maraDebt: prev?.mara_debt || 3600000000,
    maraCash: prev?.mara_cash || 547000000,
    mstrPrice: mstrPrice || prev?.mstr_price || 139.81,
    mstrBtc: prev?.mstr_btc_holdings || 717131,
    mstrShares: prev?.mstr_shares || 333752708,
    mstrDebt: prev?.mstr_debt || 8190000000,
    mstrCash: prev?.mstr_cash || 2301000000,
  };

  // IBIT
  snap.ibitBps = snap.ibitBtc / snap.ibitShares;
  // MARA
  snap.maraBps = snap.maraBtc / snap.maraShares;
  const maraEV = snap.maraPrice * snap.maraShares + snap.maraDebt - snap.maraCash;
  snap.premium = maraEV / (snap.maraBtc * snap.btcPrice);
  snap.hedgeRatio = snap.maraBps / snap.ibitBps;
  // MSTR
  snap.mstrBps = snap.mstrBtc / snap.mstrShares;
  const mstrEV = snap.mstrPrice * snap.mstrShares + snap.mstrDebt - snap.mstrCash;
  snap.mstrMnav = mstrEV / (snap.mstrBtc * snap.btcPrice);

  db.prepare(`
    INSERT INTO snapshots (time, btc_price, ibit_btc_holdings, ibit_shares, ibit_price, ibit_bps,
      mara_btc_holdings, mara_shares, mara_price, mara_bps, mara_debt, mara_cash, premium, hedge_ratio,
      mstr_btc_holdings, mstr_shares, mstr_price, mstr_bps, mstr_debt, mstr_cash, mstr_mnav)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `).run(
    new Date().toISOString(),
    snap.btcPrice, snap.ibitBtc, snap.ibitShares, snap.ibitPrice, snap.ibitBps,
    snap.maraBtc, snap.maraShares, snap.maraPrice, snap.maraBps, snap.maraDebt, snap.maraCash, snap.premium, snap.hedgeRatio,
    snap.mstrBtc, snap.mstrShares, snap.mstrPrice, snap.mstrBps, snap.mstrDebt, snap.mstrCash, snap.mstrMnav
  );

  latestCache = snap;
  console.log(`MARA mNAV: ${snap.premium.toFixed(3)}x | MSTR mNAV: ${snap.mstrMnav.toFixed(3)}x | 对冲比: ${snap.hedgeRatio.toFixed(4)}`);
  console.log('===== 完成 =====\n');
}

// ========== API ==========
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

app.get('/api/latest', (req, res) => {
  if (latestCache) return res.json(latestCache);
  const row = getLastValid();
  if (row) {
    return res.json({
      btcPrice: row.btc_price, ibitBtc: row.ibit_btc_holdings, ibitShares: row.ibit_shares,
      ibitPrice: row.ibit_price, ibitBps: row.ibit_bps, maraBtc: row.mara_btc_holdings,
      maraShares: row.mara_shares, maraPrice: row.mara_price, maraBps: row.mara_bps,
      maraDebt: row.mara_debt, maraCash: row.mara_cash,
      premium: row.premium, hedgeRatio: row.hedge_ratio,
      mstrBtc: row.mstr_btc_holdings, mstrShares: row.mstr_shares,
      mstrPrice: row.mstr_price, mstrBps: row.mstr_bps,
      mstrDebt: row.mstr_debt, mstrCash: row.mstr_cash, mstrMnav: row.mstr_mnav,
      time: row.time
    });
  }
  res.json(null);
});

app.get('/api/history', (req, res) => {
  const days = parseInt(req.query.days) || 30;
  const since = new Date(Date.now() - days * 86400000).toISOString();
  // 先查总数，超过1000条时抽样
  const count = db.prepare('SELECT COUNT(*) as c FROM snapshots WHERE time > ?').get(since).c;
  const step = count > 1000 ? Math.ceil(count / 800) : 1;
  let rows;
  if (step > 1) {
    // 用 rowid 取模抽样，保留最近50条完整数据
    rows = db.prepare(
      `SELECT time, btc_price, ibit_bps, mara_bps, premium, hedge_ratio, ibit_price, mara_price, mara_debt, mara_cash, mstr_mnav, mstr_price, mstr_bps FROM snapshots WHERE time > ? AND (id % ? = 0 OR id >= (SELECT MAX(id)-50 FROM snapshots)) ORDER BY time`
    ).all(since, step);
  } else {
    rows = db.prepare(
      'SELECT time, btc_price, ibit_bps, mara_bps, premium, hedge_ratio, ibit_price, mara_price, mara_debt, mara_cash, mstr_mnav, mstr_price, mstr_bps FROM snapshots WHERE time > ? ORDER BY time'
    ).all(since);
  }
  res.json(rows);
});

app.get('/api/stats', (req, res) => {
  const total = db.prepare('SELECT COUNT(*) as c FROM snapshots').get().c;
  const first = db.prepare('SELECT time FROM snapshots ORDER BY id ASC LIMIT 1').get();
  const last = db.prepare('SELECT time FROM snapshots ORDER BY id DESC LIMIT 1').get();
  const market = isMarketHours();
  const interval = getInterval() / 1000;
  res.json({ total, first: first?.time, last: last?.time, market, interval });
});

// 手动刷新
app.post('/api/refresh', async (req, res) => {
  try {
    await fetchAndStore();
    scheduleNext(); // 重置定时器
    res.json({ ok: true });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

// ========== 启动 ==========
app.listen(PORT, async () => {
  console.log(`服务已启动: http://localhost:${PORT}`);
  await fetchAndStore();
  scheduleNext();
});
