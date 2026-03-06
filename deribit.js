const WebSocket = require('ws');

// Deribit 公共 WebSocket API (无需认证)
const DERIBIT_WS = 'wss://www.deribit.com/ws/api/v2';

class DeribitClient {
  constructor(db) {
    this.db = db;
    this.ws = null;
    this.dvol = null;
    this.optionsChain = [];
    this.lastFetch = 0;
    this.reconnectDelay = 5000;
    this.msgId = 0;
    this.pendingCallbacks = new Map();
    this.connected = false;

    // 初始化数据库表
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS dvol_history (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        time TEXT NOT NULL,
        dvol REAL NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_dvol_time ON dvol_history(time);

      CREATE TABLE IF NOT EXISTS options_snapshots (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        time TEXT NOT NULL,
        expiry TEXT NOT NULL,
        strike REAL NOT NULL,
        type TEXT NOT NULL,
        mark_price REAL,
        mark_iv REAL,
        bid_iv REAL,
        ask_iv REAL,
        delta REAL,
        gamma REAL,
        vega REAL,
        theta REAL,
        open_interest REAL,
        volume REAL,
        underlying_price REAL
      );
      CREATE INDEX IF NOT EXISTS idx_opt_time ON options_snapshots(time);
    `);

    this.connect();
    // 每5分钟抓一次完整期权链
    this.fetchInterval = setInterval(() => this.fetchOptionsChain(), 5 * 60 * 1000);
  }

  connect() {
    if (this.ws) {
      try { this.ws.close(); } catch(e) {}
    }

    console.log('[Deribit] 正在连接 WebSocket...');
    this.ws = new WebSocket(DERIBIT_WS);

    this.ws.on('open', () => {
      console.log('[Deribit] WebSocket 已连接');
      this.connected = true;
      this.reconnectDelay = 5000;
      // 订阅 DVOL
      this.subscribe(['deribit_volatility_index.btc_usd']);
      // 立即获取期权链
      this.fetchOptionsChain();
    });

    this.ws.on('message', (raw) => {
      try {
        const msg = JSON.parse(raw.toString());
        // 处理 RPC 响应
        if (msg.id != null && this.pendingCallbacks.has(msg.id)) {
          const cb = this.pendingCallbacks.get(msg.id);
          this.pendingCallbacks.delete(msg.id);
          cb(msg.error, msg.result);
          return;
        }
        // 处理订阅推送
        if (msg.method === 'subscription') {
          this.handleSubscription(msg.params);
        }
      } catch (e) {
        console.error('[Deribit] 消息解析失败:', e.message);
      }
    });

    this.ws.on('close', () => {
      console.log('[Deribit] WebSocket 断开，将在', this.reconnectDelay/1000, '秒后重连');
      this.connected = false;
      setTimeout(() => this.connect(), this.reconnectDelay);
      this.reconnectDelay = Math.min(this.reconnectDelay * 1.5, 60000);
    });

    this.ws.on('error', (err) => {
      console.error('[Deribit] WebSocket 错误:', err.message);
    });
  }

  send(method, params = {}) {
    return new Promise((resolve, reject) => {
      if (!this.ws || this.ws.readyState !== WebSocket.OPEN) {
        return reject(new Error('WebSocket 未连接'));
      }
      const id = ++this.msgId;
      const msg = { jsonrpc: '2.0', id, method, params };
      this.pendingCallbacks.set(id, (err, result) => {
        if (err) reject(new Error(err.message || JSON.stringify(err)));
        else resolve(result);
      });
      this.ws.send(JSON.stringify(msg));
      // 超时清理
      setTimeout(() => {
        if (this.pendingCallbacks.has(id)) {
          this.pendingCallbacks.delete(id);
          reject(new Error('RPC 超时'));
        }
      }, 15000);
    });
  }

  subscribe(channels) {
    this.send('public/subscribe', { channels }).catch(e => {
      console.error('[Deribit] 订阅失败:', e.message);
    });
  }

  handleSubscription(params) {
    const channel = params.channel;
    const data = params.data;

    if (channel === 'deribit_volatility_index.btc_usd') {
      this.dvol = {
        volatility: data.volatility,
        estimated: data.estimated_delivery,
        time: new Date(data.timestamp).toISOString()
      };
      // 每10分钟存一次 DVOL
      const now = Date.now();
      if (now - this.lastDvolSave > 10 * 60 * 1000) {
        this.lastDvolSave = now;
        try {
          this.db.prepare('INSERT INTO dvol_history (time, dvol) VALUES (?, ?)').run(
            this.dvol.time, this.dvol.volatility
          );
        } catch(e) { console.error('[Deribit] DVOL 存储失败:', e.message); }
      }
    }
  }

  async fetchOptionsChain() {
    if (!this.connected) return;
    try {
      // 获取 BTC 期权列表
      const instruments = await this.send('public/get_instruments', {
        currency: 'BTC', kind: 'option', expired: false
      });

      // 按到期日分组，只取最近4个到期日
      const byExpiry = {};
      for (const inst of instruments) {
        const exp = inst.expiration_timestamp;
        const expDate = new Date(exp).toISOString().split('T')[0];
        if (!byExpiry[expDate]) byExpiry[expDate] = [];
        byExpiry[expDate].push(inst);
      }
      const expiries = Object.keys(byExpiry).sort().slice(0, 6);

      // 获取 BTC 当前价格用于筛选 ATM 附近的行权价
      const ticker = await this.send('public/ticker', { instrument_name: 'BTC-PERPETUAL' });
      const btcPrice = ticker.last_price;

      // 对每个到期日，只取 ATM ±30% 范围内的期权
      const relevantInstruments = [];
      for (const exp of expiries) {
        const insts = byExpiry[exp];
        for (const inst of insts) {
          if (inst.strike >= btcPrice * 0.7 && inst.strike <= btcPrice * 1.3) {
            relevantInstruments.push(inst.instrument_name);
          }
        }
      }

      // 批量获取 book summary
      const summaries = await this.send('public/get_book_summary_by_currency', {
        currency: 'BTC', kind: 'option'
      });

      const relevantSet = new Set(relevantInstruments);
      const now = new Date().toISOString();
      const chain = [];

      const insertStmt = this.db.prepare(`
        INSERT INTO options_snapshots (time, expiry, strike, type, mark_price, mark_iv,
          bid_iv, ask_iv, delta, gamma, vega, theta, open_interest, volume, underlying_price)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `);

      const insertMany = this.db.transaction((items) => {
        for (const item of items) {
          insertStmt.run(
            item.time, item.expiry, item.strike, item.type,
            item.mark_price, item.mark_iv, item.bid_iv, item.ask_iv,
            item.delta, item.gamma, item.vega, item.theta,
            item.open_interest, item.volume, item.underlying_price
          );
        }
      });

      const toInsert = [];

      for (const s of summaries) {
        if (!relevantSet.has(s.instrument_name)) continue;
        // 解析合约名: BTC-28MAR25-90000-C
        const parts = s.instrument_name.split('-');
        if (parts.length < 4) continue;
        const expiry = parts[1];
        const strike = parseFloat(parts[2]);
        const type = parts[3]; // C or P

        const item = {
          instrument: s.instrument_name,
          expiry,
          strike,
          type,
          mark_price: s.mark_price * btcPrice, // BTC计价转USD
          mark_iv: s.mark_iv,
          bid_iv: s.bid_iv,
          ask_iv: s.ask_iv,
          delta: s.delta,
          gamma: s.gamma,
          vega: s.vega,
          theta: s.theta,
          open_interest: s.open_interest,
          volume: s.volume_usd,
          underlying_price: btcPrice,
          time: now
        };
        chain.push(item);
        toInsert.push(item);
      }

      // 批量入库
      if (toInsert.length > 0) {
        insertMany(toInsert);
      }

      this.optionsChain = chain;
      this.lastFetch = Date.now();
      console.log(`[Deribit] 期权链更新: ${chain.length} 个合约, BTC=$${btcPrice.toFixed(0)}, DVOL=${this.dvol?.volatility?.toFixed(1) || '--'}`);

    } catch (e) {
      console.error('[Deribit] 期权链获取失败:', e.message);
    }
  }

  // ===== API 方法 =====

  getDvol() {
    return this.dvol;
  }

  getDvolHistory(hours = 24) {
    const since = new Date(Date.now() - hours * 3600000).toISOString();
    return this.db.prepare('SELECT time, dvol FROM dvol_history WHERE time > ? ORDER BY time').all(since);
  }

  getOptionsChain() {
    return this.optionsChain;
  }

  // 按到期日分组的 IV smile
  getIvSmile() {
    const byExpiry = {};
    for (const opt of this.optionsChain) {
      if (!byExpiry[opt.expiry]) byExpiry[opt.expiry] = { calls: [], puts: [] };
      const entry = { strike: opt.strike, iv: opt.mark_iv, delta: opt.delta, oi: opt.open_interest };
      if (opt.type === 'C') byExpiry[opt.expiry].calls.push(entry);
      else byExpiry[opt.expiry].puts.push(entry);
    }
    // 排序
    for (const exp of Object.keys(byExpiry)) {
      byExpiry[exp].calls.sort((a, b) => a.strike - b.strike);
      byExpiry[exp].puts.sort((a, b) => a.strike - b.strike);
    }
    return byExpiry;
  }

  // IV 期限结构 (ATM IV by expiry)
  getTermStructure() {
    const btcPrice = this.optionsChain[0]?.underlying_price;
    if (!btcPrice) return [];
    const byExpiry = {};
    for (const opt of this.optionsChain) {
      if (opt.type !== 'C') continue;
      // 找最接近 ATM 的
      if (!byExpiry[opt.expiry] || Math.abs(opt.strike - btcPrice) < Math.abs(byExpiry[opt.expiry].strike - btcPrice)) {
        byExpiry[opt.expiry] = { expiry: opt.expiry, strike: opt.strike, iv: opt.mark_iv };
      }
    }
    return Object.values(byExpiry).sort((a, b) => {
      // 按到期日排序
      const parseExp = (s) => {
        const months = {JAN:0,FEB:1,MAR:2,APR:3,MAY:4,JUN:5,JUL:6,AUG:7,SEP:8,OCT:9,NOV:10,DEC:11};
        const m = s.match(/(\d+)([A-Z]+)(\d+)/);
        if (!m) return 0;
        return new Date(2000+parseInt(m[3]), months[m[2]]||0, parseInt(m[1])).getTime();
      };
      return parseExp(a.expiry) - parseExp(b.expiry);
    });
  }

  getStatus() {
    return {
      connected: this.connected,
      dvol: this.dvol?.volatility,
      optionsCount: this.optionsChain.length,
      lastFetch: this.lastFetch ? new Date(this.lastFetch).toISOString() : null
    };
  }

  destroy() {
    if (this.fetchInterval) clearInterval(this.fetchInterval);
    if (this.ws) this.ws.close();
  }
}

// 存储最后 DVOL 保存时间
DeribitClient.prototype.lastDvolSave = 0;

module.exports = DeribitClient;
