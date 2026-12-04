const WebSocket = require('ws');
const https = require('https');

const ALERT_ONLY_FOREX_SYMBOLS = new Set(['XAUUSD', 'XAGUSD']);

const FOREX_META = {
    XAUUSD: {
        pair: 'XAU/USD',
        name: 'Real Gold (OANDA)',
        oandaTv: 'OANDA:XAUUSD',
        decimals: 2
    },
    XAGUSD: {
        pair: 'XAG/USD',
        name: 'Real Silver (OANDA)',
        oandaTv: 'OANDA:XAGUSD',
        decimals: 4
    }
};

const candleCache = new Map(); // key: `${symbol}_${resolution}` -> { ts, candles }
const CANDLE_CACHE_TTL_MS = 8000;

function isForexAnalysisSymbol(symbol) {
    return ALERT_ONLY_FOREX_SYMBOLS.has(String(symbol || '').toUpperCase());
}

function tvEncode(m, p) {
    const body = JSON.stringify({ m, p });
    return `~m~${body.length}~m~${body}`;
}

function tvSplitMessages(rawStr) {
    return String(rawStr || '').split(/~m~\d+~m~/).filter(Boolean);
}

/**
 * Fetch exact OANDA OHLCV candles from TradingView WebSocket (OANDA:XAUUSD / OANDA:XAGUSD)
 */
async function fetchOandaCandlesFromTv(tvSymbol, resolution = '15', count = 300) {
    return new Promise((resolve, reject) => {
        let settled = false;
        const barsMap = new Map();
        const cs = `cs_${Math.random().toString(36).slice(2, 10)}`;
        const ws = new WebSocket('wss://data.tradingview.com/socket.io/websocket', {
            headers: { Origin: 'https://www.tradingview.com' }
        });

        const finish = (err = null) => {
            if (settled) return;
            settled = true;
            clearTimeout(timer);
            try { ws.close(); } catch (_) {}
            if (err && barsMap.size === 0) return reject(err);
            const sorted = Array.from(barsMap.values()).sort((a, b) => a.time - b.time);
            resolve(sorted);
        };

        const timer = setTimeout(() => finish(null), 6500);

        ws.on('open', () => {
            try {
                ws.send(tvEncode('set_auth_token', ['unauthorized_user_token']));
                ws.send(tvEncode('chart_create_session', [cs, '']));
                ws.send(
                    tvEncode('resolve_symbol', [
                        cs,
                        'sds_sym_1',
                        `=${JSON.stringify({ symbol: tvSymbol, adjustment: 'splits' })}`
                    ])
                );
                ws.send(tvEncode('create_series', [cs, 'sds_1', 's1', 'sds_sym_1', String(resolution), count]));
            } catch (e) {
                finish(e);
            }
        });

        ws.on('message', (raw) => {
            const parts = tvSplitMessages(raw.toString());
            for (const part of parts) {
                if (part.startsWith('~h~')) {
                    try { ws.send(`~m~${part.length}~m~${part}`); } catch (_) {}
                    continue;
                }
                try {
                    const obj = JSON.parse(part);
                    if (obj.m === 'timescale_update' || obj.m === 'du') {
                        const list = obj.p?.[1]?.sds_1?.s || [];
                        for (const item of list) {
                            const v = item?.v;
                            if (Array.isArray(v) && v.length >= 5) {
                                const timeMs = Number(v[0]) * 1000;
                                const open = Number(v[1]);
                                const high = Number(v[2]);
                                const low = Number(v[3]);
                                const close = Number(v[4]);
                                const volume = Number(v[5] || 0);
                                if (Number.isFinite(timeMs) && Number.isFinite(open) && Number.isFinite(close)) {
                                    barsMap.set(timeMs, { time: timeMs, open, high, low, close, volume });
                                }
                            }
                        }
                    } else if (obj.m === 'series_completed') {
                        finish(null);
                        return;
                    }
                } catch (_) {}
            }
        });

        ws.on('error', (err) => finish(err));
    });
}

/**
 * Fetch exact OANDA OHLCV candles ('15' or '60', or '240' strictly for macro trend filter)
 */
async function fetchForexAnalysisCandles(symbol, resolution = '15') {
    const clean = String(symbol || '').toUpperCase();
    const meta = FOREX_META[clean];
    if (!meta) return [];

    const cacheKey = `${clean}_${resolution}`;
    const cached = candleCache.get(cacheKey);
    if (cached && (Date.now() - cached.ts) < CANDLE_CACHE_TTL_MS && cached.candles.length > 0) {
        return cached.candles;
    }

    const candles = await fetchOandaCandlesFromTv(meta.oandaTv, resolution, 300);
    if (candles.length > 0) {
        candleCache.set(cacheKey, { ts: Date.now(), candles });
    }
    return candles;
}

/**
 * Fetch live real-time OANDA quotes for both XAU/USD and XAG/USD in one fast TradingView WS call
 */
async function fetchAllOandaQuotes() {
    const results = new Map();
    const tvToSym = {
        'OANDA:XAUUSD': 'XAUUSD',
        'OANDA:XAGUSD': 'XAGUSD'
    };

    try {
        await new Promise((resolve) => {
            let settled = false;
            const qs = `qs_${Math.random().toString(36).slice(2, 10)}`;
            const ws = new WebSocket('wss://data.tradingview.com/socket.io/websocket', {
                headers: { Origin: 'https://www.tradingview.com' }
            });

            const done = () => {
                if (settled) return;
                settled = true;
                clearTimeout(timer);
                try { ws.close(); } catch (_) {}
                resolve();
            };

            const timer = setTimeout(done, 4500);

            ws.on('open', () => {
                try {
                    ws.send(tvEncode('set_auth_token', ['unauthorized_user_token']));
                    ws.send(tvEncode('quote_create_session', [qs]));
                    ws.send(tvEncode('quote_set_fields', [qs, 'lp', 'bid', 'ask', 'ch', 'chp']));
                    ws.send(tvEncode('quote_add_symbols', [qs, 'OANDA:XAUUSD', 'OANDA:XAGUSD']));
                } catch (_) {
                    done();
                }
            });

            ws.on('message', (raw) => {
                for (const part of tvSplitMessages(raw.toString())) {
                    if (part.startsWith('~h~')) {
                        try { ws.send(`~m~${part.length}~m~${part}`); } catch (_) {}
                        continue;
                    }
                    try {
                        const obj = JSON.parse(part);
                        if (obj.m === 'qsd' && obj.p?.[1]?.n) {
                            const tvSym = obj.p[1].n;
                            const sym = tvToSym[tvSym];
                            if (!sym) continue;
                            const meta = FOREX_META[sym];
                            const v = obj.p[1].v || {};
                            const prev = results.get(sym) || { symbol: sym, pair: meta.pair, oandaSymbol: meta.oandaTv };
                            const lp = Number.isFinite(Number(v.lp)) ? Number(v.lp) : prev.oandaPrice;
                            const bid = Number.isFinite(Number(v.bid)) ? Number(v.bid) : prev.bid;
                            const ask = Number.isFinite(Number(v.ask)) ? Number(v.ask) : prev.ask;
                            results.set(sym, {
                                symbol: sym,
                                pair: meta.pair,
                                oandaSymbol: meta.oandaTv,
                                oandaPrice: lp ?? (bid && ask ? parseFloat(((bid + ask) / 2).toFixed(meta.decimals)) : null),
                                bid: bid ?? null,
                                ask: ask ?? null
                            });
                            if (results.get('XAUUSD')?.oandaPrice && results.get('XAGUSD')?.oandaPrice) {
                                done();
                                return;
                            }
                        }
                    } catch (_) {}
                }
            });

            ws.on('error', done);
        });
    } catch (_) {}

    // Lightweight OANDA:XAUUSD CFD fallback if WS missed gold
    if (!results.get('XAUUSD')?.oandaPrice) {
        try {
            const payload = JSON.stringify({
                symbols: { tickers: ['OANDA:XAUUSD'] },
                columns: ['close']
            });
            const p = await new Promise((resolve) => {
                const req = https.request(
                    'https://scanner.tradingview.com/cfd/scan',
                    {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(payload) }
                    },
                    (res) => {
                        let d = '';
                        res.on('data', c => d += c);
                        res.on('end', () => {
                            try {
                                const j = JSON.parse(d);
                                resolve(j?.data?.[0]?.d?.[0] || null);
                            } catch { resolve(null); }
                        });
                    }
                );
                req.on('error', () => resolve(null));
                req.setTimeout(3500, () => { req.destroy(); resolve(null); });
                req.write(payload);
                req.end();
            });
            if (Number.isFinite(Number(p)) && Number(p) > 0) {
                results.set('XAUUSD', {
                    symbol: 'XAUUSD',
                    pair: 'XAU/USD',
                    oandaSymbol: 'OANDA:XAUUSD',
                    oandaPrice: Number(p),
                    bid: null,
                    ask: null
                });
            }
        } catch (_) {}
    }

    return results;
}

async function fetchForexLiveSnapshot(symbol) {
    const clean = String(symbol || '').toUpperCase();
    if (!isForexAnalysisSymbol(clean)) return null;
    const all = await fetchAllOandaQuotes();
    return all.get(clean) || null;
}

module.exports = {
    ALERT_ONLY_FOREX_SYMBOLS,
    FOREX_META,
    isForexAnalysisSymbol,
    fetchForexAnalysisCandles,
    fetchForexLiveSnapshot,
    fetchAllOandaQuotes
};
