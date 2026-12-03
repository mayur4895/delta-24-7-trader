const https = require('https');

const ALERT_ONLY_FOREX_SYMBOLS = new Set(['XAUUSD', 'XAGUSD']);

const FOREX_META = {
    XAUUSD: {
        pair: 'XAU/USD',
        name: 'Real Gold (Spot / COMEX)',
        yahooSymbol: 'GC=F',
        comexTv: 'COMEX:GC1!',
        oandaTv: 'OANDA:XAUUSD',
        swissPath: 'XAU/USD',
        decimals: 2
    },
    XAGUSD: {
        pair: 'XAG/USD',
        name: 'Real Silver (Spot / COMEX)',
        yahooSymbol: 'SI=F',
        comexTv: 'COMEX:SI1!',
        oandaTv: 'OANDA:XAGUSD',
        swissPath: 'XAG/USD',
        decimals: 3
    }
};

function isForexAnalysisSymbol(symbol) {
    return ALERT_ONLY_FOREX_SYMBOLS.has(String(symbol || '').toUpperCase());
}

function httpGetJson(url, timeoutMs = 8000) {
    return new Promise((resolve, reject) => {
        const req = https.get(
            url,
            {
                headers: {
                    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
                    Accept: 'application/json'
                }
            },
            (res) => {
                let data = '';
                res.on('data', (chunk) => {
                    data += chunk;
                });
                res.on('end', () => {
                    if (res.statusCode && res.statusCode >= 400) {
                        return reject(new Error(`HTTP ${res.statusCode} from ${url}`));
                    }
                    try {
                        resolve(JSON.parse(data));
                    } catch (err) {
                        reject(err);
                    }
                });
            }
        );
        req.setTimeout(timeoutMs, () => {
            req.destroy(new Error(`Request timeout (${timeoutMs}ms): ${url}`));
        });
        req.on('error', reject);
    });
}

function aggregate1hTo4h(candles1h) {
    if (!Array.isArray(candles1h) || candles1h.length === 0) return [];
    const bucketMs = 4 * 60 * 60 * 1000;
    const buckets = new Map();

    for (const c of candles1h) {
        const key = Math.floor(c.time / bucketMs) * bucketMs;
        const existing = buckets.get(key);
        if (!existing) {
            buckets.set(key, {
                time: key,
                open: c.open,
                high: c.high,
                low: c.low,
                close: c.close,
                volume: c.volume || 0
            });
        } else {
            if (c.high > existing.high) existing.high = c.high;
            if (c.low < existing.low) existing.low = c.low;
            existing.close = c.close;
            existing.volume += c.volume || 0;
        }
    }

    return Array.from(buckets.values()).sort((a, b) => a.time - b.time);
}

/**
 * Fetch real COMEX OHLCV candles (GC=F / SI=F) for XAUUSD / XAGUSD analysis.
 * Supports resolutions '15' (15m), '60' (1h), and '240' (4h aggregated from 1h).
 */
async function fetchForexAnalysisCandles(symbol, resolution = '15') {
    const clean = String(symbol || '').toUpperCase();
    const meta = FOREX_META[clean];
    if (!meta) return [];

    const interval = resolution === '15' ? '15m' : '1h';
    const range = resolution === '15' ? '1mo' : '3mo';
    const url = `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(meta.yahooSymbol)}?interval=${interval}&range=${range}`;

    const parsed = await httpGetJson(url, 9000);
    const result = parsed?.chart?.result?.[0];
    const timestamps = result?.timestamp || [];
    const quote = result?.indicators?.quote?.[0] || {};
    const opens = quote.open || [];
    const highs = quote.high || [];
    const lows = quote.low || [];
    const closes = quote.close || [];
    const vols = quote.volume || [];

    const candles = [];
    for (let i = 0; i < timestamps.length; i++) {
        const o = opens[i];
        const h = highs[i];
        const l = lows[i];
        const c = closes[i];
        if (
            Number.isFinite(o) &&
            Number.isFinite(h) &&
            Number.isFinite(l) &&
            Number.isFinite(c) &&
            o > 0 &&
            h > 0 &&
            l > 0 &&
            c > 0
        ) {
            candles.push({
                time: timestamps[i] * 1000,
                open: o,
                high: h,
                low: l,
                close: c,
                volume: Number.isFinite(vols[i]) ? vols[i] : 0
            });
        }
    }

    if (resolution === '240') {
        return aggregate1hTo4h(candles);
    }
    return candles;
}

/**
 * Fetch live institutional Spot (OANDA / Swissquote XAU/USD & XAG/USD) and COMEX quote
 */
async function fetchForexLiveSnapshot(symbol) {
    const clean = String(symbol || '').toUpperCase();
    const meta = FOREX_META[clean];
    if (!meta) return null;

    const [yahooRes, swissRes] = await Promise.allSettled([
        httpGetJson(
            `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(meta.yahooSymbol)}?interval=1m&range=1d`,
            5000
        ),
        httpGetJson(
            `https://forex-data-feed.swissquote.com/public-quotes/bboquotes/instrument/${meta.swissPath}`,
            5000
        )
    ]);

    let comexPrice = null;
    if (yahooRes.status === 'fulfilled') {
        const p = yahooRes.value?.chart?.result?.[0]?.meta?.regularMarketPrice;
        if (Number.isFinite(p) && p > 0) comexPrice = p;
    }

    let spotPrice = null;
    let spotBid = null;
    let spotAsk = null;
    if (swissRes.status === 'fulfilled' && Array.isArray(swissRes.value)) {
        const book = swissRes.value[0]?.spreadProfilePrices?.[0];
        if (book && Number.isFinite(book.bid) && Number.isFinite(book.ask)) {
            spotBid = book.bid;
            spotAsk = book.ask;
            spotPrice = parseFloat(((book.bid + book.ask) / 2).toFixed(meta.decimals));
        }
    }

    return {
        symbol: clean,
        pair: meta.pair,
        comexSymbol: meta.comexTv,
        oandaSymbol: meta.oandaTv,
        comexPrice,
        spotPrice,
        spotBid,
        spotAsk
    };
}

module.exports = {
    ALERT_ONLY_FOREX_SYMBOLS,
    FOREX_META,
    isForexAnalysisSymbol,
    fetchForexAnalysisCandles,
    fetchForexLiveSnapshot
};
