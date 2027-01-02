/**
 * Forex Factory & Economic Calendar News Filter Module
 * 
 * Extracts high-impact economic events (CPI, FOMC, NFP, etc.) from Forex Factory's
 * weekly calendar feed and enforces a pre/post-news trading lockout to protect
 * against unpredictable volatility, slippage, and spread blowouts.
 */

const fs = require('fs');
const path = require('path');
const https = require('https');

const CACHE_FILE = path.join(__dirname, 'news_cache.json');
const CALENDAR_URL = 'https://nfs.faireconomy.media/ff_calendar_thisweek.json';
const CACHE_TTL_MS = 60 * 60 * 1000; // 1 hour cache
const DEFAULT_PRE_NEWS_BUFFER_MINUTES = 30; // Minutes before news to block trades
const DEFAULT_POST_NEWS_BUFFER_MINUTES = 15; // Minutes after news to block trades

function fetchNewsCalendar() {
    return new Promise((resolve, reject) => {
        // Check cache first
        if (fs.existsSync(CACHE_FILE)) {
            try {
                const cacheData = JSON.parse(fs.readFileSync(CACHE_FILE, 'utf-8'));
                if (Date.now() - cacheData.timestamp < CACHE_TTL_MS) {
                    return resolve(cacheData.events);
                }
            } catch (e) {
                // Ignore corrupted cache and fetch fresh
            }
        }

        https.get(CALENDAR_URL, { headers: { 'User-Agent': 'Mozilla/5.0' } }, (res) => {
            let data = '';
            res.on('data', chunk => { data += chunk; });
            res.on('end', () => {
                try {
                    const parsed = JSON.parse(data);
                    fs.writeFileSync(CACHE_FILE, JSON.stringify({
                        timestamp: Date.now(),
                        events: parsed
                    }, null, 2), 'utf-8');
                    resolve(parsed);
                } catch (err) {
                    // If parsing fails or blocked, fallback to empty/cached
                    resolve([]);
                }
            });
        }).on('error', (err) => {
            // If network is offline, return cached or empty safely
            if (fs.existsSync(CACHE_FILE)) {
                try {
                    const cacheData = JSON.parse(fs.readFileSync(CACHE_FILE, 'utf-8'));
                    return resolve(cacheData.events || []);
                } catch (_) {}
            }
            resolve([]);
        });
    });
}

/**
 * Evaluates whether current time is within a high-impact news blackout window.
 * @param {number} preBufferMinutes - Minutes before event to block
 * @param {number} postBufferMinutes - Minutes after event to block
 * @param {string[]} currencies - Currencies to watch (default USD)
 */
async function checkNewsLockout(
    preBufferMinutes = DEFAULT_PRE_NEWS_BUFFER_MINUTES,
    postBufferMinutes = DEFAULT_POST_NEWS_BUFFER_MINUTES,
    currencies = ['USD']
) {
    const events = await fetchNewsCalendar();
    const now = Date.now();

    const activeEvents = [];

    for (const ev of events) {
        if (!currencies.includes(ev.country)) continue;
        if (ev.impact !== 'High') continue; // Red folder events only

        const eventTime = new Date(ev.date).getTime();
        const lockoutStart = eventTime - (preBufferMinutes * 60 * 1000);
        const lockoutEnd = eventTime + (postBufferMinutes * 60 * 1000);

        if (now >= lockoutStart && now <= lockoutEnd) {
            activeEvents.push({
                title: ev.title,
                country: ev.country,
                impact: ev.impact,
                event_time_utc: new Date(eventTime).toISOString(),
                lockout_until_utc: new Date(lockoutEnd).toISOString(),
                minutes_remaining: Math.ceil((lockoutEnd - now) / 60000)
            });
        }
    }

    if (activeEvents.length > 0) {
        return {
            is_locked: true,
            status: 'NEWS_LOCKOUT_ACTIVE',
            message: `Trading halted: High-impact economic news window active (${activeEvents.map(e => e.title).join(', ')}).`,
            active_events: activeEvents
        };
    }

    // Find next upcoming high impact news
    const upcoming = events
        .filter(ev => currencies.includes(ev.country) && ev.impact === 'High')
        .map(ev => ({
            title: ev.title,
            country: ev.country,
            event_time_utc: new Date(ev.date).toISOString(),
            time_until_event_minutes: Math.round((new Date(ev.date).getTime() - now) / 60000)
        }))
        .filter(ev => ev.time_until_event_minutes > 0)
        .sort((a, b) => a.time_until_event_minutes - b.time_until_event_minutes)[0] || null;

    return {
        is_locked: false,
        status: 'NEWS_CLEAR',
        message: 'No high-impact economic news in immediate window.',
        next_upcoming_event: upcoming
    };
}

const RSS_GEO_CACHE_FILE = path.join(__dirname, 'geo_news_cache.json');
const GEO_CACHE_TTL_MS = 10 * 60 * 1000;
let memGeoCache = null;

const WAR_KEYWORDS = [
    'war ', 'wars ', 'missile', 'airstrike', 'air strike', 'invasion', 'retaliat',
    'nuclear', 'strait of hormuz', 'military strike', 'drone strike', 'bombing',
    'escalat', 'ceasefire collapse', 'middle east conflict', 'red sea', 'troops deploy',
    'emergency sanctions', 'israel', 'iran', 'ukraine', 'russia strike'
];
const RELIEF_KEYWORDS = [
    'ceasefire', 'peace deal', 'peace talks', 'truce agreed', 'rate cut',
    'etf inflow', 'dovish fed', 'de-escalat', 'deescalat'
];

function fetchTextUrl(url, timeoutMs = 4500) {
    return new Promise((resolve) => {
        const req = https.get(url, { headers: { 'User-Agent': 'Quantora-MacroNews/1.0' } }, (res) => {
            if (res.statusCode >= 300 && res.statusCode < 400 && res.headers.location) {
                return fetchTextUrl(res.headers.location, timeoutMs).then(resolve);
            }
            let body = '';
            res.on('data', c => body += c);
            res.on('end', () => resolve(res.statusCode === 200 ? body : ''));
        });
        req.on('error', () => resolve(''));
        req.setTimeout(timeoutMs, () => { req.destroy(); resolve(''); });
    });
}

function parseRssItems(xml, sourceName) {
    const items = [];
    const blocks = String(xml || '').match(/<item\b[\s\S]*?<\/item>/gi) || [];
    for (const blk of blocks.slice(0, 25)) {
        const tMatch = blk.match(/<title>(?:<!\[CDATA\[)?([\s\S]*?)(?:\]\]>)?<\/title>/i);
        const dMatch = blk.match(/<pubDate>([\s\S]*?)<\/pubDate>/i);
        const title = tMatch ? tMatch[1].replace(/<[^>]+>/g, '').replace(/&amp;/g, '&').trim() : '';
        const pubMs = dMatch ? new Date(dMatch[1].trim()).getTime() : Date.now();
        if (title) {
            items.push({ title, source: sourceName, pubMs: Number.isFinite(pubMs) ? pubMs : Date.now() });
        }
    }
    return items;
}

async function getGeopoliticalNewsRegime() {
    const now = Date.now();
    if (memGeoCache && (now - memGeoCache.ts) < GEO_CACHE_TTL_MS) {
        return memGeoCache.payload;
    }

    const [bbcXml, gNewsXml] = await Promise.all([
        fetchTextUrl('https://feeds.bbci.co.uk/news/world/rss.xml'),
        fetchTextUrl('https://news.google.com/rss/search?q=(war+OR+missile+OR+conflict+OR+ceasefire+OR+gold+OR+bitcoin+OR+fed)+when:1d&hl=en-US&gl=US&ceid=US:en')
    ]);

    let items = [
        ...parseRssItems(bbcXml, 'BBC World'),
        ...parseRssItems(gNewsXml, 'Google Macro')
    ];

    if (items.length === 0 && fs.existsSync(RSS_GEO_CACHE_FILE)) {
        try {
            const disk = JSON.parse(fs.readFileSync(RSS_GEO_CACHE_FILE, 'utf-8'));
            if (disk && disk.payload && (now - disk.ts) < 6 * 3600000) return disk.payload;
        } catch (_) {}
    }

    const recent12h = items.filter(it => (now - it.pubMs) <= 12 * 3600000);
    const warMatches = [];
    const reliefMatches = [];

    for (const it of recent12h) {
        const low = ` ${it.title.toLowerCase()} `;
        const isAcute = (now - it.pubMs) <= 6 * 3600000;
        if (WAR_KEYWORDS.some(k => low.includes(k))) {
            warMatches.push({ ...it, isAcute, tag: 'WAR' });
        } else if (RELIEF_KEYWORDS.some(k => low.includes(k))) {
            reliefMatches.push({ ...it, isAcute, tag: 'RELIEF' });
        }
    }

    const acuteWarCount = warMatches.filter(m => m.isAcute).length;
    let regime = 'NEUTRAL';
    let label = 'MACRO NORMAL';
    let goldBias = 'NEUTRAL';
    let cryptoBias = 'NEUTRAL';
    let impactNote = 'No acute war escalation detected in 6h headlines. Standard Top-Down S&D execution active.';

    if (acuteWarCount >= 2 || warMatches.length >= 4) {
        regime = 'WAR_RISK_OFF';
        label = 'WAR / GEOPOLITICAL RISK-OFF';
        goldBias = 'SAFE_HAVEN_BULLISH';
        cryptoBias = 'RISK_OFF_BEARISH';
        impactNote = `War/conflict risk active (${warMatches.length} recent headlines): Gold/PAXG prioritizes Safe-Haven LONGs (blocks SELL); Crypto restricts risky BUY unless 1D+4H strictly Bullish.`;
    } else if (reliefMatches.length >= 2 && warMatches.length === 0) {
        regime = 'DEESCALATION_RISK_ON';
        label = 'DE-ESCALATION / RISK-ON';
        goldBias = 'CAUTIOUS_COOLING';
        cryptoBias = 'RISK_ON_BULLISH';
        impactNote = `Ceasefire/macro-relief tone (${reliefMatches.length} headlines): Risk-On environment supporting Crypto & clean Top-Down S&D setups.`;
    }

    const headlines = [...warMatches, ...reliefMatches]
        .sort((a, b) => b.pubMs - a.pubMs)
        .slice(0, 6)
        .map(h => ({
            title: h.title,
            source: h.source,
            pubDateIso: new Date(h.pubMs).toISOString(),
            tag: h.tag
        }));

    const payload = {
        regime,
        label,
        goldBias,
        cryptoBias,
        matchedCount: warMatches.length + reliefMatches.length,
        acuteWarCount,
        impactNote,
        headlines,
        fetchedAt: new Date(now).toISOString()
    };

    memGeoCache = { ts: now, payload };
    try {
        fs.writeFileSync(RSS_GEO_CACHE_FILE, JSON.stringify({ ts: now, payload }, null, 2), 'utf-8');
    } catch (_) {}

    return payload;
}

module.exports = {
    fetchNewsCalendar,
    checkNewsLockout,
    getGeopoliticalNewsRegime
};

if (require.main === module) {
    (async () => {
        console.log('Testing Forex Factory News Filter...');
        const status = await checkNewsLockout();
        console.log(JSON.stringify(status, null, 2));
    })();
}
