/**
 * 24/7 Automated Strategy Scanner for Delta Exchange India
 * 
 * Strategy: "Dual-Target Institutional Flow" (15-Minute Chart)
 * - Evaluates closed 15-minute candles on Delta Exchange
 * - Detects 4H Macro Trend (50 EMA)
 * - Detects Base Candles with >= 1.6x ATR displacement (Supply / Demand zones)
 * - Detects unmitigated zone retests
 * - Multi-Asset Analysis (XRPUSD, BTCUSD, ETHUSD, SOLUSD)
 * - Provides plain-language setup diagnostics explaining why setup is or isn't built
 */

const https = require('https');
const path = require('path');
const fs = require('fs');
const WebSocket = require('ws');

const { 
    handleTradeSignal, 
    loadConfig, 
    fetchDeltaBalance,
    fetchDeltaPositions,
    fetchDeltaOrders,
    editDeltaStopLossOrder,
    getProductId, 
    getContractMultiplier,
    maxExchangeLeverage,
    calculateAdaptiveLeverage,
    loadActiveTradingAccountsFromDb,
    recordExecutionAuditToDb,
    getRecentExecutionAuditFromDb
} = require('./delta_bridge');
const { 
    sendWhatsAppSetupFormingAlert, 
    sendWhatsAppApproachingZoneAlert, 
    sendWhatsAppTradeAlert,
    sendWhatsAppForexAlert,
    sendWhatsAppBreakevenAlert
} = require('./modules/whatsapp_notifier');
const {
    isForexAnalysisSymbol,
    fetchForexAnalysisCandles,
    fetchAllOandaQuotes
} = require('./modules/forex_feed');

const PROXIMITY_ALERT_PCT = parseFloat(process.env.PROXIMITY_ALERT_PCT || '0.15');

function isGoldOrSilverAsset(sym) {
    const clean = String(sym || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
    return clean === 'XAUUSD' || clean === 'XAGUSD' || clean === 'PAXGUSD' || clean === 'SLVONUSD' || clean === 'GOLD' || clean === 'SILVER';
}

class StrategyScanner {
    constructor(options = {}) {
        const defaultSyms = ['BTCUSD', 'ETHUSD', 'XRPUSD', 'PAXGUSD', 'SLVONUSD', 'XAUUSD', 'XAGUSD'];
        const rawSymbols = options.symbols || (options.symbol ? [options.symbol] : (process.env.SCAN_SYMBOLS ? process.env.SCAN_SYMBOLS.split(',') : defaultSyms));
        const normalized = rawSymbols.map(s => s.trim().toUpperCase()).filter(s => s && s !== 'SOLUSD');
        if (!options.symbol && process.env.DISABLE_FOREX_ALERTS !== 'true') {
            for (const fx of ['XAUUSD', 'XAGUSD']) {
                if (!normalized.includes(fx)) normalized.push(fx);
            }
        }
        this.symbols = normalized;
        this.symbol = this.symbols[0] || 'BTCUSD';
        this.intervalMs = options.intervalMs || 60 * 1000; // Check every 60s for new candle
        this.isRunning = false;
        this.timer = null;
        this.forexTimer = null;
        this.activeZones = [];
        this.logs = [];
        this.symbolStatuses = new Map();
        this.lastBarTimes = new Map();
        this.alertedZones = new Map(); // key -> timestamp (strictly prevents multiple duplicate alerts)
        this.executedZones = new Map(); // key -> timestamp (prevents double order firing across WS ticks)
        this.executingSymbols = new Set(); // concurrency lock per symbol during live WS ticks
        this.trackedPositions = new Map(); // symbol -> array of active open positions for +1R breakeven lock
        this.breakevenLocks = new Set(); // orderId lock while modifying SL to breakeven
        this.livePrices = new Map(); // symbol -> latest real-time WebSocket / COMEX price
        this.forexSpotPrices = new Map(); // symbol -> OANDA/Swissquote institutional spot quote reference
        this.executionAuditLogs = []; // in-memory history of EXECUTED + REJECTED auto-trade attempts
        this.lastBalanceCheck = {
            checkedAt: null,
            success: null,
            availableUsd: null,
            error: null,
            keyPrefix: null,
            autoExecute: true
        };
        this.ws = null;
        this.wsConnected = false;
        this.wsLastTickAt = null;
        this.wsReconnectTimer = null;
        this.wsPingTimer = null;
        this.latestStatus = {
            running: false,
            wsConnected: false,
            executionMode: 'REALTIME_WS_60S_CANDLES',
            symbols: this.symbols,
            symbol: this.symbol,
            lastScanTime: null,
            lastBarTime: null,
            candleClose: null,
            livePrice: null,
            trend: 'INITIALIZING',
            ema4h: null,
            targetZone: null,
            distancePct: null,
            summary: `24/7 Multi-Asset Scanner initialized for: ${this.symbols.join(', ')}`
        };
    }

    logMessage(msg) {
        const time = new Date().toISOString().replace('T', ' ').substring(0, 19);
        const line = `[${time}] ${msg}`;
        console.log(line);
        this.logs.unshift(line);
        if (this.logs.length > 80) this.logs.pop();
    }

    /**
     * Fetch historical candles from Delta Exchange India (or OANDA:XAUUSD / OANDA:XAGUSD for Forex analysis)
     * resolutions: '15' (15m Scalping), '60' (1h Intraday), '240' (4h macro bias filter)
     */
    async fetchDeltaCandles(symbol = this.symbol, resolution = '15', lookbackDays = null) {
        const symUpper = (symbol || '').toUpperCase();
        if (isForexAnalysisSymbol(symUpper)) {
            return await fetchForexAnalysisCandles(symUpper, resolution);
        }

        return new Promise((resolve, reject) => {
            const deltaSymbol = symUpper === 'GOLD' || symUpper === 'XAU'
                ? 'PAXGUSD'
                : (symUpper === 'SILVER' || symUpper === 'SLV' ? 'SLVONUSD' : symUpper);
            const now = Math.floor(Date.now() / 1000);
            const days = lookbackDays || (resolution === '240' ? 30 : (resolution === '60' ? 14 : 4));
            const from = now - (days * 86400);
            const url = `https://api.india.delta.exchange/v2/chart/history?symbol=${deltaSymbol}&resolution=${resolution}&from=${from}&to=${now}`;

            https.get(url, { headers: { 'User-Agent': 'Mozilla/5.0' } }, (res) => {
                let data = '';
                res.on('data', chunk => data += chunk);
                res.on('end', () => {
                    try {
                        const parsed = JSON.parse(data);
                        if (!parsed.result || !parsed.result.c || parsed.result.c.length === 0) {
                            return resolve([]);
                        }
                        const r = parsed.result;
                        const candles = [];
                        for (let i = 0; i < r.c.length; i++) {
                            candles.push({
                                time: r.t[i] * 1000,
                                open: r.o[i],
                                high: r.h[i],
                                low: r.l[i],
                                close: r.c[i],
                                volume: r.v[i] || 0
                            });
                        }
                        resolve(candles);
                    } catch (err) {
                        reject(err);
                    }
                });
            }).on('error', reject);
        });
    }

    computeATR(candles, period = 14) {
        const atrs = [];
        for (let i = 0; i < candles.length; i++) {
            if (i === 0) {
                atrs.push(candles[0].high - candles[0].low);
                continue;
            }
            const tr = Math.max(
                candles[i].high - candles[i].low,
                Math.abs(candles[i].high - candles[i - 1].close),
                Math.abs(candles[i].low - candles[i - 1].close)
            );
            atrs.push(i < period ? tr : (atrs[i - 1] * (period - 1) + tr) / period);
        }
        return atrs;
    }

    computeEMA(candles, period) {
        const k = 2 / (period + 1);
        const emas = [];
        let ema = candles[0].close;
        for (let i = 0; i < candles.length; i++) {
            ema = (candles[i].close * k) + (ema * (1 - k));
            emas.push(ema);
        }
        return emas;
    }

    /**
     * Classifies actionable trade setups into Scalping or Intraday (Swing trading disabled).
     */
    classifyTrade(riskPct, resolution = '15') {
        if (resolution === '60') {
            return {
                category: '🎯 INTRADAY',
                duration: '~2 to 8 Hours',
                timeframe: '1H',
                typicalRrr: '1:3'
            };
        }
        if (riskPct <= 0.60) {
            return {
                category: '⚡ SCALPING',
                duration: '~15 to 45 Minutes',
                timeframe: '15M',
                typicalRrr: '1:2 to 1:3'
            };
        }
        return {
            category: '🎯 INTRADAY',
            duration: '~1 to 3 Hours',
            timeframe: '15M',
            typicalRrr: '1:3'
        };
    }

    /**
     * Deep Market Setup Diagnostic for Any Crypto Asset across 15M, 1H, or 4H
     * Variant D High-Winrate Engine: 50 + 200 EMA + 4H Trend Confluence, Institutional Edge Zones Only
     */
    async analyzeMarket(targetSymbol = this.symbol, resolution = '15', options = {}) {
        const candles = await this.fetchDeltaCandles(targetSymbol, resolution);
        if (candles.length < 50) {
            return {
                symbol: targetSymbol,
                error: 'INSUFFICIENT_DATA',
                message: `Need at least 50 ${resolution}M candles; received ${candles.length}`
            };
        }

        const closedIdx = candles.length - 2;
        const closedCandle = candles[closedIdx];
        const liveCandle = candles[candles.length - 1];
        const wsTickPrice = this.livePrices ? this.livePrices.get(targetSymbol.toUpperCase()) : null;
        const currentPrice = (typeof wsTickPrice === 'number' && wsTickPrice > 0) ? wsTickPrice : liveCandle.close;

        // 1. Calculate 50 EMA + 200 EMA Macro Trend Filter
        const emaPeriod = Math.min(50, Math.floor(candles.length / 2));
        const ema200Period = Math.min(200, Math.floor(candles.length * 0.85));
        const emas = this.computeEMA(candles, emaPeriod);
        const emas200 = this.computeEMA(candles, ema200Period);
        const atrs = this.computeATR(candles, 14);

        const currentEMA = emas[closedIdx];
        const currentEMA200 = emas200[closedIdx];
        const currentATR = atrs[closedIdx];

        const localBull = closedCandle.close > currentEMA && closedCandle.close > currentEMA200;
        const localBear = closedCandle.close < currentEMA && closedCandle.close < currentEMA200;
        const htTrend = options.htTrend || null;

        let trend = localBull ? 'BULLISH' : localBear ? 'BEARISH' : 'NEUTRAL';
        if ((resolution === '15' || resolution === '60') && htTrend && htTrend !== 'NEUTRAL') {
            if (localBull && htTrend === 'BULLISH') trend = 'BULLISH';
            else if (localBear && htTrend === 'BEARISH') trend = 'BEARISH';
            else trend = 'NEUTRAL';
        }
        const isBullishTrend = trend === 'BULLISH';
        const isBearishTrend = trend === 'BEARISH';

        // 2. Identify Fresh Institutional Supply & Demand Zones (OPT9 Swing SL + 0.40% Floor + Anti-Hunt)
        const isMetal = isGoldOrSilverAsset(targetSymbol);
        const atrBufferMult = isMetal ? 0.45 : 0.40;
        const targetRrr = isMetal ? 2.5 : 2.8;
        const rrrLabel = isMetal ? '1:2.5' : '1:2.8';
        const MIN_SL_PCT = 0.004; // 0.40% minimum SL floor to stop micro-wick hunts
        const detectedZones = [];
        const maxRiskPct = resolution === '240' ? 5.0 : (resolution === '60' ? 2.5 : 2.0);
        const maxAgeBars = resolution === '15' ? 250 : 120;
        const zoneStartIdx = Math.max(3, closedIdx - maxAgeBars);

        for (let i = zoneStartIdx; i <= closedIdx; i++) {
            const p1 = candles[i - 1]; // Displacement candle
            const base = candles[i - 2]; // Base candle
            const prev = candles[i - 3]; // Prior candle for 3-candle swing protection
            const atr = atrs[i - 1];
            const p1Body = Math.abs(p1.close - p1.open);

            // Demand Zone (Bullish base before explosive expansion)
            if (p1.close > p1.open && p1Body >= atr * 1.5 && p1.close > base.high) {
                const top = parseFloat(Math.max(base.open, base.close).toFixed(4));
                const bottom = parseFloat(base.low.toFixed(4));
                const entry = isMetal
                    ? parseFloat((bottom + (top - bottom) * 0.35).toFixed(4))
                    : top;
                const swingLow = Math.min(base.low, p1.low, prev.low);
                const rawSl = swingLow - (atr * atrBufferMult);
                const minFloorSl = entry * (1 - MIN_SL_PCT);
                const sl = parseFloat(Math.min(rawSl, minFloorSl).toFixed(4));
                const risk = Math.abs(entry - sl);
                const riskPct = (risk / entry) * 100;

                if (risk > 0 && riskPct <= maxRiskPct && risk <= atr * 4.0) {
                    const tp = parseFloat((entry + (risk * targetRrr)).toFixed(4));
                    const tradeClass = this.classifyTrade(riskPct, resolution);

                    detectedZones.push({
                        type: 'DEMAND',
                        side: 'BUY',
                        top,
                        bottom,
                        sl: sl,
                        entryLimit: entry,
                        tp: tp,
                        rrrNum: targetRrr,
                        rrrLabel,
                        riskDist: parseFloat(risk.toFixed(4)),
                        rewardDist: parseFloat((risk * targetRrr).toFixed(4)),
                        riskPct: parseFloat(riskPct.toFixed(2)),
                        tradeCategory: tradeClass.category,
                        expectedDuration: tradeClass.duration,
                        timeframe: tradeClass.timeframe,
                        time: base.time,
                        createdIdx: i,
                        mitigated: false
                    });
                }
            }

            // Supply Zone (Bearish base before explosive plunge)
            if (p1.open > p1.close && p1Body >= atr * 1.5 && p1.close < base.low) {
                const top = parseFloat(base.high.toFixed(4));
                const bottom = parseFloat(Math.min(base.open, base.close).toFixed(4));
                const entry = isMetal
                    ? parseFloat((top - (top - bottom) * 0.35).toFixed(4))
                    : bottom;
                const swingHigh = Math.max(base.high, p1.high, prev.high);
                const rawSl = swingHigh + (atr * atrBufferMult);
                const minFloorSl = entry * (1 + MIN_SL_PCT);
                const sl = parseFloat(Math.max(rawSl, minFloorSl).toFixed(4));
                const risk = Math.abs(sl - entry);
                const riskPct = (risk / entry) * 100;

                if (risk > 0 && riskPct <= maxRiskPct && risk <= atr * 4.0) {
                    const tp = parseFloat((entry - (risk * targetRrr)).toFixed(4));
                    const tradeClass = this.classifyTrade(riskPct, resolution);

                    detectedZones.push({
                        type: 'SUPPLY',
                        side: 'SELL',
                        top,
                        bottom,
                        sl: sl,
                        entryLimit: entry,
                        tp: tp,
                        rrrNum: targetRrr,
                        rrrLabel,
                        riskDist: parseFloat(risk.toFixed(4)),
                        rewardDist: parseFloat((risk * targetRrr).toFixed(4)),
                        riskPct: parseFloat(riskPct.toFixed(2)),
                        tradeCategory: tradeClass.category,
                        expectedDuration: tradeClass.duration,
                        timeframe: tradeClass.timeframe,
                        time: base.time,
                        createdIdx: i,
                        mitigated: false
                    });
                }
            }
        }

        // Check zone mitigation strictly AFTER zone formation candle against V6 target entry level
        for (let z = 0; z < detectedZones.length; z++) {
            const zone = detectedZones[z];
            for (let k = zone.createdIdx + 1; k < closedIdx; k++) {
                if (zone.type === 'DEMAND' && candles[k].low <= zone.entryLimit) {
                    zone.mitigated = true;
                }
                if (zone.type === 'SUPPLY' && candles[k].high >= zone.entryLimit) {
                    zone.mitigated = true;
                }
            }
        }

        const freshDemand = detectedZones.filter(z => z.type === 'DEMAND' && !z.mitigated).slice(-1)[0];
        const freshSupply = detectedZones.filter(z => z.type === 'SUPPLY' && !z.mitigated).slice(-1)[0];

        let targetZone = null;
        let distPct = null;
        let distUsd = null;
        let setupStatus = 'NO_DISPLACEMENT_ZONE';
        let setupStatusLabel = '⚪ NO SETUP YET: CONSOLIDATING';
        let simpleExplanation = '';

        const tfLabel = resolution === '240' ? '4H' : (resolution === '60' ? '1H' : '15M');

        if (isBullishTrend && freshDemand) {
            targetZone = freshDemand;
            distUsd = parseFloat(Math.abs(currentPrice - freshDemand.entryLimit).toFixed(4));
            distPct = parseFloat((((currentPrice - freshDemand.entryLimit) / currentPrice) * 100).toFixed(2));

            // Institutional OPT9 Retest + Anti-Invalidation & Anti-Knife Crash Guard
            const isBearKnife = currentATR > 0 && (liveCandle.open - currentPrice) > (currentATR * 1.3);
            const touchedDemand = !isBearKnife &&
                                  ((closedCandle.low <= freshDemand.entryLimit && closedCandle.close > freshDemand.sl) ||
                                   (liveCandle.low <= freshDemand.entryLimit && currentPrice > freshDemand.sl)) &&
                                  currentPrice > freshDemand.sl;
            if (touchedDemand) {
                setupStatus = 'READY_FOR_EXECUTION';
                setupStatusLabel = '🟢 SETUP READY: RETEST CONFIRMED';
                simpleExplanation = `${tfLabel} OPT9 Bullish confluence (50/200 EMA + 4H aligned). Price tapped Demand Entry ($${freshDemand.entryLimit.toFixed(2)}). ${rrrLabel} RRR (+1.15R BE) long ready.`;
            } else {
                setupStatus = 'WAITING_FOR_RETEST';
                setupStatusLabel = '🟡 SETUP FORMING: WAITING FOR PULLBACK';
                simpleExplanation = `${tfLabel} OPT9 Bullish confluence (above 50/200 EMA & 4H aligned). Fresh Demand Entry at $${freshDemand.entryLimit.toFixed(2)} (SL: $${freshDemand.sl.toFixed(2)} | TP: $${freshDemand.tp.toFixed(2)}). Price is ${distPct}% ($${distUsd}) above entry.`;
            }
        } else if (isBearishTrend && freshSupply) {
            targetZone = freshSupply;
            distUsd = parseFloat(Math.abs(freshSupply.entryLimit - currentPrice).toFixed(4));
            distPct = parseFloat((((freshSupply.entryLimit - currentPrice) / currentPrice) * 100).toFixed(2));

            // Institutional OPT9 Retest + Anti-Invalidation & Anti-Knife Spike Guard
            const isBullKnife = currentATR > 0 && (currentPrice - liveCandle.open) > (currentATR * 1.3);
            const touchedSupply = !isBullKnife &&
                                  ((closedCandle.high >= freshSupply.entryLimit && closedCandle.close < freshSupply.sl) ||
                                   (liveCandle.high >= freshSupply.entryLimit && currentPrice < freshSupply.sl)) &&
                                  currentPrice < freshSupply.sl;
            if (touchedSupply) {
                setupStatus = 'READY_FOR_EXECUTION';
                setupStatusLabel = '🟢 SETUP READY: RETEST CONFIRMED';
                simpleExplanation = `${tfLabel} OPT9 Bearish confluence (50/200 EMA + 4H aligned). Price tapped Supply Entry ($${freshSupply.entryLimit.toFixed(2)}). ${rrrLabel} RRR (+1.15R BE) short ready.`;
            } else {
                setupStatus = 'WAITING_FOR_RETEST';
                setupStatusLabel = '🟡 SETUP FORMING: WAITING FOR RALLY';
                simpleExplanation = `${tfLabel} OPT9 Bearish confluence (below 50/200 EMA & 4H aligned). Fresh Supply Entry at $${freshSupply.entryLimit.toFixed(2)} (SL: $${freshSupply.sl.toFixed(2)} | TP: $${freshSupply.tp.toFixed(2)}). Price is ${distPct}% ($${distUsd}) below entry.`;
            }
        } else if (trend === 'NEUTRAL') {
            setupStatus = 'NO_DISPLACEMENT_ZONE';
            setupStatusLabel = '⚪ FILTERED: WAITING FOR MTF CONFLUENCE';
            simpleExplanation = `${tfLabel} waiting for 50 EMA ($${currentEMA.toFixed(2)}), 200 EMA ($${currentEMA200.toFixed(2)}), and 4H Macro Trend alignment (${htTrend || 'SYNCING'}). Counter-trend trades blocked to protect win rate.`;
        } else {
            setupStatus = 'NO_DISPLACEMENT_ZONE';
            setupStatusLabel = '⚪ NO SETUP YET: CONSOLIDATING';
            simpleExplanation = `${tfLabel} Trend is ${trend} (50/200 EMA aligned). Market consolidating without a fresh unmitigated >= 1.5x ATR institutional zone.`;
        }

        const isForex = isForexAnalysisSymbol(targetSymbol);
        const spotRef = this.forexSpotPrices ? (this.forexSpotPrices.get(targetSymbol.toUpperCase()) || null) : null;

        return {
            symbol: targetSymbol,
            isAlertOnly: isForex,
            feedSource: isForex ? 'OANDA' : 'Delta Exchange India',
            spotReferencePrice: spotRef,
            timeframe: tfLabel,
            resolution: resolution,
            livePrice: currentPrice,
            liveCandleOpen: liveCandle.open,
            candleClose: closedCandle.close,
            candleTime: new Date(closedCandle.time).toISOString(),
            trend: trend,
            trendConfluence: isBullishTrend ? 'BUY_ONLY' : isBearishTrend ? 'SELL_ONLY' : 'WAIT_ALIGNMENT',
            ema4h: parseFloat(currentEMA.toFixed(4)),
            ema200: parseFloat(currentEMA200.toFixed(4)),
            atr14: parseFloat(currentATR.toFixed(4)),
            setupBuilt: targetZone !== null,
            setupStatus: setupStatus,
            setupStatusLabel: setupStatusLabel,
            targetZone: targetZone ? {
                type: targetZone.type,
                side: targetZone.side,
                top: targetZone.top,
                bottom: targetZone.bottom,
                entryLimit: targetZone.entryLimit,
                sl: targetZone.sl,
                tp: targetZone.tp,
                riskDist: targetZone.riskDist,
                rewardDist: targetZone.rewardDist,
                riskPct: targetZone.riskPct,
                tradeCategory: targetZone.tradeCategory || this.classifyTrade(0.5, resolution).category,
                expectedDuration: targetZone.expectedDuration || this.classifyTrade(0.5, resolution).duration,
                timeframe: targetZone.timeframe || tfLabel,
                rrr: `${rrrLabel} (+1.15R BE)`,
                rrrNum: targetRrr,
                rrrLabel,
                distanceUsd: distUsd,
                distancePct: distPct
            } : null,
            tradeCategory: targetZone ? (targetZone.tradeCategory || this.classifyTrade(0.5, resolution).category) : this.classifyTrade(0.5, resolution).category,
            expectedDuration: targetZone ? (targetZone.expectedDuration || this.classifyTrade(0.5, resolution).duration) : this.classifyTrade(0.5, resolution).duration,
            simpleExplanation: simpleExplanation,
            analysisTime: new Date().toISOString()
        };
    }

    /**
     * Parallel Multi-Timeframe Institutional Engine (Variant D):
     * Uses 4H solely as higher-timeframe macro trend filter (Swing trading disabled),
     * then runs 15M (Primary Execution) and 1H (Diagnostic) with strict 4H trend confluence.
     */
    async analyzeMultiTimeframe(targetSymbol = this.symbol) {
        try {
            const ht4h = await this.analyzeMarket(targetSymbol, '240');
            const htTrend = ht4h && !ht4h.error ? ht4h.trend : null;

            const [scalp15m, intraday1h] = await Promise.all([
                this.analyzeMarket(targetSymbol, '15', { htTrend }),
                this.analyzeMarket(targetSymbol, '60', { htTrend })
            ]);

            // Swing trades disabled: only 15M aligned with 4H macro bias drives signals & auto-execution
            const best = scalp15m;

            return {
                symbol: targetSymbol,
                livePrice: (scalp15m && scalp15m.livePrice) || (intraday1h && intraday1h.livePrice) || (ht4h && ht4h.livePrice),
                trend: scalp15m ? scalp15m.trend : 'NEUTRAL',
                macro4hTrend: htTrend || 'NEUTRAL',
                scalp15m,
                intraday1h,
                swing4h: null,
                bestSetup: best,
                analysisTime: new Date().toISOString()
            };
        } catch(err) {
            return {
                symbol: targetSymbol,
                error: 'MTF_ERROR',
                message: err.message
            };
        }
    }

    /**
     * Refresh active open Delta positions & attach reduce-only Stop-Loss order IDs for all active accounts (Admin + Trader #2)
     */
    async refreshOpenPositionsForBreakeven() {
        try {
            const accounts = await loadActiveTradingAccountsFromDb().catch(() => []);
            const targetAccounts = accounts.length > 0
                ? accounts.map(a => ({
                      userId: a.userId || 'admin',
                      role: a.role || 'ADMIN',
                      config: { delta: { api_key: a.api_key, api_secret: a.api_secret, environment: a.environment || 'live_india' } }
                  }))
                : [{ userId: 'admin', role: 'ADMIN', config: loadConfig() }];

            const newMap = new Map();

            await Promise.all(
                targetAccounts.map(async (acct) => {
                    if (!acct.config.delta?.api_key || !acct.config.delta?.api_secret) return;

                    const [posRes, ordRes] = await Promise.all([
                        fetchDeltaPositions(acct.config),
                        fetchDeltaOrders(acct.config)
                    ]);
                    if (!posRes.success || !ordRes.success) return;

                    const positions = posRes.positions || [];
                    const orders = ordRes.orders || [];

                    for (const pos of positions) {
                        const sym = (pos.symbol || '').toUpperCase();
                        if (!sym || !pos.entryPrice || pos.entryPrice <= 0) continue;

                        const matchingOrders = orders.filter(o =>
                            (o.product_symbol || '').toUpperCase() === sym &&
                            (o.reduce_only === true || String(o.reduce_only) === 'true')
                        );

                        let slOrder = matchingOrders.find(o => o.stop_order_type === 'stop_loss_order');
                        let tpOrder = matchingOrders.find(o => o.stop_order_type === 'take_profit_order');

                        if (!slOrder) {
                            slOrder = matchingOrders.find(o => {
                                const sp = parseFloat(o.stop_price || 0);
                                if (sp <= 0) return false;
                                return pos.side === 'BUY' ? sp < pos.entryPrice : sp > pos.entryPrice;
                            });
                        }
                        if (!tpOrder) {
                            tpOrder = matchingOrders.find(o => {
                                const sp = parseFloat(o.stop_price || o.limit_price || 0);
                                if (sp <= 0) return false;
                                return pos.side === 'BUY' ? sp > pos.entryPrice : sp < pos.entryPrice;
                            });
                        }

                        if (!slOrder || !slOrder.id || !slOrder.product_id) continue;
                        const oldSl = parseFloat(slOrder.stop_price || 0);
                        if (oldSl <= 0) continue;

                        const tpPrice = tpOrder ? parseFloat(tpOrder.stop_price || tpOrder.limit_price || 0) : 0;
                        const oneR = tpPrice > 0
                            ? Math.abs(tpPrice - pos.entryPrice) / (isGoldOrSilverAsset(sym) ? 2.5 : 2.8)
                            : Math.abs(pos.entryPrice - oldSl);
                        if (oneR <= 0) continue;

                        const isBuy = pos.side === 'BUY';
                        const currentLockR = isBuy
                            ? (oldSl - pos.entryPrice) / oneR
                            : (pos.entryPrice - oldSl) / oneR;

                        if (currentLockR >= 1.65) continue;

                        const list = newMap.get(sym) || [];
                        list.push({
                            symbol: sym,
                            userId: acct.userId,
                            role: acct.role,
                            accountConfig: acct.config,
                            lockKey: `${acct.userId}_${slOrder.id}`,
                            productId: Number(slOrder.product_id),
                            side: pos.side,
                            entryPrice: pos.entryPrice,
                            slOrderId: Number(slOrder.id),
                            slLimitPrice: slOrder.limit_price ? parseFloat(slOrder.limit_price) : null,
                            oldSl,
                            currentSl: oldSl,
                            currentLockR,
                            oneR,
                            tpPrice: tpPrice || null
                        });
                        newMap.set(sym, list);
                    }
                })
            );

            this.trackedPositions = newMap;
            for (const [sym] of newMap.entries()) {
                const lp = this.livePrices.get(sym);
                if (lp) {
                    await this.checkPositionBreakevenOnTick(sym, lp);
                }
            }
        } catch (err) {
            console.warn('[Breakeven Tracker] Refresh error:', err.message);
        }
    }

    /**
     * Triggered on every live WebSocket tick:
     * - Multi-Step Trailing SL (Default ON):
     *     +1.2R hit -> SL to +0.1R (Risk-Free)
     *     +2.0R hit -> SL to +1.0R (+1R Locked)
     *     +2.6R hit -> SL to +1.8R (+1.8R Locked, full 1:3 TP at +3.0R)
     * - Half-Risk Shield (Optional Toggle, Default OFF):
     *     +0.75R hit -> SL to -0.5R (Cuts early failures in half)
     */
    async checkPositionBreakevenOnTick(sym, livePrice) {
        const list = this.trackedPositions.get(sym);
        if (!list || list.length === 0) return;

        const config = loadConfig();
        const multiStepEnabled = config.risk?.multi_step_trailing !== false;
        const halfShieldEnabled = config.risk?.half_risk_shield === true;

        for (const item of list) {
            const lockKey = item.lockKey || String(item.slOrderId);
            if (this.breakevenLocks.has(lockKey)) continue;

            const isBuy = item.side === 'BUY';
            const liveR = isBuy
                ? (livePrice - item.entryPrice) / item.oneR
                : (item.entryPrice - livePrice) / item.oneR;

            let targetStep = null;

            if (multiStepEnabled) {
                if (liveR >= 2.4 && item.currentLockR < 1.65) {
                    targetStep = { triggerR: 2.4, lockR: 1.7, tag: 'STAGE3_1_7R', label: '+2.40R Hit -> +1.7R Profit Locked' };
                } else if (liveR >= 1.9 && item.currentLockR < 0.95) {
                    targetStep = { triggerR: 1.9, lockR: 1.0, tag: 'STAGE2_1_0R', label: '+1.90R Hit -> +1.0R Profit Locked' };
                } else if (liveR >= 1.15 && item.currentLockR < 0.05) {
                    targetStep = { triggerR: 1.15, lockR: 0.1, tag: 'STAGE1_BE_0_1R', label: '+1.15R Hit -> +0.1R Risk-Free' };
                } else if (halfShieldEnabled && liveR >= 0.75 && item.currentLockR < -0.55) {
                    targetStep = { triggerR: 0.75, lockR: -0.5, tag: 'SHIELD_HALF_R', label: '+0.75R Hit -> -0.5R Half-Risk Shield' };
                }
            } else {
                // Classic single-step +1.0R -> +0.1R Breakeven (plus optional Half-Risk Shield)
                if (liveR >= 1.0 && item.currentLockR < 0.05) {
                    targetStep = { triggerR: 1.0, lockR: 0.1, tag: 'CLASSIC_BE_0_1R', label: '+1.0R Hit -> +0.1R Risk-Free' };
                } else if (halfShieldEnabled && liveR >= 0.75 && item.currentLockR < -0.55) {
                    targetStep = { triggerR: 0.75, lockR: -0.5, tag: 'SHIELD_HALF_R', label: '+0.75R Hit -> -0.5R Half-Risk Shield' };
                }
            }

            if (!targetStep) continue;

            const decimals = item.entryPrice < 5 ? 4 : item.entryPrice < 200 ? 3 : 2;
            const newSlRaw = isBuy
                ? item.entryPrice + (item.oneR * targetStep.lockR)
                : item.entryPrice - (item.oneR * targetStep.lockR);
            const newSl = parseFloat(newSlRaw.toFixed(decimals));

            // Safety check: NEVER widen/worsen an existing Stop-Loss
            const improvesSl = isBuy ? newSl > item.currentSl : newSl < item.currentSl;
            if (!improvesSl) {
                item.currentLockR = Math.max(item.currentLockR, targetStep.lockR);
                continue;
            }

            this.breakevenLocks.add(lockKey);
            try {
                const res = await editDeltaStopLossOrder(item.accountConfig || config, {
                    orderId: item.slOrderId,
                    productId: item.productId,
                    stopPrice: newSl,
                    limitPrice: item.slLimitPrice ? newSl : null
                });

                if (res.success) {
                    const prevSl = item.currentSl;
                    item.currentSl = newSl;
                    item.currentLockR = targetStep.lockR;
                    this.logMessage(`🛡️ [SL TRAIL LOCK - ${item.role || 'ADMIN'} - ${sym}] ${targetStep.label} (Live $${livePrice})! Moved SL #${item.slOrderId} from $${prevSl} -> $${newSl}.`);
                    if (!item.role || item.role === 'ADMIN') {
                        sendWhatsAppBreakevenAlert({
                            symbol: sym,
                            side: item.side,
                            orderId: item.slOrderId,
                            entryPrice: item.entryPrice,
                            oldSl: prevSl,
                            newSl,
                            tp: item.tpPrice,
                            lockTag: targetStep.tag,
                            lockLabel: targetStep.label,
                            lockR: targetStep.lockR
                        }).catch(() => {});
                    }
                } else {
                    this.logMessage(`⚠️ [SL TRAIL EDIT SKIPPED - ${item.role || 'ADMIN'} - ${sym}] Delta SL edit failed: ${res.error}`);
                }
            } finally {
                this.breakevenLocks.delete(lockKey);
            }
        }
    }

    async refreshAccountHealth(force = false) {
        const now = Date.now();
        const prevMs = this.lastBalanceCheck.checkedAt ? new Date(this.lastBalanceCheck.checkedAt).getTime() : 0;
        if (!force && prevMs && (now - prevMs) < 55000) return this.lastBalanceCheck;

        try {
            const config = loadConfig();
            const balRes = await fetchDeltaBalance(config);
            const deltaErr = balRes.success
                ? null
                : (balRes.response?.error?.code || balRes.reason || balRes.error || 'BALANCE_CHECK_FAILED');

            this.lastBalanceCheck = {
                checkedAt: new Date().toISOString(),
                success: Boolean(balRes.success),
                availableUsd: balRes.success ? Number(balRes.available_balance || 0) : null,
                error: deltaErr,
                keyPrefix: config.delta.api_key ? `${config.delta.api_key.slice(0, 6)}...` : 'MISSING',
                autoExecute: Boolean(config.delta.auto_execute)
            };
        } catch (err) {
            this.lastBalanceCheck = {
                ...this.lastBalanceCheck,
                checkedAt: new Date().toISOString(),
                success: false,
                error: err.message
            };
        }
        return this.lastBalanceCheck;
    }

    async loadExecutionAuditLogs() {
        try {
            const rows = await getRecentExecutionAuditFromDb(40);
            if (Array.isArray(rows) && rows.length > 0 && this.executionAuditLogs.length === 0) {
                this.executionAuditLogs = rows.map(r => ({
                    id: r.id,
                    time: r.createdAt ? new Date(r.createdAt).toISOString() : new Date().toISOString(),
                    symbol: r.symbol,
                    side: r.side,
                    tradeCategory: r.tradeCategory,
                    entryPrice: r.entryPrice,
                    stopLoss: r.stopLoss,
                    takeProfit: r.takeProfit,
                    size: r.size,
                    leverage: r.leverage,
                    orderId: r.deltaOrderId || null,
                    status: r.status,
                    rejectReason: r.errorMessage || null
                }));
            }
        } catch (_) {}
    }

    recordExecutionAudit(entry) {
        const normalized = {
            id: entry.id || `exec_${Date.now()}_${Math.random().toString(36).slice(2, 6)}`,
            time: entry.time || new Date().toISOString(),
            symbol: entry.symbol,
            side: entry.side,
            tradeCategory: entry.tradeCategory || '🎯 INTRADAY',
            entryPrice: entry.entryPrice || 0,
            stopLoss: entry.stopLoss || 0,
            takeProfit: entry.takeProfit || 0,
            size: entry.size || 1,
            leverage: entry.leverage || 10,
            orderId: entry.orderId || null,
            status: entry.status || 'REJECTED',
            rejectReason: entry.rejectReason || null,
            triggerSource: entry.triggerSource || 'WS_REALTIME_TICK'
        };
        if (!entry.skipGlobalMemory) {
            this.executionAuditLogs.unshift(normalized);
            if (this.executionAuditLogs.length > 50) this.executionAuditLogs.pop();
        }

        recordExecutionAuditToDb({
            userId: entry.userId || null,
            symbol: normalized.symbol,
            side: normalized.side,
            tradeCategory: normalized.tradeCategory,
            entryPrice: normalized.entryPrice,
            stopLoss: normalized.stopLoss,
            takeProfit: normalized.takeProfit,
            size: normalized.size,
            leverage: normalized.leverage,
            deltaOrderId: normalized.orderId,
            status: normalized.status,
            errorMessage: normalized.rejectReason
        }).catch(() => {});

        return normalized;
    }

    /**
     * Run multi-asset scan across all configured watchlists (BTC, ETH, XRP, Gold, Silver)
     */
    async scanOnce() {
        await this.refreshAccountHealth(false);
        await this.refreshOpenPositionsForBreakeven();
        const timestampStr = new Date().toISOString().replace('T', ' ').substring(0, 19);
        for (const sym of this.symbols) {
            try {
                await this.scanSingleSymbol(sym, timestampStr);
                // 300ms pause between assets to protect against API rate limits
                await new Promise(r => setTimeout(r, 300));
            } catch (err) {
                this.logMessage(`[SCANNER ERROR - ${sym}]: ${err.message}`);
            }
        }
    }

    /**
     * Scan and evaluate an individual asset for institutional setups across MTF (15M, 1H, 4H) & auto-execution
     */
    async scanSingleSymbol(sym, timestampStr) {
        const mtf = await this.analyzeMultiTimeframe(sym);
        if (mtf.error) {
            this.logMessage(`[SCANNER - ${sym}] ${mtf.message}`);
            return;
        }

        const analysis = mtf.scalp15m || mtf.bestSetup;
        if (!analysis || analysis.error) {
            this.logMessage(`[SCANNER - ${sym}] ${analysis ? analysis.message : 'No data'}`);
            return;
        }

        const lastBar = this.lastBarTimes.get(sym);
        const isNewBar = analysis.candleTime !== lastBar;
        this.lastBarTimes.set(sym, analysis.candleTime);

        const isForex = isForexAnalysisSymbol(sym);
        const spotRef = this.forexSpotPrices ? (this.forexSpotPrices.get(sym) || null) : null;

        const statusObj = {
            running: this.isRunning,
            symbol: sym,
            isAlertOnly: isForex,
            feedSource: isForex ? 'OANDA' : 'Delta Exchange India',
            spotReferencePrice: spotRef,
            lastScanTime: timestampStr,
            lastBarTime: analysis.candleTime,
            candleClose: analysis.candleClose,
            livePrice: analysis.livePrice,
            trend: analysis.trend,
            macro4hTrend: mtf.macro4hTrend || 'NEUTRAL',
            ema4h: analysis.ema4h,
            setupBuilt: analysis.setupBuilt,
            setupStatus: analysis.setupStatus,
            setupStatusLabel: analysis.setupStatusLabel,
            targetZone: analysis.targetZone,
            distancePct: analysis.targetZone ? analysis.targetZone.distancePct : null,
            distanceUsd: analysis.targetZone ? analysis.targetZone.distanceUsd : null,
            summary: analysis.simpleExplanation,
            scalp15m: mtf.scalp15m,
            intraday1h: mtf.intraday1h,
            swing4h: null,
            bestSetup: mtf.bestSetup
        };
        this.symbolStatuses.set(sym, statusObj);

        // Keep latestStatus synced with active symbol or last scanned
        if (sym === this.symbol || !this.latestStatus.symbol) {
            this.latestStatus = statusObj;
        }

        if (isNewBar || analysis.setupStatus === 'READY_FOR_EXECUTION' || (analysis.targetZone && Math.abs(analysis.targetZone.distancePct || 999) <= 1.0)) {
            const tag = isForex ? 'FOREX OANDA ANALYSIS' : 'SCAN';
            this.logMessage(`[${tag} - ${sym}] [${analysis.timeframe || '15M'} ${analysis.tradeCategory || '⚡ SCALPING'}] Live: $${analysis.livePrice} | Close: $${analysis.candleClose} | Trend: ${analysis.trend === 'BULLISH' ? '🟢 BULLISH' : '🔴 BEARISH'}`);
        }

        if (analysis.setupStatus === 'READY_FOR_EXECUTION' && analysis.targetZone) {
            await this.processReadySignal(sym, analysis.targetZone, analysis.candleClose, '60S_CANDLE_SCAN');
        } else if (analysis.targetZone) {
            const dist = analysis.targetZone.distancePct;
            const isCloseToEntry = dist !== null && dist !== undefined && Math.abs(dist) <= PROXIMITY_ALERT_PCT;
            if (isNewBar || isCloseToEntry) {
                this.logMessage(`[TARGET - ${sym}] [${analysis.targetZone.tradeCategory || '🎯 INTRADAY'}] ${analysis.targetZone.type}: $${analysis.targetZone.entryLimit} (SL: $${analysis.targetZone.sl} | TP: $${analysis.targetZone.tp}) | Distance: ${dist}%`);
            }

            const zoneKey = `${sym}_${analysis.targetZone.side}_${analysis.targetZone.entryLimit}_${analysis.targetZone.sl}`;
            const nowMs = Date.now();

            // Proximity-Only WhatsApp Rule (Crypto only; Gold/Silver alert strictly at execution/entry point)
            if (isCloseToEntry && !isGoldOrSilverAsset(sym)) {
                const approachingKey = `${zoneKey}_APPROACHING`;
                const lastAppr = this.alertedZones.get(approachingKey);
                if (!lastAppr || (nowMs - lastAppr) > (12 * 60 * 60 * 1000)) {
                    this.alertedZones.set(approachingKey, nowMs);
                    try {
                        await sendWhatsAppApproachingZoneAlert({
                            symbol: sym,
                            isForexSignal: isForex,
                            spotReferencePrice: spotRef,
                            side: analysis.targetZone.side,
                            direction: analysis.targetZone.side === 'BUY' ? 'LONG' : 'SHORT',
                            tradeCategory: analysis.targetZone.tradeCategory,
                            expectedDuration: analysis.targetZone.expectedDuration,
                            trade_category: analysis.targetZone.tradeCategory,
                            expected_duration: analysis.targetZone.expectedDuration,
                            entry: analysis.targetZone.entryLimit,
                            sl: analysis.targetZone.sl,
                            tp: analysis.targetZone.tp,
                            livePrice: analysis.livePrice,
                            distancePct: dist
                        });
                    } catch (waErr) {
                        console.error(`[Scanner - ${sym}] WhatsApp Approaching Alert Error:`, waErr.message);
                    }
                }
            }

            // Prune cache if it exceeds 150 entries to keep memory footprint minimal
            if (this.alertedZones.size > 150) {
                const cutoff = nowMs - (24 * 60 * 60 * 1000);
                for (const [k, v] of this.alertedZones.entries()) {
                    if (v < cutoff) this.alertedZones.delete(k);
                }
            }
        }
    }

    /**
     * Unified execution & honest Stage-3 notification pipeline (ONLY alerts Executed when Delta confirms)
     */
    async processReadySignal(sym, zone, triggerPrice, triggerSource = 'WS_REALTIME_TICK') {
        if (!zone || !this.isRunning) return;
        const zoneCat = String(zone.tradeCategory || '').toUpperCase();
        const zoneTf = String(zone.timeframe || '').toUpperCase();
        if (zoneCat.includes('SWING') || zoneTf === '4H') {
            this.logMessage(`⏭️ [SWING DISABLED - ${sym}] Ignored 4H Swing signal (Swing execution & WhatsApp alerts disabled).`);
            return;
        }
        const zoneKey = `${sym}_${zone.side}_${zone.entryLimit}_${zone.sl}`;
        const nowMs = Date.now();
        const prevExec = this.executedZones.get(zoneKey);

        // Strict concurrency & cooldown deduplication (prevents duplicate trades on rapid ticks)
        if (this.executingSymbols.has(sym) || (prevExec && (nowMs - prevExec) < (12 * 60 * 60 * 1000))) {
            return;
        }

        this.executingSymbols.add(sym);
        this.executedZones.set(zoneKey, nowMs);

        try {
            // FOREX OANDA ASSETS (XAUUSD & XAGUSD): Strictly ALERT-ONLY — NEVER auto-execute on Delta Exchange!
            // Also require live price to actually sit at the execution zone (do not alert if price already drifted away).
            if (isForexAnalysisSymbol(sym)) {
                const livePx = Number(this.forexSpotPrices?.get(sym) || this.livePrices?.get(sym) || triggerPrice);
                const entryTarget = Number(zone.entryLimit || livePx);
                const atDemandPoint = zone.side === 'BUY' && livePx <= entryTarget * 1.0008 && livePx > zone.sl;
                const atSupplyPoint = zone.side === 'SELL' && livePx >= entryTarget * 0.9992 && livePx < zone.sl;
                if (!atDemandPoint && !atSupplyPoint) {
                    this.executedZones.delete(zoneKey);
                    this.logMessage(`⏭️ [FOREX WAIT - ${sym}] Live OANDA $${livePx} is not at execution point ($${entryTarget}); alert deferred until actual tap.`);
                    return;
                }

                const execAlertKey = `${zoneKey}_EXECUTED`;
                const lastExec = this.alertedZones.get(execAlertKey);
                const canAlert = !lastExec || (nowMs - lastExec) > (12 * 60 * 60 * 1000);

                this.logMessage(`🪙 [FOREX SIGNAL TRIGGERED - ${sym}] ${zone.type} @ $${zone.entryLimit} (Live OANDA: $${triggerPrice}) — ALERT ONLY (No Delta Auto-Trade).`);

                this.latestStatus.lastSignal = {
                    time: new Date().toISOString(),
                    symbol: sym,
                    zone,
                    result: { verdict: 'FOREX_ALERT_ONLY', reject_reason: null }
                };

                if (canAlert) {
                    this.alertedZones.set(execAlertKey, nowMs);
                    await sendWhatsAppForexAlert({
                        symbol: sym,
                        side: zone.side,
                        direction: zone.side === 'BUY' ? 'LONG' : 'SHORT',
                        tradeCategory: zone.tradeCategory,
                        expectedDuration: zone.expectedDuration,
                        entry_price: triggerPrice,
                        stop_loss: zone.sl,
                        take_profit: zone.tp,
                        livePrice: triggerPrice,
                        entry_time: new Date().toISOString(),
                        isForexSignal: true
                    }).catch(() => {});
                }
                return;
            }

            const globalConf = loadConfig();
            const activeAccounts = await loadActiveTradingAccountsFromDb().catch(() => []);
            const targetAccounts =
                activeAccounts.length > 0
                    ? activeAccounts
                    : [
                          {
                              userId: null,
                              role: 'ADMIN',
                              api_key: globalConf.delta.api_key,
                              api_secret: globalConf.delta.api_secret,
                              environment: globalConf.delta.environment || 'live_india',
                              max_leverage: Number(globalConf.risk?.max_leverage_cap || 50),
                              capital_risk_percent: Number(globalConf.risk?.capital_risk_percent || 5.0)
                          }
                      ];

            this.logMessage(
                `🔥 [${triggerSource} - ${sym}] Signal triggered (${zone.type} @ $${zone.entryLimit}, Live: $${triggerPrice})! Executing across ${targetAccounts.length} active account(s)...`
            );

            const execAlertKey = `${zoneKey}_EXECUTED`;
            const lastExec = this.alertedZones.get(execAlertKey);
            const canAlert = !lastExec || (nowMs - lastExec) > (12 * 60 * 60 * 1000);
            const rrrText = zone.rrrLabel || (isGoldOrSilverAsset(sym) ? '1:2.5' : '1:2.8');

            await Promise.all(
                targetAccounts.map(async (acct) => {
                    const isMasterAdmin = acct.role === 'ADMIN';
                    const acctLabel = isMasterAdmin ? 'ADMIN' : `TRADER(${acct.email || acct.userId || '2'})`;
                    const customRiskPct = Number(acct.capital_risk_percent || globalConf.risk?.capital_risk_percent || 5.0);
                    const maxLevCap = Number(acct.max_leverage || globalConf.risk?.max_leverage_cap || 50);
                    const acctConfig = {
                        ...globalConf,
                        delta: {
                            ...globalConf.delta,
                            api_key: acct.api_key,
                            api_secret: acct.api_secret,
                            environment: acct.environment || 'live_india',
                            auto_execute: true
                        },
                        risk: {
                            ...globalConf.risk,
                            capital_risk_percent: customRiskPct,
                            max_leverage_cap: maxLevCap
                        }
                    };

                    const balRes = await fetchDeltaBalance(acctConfig);
                    const deltaBalErr = balRes.success
                        ? null
                        : (balRes.response?.error?.code || balRes.reason || balRes.error || 'DELTA_API_AUTH_FAILED');

                    if (isMasterAdmin) {
                        this.lastBalanceCheck = {
                            checkedAt: new Date().toISOString(),
                            success: Boolean(balRes.success),
                            availableUsd: balRes.success ? Number(balRes.available_balance || 0) : null,
                            error: deltaBalErr,
                            keyPrefix: acct.api_key ? `${acct.api_key.slice(0, 6)}...` : 'MISSING',
                            autoExecute: Boolean(globalConf.delta.auto_execute)
                        };
                    }

                    // 1. Fail loudly if Delta API key or wallet balance check failed
                    if (!balRes.success) {
                        const rejectReason = `API_KEY_ERROR: ${deltaBalErr} (Sync valid Delta API key in Web Vault)`;
                        this.logMessage(`❌ [REJECTED - ${acctLabel} - ${sym}] ${rejectReason}`);
                        this.recordExecutionAudit({
                            userId: acct.userId,
                            skipGlobalMemory: !isMasterAdmin,
                            symbol: sym,
                            side: zone.side,
                            tradeCategory: zone.tradeCategory,
                            entryPrice: triggerPrice,
                            stopLoss: zone.sl,
                            takeProfit: zone.tp,
                            size: 1,
                            leverage: 10,
                            status: 'REJECTED',
                            rejectReason,
                            triggerSource
                        });
                        if (isMasterAdmin) {
                            this.latestStatus.lastSignal = {
                                time: new Date().toISOString(),
                                symbol: sym,
                                zone,
                                result: { verdict: 'REJECTED', reject_reason: rejectReason }
                            };
                            if (canAlert) {
                                this.alertedZones.set(execAlertKey, nowMs);
                                await sendWhatsAppTradeAlert({
                                    symbol: sym,
                                    side: zone.side,
                                    direction: zone.side === 'BUY' ? 'LONG' : 'SHORT',
                                    tradeCategory: zone.tradeCategory,
                                    expectedDuration: zone.expectedDuration,
                                    entry_price: triggerPrice,
                                    stop_loss: zone.sl,
                                    take_profit: zone.tp,
                                    rrr: rrrText,
                                    capital_risk_percent: `${customRiskPct.toFixed(1)}%`,
                                    order_type: `Market (${triggerSource === '60S_CANDLE_SCAN' ? 'Candle' : 'Real-Time WS'})`,
                                    is_rejected: true,
                                    status: 'REJECTED',
                                    reject_reason: rejectReason,
                                    entry_time: new Date().toISOString()
                                }).catch(() => {});
                            }
                        }
                        return;
                    }

                    // 2. Check REAL balance vs required margin
                    const balance = balRes.available_balance;
                    const multiplier = getContractMultiplier(sym);
                    const notional = triggerPrice * multiplier;
                    const rawLeverage = calculateAdaptiveLeverage(notional, balance, 10, sym);
                    const effectiveLeverage = Math.min(rawLeverage, maxLevCap > 0 ? maxLevCap : 100);
                    const reqMargin = notional / effectiveLeverage;
                    const isMarginIssue = reqMargin > balance;

                    if (isMarginIssue) {
                        const rejectReason = `INSUFFICIENT_MARGIN: Required $${reqMargin.toFixed(2)} at ${effectiveLeverage}x > Available $${balance.toFixed(2)}`;
                        this.logMessage(`⚠️ [MARGIN BLOCKED - ${acctLabel} - ${sym}] ${rejectReason}`);
                        this.recordExecutionAudit({
                            userId: acct.userId,
                            skipGlobalMemory: !isMasterAdmin,
                            symbol: sym,
                            side: zone.side,
                            tradeCategory: zone.tradeCategory,
                            entryPrice: triggerPrice,
                            stopLoss: zone.sl,
                            takeProfit: zone.tp,
                            size: 1,
                            leverage: effectiveLeverage,
                            status: 'REJECTED',
                            rejectReason,
                            triggerSource
                        });
                        if (isMasterAdmin) {
                            this.latestStatus.lastSignal = {
                                time: new Date().toISOString(),
                                symbol: sym,
                                zone,
                                result: { verdict: 'REJECTED', reject_reason: rejectReason }
                            };
                            if (canAlert) {
                                this.alertedZones.set(execAlertKey, nowMs);
                                await sendWhatsAppTradeAlert({
                                    symbol: sym,
                                    side: zone.side,
                                    direction: zone.side === 'BUY' ? 'LONG' : 'SHORT',
                                    tradeCategory: zone.tradeCategory,
                                    expectedDuration: zone.expectedDuration,
                                    entry_price: triggerPrice,
                                    stop_loss: zone.sl,
                                    take_profit: zone.tp,
                                    rrr: rrrText,
                                    capital_risk_percent: `${customRiskPct.toFixed(1)}%`,
                                    is_margin_warning: true,
                                    required_margin: reqMargin,
                                    available_balance: balance,
                                    order_type: `Market (${effectiveLeverage}x • ${triggerSource === '60S_CANDLE_SCAN' ? 'Candle' : 'Real-Time WS'})`,
                                    order_id: 'BLOCKED_MARGIN',
                                    entry_time: new Date().toISOString()
                                }).catch(() => {});
                            }
                        }
                        return;
                    }

                    // 3. Execute on THIS account's Delta India wallet & record strictly to this user's DB logs
                    const execResult = await this.executeStrategySignal(zone, triggerPrice, sym, effectiveLeverage, balance, acct);
                    const isExecuted = Boolean(execResult && execResult.verdict === 'EXECUTED');
                    const finalOrderId = execResult?.order_id ? String(execResult.order_id) : null;
                    const rejectReason = isExecuted ? null : (execResult?.reject_reason || execResult?.verdict || 'EXECUTION_FAILED');
                    const actualSize = execResult?.steps?.margin_and_sizing_check?.lot_size || 1;
                    const actualLev = parseInt(String(execResult?.steps?.margin_and_sizing_check?.leverage || effectiveLeverage), 10) || effectiveLeverage;
                    const finalTp = Number(execResult?.steps?.signal_and_risk_filter?.trade_details?.take_profit || zone.tp);

                    this.recordExecutionAudit({
                        userId: acct.userId,
                        skipGlobalMemory: !isMasterAdmin,
                        symbol: sym,
                        side: zone.side,
                        tradeCategory: zone.tradeCategory,
                        entryPrice: triggerPrice,
                        stopLoss: zone.sl,
                        takeProfit: finalTp,
                        size: actualSize,
                        leverage: actualLev,
                        orderId: finalOrderId,
                        status: isExecuted ? 'EXECUTED' : 'REJECTED',
                        rejectReason,
                        triggerSource
                    });

                    if (isMasterAdmin && canAlert) {
                        this.alertedZones.set(execAlertKey, nowMs);
                        try {
                            await sendWhatsAppTradeAlert({
                                symbol: sym,
                                side: zone.side,
                                direction: zone.side === 'BUY' ? 'LONG' : 'SHORT',
                                tradeCategory: zone.tradeCategory,
                                expectedDuration: zone.expectedDuration,
                                trade_category: zone.tradeCategory,
                                expected_duration: zone.expectedDuration,
                                entry_price: triggerPrice,
                                stop_loss: zone.sl,
                                take_profit: finalTp,
                                rrr: rrrText,
                                capital_risk_percent: `${customRiskPct.toFixed(1)}%`,
                                is_rejected: !isExecuted,
                                status: isExecuted ? 'EXECUTED' : 'REJECTED',
                                reject_reason: rejectReason,
                                order_type: `Market (${actualLev}x • ${triggerSource === '60S_CANDLE_SCAN' ? 'Candle' : 'Real-Time WS'})`,
                                order_id: finalOrderId || 'REJECTED',
                                entry_time: new Date().toISOString()
                            });
                        } catch (waErr) {
                            console.error(`[Scanner - ${sym}] Stage 3 Trigger Alert Error:`, waErr.message);
                        }
                    }
                })
            );
        } finally {
            this.executingSymbols.delete(sym);
            if (this.executedZones.size > 150) {
                const cutoff = nowMs - (24 * 60 * 60 * 1000);
                for (const [k, v] of this.executedZones.entries()) {
                    if (v < cutoff) this.executedZones.delete(k);
                }
            }
        }
    }

    /**
     * Poll live OANDA quotes for XAUUSD / XAGUSD (Alert-Only Analysis Assets)
     */
    async pollForexQuotes() {
        const forexSyms = this.symbols.filter(s => isForexAnalysisSymbol(s));
        if (forexSyms.length === 0) return;

        try {
            const quotesMap = await fetchAllOandaQuotes();
            for (const sym of forexSyms) {
                const snap = quotesMap.get(sym);
                const oandaPrice = snap?.oandaPrice;
                if (Number.isFinite(oandaPrice) && oandaPrice > 0) {
                    this.forexSpotPrices.set(sym, oandaPrice);
                    const cached = this.symbolStatuses.get(sym);
                    if (cached) cached.spotReferencePrice = oandaPrice;
                    this.handleLiveTick(sym, oandaPrice);
                }
            }
        } catch (_) {}
    }

    /**
     * Real-Time WebSocket Ticker Stream (wss://socket.india.delta.exchange)
     * Evaluates active setups and triggers execution with <1s latency the instant a level is hit.
     */
    startWebSocket() {
        if (!this.isRunning) return;
        const deltaWsSymbols = this.symbols.filter(s => !isForexAnalysisSymbol(s));
        if (deltaWsSymbols.length === 0) return;
        if (this.ws && (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING)) {
            return;
        }

        try {
            const ws = new WebSocket('wss://socket.india.delta.exchange');
            this.ws = ws;

            ws.on('open', () => {
                this.wsConnected = true;
                this.latestStatus.wsConnected = true;
                this.logMessage(`⚡ [REAL-TIME WS CONNECTED] Streaming live v2/ticker for: ${deltaWsSymbols.join(', ')}`);
                ws.send(JSON.stringify({
                    type: 'subscribe',
                    payload: {
                        channels: [{ name: 'v2/ticker', symbols: deltaWsSymbols }]
                    }
                }));

                if (this.wsPingTimer) clearInterval(this.wsPingTimer);
                this.wsPingTimer = setInterval(() => {
                    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
                        try {
                            this.ws.send(JSON.stringify({ type: 'ping' }));
                        } catch (_) {}
                    }
                }, 25000);
            });

            ws.on('message', (raw) => {
                try {
                    const msg = JSON.parse(raw.toString());
                    if (msg.type === 'v2/ticker' && msg.symbol) {
                        const livePrice = parseFloat(msg.close ?? msg.mark_price ?? msg.spot_price);
                        if (Number.isFinite(livePrice) && livePrice > 0) {
                            this.handleLiveTick(msg.symbol.toUpperCase(), livePrice);
                        }
                    }
                } catch (_) {}
            });

            ws.on('close', () => {
                this.wsConnected = false;
                this.latestStatus.wsConnected = false;
                if (this.wsPingTimer) {
                    clearInterval(this.wsPingTimer);
                    this.wsPingTimer = null;
                }
                if (this.isRunning) {
                    this.wsReconnectTimer = setTimeout(() => this.startWebSocket(), 3500);
                }
            });

            ws.on('error', (err) => {
                this.wsConnected = false;
                this.latestStatus.wsConnected = false;
                console.warn('[Scanner WS] Error:', err.message);
            });
        } catch (err) {
            this.wsConnected = false;
            console.warn('[Scanner WS] Failed to connect:', err.message);
            if (this.isRunning) {
                this.wsReconnectTimer = setTimeout(() => this.startWebSocket(), 5000);
            }
        }
    }

    stopWebSocket() {
        if (this.wsReconnectTimer) {
            clearTimeout(this.wsReconnectTimer);
            this.wsReconnectTimer = null;
        }
        if (this.wsPingTimer) {
            clearInterval(this.wsPingTimer);
            this.wsPingTimer = null;
        }
        if (this.ws) {
            try { this.ws.close(); } catch (_) {}
            this.ws = null;
        }
        this.wsConnected = false;
        this.latestStatus.wsConnected = false;
    }

    /**
     * Evaluate incoming sub-second tick against cached setups for instant execution
     */
    handleLiveTick(sym, livePrice) {
        this.livePrices.set(sym, livePrice);
        this.wsLastTickAt = new Date().toISOString();

        // Check live +1R Breakeven Profit Lock even between 60s REST polls (Delta Exchange assets only)
        if (!isForexAnalysisSymbol(sym)) {
            this.checkPositionBreakevenOnTick(sym, livePrice).catch(() => {});
        }

        const cached = this.symbolStatuses.get(sym);
        if (!cached) return;

        cached.livePrice = livePrice;
        if (this.latestStatus && this.latestStatus.symbol === sym) {
            this.latestStatus.livePrice = livePrice;
            this.latestStatus.wsLastTickAt = this.wsLastTickAt;
        }

        const frames = [cached.scalp15m, cached.intraday1h].filter(Boolean);
        for (const tf of frames) {
            tf.livePrice = livePrice;
            if (tf.targetZone) {
                const entry = tf.targetZone.entryLimit;
                if (entry) {
                    tf.targetZone.distanceUsd = parseFloat(Math.abs(livePrice - entry).toFixed(4));
                    tf.targetZone.distancePct = tf.targetZone.side === 'BUY'
                        ? parseFloat((((livePrice - entry) / livePrice) * 100).toFixed(2))
                        : parseFloat((((entry - livePrice) / livePrice) * 100).toFixed(2));
                }
            }
        }

        if (cached.bestSetup) {
            cached.bestSetup.livePrice = livePrice;
            if (cached.bestSetup.targetZone) {
                cached.distancePct = cached.bestSetup.targetZone.distancePct;
                cached.distanceUsd = cached.bestSetup.targetZone.distanceUsd;
            }
        }

        if (!this.isRunning || this.executingSymbols.has(sym)) return;

        // Variant D + OPT9 Anti-Hunt: Auto-execute 15M Institutional Zone Retests (Anti-Knife Guard blocks crash spikes)
        const execFrames = [cached.scalp15m].filter(Boolean);
        for (const tf of execFrames) {
            const z = tf.targetZone;
            if (tf.setupStatus === 'WAITING_FOR_RETEST' && z) {
                const liveOpen = tf.liveCandleOpen ?? tf.candleClose ?? livePrice;
                const liveAtr = tf.atr14 || 0;
                const isBearKnife = liveAtr > 0 && (liveOpen - livePrice) > (liveAtr * 1.3);
                const isBullKnife = liveAtr > 0 && (livePrice - liveOpen) > (liveAtr * 1.3);

                // Anti-invalidation & Anti-Knife guard: must reach target entryLimit, hold inside SL, and not crash > 1.3x ATR in one bar
                const hitDemand = z.type === 'DEMAND' && z.entryLimit !== undefined && livePrice <= z.entryLimit && livePrice > z.sl && !isBearKnife;
                const hitSupply = z.type === 'SUPPLY' && z.entryLimit !== undefined && livePrice >= z.entryLimit && livePrice < z.sl && !isBullKnife;

                if (hitDemand || hitSupply) {
                    tf.setupStatus = 'READY_FOR_EXECUTION';
                    tf.setupStatusLabel = '🟢 SETUP READY: REAL-TIME RETEST CONFIRMED';
                    this.processReadySignal(sym, z, livePrice, hitDemand ? 'WS_DEMAND_RETEST' : 'WS_SUPPLY_RETEST')
                        .catch(e => console.error(`[Scanner WS Exec - ${sym}]`, e.message));
                    return;
                }

                // Trigger Stage 2 Approaching alert for crypto only (Gold/Silver alert strictly at execution/entry tap)
                const dist = z.distancePct;
                if (!isGoldOrSilverAsset(sym) && dist !== null && dist !== undefined && Math.abs(dist) <= PROXIMITY_ALERT_PCT) {
                    const zoneKey = `${sym}_${z.side}_${z.entryLimit}_${z.sl}`;
                    const approachingKey = `${zoneKey}_APPROACHING`;
                    const nowMs = Date.now();
                    const lastAppr = this.alertedZones.get(approachingKey);
                    if (!lastAppr || (nowMs - lastAppr) > (12 * 60 * 60 * 1000)) {
                        this.alertedZones.set(approachingKey, nowMs);
                        sendWhatsAppApproachingZoneAlert({
                            symbol: sym,
                            isForexSignal: isForexAnalysisSymbol(sym),
                            spotReferencePrice: this.forexSpotPrices ? (this.forexSpotPrices.get(sym) || null) : null,
                            side: z.side,
                            direction: z.side === 'BUY' ? 'LONG' : 'SHORT',
                            tradeCategory: z.tradeCategory,
                            expectedDuration: z.expectedDuration,
                            trade_category: z.tradeCategory,
                            expected_duration: z.expectedDuration,
                            entry: z.entryLimit,
                            sl: z.sl,
                            tp: z.tp,
                            livePrice,
                            distancePct: dist
                        }).catch(() => {});
                    }
                }
            }
        }
    }

    /**
     * Dispatch trade signal to delta_bridge execution pipeline
     */
    async executeStrategySignal(zone, entryPrice, targetSymbol = this.symbol, customLeverage = 10, knownBalance = null, accountOverride = null) {
        const sym = (targetSymbol || this.symbol).toUpperCase();
        let balance = knownBalance;
        if (balance === null || balance === undefined) {
            const config = accountOverride
                ? {
                      ...loadConfig(),
                      delta: {
                          api_key: accountOverride.api_key,
                          api_secret: accountOverride.api_secret,
                          environment: accountOverride.environment || 'live_india'
                      }
                  }
                : loadConfig();
            const balRes = await fetchDeltaBalance(config);
            balance = balRes.success ? balRes.available_balance : 0;
        }

        const isMetal = isGoldOrSilverAsset(sym);
        const rrrTarget = Number(zone.rrrNum) || (isMetal ? 2.5 : 2.8);
        const payload = {
            symbol: sym,
            side: zone.side,
            entry_price: entryPrice,
            stop_loss: zone.sl,
            take_profit: zone.tp,
            rrr: rrrTarget,
            size: 1, // Auto-sized for margin safety
            leverage: customLeverage || 10,
            account_balance: balance,
            order_type: 'market',
            trade_category: zone.tradeCategory || '🎯 INTRADAY',
            expected_duration: zone.expectedDuration || '~2 to 8 Hours',
            skip_whatsapp: true
        };

        const acctTag = accountOverride?.role === 'TRADER' ? 'TRADER #2' : 'ADMIN';
        this.logMessage(`[DISPATCHING TO DELTA INDIA - ${acctTag}] ${zone.side} ${sym} @ $${entryPrice} (${customLeverage}x Leverage | SL: $${zone.sl} | TP: $${zone.tp})`);
        const result = await handleTradeSignal(payload, accountOverride);
        this.logMessage(`[EXECUTION RESULT - ${acctTag} - ${sym}]: Verdict=${result.verdict} | OrderId=${result.order_id || 'NONE'} | RejectReason=${result.reject_reason || 'NONE'}`);
        if (result && (result.verdict === 'EXECUTED' || result.verdict === 'APPROVED')) {
            await this.refreshOpenPositionsForBreakeven().catch(() => {});
        }
        if (!accountOverride || accountOverride.role === 'ADMIN') {
            this.latestStatus.lastSignal = {
                time: new Date().toISOString(),
                symbol: sym,
                zone: zone,
                result: result
            };
        }
        return result;
    }

    getStatus(symbol) {
        let baseStatus = this.latestStatus;
        if (symbol) {
            const clean = symbol.toUpperCase().replace('GOLD', 'PAXGUSD').replace('SILVER', 'SLVONUSD');
            if (this.symbolStatuses.has(clean)) {
                baseStatus = this.symbolStatuses.get(clean);
            }
        }
        const livePricesObj = {};
        for (const [k, v] of this.livePrices.entries()) livePricesObj[k] = v;

        const forexSpotPricesObj = {};
        if (this.forexSpotPrices) {
            for (const [k, v] of this.forexSpotPrices.entries()) forexSpotPricesObj[k] = v;
        }

        const assetSummaries = {};
        for (const [sym, st] of this.symbolStatuses.entries()) {
            assetSummaries[sym] = {
                symbol: sym,
                isAlertOnly: Boolean(st.isAlertOnly || isForexAnalysisSymbol(sym)),
                feedSource: st.feedSource || (isForexAnalysisSymbol(sym) ? 'OANDA' : 'Delta Exchange India'),
                spotReferencePrice: st.spotReferencePrice || forexSpotPricesObj[sym] || null,
                livePrice: st.livePrice,
                trend: st.trend,
                setupStatus: st.setupStatus,
                targetZone: st.targetZone,
                distancePct: st.distancePct,
                lastScanTime: st.lastScanTime
            };
        }

        const balUsd = this.lastBalanceCheck.success ? Number(this.lastBalanceCheck.availableUsd || 0) : null;
        const assetReadiness = this.symbols.map((sym) => {
            const st = this.symbolStatuses.get(sym);
            const liveP = this.livePrices.get(sym) || st?.livePrice || 0;
            const isForex = isForexAnalysisSymbol(sym);

            if (isForex) {
                return {
                    symbol: sym,
                    livePrice: liveP || null,
                    spotReferencePrice: forexSpotPricesObj[sym] || st?.spotReferencePrice || null,
                    contractMultiplier: null,
                    maxLeverage: null,
                    notionalUsd: null,
                    minMarginUsd: null,
                    alertOnly: true,
                    autoExecReady: false,
                    blocker: 'FOREX_ALERT_ONLY',
                    setupStatus: st?.setupStatus || 'SCANNING',
                    trend: st?.trend || 'NEUTRAL'
                };
            }

            const mult = getContractMultiplier(sym);
            const maxLev = (maxExchangeLeverage && maxExchangeLeverage[sym]) ? maxExchangeLeverage[sym] : 50;
            const notionalUsd = liveP > 0 ? parseFloat((liveP * mult).toFixed(2)) : null;
            const minMarginUsd = notionalUsd !== null ? parseFloat((notionalUsd / maxLev).toFixed(4)) : null;
            const accountOk = Boolean(this.lastBalanceCheck.success);
            const autoExecuteEnabled = Boolean(this.lastBalanceCheck.autoExecute);
            const canAfford = accountOk && minMarginUsd !== null ? balUsd >= minMarginUsd : false;

            let blocker = null;
            if (!autoExecuteEnabled) {
                blocker = 'AUTO_EXECUTE_DISABLED';
            } else if (!accountOk) {
                blocker = this.lastBalanceCheck.error || 'API_KEY_OR_IP_ERROR';
            } else if (minMarginUsd !== null && !canAfford) {
                blocker = `NEED_$${minMarginUsd.toFixed(2)}_MARGIN`;
            }

            return {
                symbol: sym,
                livePrice: liveP || null,
                contractMultiplier: mult,
                maxLeverage: maxLev,
                notionalUsd,
                minMarginUsd,
                alertOnly: false,
                autoExecReady: accountOk && autoExecuteEnabled && canAfford,
                blocker,
                setupStatus: st?.setupStatus || 'SCANNING',
                trend: st?.trend || 'NEUTRAL'
            };
        });

        const liveConf = loadConfig();
        return {
            ...baseStatus,
            running: this.isRunning,
            wsConnected: this.wsConnected,
            wsLastTickAt: this.wsLastTickAt,
            executionMode: 'REALTIME_WS_60S_CANDLES',
            scanIntervalSeconds: Math.round(this.intervalMs / 1000),
            riskPolicy: {
                capitalRiskPercent: Number(liveConf.risk?.capital_risk_percent || 5.0),
                maxLeverage: Number(liveConf.risk?.max_leverage_cap || 50),
                multiStepTrailingEnabled: liveConf.risk?.multi_step_trailing !== false,
                halfRiskShieldEnabled: liveConf.risk?.half_risk_shield === true
            },
            livePrices: livePricesObj,
            forexSpotPrices: forexSpotPricesObj,
            assetSummaries,
            assetReadiness,
            accountHealth: this.lastBalanceCheck,
            executionLogs: this.executionAuditLogs,
            lastSignal: this.latestStatus.lastSignal || null,
            symbols: this.symbols,
            logs: this.logs.slice(0, 40)
        };
    }

    start() {
        if (this.isRunning) return;
        this.isRunning = true;
        this.latestStatus.running = true;
        this.logMessage(`🚀 [24/7 MULTI-ASSET SCANNER STARTED] Monitoring: ${this.symbols.join(', ')} (Real-Time WS + ${this.intervalMs / 1000}s Candles)`);

        this.loadExecutionAuditLogs().catch(() => {});
        this.pollForexQuotes().catch(() => {});
        this.scanOnce();
        this.timer = setInterval(() => this.scanOnce(), this.intervalMs);
        this.forexTimer = setInterval(() => this.pollForexQuotes().catch(() => {}), 20000);
        this.startWebSocket();
    }

    stop() {
        if (this.timer) {
            clearInterval(this.timer);
            this.timer = null;
        }
        if (this.forexTimer) {
            clearInterval(this.forexTimer);
            this.forexTimer = null;
        }
        this.stopWebSocket();
        this.isRunning = false;
        this.latestStatus.running = false;
        this.logMessage(`🛑 [SCANNER PAUSED]`);
    }
}

module.exports = StrategyScanner;

if (require.main === module) {
    const scanner = new StrategyScanner({ symbol: 'XRPUSD', intervalMs: 60 * 1000 });
    scanner.start();
}
