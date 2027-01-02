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
    cancelDeltaOrder,
    sendDeltaOrder,
    editDeltaStopLossOrder,
    editDeltaTakeProfitOrder,
    getProductId, 
    getContractMultiplier,
    maxExchangeLeverage,
    calculateAdaptiveLeverage,
    evaluateLiquidationGuard,
    loadActiveTradingAccountsFromDb,
    recordExecutionAuditToDb,
    updateShadowSignalOutcomeInDb,
    getRecentExecutionAuditFromDb,
    loadRuntimeDeltaKeysFromDb,
    normalizeStrategyId
} = require('./delta_bridge');
const { 
    sendWhatsAppSetupFormingAlert, 
    sendWhatsAppApproachingZoneAlert, 
    sendWhatsAppTradeAlert,
    sendWhatsAppForexAlert,
    sendWhatsAppBreakevenAlert,
    getAssetProximityPct,
    isWithinPreAlertExecutionWindow
} = require('./modules/whatsapp_notifier');
const {
    isForexAnalysisSymbol,
    fetchForexAnalysisCandles,
    fetchAllOandaQuotes
} = require('./modules/forex_feed');
const { getGeopoliticalNewsRegime } = require('./modules/news_filter');

function isGoldOrSilverAsset(sym) {
    const clean = String(sym || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
    return clean === 'XAUUSD' || clean === 'XAGUSD' || clean === 'PAXGUSD' || clean === 'GOLD' || clean === 'SILVER';
}

class StrategyScanner {
    constructor(options = {}) {
        const defaultSyms = ['BTCUSD', 'ETHUSD', 'XRPUSD', 'PAXGUSD', 'XAUUSD', 'XAGUSD'];
        const rawSymbols = options.symbols || (options.symbol ? [options.symbol] : (process.env.SCAN_SYMBOLS ? process.env.SCAN_SYMBOLS.split(',') : defaultSyms));
        const normalized = rawSymbols.map(s => s.trim().toUpperCase()).filter(s => s && s !== 'SOLUSD' && s !== 'SLVONUSD' && s !== 'SILVERUSD');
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
        this.armedZoneTaps = new Map(); // kept for backwards-compat status inspection
        this.last5mSweepEvaluated = new Map(); // symbol -> closed 5M candle time already checked for Shark Sweep
        this.last15mSweepEvaluated = new Map(); // symbol -> closed 15M candle time already checked for Shark Sweep
        this.last1hAmdEvaluated = new Map(); // symbol -> closed 1H candle time already checked
        this.last15mSqueezeEvaluated = new Map(); // symbol -> closed 15M candle time already checked
        this.last15mMasterEvaluated = new Map(); // symbol -> closed 15M candle time already checked
        this.last15mPureSdEvaluated = new Map(); // legacy cache ref
        this.last15mSdFvgEvaluated = new Map(); // legacy cache ref
        this.last15mAmtCryptoEvaluated = new Map(); // legacy cache ref
        this.last15mPatternLiqEvaluated = new Map(); // legacy cache ref
        this.last15mQuantoraEvaluated = new Map(); // symbol -> closed 15M bar checked for QUANTORA_LIQ_IMB_15M
        this.btc4hTrendCache = { trend: 'NEUTRAL', at: 0 };
        this.lastComboTradeAt = new Map(); // symbol -> timestamp of last strategy execution
        this.executingSymbols = new Set(); // concurrency lock per symbol during live WS ticks
        this.m5CheckTimer = null;
        this.trackedPositions = new Map(); // symbol -> array of active open positions
        this.breakevenLocks = new Set(); // orderId lock while modifying SL/TP
        this.partialBookedLocks = new Set(); // posKey lock so 1:2 partial profit booking fires once per position
        this.positionInitialOneR = new Map(); // `${userId}_${slOrderId}` -> immutable 1R price risk distance
        this.positionInitialTpR = new Map(); // `${userId}_${slOrderId}` -> immutable initial TP multiple (e.g. 2.5 / 2.8)
        this.livePrices = new Map(); // symbol -> latest real-time WebSocket / COMEX price
        this.forexSpotPrices = new Map(); // symbol -> OANDA/Swissquote institutional spot quote reference
        this.executionAuditLogs = []; // in-memory history of EXECUTED + REJECTED/BLOCKED auto-trade attempts
        this.shadowSignals = []; // Unexecuted / Margin-Blocked signals tracked on Chart & checked for TP/SL Win-Rate
        this.maxDailyTradesIst = 3; // Option E Portfolio Cap: max 3 executed trades per IST day
        this.dailyExecutedSlots = new Map(); // istDay ('YYYY-MM-DD') -> Set('SYM_SIDE_5mBucket')
        this.statsStartIso = '2026-12-26T00:00:00+05:30';
        this.statsStartMs = new Date(this.statsStartIso).getTime();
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
                : symUpper;
            const now = Math.floor(Date.now() / 1000);
            const days = lookbackDays || (resolution === 'D' ? 730 : (resolution === '240' ? 30 : (resolution === '60' ? 14 : (resolution === '5' ? 2 : 4))));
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
     * Classifies actionable trade setups strictly as Intraday (Scalping & Swing removed).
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
        return {
            category: '🎯 INTRADAY',
            duration: '~1 to 6 Hours',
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

        const localBull50 = closedCandle.close > currentEMA;
        const localBear50 = closedCandle.close < currentEMA;
        const localBull = localBull50 && closedCandle.close > currentEMA200;
        const localBear = localBear50 && closedCandle.close < currentEMA200;
        const htTrend = options.htTrend || null;

        // SMC OB Trend (4H 50/200 EMA + local 50 EMA -> 64.2% 1Y WR) & Strong Trend (4H + local 50/200 EMA -> Shark 15M)
        let trend = localBull50 ? 'BULLISH' : localBear50 ? 'BEARISH' : 'NEUTRAL';
        let strongTrend = localBull ? 'BULLISH' : localBear ? 'BEARISH' : 'NEUTRAL';
        if ((resolution === '15' || resolution === '60') && htTrend && htTrend !== 'NEUTRAL') {
            trend = (localBull50 && htTrend === 'BULLISH') ? 'BULLISH' : (localBear50 && htTrend === 'BEARISH') ? 'BEARISH' : 'NEUTRAL';
            strongTrend = (localBull && htTrend === 'BULLISH') ? 'BULLISH' : (localBear && htTrend === 'BEARISH') ? 'BEARISH' : 'NEUTRAL';
        }
        const isBullishTrend = trend === 'BULLISH';
        const isBearishTrend = trend === 'BEARISH';

        // 2. MERGE_SMC_PLUS_SHARK: Clean SMC (Liquidity Sweep -> Displacement CHoCH/BOS -> Order Block Retest, 1:2.2, >=0.65% SL floor)
        const isMetal = isGoldOrSilverAsset(targetSymbol);
        const targetRrr = 2.2;
        const rrrLabel = '1:2.2';
        const MIN_SL_PCT = 0.0065; // 0.65% minimum SL floor
        const detectedZones = [];
        const maxRiskPct = resolution === '240' ? 5.0 : (resolution === '60' ? 2.5 : 1.95);

        let swingHigh15 = -Infinity;
        let swingLow15 = Infinity;
        for (let s = Math.max(0, closedIdx - 24); s <= Math.max(0, closedIdx - 2); s++) {
            if (candles[s].high > swingHigh15) swingHigh15 = candles[s].high;
            if (candles[s].low < swingLow15) swingLow15 = candles[s].low;
        }

        // Identify confirmed structural pivot swing highs & lows (left=3, right=2 bars, zero lookahead)
        const swingHighs = [];
        const swingLows = [];
        for (let s = 3; s <= closedIdx - 2; s++) {
            const h = candles[s].high;
            const l = candles[s].low;
            let isH = true;
            let isL = true;
            for (let k = s - 3; k <= s + 2; k++) {
                if (k === s) continue;
                if (candles[k].high >= h) isH = false;
                if (candles[k].low <= l) isL = false;
            }
            if (isH) swingHighs.push({ idx: s, confirmedAt: s + 2, price: h, swept: false });
            if (isL) swingLows.push({ idx: s, confirmedAt: s + 2, price: l, swept: false });
        }

        const scanStartIdx = Math.max(5, closedIdx - 160);
        let shPtr = 0;
        let slPtr = 0;
        const activeHighs = [];
        const activeLows = [];
        let recentBullSweep = null;
        let recentBearSweep = null;

        for (let i = 5; i <= closedIdx; i++) {
            while (shPtr < swingHighs.length && swingHighs[shPtr].confirmedAt <= i) {
                activeHighs.push(swingHighs[shPtr++]);
                if (activeHighs.length > 25) activeHighs.shift();
            }
            while (slPtr < swingLows.length && swingLows[slPtr].confirmedAt <= i) {
                activeLows.push(swingLows[slPtr++]);
                if (activeLows.length > 25) activeLows.shift();
            }
            if (i < scanStartIdx) continue;

            const bar = candles[i];
            const atr = atrs[i];
            if (!atr || atr <= 0) continue;

            // Step A: Sell-Side Liquidity Sweep (low dips below prior Swing Low)
            for (let k = activeLows.length - 1; k >= 0; k--) {
                const sw = activeLows[k];
                if (i - sw.idx > 60 || i - sw.idx < 4) continue;
                if (!sw.swept && bar.low < sw.price) {
                    sw.swept = true;
                    const prevSH = activeHighs.filter(h => h.idx < i && h.idx >= sw.idx - 15).slice(-1)[0]
                        || activeHighs.filter(h => h.idx < i).slice(-1)[0];
                    if (prevSH) {
                        recentBullSweep = { sweepLow: bar.low, sweepBar: i, chochLevel: prevSH.price, sweptLevel: sw.price };
                    }
                    break;
                }
            }
            if (recentBullSweep) {
                if (i - recentBullSweep.sweepBar > 10) recentBullSweep = null;
                else if (bar.low < recentBullSweep.sweepLow) recentBullSweep.sweepLow = bar.low;
            }

            // Step A (Bear): Buy-Side Liquidity Sweep (high spikes above prior Swing High)
            for (let k = activeHighs.length - 1; k >= 0; k--) {
                const sw = activeHighs[k];
                if (i - sw.idx > 60 || i - sw.idx < 4) continue;
                if (!sw.swept && bar.high > sw.price) {
                    sw.swept = true;
                    const prevSL = activeLows.filter(l => l.idx < i && l.idx >= sw.idx - 15).slice(-1)[0]
                        || activeLows.filter(l => l.idx < i).slice(-1)[0];
                    if (prevSL) {
                        recentBearSweep = { sweepHigh: bar.high, sweepBar: i, chochLevel: prevSL.price, sweptLevel: sw.price };
                    }
                    break;
                }
            }
            if (recentBearSweep) {
                if (i - recentBearSweep.sweepBar > 10) recentBearSweep = null;
                else if (bar.high > recentBearSweep.sweepHigh) recentBearSweep.sweepHigh = bar.high;
            }

            // Step B: Displacement + CHoCH/BOS -> Order Block (+ optional FVG tag)
            if (recentBullSweep && bar.close > recentBullSweep.chochLevel && bar.close > bar.open) {
                let hasDisp = false;
                let hasFvg = false;
                const obBar = candles[recentBullSweep.sweepBar];
                const bottom = parseFloat(recentBullSweep.sweepLow.toFixed(4));
                let obTop = obBar.open > obBar.close ? obBar.high : Math.max(obBar.open, obBar.close);
                for (let m = recentBullSweep.sweepBar; m <= i; m++) {
                    const cm = candles[m];
                    if (cm.close > cm.open && Math.abs(cm.close - cm.open) >= (atrs[m] || atr) * 1.3) hasDisp = true;
                    if (cm.close < cm.open) obTop = cm.high;
                    if (m >= 2 && candles[m].low > candles[m - 2].high) hasFvg = true;
                }
                if (hasDisp) {
                    const entry = parseFloat(obTop.toFixed(4));
                    const sl = parseFloat(Math.min(recentBullSweep.sweepLow - (atr * 0.45), entry * (1 - MIN_SL_PCT)).toFixed(4));
                    const risk = entry - sl;
                    const riskPct = (risk / entry) * 100;
                    if (risk > 0 && riskPct >= 0.2 && riskPct <= maxRiskPct) {
                        const tp = parseFloat((entry + (risk * targetRrr)).toFixed(4));
                        const tradeClass = this.classifyTrade(riskPct, resolution);
                        detectedZones.push({
                            type: 'DEMAND',
                            side: 'BUY',
                            top: entry,
                            bottom,
                            sl,
                            entryLimit: entry,
                            tp,
                            hasFvg,
                            sweptLevel: parseFloat(recentBullSweep.sweptLevel.toFixed(4)),
                            chochLevel: parseFloat(recentBullSweep.chochLevel.toFixed(4)),
                            rrrNum: targetRrr,
                            rrrLabel,
                            riskDist: parseFloat(risk.toFixed(4)),
                            rewardDist: parseFloat((risk * targetRrr).toFixed(4)),
                            riskPct: parseFloat(riskPct.toFixed(2)),
                            tradeCategory: tradeClass.category,
                            expectedDuration: tradeClass.duration,
                            timeframe: tradeClass.timeframe,
                            time: obBar.time,
                            createdIdx: i,
                            mitigated: false
                        });
                    }
                }
                recentBullSweep = null;
            }

            if (recentBearSweep && bar.close < recentBearSweep.chochLevel && bar.close < bar.open) {
                let hasDisp = false;
                let hasFvg = false;
                const obBar = candles[recentBearSweep.sweepBar];
                const top = parseFloat(recentBearSweep.sweepHigh.toFixed(4));
                let obBot = obBar.close > obBar.open ? obBar.low : Math.min(obBar.open, obBar.close);
                for (let m = recentBearSweep.sweepBar; m <= i; m++) {
                    const cm = candles[m];
                    if (cm.open > cm.close && Math.abs(cm.close - cm.open) >= (atrs[m] || atr) * 1.3) hasDisp = true;
                    if (cm.close > cm.open) obBot = cm.low;
                    if (m >= 2 && candles[m].high < candles[m - 2].low) hasFvg = true;
                }
                if (hasDisp) {
                    const entry = parseFloat(obBot.toFixed(4));
                    const sl = parseFloat(Math.max(recentBearSweep.sweepHigh + (atr * 0.45), entry * (1 + MIN_SL_PCT)).toFixed(4));
                    const risk = sl - entry;
                    const riskPct = (risk / entry) * 100;
                    if (risk > 0 && riskPct >= 0.2 && riskPct <= maxRiskPct) {
                        const tp = parseFloat((entry - (risk * targetRrr)).toFixed(4));
                        const tradeClass = this.classifyTrade(riskPct, resolution);
                        detectedZones.push({
                            type: 'SUPPLY',
                            side: 'SELL',
                            top,
                            bottom: entry,
                            sl,
                            entryLimit: entry,
                            tp,
                            hasFvg,
                            sweptLevel: parseFloat(recentBearSweep.sweptLevel.toFixed(4)),
                            chochLevel: parseFloat(recentBearSweep.chochLevel.toFixed(4)),
                            rrrNum: targetRrr,
                            rrrLabel,
                            riskDist: parseFloat(risk.toFixed(4)),
                            rewardDist: parseFloat((risk * targetRrr).toFixed(4)),
                            riskPct: parseFloat(riskPct.toFixed(2)),
                            tradeCategory: tradeClass.category,
                            expectedDuration: tradeClass.duration,
                            timeframe: tradeClass.timeframe,
                            time: obBar.time,
                            createdIdx: i,
                            mitigated: false
                        });
                    }
                }
                recentBearSweep = null;
            }
        }

        // Leg 1 Mitigation & 48-bar Expiry Check
        const maxZoneLife = resolution === '15' ? 48 : 36;
        for (let z = 0; z < detectedZones.length; z++) {
            const zone = detectedZones[z];
            if ((closedIdx - zone.createdIdx) > maxZoneLife) {
                zone.mitigated = true;
                continue;
            }
            for (let k = zone.createdIdx + 1; k < closedIdx; k++) {
                if (zone.type === 'DEMAND' && candles[k].low <= zone.entryLimit) {
                    zone.mitigated = true;
                    break;
                }
                if (zone.type === 'SUPPLY' && candles[k].high >= zone.entryLimit) {
                    zone.mitigated = true;
                    break;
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

            // Clean SMC Order Block Retest (post-Sweep + CHoCH) with Anti-Knife guard
            const isBearKnife = currentATR > 0 && (liveCandle.open - currentPrice) > (currentATR * 1.4);
            const touchedDemand = !isBearKnife &&
                                  ((closedCandle.low <= freshDemand.entryLimit && closedCandle.low > freshDemand.sl) ||
                                   (liveCandle.low <= freshDemand.entryLimit && currentPrice > freshDemand.sl)) &&
                                  currentPrice > freshDemand.sl;
            if (touchedDemand) {
                setupStatus = 'READY_FOR_EXECUTION';
                setupStatusLabel = '🟢 SMC SETUP READY: OB RETEST CONFIRMED';
                simpleExplanation = `${tfLabel} SMC Bullish (SSL Sweep -> CHoCH -> OB). Price retested Order Block Entry ($${freshDemand.entryLimit.toFixed(2)}). ${rrrLabel} RRR (+1.15R BE) long ready.`;
            } else {
                setupStatus = 'WAITING_FOR_RETEST';
                setupStatusLabel = '🟡 SMC FORMING: WAITING OB RETEST';
                simpleExplanation = `${tfLabel} SMC Bullish (Swept $${freshDemand.sweptLevel} -> CHoCH $${freshDemand.chochLevel}). Fresh Order Block Entry at $${freshDemand.entryLimit.toFixed(2)} (SL: $${freshDemand.sl.toFixed(2)} | TP: $${freshDemand.tp.toFixed(2)}). Price is ${distPct}% ($${distUsd}) above OB.`;
            }
        } else if (isBearishTrend && freshSupply) {
            targetZone = freshSupply;
            distUsd = parseFloat(Math.abs(freshSupply.entryLimit - currentPrice).toFixed(4));
            distPct = parseFloat((((freshSupply.entryLimit - currentPrice) / currentPrice) * 100).toFixed(2));

            // Clean SMC Order Block Retest (post-Sweep + CHoCH) with Anti-Knife guard
            const isBullKnife = currentATR > 0 && (currentPrice - liveCandle.open) > (currentATR * 1.4);
            const touchedSupply = !isBullKnife &&
                                  ((closedCandle.high >= freshSupply.entryLimit && closedCandle.high < freshSupply.sl) ||
                                   (liveCandle.high >= freshSupply.entryLimit && currentPrice < freshSupply.sl)) &&
                                  currentPrice < freshSupply.sl;
            if (touchedSupply) {
                setupStatus = 'READY_FOR_EXECUTION';
                setupStatusLabel = '🟢 SMC SETUP READY: OB RETEST CONFIRMED';
                simpleExplanation = `${tfLabel} SMC Bearish (BSL Sweep -> CHoCH -> OB). Price retested Order Block Entry ($${freshSupply.entryLimit.toFixed(2)}). ${rrrLabel} RRR (+1.15R BE) short ready.`;
            } else {
                setupStatus = 'WAITING_FOR_RETEST';
                setupStatusLabel = '🟡 SMC FORMING: WAITING OB RETEST';
                simpleExplanation = `${tfLabel} SMC Bearish (Swept $${freshSupply.sweptLevel} -> CHoCH $${freshSupply.chochLevel}). Fresh Order Block Entry at $${freshSupply.entryLimit.toFixed(2)} (SL: $${freshSupply.sl.toFixed(2)} | TP: $${freshSupply.tp.toFixed(2)}). Price is ${distPct}% ($${distUsd}) below OB.`;
            }
        } else if (trend === 'NEUTRAL') {
            setupStatus = 'NO_DISPLACEMENT_ZONE';
            setupStatusLabel = '⚪ FILTERED: WAITING FOR MTF CONFLUENCE';
            simpleExplanation = `${tfLabel} waiting for 50 EMA ($${currentEMA.toFixed(2)}) and 4H Macro Trend alignment (${htTrend || 'SYNCING'}). Counter-trend trades blocked.`;
        } else {
            setupStatus = 'NO_DISPLACEMENT_ZONE';
            setupStatusLabel = '⚪ NO SMC SETUP YET: SCANNING SWEEPS';
            simpleExplanation = `${tfLabel} Trend is ${trend}. Waiting for Liquidity Sweep -> Displacement CHoCH/BOS Order Block or Shark Sweep snap-back.`;
        }

        // Leg 2 Signal Check on Closed 15M Bar (SHARK_15M: 15M swing sweep + snap-back close)
        let shark15mZone = null;
        if (resolution === '15' && (strongTrend === 'BULLISH' || strongTrend === 'BEARISH') && closedIdx >= 25 && currentATR > 0) {
            const rng = Math.max(closedCandle.high - closedCandle.low, 1e-9);
            const uw = (closedCandle.high - Math.max(closedCandle.open, closedCandle.close)) / rng;
            const lw = (Math.min(closedCandle.open, closedCandle.close) - closedCandle.low) / rng;
            const body = Math.abs(closedCandle.close - closedCandle.open);
            const rrrShark = isMetal ? 2.2 : 2.5;
            const rrrSharkLbl = isMetal ? '1:2.2' : '1:2.5';

            if (
                strongTrend === 'BULLISH' &&
                Number.isFinite(swingLow15) &&
                closedCandle.low < swingLow15 &&
                closedCandle.close > swingLow15 &&
                (closedCandle.close > closedCandle.open || lw >= 0.42) &&
                body <= currentATR * 1.4
            ) {
                const fill = parseFloat(closedCandle.close.toFixed(4));
                const sl = parseFloat(Math.min(closedCandle.low - (currentATR * 0.50), fill * (1 - MIN_SL_PCT)).toFixed(4));
                const risk = fill - sl;
                const riskPct = (risk / fill) * 100;
                if (risk > 0 && riskPct <= maxRiskPct) {
                    const tradeClass = this.classifyTrade(riskPct, resolution);
                    shark15mZone = {
                        type: 'DEMAND',
                        side: 'BUY',
                        top: fill,
                        bottom: parseFloat(closedCandle.low.toFixed(4)),
                        entryLimit: fill,
                        sl,
                        tp: parseFloat((fill + risk * rrrShark).toFixed(4)),
                        rrrNum: rrrShark,
                        rrrLabel: rrrSharkLbl,
                        rrr: `${rrrSharkLbl} (+1.15R BE)`,
                        riskDist: parseFloat(risk.toFixed(4)),
                        rewardDist: parseFloat((risk * rrrShark).toFixed(4)),
                        riskPct: parseFloat(riskPct.toFixed(2)),
                        tradeCategory: tradeClass.category,
                        expectedDuration: tradeClass.duration,
                        timeframe: '15M',
                        strategyTag: 'MERGE_SMC_PLUS_SHARK',
                        time: closedCandle.time,
                        createdIdx: closedIdx
                    };
                }
            } else if (
                strongTrend === 'BEARISH' &&
                Number.isFinite(swingHigh15) &&
                closedCandle.high > swingHigh15 &&
                closedCandle.close < swingHigh15 &&
                (closedCandle.close < closedCandle.open || uw >= 0.42) &&
                body <= currentATR * 1.4
            ) {
                const fill = parseFloat(closedCandle.close.toFixed(4));
                const sl = parseFloat(Math.max(closedCandle.high + (currentATR * 0.50), fill * (1 + MIN_SL_PCT)).toFixed(4));
                const risk = sl - fill;
                const riskPct = (risk / fill) * 100;
                if (risk > 0 && riskPct <= maxRiskPct) {
                    const tradeClass = this.classifyTrade(riskPct, resolution);
                    shark15mZone = {
                        type: 'SUPPLY',
                        side: 'SELL',
                        top: parseFloat(closedCandle.high.toFixed(4)),
                        bottom: fill,
                        entryLimit: fill,
                        sl,
                        tp: parseFloat((fill - risk * rrrShark).toFixed(4)),
                        rrrNum: rrrShark,
                        rrrLabel: rrrSharkLbl,
                        rrr: `${rrrSharkLbl} (+1.15R BE)`,
                        riskDist: parseFloat(risk.toFixed(4)),
                        rewardDist: parseFloat((risk * rrrShark).toFixed(4)),
                        riskPct: parseFloat(riskPct.toFixed(2)),
                        tradeCategory: tradeClass.category,
                        expectedDuration: tradeClass.duration,
                        timeframe: '15M',
                        strategyTag: 'MERGE_SMC_PLUS_SHARK',
                        time: closedCandle.time,
                        createdIdx: closedIdx
                    };
                }
            }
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
            swingHigh15: Number.isFinite(swingHigh15) ? parseFloat(swingHigh15.toFixed(4)) : null,
            swingLow15: Number.isFinite(swingLow15) ? parseFloat(swingLow15.toFixed(4)) : null,
            strongTrend,
            shark15mZone,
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
                strategyTag: 'MERGE_SMC_PLUS_SHARK',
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

    onStrategyChanged(nextStrategy) {
        const clean = normalizeStrategyId(nextStrategy);
        this.symbolStatuses.clear();
        this.armedZoneTaps.clear();
        this.lastBarTimes.clear();
        this.last5mSweepEvaluated.clear();
        this.last15mSweepEvaluated.clear();
        this.last1hAmdEvaluated.clear();
        this.last15mSqueezeEvaluated.clear();
        this.last15mMasterEvaluated.clear();
        this.last15mPureSdEvaluated.clear();
        this.last15mSdFvgEvaluated.clear();
        this.last15mAmtCryptoEvaluated.clear();
        this.last15mPatternLiqEvaluated.clear();
        this.last15mQuantoraEvaluated.clear();
        this.btc4hTrendCache = { trend: 'NEUTRAL', at: 0 };
        this.latestStatus = {
            ...this.latestStatus,
            activeStrategy: clean,
            setupBuilt: false,
            setupStatus: 'INITIALIZING',
            setupStatusLabel: `🔄 SWITCHED TO ${clean}`,
            targetZone: null,
            summary: `Switched strategy to ${clean}; scanning fresh setups...`
        };
        this.logMessage(`🔄 [STRATEGY SWITCHED] Active Strategy -> ${clean}. Cleared prior strategy cache; only ${clean} code will execute. Open Delta positions keep existing SL/TP brackets.`);
        if (this.isRunning) {
            this.scanOnce().catch(() => {});
        }
    }

    /**
     * Pure Zero-Indicator 4H Market Structure (Confirmed 3-bar BOS + Equilibrium)
     */
    computePureBosStructure4H(candles4h) {
        const closedLen = Math.max(0, candles4h.length - 1); // exclude forming bar
        const swHi = [];
        const swLo = [];
        for (let i = 3; i < closedLen - 3; i++) {
            let isH = true;
            let isL = true;
            for (let k = i - 3; k <= i + 3; k++) {
                if (k === i) continue;
                if (candles4h[k].high >= candles4h[i].high) isH = false;
                if (candles4h[k].low <= candles4h[i].low) isL = false;
            }
            if (isH) swHi.push({ conf: i + 3, p: candles4h[i].high });
            if (isL) swLo.push({ conf: i + 3, p: candles4h[i].low });
        }
        let pH = 0;
        let pL = 0;
        let lastSH = null;
        let lastSL = null;
        let bias = 'NEUTRAL';
        for (let i = 0; i < closedLen; i++) {
            while (pH < swHi.length && swHi[pH].conf <= i) lastSH = swHi[pH++].p;
            while (pL < swLo.length && swLo[pL].conf <= i) lastSL = swLo[pL++].p;
            if (lastSH && candles4h[i].close > lastSH) bias = 'BULLISH';
            else if (lastSL && candles4h[i].close < lastSL) bias = 'BEARISH';
        }
        const eq = (lastSH && lastSL) ? (lastSH + lastSL) / 2 : (closedLen > 0 ? candles4h[closedLen - 1].close : 0);
        return { bias, eq, lastSH, lastSL };
    }

    /**
     * Rolling Volume Profile (POC / VAH / VAL) strictly over historical closed bars
     */
    computeVolumeProfile(candles, endIdx, lookback = 72, buckets = 24) {
        const start = Math.max(0, endIdx - lookback + 1);
        let lo = Infinity;
        let hi = -Infinity;
        for (let k = start; k <= endIdx; k++) {
            if (candles[k].low < lo) lo = candles[k].low;
            if (candles[k].high > hi) hi = candles[k].high;
        }
        if (!(hi > lo)) return null;
        const step = (hi - lo) / buckets;
        const vols = new Array(buckets).fill(0);
        let total = 0;
        for (let k = start; k <= endIdx; k++) {
            const tp = (candles[k].high + candles[k].low + candles[k].close) / 3;
            const idx = Math.min(buckets - 1, Math.max(0, Math.floor((tp - lo) / step)));
            const v = Math.max(candles[k].volume || 1, 1);
            vols[idx] += v;
            total += v;
        }
        let pocIdx = 0;
        for (let b = 1; b < buckets; b++) {
            if (vols[b] > vols[pocIdx]) pocIdx = b;
        }
        let vaVol = vols[pocIdx];
        let l = pocIdx;
        let r = pocIdx;
        while (vaVol < total * 0.70 && (l > 0 || r < buckets - 1)) {
            const aL = l > 0 ? vols[l - 1] : -1;
            const aR = r < buckets - 1 ? vols[r + 1] : -1;
            if (aL >= aR && l > 0) { l--; vaVol += vols[l]; }
            else if (r < buckets - 1) { r++; vaVol += vols[r]; }
            else break;
        }
        return {
            poc: parseFloat((lo + (pocIdx + 0.5) * step).toFixed(4)),
            val: parseFloat((lo + l * step).toFixed(4)),
            vah: parseFloat((lo + (r + 1) * step).toFixed(4))
        };
    }

    /**
     * Pure OHLC Volume Delta Ratio (+1 = pure aggressive buyers, -1 = pure sellers)
     */
    computeBarDeltaRatio(bar) {
        const range = Math.max(bar.high - bar.low, 1e-9);
        return ((bar.close - bar.low) / range) - ((bar.high - bar.close) / range);
    }

    /**
     * Pure Zero-Indicator Strategy: ICT AMD + Volume Profile (POC/VAH/VAL) + Liquidity Sweep + Crowd-Trap Delta (1H)
     * 1Y Backtest (BTC/ETH/XRP/PAXG): 231 trades | PF 1.57 | +68.9R after fees | MaxDD -20.5R
     */
    async analyzeIctAmdVpMultiTimeframe(targetSymbol = this.symbol) {
        const [candles4h, candles1h] = await Promise.all([
            this.fetchDeltaCandles(targetSymbol, '240'),
            this.fetchDeltaCandles(targetSymbol, '60')
        ]);

        if (!Array.isArray(candles1h) || candles1h.length < 110 || !Array.isArray(candles4h) || candles4h.length < 30) {
            return {
                symbol: targetSymbol,
                error: 'INSUFFICIENT_DATA',
                message: `Need 110+ 1H & 30+ 4H candles for ICT AMD+VP; got 1H=${candles1h?.length || 0}, 4H=${candles4h?.length || 0}`
            };
        }

        const closedIdx = candles1h.length - 2;
        const b = candles1h[closedIdx];
        const p1 = candles1h[closedIdx - 1];
        const liveCandle = candles1h[candles1h.length - 1];
        const wsTickPrice = this.livePrices ? this.livePrices.get(targetSymbol.toUpperCase()) : null;
        const currentPrice = (typeof wsTickPrice === 'number' && wsTickPrice > 0) ? wsTickPrice : liveCandle.close;

        const st4 = this.computePureBosStructure4H(candles4h);
        const vp = this.computeVolumeProfile(candles1h, closedIdx - 1, 36, 24);
        const atrs = this.computeATR(candles1h, 14);
        const tr14 = atrs[closedIdx] || Math.abs(b.high - b.low);

        let swLo = Infinity;
        let swHi = -Infinity;
        for (let k = Math.max(0, closedIdx - 20); k <= Math.max(0, closedIdx - 2); k++) {
            if (candles1h[k].low < swLo) swLo = candles1h[k].low;
            if (candles1h[k].high > swHi) swHi = candles1h[k].high;
        }
        let avgVol = 0;
        for (let k = Math.max(0, closedIdx - 20); k < closedIdx; k++) {
            avgVol += (candles1h[k].volume || 0);
        }
        avgVol /= 20;

        const dr = this.computeBarDeltaRatio(b);
        const rng = Math.max(b.high - b.low, 1e-9);
        const lw = (Math.min(b.open, b.close) - b.low) / rng;
        const uw = (b.high - Math.max(b.open, b.close)) / rng;
        const body = Math.abs(b.close - b.open);
        const volOk = avgVol <= 0 || (b.volume || 0) >= avgVol * 0.85;
        const noChase = tr14 <= 0 || body <= tr14 * 1.45;
        const psychPriorBuy = p1.close < p1.open || lw >= 0.45;
        const psychPriorSell = p1.close > p1.open || uw >= 0.45;

        const MIN_SL_PCT = 0.014; // 1.4% Wide-SL floor prevents wick hunts & matches 2.0% risk filter
        const maxRiskPct = 2.0;   // Strictly aligned with signal_filter.js MAX_RISK_PERCENT = 2.0%
        const targetRrr = 2.4;    // W3 Max-Win-Rate RRR (48.6% 1Y WR | PF 1.24 | +34.1R across 5 assets)
        const rrrLabel = '1:2.4';

        let targetZone = null;
        let setupStatus = 'NO_DISPLACEMENT_ZONE';
        let setupStatusLabel = '⚪ WATCHING LIQUIDITY & VOLUME PROFILE';

        const buyReady = st4.bias === 'BULLISH' &&
            vp &&
            noChase &&
            psychPriorBuy &&
            b.close <= st4.eq * 1.02 &&
            volOk &&
            b.low < Math.min(swLo, vp.val * 1.002) &&
            b.close > swLo &&
            (b.close > b.open || lw >= 0.42) &&
            dr >= 0.25;

        const sellReady = st4.bias === 'BEARISH' &&
            vp &&
            noChase &&
            psychPriorSell &&
            b.close >= st4.eq * 0.98 &&
            volOk &&
            b.high > Math.max(swHi, vp.vah * 0.998) &&
            b.close < swHi &&
            (b.close < b.open || uw >= 0.42) &&
            dr <= -0.25;

        if (buyReady) {
            const fill = parseFloat(b.close.toFixed(4));
            const rawSl = Math.min(b.low - tr14 * 1.0, fill * (1 - MIN_SL_PCT));
            const sl = parseFloat(Math.max(fill * 0.9805, rawSl).toFixed(4));
            const riskDist = fill - sl;
            const riskPct = (riskDist / fill) * 100;
            if (riskDist > 0 && riskPct <= maxRiskPct) {
                const tp = parseFloat((fill + riskDist * targetRrr).toFixed(4));
                setupStatus = 'READY_FOR_EXECUTION';
                setupStatusLabel = '🟢 AMD+VP TRAP LONG: POSITIVE DELTA RECLAIM';
                targetZone = {
                    type: 'DEMAND',
                    side: 'BUY',
                    top: fill,
                    bottom: parseFloat(b.low.toFixed(4)),
                    entryLimit: fill,
                    sl,
                    tp,
                    riskDist: parseFloat(riskDist.toFixed(4)),
                    rewardDist: parseFloat((riskDist * targetRrr).toFixed(4)),
                    riskPct: parseFloat(riskPct.toFixed(2)),
                    tradeCategory: '🎯 INTRADAY',
                    expectedDuration: '~4 to 16 Hours',
                    timeframe: '1H',
                    strategyTag: 'ICT_AMD_VP_CROWD',
                    rrr: `${rrrLabel} (AMD+VP)`,
                    rrrNum: targetRrr,
                    rrrLabel,
                    distanceUsd: parseFloat(Math.abs(currentPrice - fill).toFixed(4)),
                    distancePct: parseFloat((((currentPrice - fill) / currentPrice) * 100).toFixed(2))
                };
            }
        } else if (sellReady) {
            const fill = parseFloat(b.close.toFixed(4));
            const rawSl = Math.max(b.high + tr14 * 1.0, fill * (1 + MIN_SL_PCT));
            const sl = parseFloat(Math.min(fill * 1.0195, rawSl).toFixed(4));
            const riskDist = sl - fill;
            const riskPct = (riskDist / fill) * 100;
            if (riskDist > 0 && riskPct <= maxRiskPct) {
                const tp = parseFloat((fill - riskDist * targetRrr).toFixed(4));
                setupStatus = 'READY_FOR_EXECUTION';
                setupStatusLabel = '🔴 AMD+VP TRAP SHORT: NEGATIVE DELTA RECLAIM';
                targetZone = {
                    type: 'SUPPLY',
                    side: 'SELL',
                    top: parseFloat(b.high.toFixed(4)),
                    bottom: fill,
                    entryLimit: fill,
                    sl,
                    tp,
                    riskDist: parseFloat(riskDist.toFixed(4)),
                    rewardDist: parseFloat((riskDist * targetRrr).toFixed(4)),
                    riskPct: parseFloat(riskPct.toFixed(2)),
                    tradeCategory: '🎯 INTRADAY',
                    expectedDuration: '~4 to 16 Hours',
                    timeframe: '1H',
                    strategyTag: 'ICT_AMD_VP_CROWD',
                    rrr: `${rrrLabel} (AMD+VP)`,
                    rrrNum: targetRrr,
                    rrrLabel,
                    distanceUsd: parseFloat(Math.abs(currentPrice - fill).toFixed(4)),
                    distancePct: parseFloat((((fill - currentPrice) / currentPrice) * 100).toFixed(2))
                };
            }
        }

        // Preview next liquidity trap pool if no executed bar triggered yet
        if (!targetZone && vp && st4.bias !== 'NEUTRAL') {
            if (st4.bias === 'BULLISH') {
                const trapLvl = parseFloat(Math.min(swLo, vp.val).toFixed(4));
                const slPreview = parseFloat((trapLvl * (1 - MIN_SL_PCT)).toFixed(4));
                const tpPreview = parseFloat((trapLvl + (trapLvl - slPreview) * targetRrr).toFixed(4));
                setupStatus = 'WATCHING_LIQUIDITY_POOL';
                setupStatusLabel = '⏳ WATCHING SSL / VAL CROWD TRAP (1H)';
                targetZone = {
                    type: 'DEMAND',
                    side: 'BUY',
                    top: trapLvl,
                    bottom: slPreview,
                    entryLimit: trapLvl,
                    sl: slPreview,
                    tp: tpPreview,
                    riskDist: parseFloat((trapLvl - slPreview).toFixed(4)),
                    rewardDist: parseFloat(((trapLvl - slPreview) * targetRrr).toFixed(4)),
                    riskPct: parseFloat((MIN_SL_PCT * 100).toFixed(2)),
                    tradeCategory: '🎯 INTRADAY',
                    expectedDuration: '~4 to 16 Hours',
                    timeframe: '1H',
                    strategyTag: 'ICT_AMD_VP_CROWD',
                    rrr: `${rrrLabel} (AMD+VP)`,
                    rrrNum: targetRrr,
                    rrrLabel,
                    distanceUsd: parseFloat(Math.abs(currentPrice - trapLvl).toFixed(4)),
                    distancePct: parseFloat((((currentPrice - trapLvl) / currentPrice) * 100).toFixed(2))
                };
            } else if (st4.bias === 'BEARISH') {
                const trapLvl = parseFloat(Math.max(swHi, vp.vah).toFixed(4));
                const slPreview = parseFloat((trapLvl * (1 + MIN_SL_PCT)).toFixed(4));
                const tpPreview = parseFloat((trapLvl - (slPreview - trapLvl) * targetRrr).toFixed(4));
                setupStatus = 'WATCHING_LIQUIDITY_POOL';
                setupStatusLabel = '⏳ WATCHING BSL / VAH CROWD TRAP (1H)';
                targetZone = {
                    type: 'SUPPLY',
                    side: 'SELL',
                    top: slPreview,
                    bottom: trapLvl,
                    entryLimit: trapLvl,
                    sl: slPreview,
                    tp: tpPreview,
                    riskDist: parseFloat((slPreview - trapLvl).toFixed(4)),
                    rewardDist: parseFloat(((slPreview - trapLvl) * targetRrr).toFixed(4)),
                    riskPct: parseFloat((MIN_SL_PCT * 100).toFixed(2)),
                    tradeCategory: '🎯 INTRADAY',
                    expectedDuration: '~4 to 16 Hours',
                    timeframe: '1H',
                    strategyTag: 'ICT_AMD_VP_CROWD',
                    rrr: `${rrrLabel} (AMD+VP)`,
                    rrrNum: targetRrr,
                    rrrLabel,
                    distanceUsd: parseFloat(Math.abs(currentPrice - trapLvl).toFixed(4)),
                    distancePct: parseFloat((((trapLvl - currentPrice) / currentPrice) * 100).toFixed(2))
                };
            }
        }

        const isForex = isForexAnalysisSymbol(targetSymbol);
        const spotRef = this.forexSpotPrices ? (this.forexSpotPrices.get(targetSymbol.toUpperCase()) || null) : null;
        const deltaStr = `${dr >= 0 ? '+' : ''}${(dr * 100).toFixed(0)}%`;
        const simpleExplanation = targetZone && setupStatus === 'READY_FOR_EXECUTION'
            ? `ICT AMD+VP ${targetZone.side} Trigger: 4H BOS ${st4.bias} (Eq $${st4.eq.toFixed(2)}) | 1H Liquidity & VP (${vp.val}-${vp.vah}) swept with Crowd Trap & Delta ${deltaStr} reclaim.`
            : `Zero-EMA ICT AMD+VP: 4H BOS ${st4.bias} (Eq $${st4.eq.toFixed(2)}) | 36H VP [VAL $${vp.val} • POC $${vp.poc} • VAH $${vp.vah}] | 20H Pool [$${swLo.toFixed(2)} - $${swHi.toFixed(2)}] | Last 1H Delta ${deltaStr}.`;

        const payload1H = {
            symbol: targetSymbol,
            activeStrategy: 'ICT_AMD_VP_CROWD',
            isAlertOnly: isForex,
            feedSource: isForex ? 'OANDA' : 'Delta Exchange India',
            spotReferencePrice: spotRef,
            timeframe: '1H',
            resolution: '60',
            livePrice: currentPrice,
            liveCandleOpen: liveCandle.open,
            candleClose: b.close,
            candleTime: new Date(b.time).toISOString(),
            trend: st4.bias,
            trendConfluence: st4.bias === 'BULLISH' ? 'BUY_ONLY' : st4.bias === 'BEARISH' ? 'SELL_ONLY' : 'WAIT_ALIGNMENT',
            ema4h: parseFloat(st4.eq.toFixed(4)),
            ema200: vp ? vp.poc : parseFloat(st4.eq.toFixed(4)),
            atr14: parseFloat(tr14.toFixed(4)),
            volumeProfile: vp,
            barDeltaRatio: parseFloat(dr.toFixed(3)),
            setupBuilt: setupStatus === 'READY_FOR_EXECUTION',
            setupStatus,
            setupStatusLabel,
            targetZone,
            tradeCategory: '🎯 INTRADAY',
            expectedDuration: '~4 to 16 Hours',
            simpleExplanation,
            analysisTime: new Date().toISOString()
        };

        return {
            symbol: targetSymbol,
            activeStrategy: 'ICT_AMD_VP_CROWD',
            livePrice: currentPrice,
            trend: st4.bias,
            macro4hTrend: st4.bias,
            scalp15m: payload1H,
            intraday1h: payload1H,
            swing4h: null,
            bestSetup: payload1H,
            analysisTime: new Date().toISOString()
        };
    }

    /**
     * Rolling 24H VWAP (96 x 15M bars) strictly over historical window
     */
    computeVwap(candles, endIdx, lookback = 96) {
        const start = Math.max(0, endIdx - lookback + 1);
        let pv = 0;
        let vol = 0;
        for (let k = start; k <= endIdx; k++) {
            const tp = (candles[k].high + candles[k].low + candles[k].close) / 3;
            const v = Math.max(candles[k].volume || 1, 1);
            pv += tp * v;
            vol += v;
        }
        return vol > 0 ? pv / vol : candles[endIdx].close;
    }

    /**
     * 14-period Choppiness Index (> 54 = sideways chop coil, <= 54 = trending)
     */
    computeChoppinessIndex(candles, endIdx, period = 14) {
        if (endIdx < period + 1) return 50;
        let atrSum = 0;
        let hh = -Infinity;
        let ll = Infinity;
        for (let k = endIdx - period + 1; k <= endIdx; k++) {
            const c = candles[k];
            const p = candles[k - 1];
            atrSum += Math.max(c.high - c.low, Math.abs(c.high - p.close), Math.abs(c.low - p.close));
            if (c.high > hh) hh = c.high;
            if (c.low < ll) ll = c.low;
        }
        const rng = hh - ll;
        if (rng <= 0 || atrSum <= 0) return 50;
        return (100 * Math.log10(atrSum / rng)) / Math.log10(period);
    }

    /**
     * Strategy 3: 15M Volatility Squeeze + VWAP Sharp Expansion (Final_B)
     * 1Y Backtest (BTC/ETH/XRP/PAXG): ~5/day w/ XAU+XAG alerts | Chop-safe runner trail
     */
    async analyzeSqueezeSharpVwapMultiTimeframe(targetSymbol = this.symbol) {
        const candles15m = await this.fetchDeltaCandles(targetSymbol, '15', 5);
        if (!Array.isArray(candles15m) || candles15m.length < 215) {
            return {
                symbol: targetSymbol,
                error: 'INSUFFICIENT_DATA',
                message: `Need 215+ 15M candles for Squeeze+VWAP; got ${candles15m?.length || 0}`
            };
        }

        const closedIdx = candles15m.length - 2;
        const b = candles15m[closedIdx];
        const liveCandle = candles15m[candles15m.length - 1];
        const wsTickPrice = this.livePrices ? this.livePrices.get(targetSymbol.toUpperCase()) : null;
        const currentPrice = (typeof wsTickPrice === 'number' && wsTickPrice > 0) ? wsTickPrice : liveCandle.close;

        const atrs = this.computeATR(candles15m, 14);
        const emas50 = this.computeEMA(candles15m, 50);
        const emas200 = this.computeEMA(candles15m, 200);
        const tr14 = atrs[closedIdx] || Math.abs(b.high - b.low);
        const ema50 = emas50[closedIdx];
        const ema200 = emas200[closedIdx];
        const vwap = this.computeVwap(candles15m, closedIdx, 96);
        const chop = this.computeChoppinessIndex(candles15m, closedIdx, 14);

        let hh16 = -Infinity;
        let ll16 = Infinity;
        for (let k = Math.max(0, closedIdx - 16); k < closedIdx; k++) {
            if (candles15m[k].high > hh16) hh16 = candles15m[k].high;
            if (candles15m[k].low < ll16) ll16 = candles15m[k].low;
        }
        let avgVol = 0;
        for (let k = Math.max(0, closedIdx - 20); k < closedIdx; k++) {
            avgVol += (candles15m[k].volume || 0);
        }
        avgVol /= 20;

        const body = Math.abs(b.close - b.open);
        const dr = this.computeBarDeltaRatio(b);
        const boxWidth = hh16 - ll16;
        const isSqueeze = tr14 > 0 && boxWidth <= tr14 * 5.5;
        const volOk = avgVol <= 0 || (b.volume || 0) >= avgVol * 1.3;
        const impulseOk = tr14 > 0 && body >= tr14 * 1.05 && body <= tr14 * 1.75;

        const buyReady = isSqueeze && volOk && impulseOk && b.close > hh16 && dr >= 0.50 && b.close > ema50 && b.close > ema200 && b.close > vwap;
        const sellReady = isSqueeze && volOk && impulseOk && b.close < ll16 && dr <= -0.50 && b.close < ema50 && b.close < ema200 && b.close < vwap;

        const bias = (b.close > ema50 && b.close > ema200 && b.close > vwap)
            ? 'BULLISH'
            : (b.close < ema50 && b.close < ema200 && b.close < vwap)
                ? 'BEARISH'
                : 'NEUTRAL';

        const MIN_SL_PCT = 0.015;
        const targetRrr = 4.5;
        const rrrLabel = '1:4.5';

        let targetZone = null;
        let setupStatus = 'NO_DISPLACEMENT_ZONE';
        let setupStatusLabel = chop >= 54 ? '🌀 CHOP COIL: MONITORING SQUEEZE BOX' : '⚪ TREND: WATCHING COMPRESSION COIL';

        if (buyReady) {
            const fill = parseFloat(b.close.toFixed(4));
            const sl = parseFloat(Math.max(fill * 0.9805, Math.min(ll16, fill * (1 - MIN_SL_PCT))).toFixed(4));
            const riskDist = fill - sl;
            const riskPct = (riskDist / fill) * 100;
            if (riskDist > 0 && riskPct <= 1.95) {
                const tp = parseFloat((fill + riskDist * targetRrr).toFixed(4));
                setupStatus = 'READY_FOR_EXECUTION';
                setupStatusLabel = '⚡ SQUEEZE BREAKOUT LONG: SHARP VWAP EXPANSION';
                targetZone = {
                    type: 'DEMAND',
                    side: 'BUY',
                    top: fill,
                    bottom: parseFloat(ll16.toFixed(4)),
                    entryLimit: fill,
                    sl,
                    tp,
                    riskDist: parseFloat(riskDist.toFixed(4)),
                    rewardDist: parseFloat((riskDist * targetRrr).toFixed(4)),
                    riskPct: parseFloat(riskPct.toFixed(2)),
                    tradeCategory: '⚡ SCALPING',
                    expectedDuration: '~30 Min to 4 Hours',
                    timeframe: '15M',
                    strategyTag: 'SQUEEZE_SHARP_VWAP',
                    rrr: `${rrrLabel} (Runner)`,
                    rrrNum: targetRrr,
                    rrrLabel,
                    distanceUsd: parseFloat(Math.abs(currentPrice - fill).toFixed(4)),
                    distancePct: parseFloat((((currentPrice - fill) / currentPrice) * 100).toFixed(2))
                };
            }
        } else if (sellReady) {
            const fill = parseFloat(b.close.toFixed(4));
            const sl = parseFloat(Math.min(fill * 1.0195, Math.max(hh16, fill * (1 + MIN_SL_PCT))).toFixed(4));
            const riskDist = sl - fill;
            const riskPct = (riskDist / fill) * 100;
            if (riskDist > 0 && riskPct <= 1.95) {
                const tp = parseFloat((fill - riskDist * targetRrr).toFixed(4));
                setupStatus = 'READY_FOR_EXECUTION';
                setupStatusLabel = '⚡ SQUEEZE BREAKOUT SHORT: SHARP VWAP EXPANSION';
                targetZone = {
                    type: 'SUPPLY',
                    side: 'SELL',
                    top: parseFloat(hh16.toFixed(4)),
                    bottom: fill,
                    entryLimit: fill,
                    sl,
                    tp,
                    riskDist: parseFloat(riskDist.toFixed(4)),
                    rewardDist: parseFloat((riskDist * targetRrr).toFixed(4)),
                    riskPct: parseFloat(riskPct.toFixed(2)),
                    tradeCategory: '⚡ SCALPING',
                    expectedDuration: '~30 Min to 4 Hours',
                    timeframe: '15M',
                    strategyTag: 'SQUEEZE_SHARP_VWAP',
                    rrr: `${rrrLabel} (Runner)`,
                    rrrNum: targetRrr,
                    rrrLabel,
                    distanceUsd: parseFloat(Math.abs(currentPrice - fill).toFixed(4)),
                    distancePct: parseFloat((((fill - currentPrice) / currentPrice) * 100).toFixed(2))
                };
            }
        }

        if (!targetZone && bias !== 'NEUTRAL') {
            if (bias === 'BULLISH') {
                const rim = parseFloat(hh16.toFixed(4));
                const slPrev = parseFloat(Math.max(rim * 0.9805, Math.min(ll16, rim * (1 - MIN_SL_PCT))).toFixed(4));
                const rDist = rim - slPrev;
                setupStatus = 'WATCHING_COMPRESSION_COIL';
                setupStatusLabel = isSqueeze ? '🟡 SQUEEZE ARMED: WATCHING UPWARD BREAKOUT' : '⏳ WATCHING 15M HIGH / VWAP EXPANSION';
                targetZone = {
                    type: 'DEMAND',
                    side: 'BUY',
                    top: rim,
                    bottom: slPrev,
                    entryLimit: rim,
                    sl: slPrev,
                    tp: parseFloat((rim + rDist * targetRrr).toFixed(4)),
                    riskDist: parseFloat(rDist.toFixed(4)),
                    rewardDist: parseFloat((rDist * targetRrr).toFixed(4)),
                    riskPct: parseFloat(((rDist / rim) * 100).toFixed(2)),
                    tradeCategory: '⚡ SCALPING',
                    expectedDuration: '~30 Min to 4 Hours',
                    timeframe: '15M',
                    strategyTag: 'SQUEEZE_SHARP_VWAP',
                    rrr: `${rrrLabel} (Runner)`,
                    rrrNum: targetRrr,
                    rrrLabel,
                    distanceUsd: parseFloat(Math.abs(rim - currentPrice).toFixed(4)),
                    distancePct: parseFloat((((rim - currentPrice) / currentPrice) * 100).toFixed(2))
                };
            } else {
                const rim = parseFloat(ll16.toFixed(4));
                const slPrev = parseFloat(Math.min(rim * 1.0195, Math.max(hh16, rim * (1 + MIN_SL_PCT))).toFixed(4));
                const rDist = slPrev - rim;
                setupStatus = 'WATCHING_COMPRESSION_COIL';
                setupStatusLabel = isSqueeze ? '🟡 SQUEEZE ARMED: WATCHING DOWNWARD BREAKOUT' : '⏳ WATCHING 15M LOW / VWAP EXPANSION';
                targetZone = {
                    type: 'SUPPLY',
                    side: 'SELL',
                    top: slPrev,
                    bottom: rim,
                    entryLimit: rim,
                    sl: slPrev,
                    tp: parseFloat((rim - rDist * targetRrr).toFixed(4)),
                    riskDist: parseFloat(rDist.toFixed(4)),
                    rewardDist: parseFloat((rDist * targetRrr).toFixed(4)),
                    riskPct: parseFloat(((rDist / rim) * 100).toFixed(2)),
                    tradeCategory: '⚡ SCALPING',
                    expectedDuration: '~30 Min to 4 Hours',
                    timeframe: '15M',
                    strategyTag: 'SQUEEZE_SHARP_VWAP',
                    rrr: `${rrrLabel} (Runner)`,
                    rrrNum: targetRrr,
                    rrrLabel,
                    distanceUsd: parseFloat(Math.abs(currentPrice - rim).toFixed(4)),
                    distancePct: parseFloat((((currentPrice - rim) / currentPrice) * 100).toFixed(2))
                };
            }
        }

        const isForex = isForexAnalysisSymbol(targetSymbol);
        const spotRef = this.forexSpotPrices ? (this.forexSpotPrices.get(targetSymbol.toUpperCase()) || null) : null;
        const deltaStr = `${dr >= 0 ? '+' : ''}${(dr * 100).toFixed(0)}%`;
        const simpleExplanation = targetZone && setupStatus === 'READY_FOR_EXECUTION'
            ? `Squeeze+VWAP ${targetZone.side}: 15M Coil (${boxWidth.toFixed(2)} <= ${(tr14 * 5.5).toFixed(2)}) broke out w/ ${deltaStr} Delta & VWAP $${vwap.toFixed(2)}.`
            : `15M Squeeze+VWAP: Box [$${ll16.toFixed(2)}-$${hh16.toFixed(2)}] (${isSqueeze ? 'COILED' : 'WIDE'}) | VWAP $${vwap.toFixed(2)} | Chop ${chop.toFixed(0)} | Delta ${deltaStr}.`;

        const payload15M = {
            symbol: targetSymbol,
            activeStrategy: 'SQUEEZE_SHARP_VWAP',
            isAlertOnly: isForex,
            feedSource: isForex ? 'OANDA' : 'Delta Exchange India',
            spotReferencePrice: spotRef,
            timeframe: '15M',
            resolution: '15',
            livePrice: currentPrice,
            liveCandleOpen: liveCandle.open,
            candleClose: b.close,
            candleTime: new Date(b.time).toISOString(),
            trend: bias,
            trendConfluence: bias === 'BULLISH' ? 'BUY_ONLY' : bias === 'BEARISH' ? 'SELL_ONLY' : 'WAIT_ALIGNMENT',
            ema4h: parseFloat(vwap.toFixed(4)),
            ema200: parseFloat(ema200.toFixed(4)),
            atr14: parseFloat(tr14.toFixed(4)),
            barDeltaRatio: parseFloat(dr.toFixed(3)),
            setupBuilt: setupStatus === 'READY_FOR_EXECUTION',
            setupStatus,
            setupStatusLabel,
            targetZone,
            tradeCategory: '⚡ SCALPING',
            expectedDuration: '~30 Min to 4 Hours',
            simpleExplanation,
            analysisTime: new Date().toISOString()
        };

        return {
            symbol: targetSymbol,
            activeStrategy: 'SQUEEZE_SHARP_VWAP',
            livePrice: currentPrice,
            trend: bias,
            macro4hTrend: bias,
            scalp15m: payload15M,
            intraday1h: payload15M,
            swing4h: null,
            bestSetup: payload15M,
            analysisTime: new Date().toISOString()
        };
    }

    /**
     * Strategy 4: MASTER_VP_LIQ_FLOW (90D: 261 trades ~2.9/day | 54.4% WR | PF 1.72 | +66.6R)
     * Combines 15M Volume Profile (POC) + Volatility Squeeze + 24H VWAP Expansion (1:4.5 Runner)
     * AND Liquidation Sweep + POC + Cumulative Volume Delta Divergence Reclaim (1:3.5 Runner),
     * with 03:00-05:30 IST fakeout dead-zone filtering.
     */
    async analyzeMasterVpLiqFlowMultiTimeframe(targetSymbol = this.symbol) {
        const candles15m = await this.fetchDeltaCandles(targetSymbol, '15', 5);
        if (!Array.isArray(candles15m) || candles15m.length < 215) {
            return {
                symbol: targetSymbol,
                error: 'INSUFFICIENT_DATA',
                message: `Need 215+ 15M candles for Master VP+LiqFlow; got ${candles15m?.length || 0}`
            };
        }

        const closedIdx = candles15m.length - 2;
        const b = candles15m[closedIdx];
        const p1 = candles15m[closedIdx - 1];
        const liveCandle = candles15m[candles15m.length - 1];
        const wsTickPrice = this.livePrices ? this.livePrices.get(targetSymbol.toUpperCase()) : null;
        const currentPrice = (typeof wsTickPrice === 'number' && wsTickPrice > 0) ? wsTickPrice : liveCandle.close;

        // Dead-zone check (03:00 - 05:30 IST = minutes 180..329 UTC+5:30)
        const dIst = new Date(b.time + 19800000);
        const minsIst = dIst.getUTCHours() * 60 + dIst.getUTCMinutes();
        const inDeadZone = minsIst >= 180 && minsIst < 330;

        const atrs = this.computeATR(candles15m, 14);
        const emas50 = this.computeEMA(candles15m, 50);
        const emas200 = this.computeEMA(candles15m, 200);
        const tr14 = atrs[closedIdx] || Math.abs(b.high - b.low);
        const ema50 = emas50[closedIdx];
        const ema200 = emas200[closedIdx];
        const vwap = this.computeVwap(candles15m, closedIdx, 96);
        const chop = this.computeChoppinessIndex(candles15m, closedIdx, 14);
        const vp = this.computeVolumeProfile(candles15m, closedIdx - 1, 64, 24);

        let hh16 = -Infinity;
        let ll16 = Infinity;
        for (let k = Math.max(0, closedIdx - 16); k < closedIdx; k++) {
            if (candles15m[k].high > hh16) hh16 = candles15m[k].high;
            if (candles15m[k].low < ll16) ll16 = candles15m[k].low;
        }
        let swLo = Infinity;
        let swHi = -Infinity;
        let swLoIdx = closedIdx - 2;
        let swHiIdx = closedIdx - 2;
        for (let k = Math.max(0, closedIdx - 24); k <= closedIdx - 2; k++) {
            if (candles15m[k].low < swLo) { swLo = candles15m[k].low; swLoIdx = k; }
            if (candles15m[k].high > swHi) { swHi = candles15m[k].high; swHiIdx = k; }
        }
        let avgVol = 0;
        for (let k = Math.max(0, closedIdx - 20); k < closedIdx; k++) {
            avgVol += (candles15m[k].volume || 0);
        }
        avgVol /= 20;

        // Rolling synthetic CVD up to closedIdx
        let cvdNow = 0;
        let cvdSwLo = 0;
        let cvdSwHi = 0;
        let cvd12Ago = 0;
        const cvd12Idx = Math.max(0, closedIdx - 12);
        let cum = 0;
        for (let k = Math.max(0, closedIdx - 48); k <= closedIdx; k++) {
            cum += this.computeBarDeltaRatio(candles15m[k]) * (candles15m[k].volume || 1);
            if (k === swLoIdx) cvdSwLo = cum;
            if (k === swHiIdx) cvdSwHi = cum;
            if (k === cvd12Idx) cvd12Ago = cum;
            if (k === closedIdx) cvdNow = cum;
        }

        const body = Math.abs(b.close - b.open);
        const rng = Math.max(b.high - b.low, 1e-9);
        const lw = (Math.min(b.open, b.close) - b.low) / rng;
        const uw = (b.high - Math.max(b.open, b.close)) / rng;
        const dr = this.computeBarDeltaRatio(b);
        const boxWidth = hh16 - ll16;
        const volRatio = avgVol > 0 ? (b.volume || 0) / avgVol : 1;
        const isSqueeze = tr14 > 0 && boxWidth <= tr14 * 5.5;
        const impulseOk = tr14 > 0 && body >= tr14 * 1.05 && body <= tr14 * 1.75;

        const bias = (b.close > ema50 && b.close > ema200 && b.close > vwap)
            ? 'BULLISH'
            : (b.close < ema50 && b.close < ema200 && b.close < vwap)
                ? 'BEARISH'
                : 'NEUTRAL';

        const buySq = !inDeadZone && vp && isSqueeze && impulseOk && volRatio >= 1.28 &&
            b.close > hh16 && dr >= 0.50 && bias === 'BULLISH' && b.close >= vp.poc * 0.998;
        const sellSq = !inDeadZone && vp && isSqueeze && impulseOk && volRatio >= 1.28 &&
            b.close < ll16 && dr <= -0.50 && bias === 'BEARISH' && b.close <= vp.poc * 1.002;

        const sweepLo = Math.min(b.low, p1.low);
        const sweepHi = Math.max(b.high, p1.high);
        const swVol = avgVol > 0 ? Math.max(b.volume || 0, p1.volume || 0) / avgVol : 1;

        const buySwp = !inDeadZone && !buySq && !sellSq && vp && bias === 'BULLISH' &&
            sweepLo < swLo && sweepLo <= vp.poc && b.close > swLo &&
            b.close > b.open && lw >= 0.30 && dr >= 0.40 && swVol >= 1.25 &&
            body <= tr14 * 1.25 && cvdNow > cvdSwLo && cvdNow > cvd12Ago;

        const sellSwp = !inDeadZone && !buySq && !sellSq && vp && bias === 'BEARISH' &&
            sweepHi > swHi && sweepHi >= vp.poc && b.close < swHi &&
            b.close < b.open && uw >= 0.30 && dr <= -0.40 && swVol >= 1.25 &&
            body <= tr14 * 1.25 && cvdNow < cvdSwHi && cvdNow < cvd12Ago;

        const MIN_SL_PCT = 0.015;
        let targetZone = null;
        let setupStatus = 'NO_DISPLACEMENT_ZONE';
        let setupStatusLabel = inDeadZone
            ? '⏸️ DEAD-ZONE BLOCKED (03:00–05:30 IST Fakeout Filter)'
            : chop >= 54
                ? '🌀 MASTER VP+FLOW: MONITORING COIL & LIQUIDITY'
                : '⚪ MASTER VP+FLOW: TRACKING POC & VWAP';

        if (buySq || sellSq) {
            const side = buySq ? 'BUY' : 'SELL';
            const fill = parseFloat(b.close.toFixed(4));
            const sl = side === 'BUY'
                ? parseFloat(Math.max(fill * 0.9805, Math.min(ll16, fill * (1 - MIN_SL_PCT))).toFixed(4))
                : parseFloat(Math.min(fill * 1.0195, Math.max(hh16, fill * (1 + MIN_SL_PCT))).toFixed(4));
            const riskDist = side === 'BUY' ? (fill - sl) : (sl - fill);
            const riskPct = (riskDist / fill) * 100;
            const rrrNum = 4.5;
            if (riskDist > 0 && riskPct <= 1.95) {
                const tp = parseFloat((side === 'BUY' ? fill + riskDist * rrrNum : fill - riskDist * rrrNum).toFixed(4));
                setupStatus = 'READY_FOR_EXECUTION';
                setupStatusLabel = `🏆 MASTER VP+SQZ ${side === 'BUY' ? 'LONG' : 'SHORT'}: POC & VWAP EXPANSION`;
                targetZone = {
                    type: side === 'BUY' ? 'DEMAND' : 'SUPPLY',
                    side,
                    top: side === 'BUY' ? fill : parseFloat(hh16.toFixed(4)),
                    bottom: side === 'BUY' ? parseFloat(ll16.toFixed(4)) : fill,
                    entryLimit: fill,
                    sl,
                    tp,
                    riskDist: parseFloat(riskDist.toFixed(4)),
                    rewardDist: parseFloat((riskDist * rrrNum).toFixed(4)),
                    riskPct: parseFloat(riskPct.toFixed(2)),
                    tradeCategory: '⚡ SCALPING',
                    expectedDuration: '~30 Min to 4 Hours',
                    timeframe: '15M',
                    strategyTag: 'MASTER_VP_LIQ_FLOW',
                    rrr: '1:4.5 (Runner)',
                    rrrNum,
                    rrrLabel: '1:4.5',
                    distanceUsd: parseFloat(Math.abs(currentPrice - fill).toFixed(4)),
                    distancePct: parseFloat((((side === 'BUY' ? currentPrice - fill : fill - currentPrice) / currentPrice) * 100).toFixed(2))
                };
            }
        } else if (buySwp || sellSwp) {
            const side = buySwp ? 'BUY' : 'SELL';
            const fill = parseFloat(b.close.toFixed(4));
            const sl = side === 'BUY'
                ? parseFloat(Math.max(fill * 0.9805, Math.min(sweepLo - tr14 * 0.5, fill * (1 - MIN_SL_PCT))).toFixed(4))
                : parseFloat(Math.min(fill * 1.0195, Math.max(sweepHi + tr14 * 0.5, fill * (1 + MIN_SL_PCT))).toFixed(4));
            const riskDist = side === 'BUY' ? (fill - sl) : (sl - fill);
            const riskPct = (riskDist / fill) * 100;
            const rrrNum = 3.5;
            if (riskDist > 0 && riskPct <= 1.95) {
                const tp = parseFloat((side === 'BUY' ? fill + riskDist * rrrNum : fill - riskDist * rrrNum).toFixed(4));
                setupStatus = 'READY_FOR_EXECUTION';
                setupStatusLabel = `🏆 MASTER LIQ SWEEP ${side === 'BUY' ? 'LONG' : 'SHORT'}: CVD + POC RECLAIM`;
                targetZone = {
                    type: side === 'BUY' ? 'DEMAND' : 'SUPPLY',
                    side,
                    top: side === 'BUY' ? fill : parseFloat(sweepHi.toFixed(4)),
                    bottom: side === 'BUY' ? parseFloat(sweepLo.toFixed(4)) : fill,
                    entryLimit: fill,
                    sl,
                    tp,
                    riskDist: parseFloat(riskDist.toFixed(4)),
                    rewardDist: parseFloat((riskDist * rrrNum).toFixed(4)),
                    riskPct: parseFloat(riskPct.toFixed(2)),
                    tradeCategory: '⚡ SCALPING',
                    expectedDuration: '~30 Min to 4 Hours',
                    timeframe: '15M',
                    strategyTag: 'MASTER_VP_LIQ_FLOW',
                    rrr: '1:3.5 (Liq Sweep)',
                    rrrNum,
                    rrrLabel: '1:3.5',
                    distanceUsd: parseFloat(Math.abs(currentPrice - fill).toFixed(4)),
                    distancePct: parseFloat((((side === 'BUY' ? currentPrice - fill : fill - currentPrice) / currentPrice) * 100).toFixed(2))
                };
            }
        }

        if (!targetZone && !inDeadZone && bias !== 'NEUTRAL') {
            const rim = parseFloat((bias === 'BULLISH' ? hh16 : ll16).toFixed(4));
            const slPrev = bias === 'BULLISH'
                ? parseFloat(Math.max(rim * 0.9805, Math.min(ll16, rim * (1 - MIN_SL_PCT))).toFixed(4))
                : parseFloat(Math.min(rim * 1.0195, Math.max(hh16, rim * (1 + MIN_SL_PCT))).toFixed(4));
            const rDist = Math.abs(rim - slPrev);
            setupStatus = 'WATCHING_COMPRESSION_COIL';
            setupStatusLabel = isSqueeze
                ? `🟡 MASTER COIL ARMED: WATCHING ${bias === 'BULLISH' ? 'UPWARD' : 'DOWNWARD'} VP+CVD TRIGGER`
                : `⏳ WATCHING ${bias === 'BULLISH' ? 'HH16 / SSL SWEEP' : 'LL16 / BSL SWEEP'} + POC`;
            targetZone = {
                type: bias === 'BULLISH' ? 'DEMAND' : 'SUPPLY',
                side: bias === 'BULLISH' ? 'BUY' : 'SELL',
                top: bias === 'BULLISH' ? rim : slPrev,
                bottom: bias === 'BULLISH' ? slPrev : rim,
                entryLimit: rim,
                sl: slPrev,
                tp: parseFloat((bias === 'BULLISH' ? rim + rDist * 4.5 : rim - rDist * 4.5).toFixed(4)),
                riskDist: parseFloat(rDist.toFixed(4)),
                rewardDist: parseFloat((rDist * 4.5).toFixed(4)),
                riskPct: parseFloat(((rDist / rim) * 100).toFixed(2)),
                tradeCategory: '⚡ SCALPING',
                expectedDuration: '~30 Min to 4 Hours',
                timeframe: '15M',
                strategyTag: 'MASTER_VP_LIQ_FLOW',
                rrr: '1:4.5 (Runner)',
                rrrNum: 4.5,
                rrrLabel: '1:4.5',
                distanceUsd: parseFloat(Math.abs(currentPrice - rim).toFixed(4)),
                distancePct: parseFloat((((bias === 'BULLISH' ? rim - currentPrice : currentPrice - rim) / currentPrice) * 100).toFixed(2))
            };
        }

        const isForex = isForexAnalysisSymbol(targetSymbol);
        const spotRef = this.forexSpotPrices ? (this.forexSpotPrices.get(targetSymbol.toUpperCase()) || null) : null;
        const deltaStr = `${dr >= 0 ? '+' : ''}${(dr * 100).toFixed(0)}%`;
        const pocTxt = vp ? `$${vp.poc.toFixed(2)}` : 'N/A';
        const simpleExplanation = inDeadZone
            ? `Dead-zone safety filter active (03:00-05:30 IST). Skipping thin-liquidity setups.`
            : targetZone && setupStatus === 'READY_FOR_EXECUTION'
                ? `Master VP+LiqFlow ${targetZone.side}: ${buySwp || sellSwp ? 'Liq Sweep + CVD Div' : 'Squeeze+POC Breakout'} | VWAP $${vwap.toFixed(2)} | POC ${pocTxt} | Delta ${deltaStr}.`
                : `Master VP+LiqFlow: Box [$${ll16.toFixed(2)}-$${hh16.toFixed(2)}] (${isSqueeze ? 'COILED' : 'WIDE'}) | POC ${pocTxt} | VWAP $${vwap.toFixed(2)} | Delta ${deltaStr}.`;

        const payload15M = {
            symbol: targetSymbol,
            activeStrategy: 'MASTER_VP_LIQ_FLOW',
            isAlertOnly: isForex,
            feedSource: isForex ? 'OANDA' : 'Delta Exchange India',
            spotReferencePrice: spotRef,
            timeframe: '15M',
            resolution: '15',
            livePrice: currentPrice,
            liveCandleOpen: liveCandle.open,
            candleClose: b.close,
            candleTime: new Date(b.time).toISOString(),
            trend: bias,
            trendConfluence: bias === 'BULLISH' ? 'BUY_ONLY' : bias === 'BEARISH' ? 'SELL_ONLY' : 'WAIT_ALIGNMENT',
            ema4h: parseFloat(vwap.toFixed(4)),
            ema200: parseFloat(ema200.toFixed(4)),
            atr14: parseFloat(tr14.toFixed(4)),
            barDeltaRatio: parseFloat(dr.toFixed(3)),
            setupBuilt: setupStatus === 'READY_FOR_EXECUTION',
            setupStatus,
            setupStatusLabel,
            targetZone,
            tradeCategory: '⚡ SCALPING',
            expectedDuration: '~30 Min to 4 Hours',
            simpleExplanation,
            analysisTime: new Date().toISOString()
        };

        return {
            symbol: targetSymbol,
            activeStrategy: 'MASTER_VP_LIQ_FLOW',
            livePrice: currentPrice,
            trend: bias,
            macro4hTrend: bias,
            scalp15m: payload15M,
            intraday1h: payload15M,
            swing4h: null,
            bestSetup: payload15M,
            analysisTime: new Date().toISOString()
        };
    }

    /**
     * Pure Zero-Indicator Median Candle Range (no ATR/EMA indicator math)
     */
    computeMedianMetric(candles, endIdx, selector, period = 20) {
        const arr = [];
        const start = Math.max(0, endIdx - period);
        for (let k = start; k < endIdx; k++) {
            arr.push(selector(candles[k]));
        }
        if (arr.length === 0) return 0;
        arr.sort((a, b) => a - b);
        const mid = Math.floor(arr.length / 2);
        return arr.length % 2 === 0 ? (arr[mid - 1] + arr[mid]) / 2 : arr[mid];
    }

    computeMedianCandleRange(candles, endIdx, period = 20) {
        return this.computeMedianMetric(candles, endIdx, (c) => Math.max(c.high - c.low, 1e-9), period);
    }

    computeStrictSwingStructureEq(candles, closedIdx) {
        if (!Array.isArray(candles) || closedIdx < 10) return { trend: 'NEUTRAL', eq: null };
        const swH = [];
        const swL = [];
        for (let i = 3; i <= closedIdx - 3; i++) {
            let isH = true;
            let isL = true;
            for (let k = 1; k <= 3; k++) {
                if (candles[i - k].high >= candles[i].high || candles[i + k].high > candles[i].high) isH = false;
                if (candles[i - k].low <= candles[i].low || candles[i + k].low < candles[i].low) isL = false;
            }
            if (isH) swH.push(candles[i].high);
            if (isL) swL.push(candles[i].low);
        }
        if (swH.length < 2 || swL.length < 2) return { trend: 'NEUTRAL', eq: null };
        const h2 = swH[swH.length - 1];
        const h1 = swH[swH.length - 2];
        const l2 = swL[swL.length - 1];
        const l1 = swL[swL.length - 2];
        const c = candles[closedIdx].close;
        if (h2 > h1 && l2 > l1 && c > l2) {
            return { trend: 'BULLISH', eq: (l2 + Math.max(h2, c)) / 2 };
        }
        if (h2 < h1 && l2 < l1 && c < h2) {
            return { trend: 'BEARISH', eq: (h2 + Math.min(l2, c)) / 2 };
        }
        return { trend: 'NEUTRAL', eq: (Math.max(h2, h1) + Math.min(l2, l1)) / 2 };
    }

    aggregateCandlesByDays(dailyBars, daysPerBar) {
        if (!Array.isArray(dailyBars) || dailyBars.length === 0) return [];
        const tfMs = daysPerBar * 86400000;
        const out = [];
        let curId = -1;
        let b = null;
        for (const x of dailyBars) {
            const id = Math.floor(x.time / tfMs);
            if (id !== curId) {
                if (b) out.push(b);
                curId = id;
                b = { time: id * tfMs, open: x.open, high: x.high, low: x.low, close: x.close, volume: x.volume || 0 };
            } else {
                b.high = Math.max(b.high, x.high);
                b.low = Math.min(b.low, x.low);
                b.close = x.close;
                b.volume += (x.volume || 0);
            }
        }
        if (b) out.push(b);
        return out;
    }

    buildTopDownSdSnapshot(bars, tfName, swL = 2, swR = 2, dispMult = 1.25) {
        if (!Array.isArray(bars) || bars.length < swL + swR + 2) {
            return { tf: tfName, bias: 'NEUTRAL', eq: null, zones: [], brokenLevels: [], summary: { tf: tfName, bias: 'NEUTRAL', eq: null, demandCount: 0, supplyCount: 0 } };
        }
        const tfMs = tfName === '6M' ? 180 * 86400000 : (tfName === '3M' ? 90 * 86400000 : (tfName === '1W' ? 7 * 86400000 : (tfName === '1D' ? 86400000 : (tfName === '4H' ? 14400000 : 3600000))));
        const closedIdx = bars.length >= 3 ? bars.length - 2 : bars.length - 1;
        const swH = [];
        const swL_arr = [];
        for (let i = swL; i <= closedIdx - swR; i++) {
            let isH = true;
            let isL = true;
            for (let k = i - swL; k <= i + swR; k++) {
                if (k === i) continue;
                if (bars[k].high >= bars[i].high) isH = false;
                if (bars[k].low <= bars[i].low) isL = false;
            }
            if (isH) swH.push(bars[i].high);
            if (isL) swL_arr.push(bars[i].low);
        }
        const zones = [];
        const brokenLevels = [];
        for (let i = 2; i <= closedIdx; i++) {
            const b = bars[i];
            const prev = bars[i - 1];
            const med = this.computeMedianCandleRange(bars, i + 1, Math.min(14, i + 1)) || Math.max(1e-9, b.high - b.low);
            const body = Math.abs(b.close - b.open);
            if (body >= med * dispMult) {
                if (b.close > b.open && prev.close <= prev.open) {
                    zones.push({ tf: tfName, side: 'DEMAND', top: Math.max(prev.open, prev.close), bottom: prev.low, inv: false, touches: 0 });
                } else if (b.close < b.open && prev.close >= prev.open) {
                    zones.push({ tf: tfName, side: 'SUPPLY', top: prev.high, bottom: Math.min(prev.open, prev.close), inv: false, touches: 0 });
                }
                if (zones.length > 12) zones.shift();
            }
            for (const z of zones) {
                if (z.inv) continue;
                if (z.side === 'DEMAND') {
                    if (b.close < z.bottom) {
                        z.inv = true;
                        brokenLevels.push({ tf: tfName, dir: 'SELL', brokenFrom: 'DEMAND', top: z.top, bottom: z.bottom, breakTime: b.time + tfMs });
                        if (brokenLevels.length > 8) brokenLevels.shift();
                    } else if (b.low <= z.top && b.high >= z.bottom) z.touches++;
                } else {
                    if (b.close > z.top) {
                        z.inv = true;
                        brokenLevels.push({ tf: tfName, dir: 'BUY', brokenFrom: 'SUPPLY', top: z.top, bottom: z.bottom, breakTime: b.time + tfMs });
                        if (brokenLevels.length > 8) brokenLevels.shift();
                    } else if (b.high >= z.bottom && b.low <= z.top) z.touches++;
                }
            }
        }
        const activeZones = zones.filter(z => !z.inv && z.touches <= 2);
        let bias = 'NEUTRAL';
        let eq = null;
        if (swH.length >= 2 && swL_arr.length >= 2) {
            const h2 = swH[swH.length - 1];
            const h1 = swH[swH.length - 2];
            const l2 = swL_arr[swL_arr.length - 1];
            const l1 = swL_arr[swL_arr.length - 2];
            const c = bars[closedIdx].close;
            if (h2 > h1 && l2 > l1 && c > l2) { bias = 'BULLISH'; eq = (l2 + Math.max(h2, c)) / 2; }
            else if (h2 < h1 && l2 < l1 && c < h2) { bias = 'BEARISH'; eq = (h2 + Math.min(l2, c)) / 2; }
            else eq = (Math.max(h2, h1) + Math.min(l2, l1)) / 2;
        } else if (closedIdx >= 1) {
            const last = bars[closedIdx];
            const prev = bars[closedIdx - 1];
            bias = last.close > prev.close ? 'BULLISH' : (last.close < prev.close ? 'BEARISH' : 'NEUTRAL');
            eq = (last.high + last.low) / 2;
        }
        return {
            tf: tfName,
            bias,
            eq,
            zones: activeZones,
            brokenLevels,
            summary: {
                tf: tfName,
                bias,
                eq: eq !== null ? parseFloat(eq.toFixed(4)) : null,
                demandCount: activeZones.filter(z => z.side === 'DEMAND').length,
                supplyCount: activeZones.filter(z => z.side === 'SUPPLY').length
            }
        };
    }

    findNextOpposingSdTarget(price, side, snapshots) {
        let best = null;
        for (const snap of snapshots) {
            if (!snap || !Array.isArray(snap.zones)) continue;
            for (const z of snap.zones) {
                if (side === 'BUY' && z.side === 'SUPPLY' && z.bottom > price * 1.001) {
                    if (!best || z.bottom < best.price) best = { price: z.bottom, label: `${z.tf} SUPPLY` };
                }
                if (side === 'SELL' && z.side === 'DEMAND' && z.top < price * 0.999) {
                    if (!best || z.top > best.price) best = { price: z.top, label: `${z.tf} DEMAND` };
                }
            }
        }
        return best;
    }

    findTopDownSdMatch(price, side, snapshots, wallTol = 0.002) {
        let alignedZone = null;
        let nearOpposing = false;
        for (const snap of snapshots) {
            if (!snap || !Array.isArray(snap.zones)) continue;
            for (const z of snap.zones) {
                if (side === 'BUY') {
                    if (z.side === 'SUPPLY' && price >= z.bottom * (1 - wallTol) && price <= z.top) nearOpposing = true;
                    if (!alignedZone && z.side === 'DEMAND' && price >= z.bottom && price <= z.top * (1 + wallTol)) alignedZone = z;
                } else {
                    if (z.side === 'DEMAND' && price <= z.top * (1 + wallTol) && price >= z.bottom) nearOpposing = true;
                    if (!alignedZone && z.side === 'SUPPLY' && price <= z.top && price >= z.bottom * (1 - wallTol)) alignedZone = z;
                }
            }
        }
        return { alignedZone, nearOpposing };
    }

    /**
     * Pure Zero-Indicator Intraday Strategy #1: PURE_SUPPLY_DEMAND_15M
     * - Simple, clean Supply & Demand only (NO trendlines, NO order block CHoCH/BOS, NO indicators)
     * - Fresh 15M & 1H Supply/Demand zones (1-2 candle resting base + explosive departure >= 1.35x)
     * - Main 120-bar Mid & 48H POC trend alignment (blocks noisy counter-trend shift traps)
     * - Anti-SL-Hunt: 0.6% distal sweep reclaim + 0.55x medRng SL cushion past 2-bar sweep extreme + True VAL/VAH pierce
     * - Clean Price Action close (opposing wick <= 22%, Dr >= +-0.25), BE @ +1.15R -> +0.20R, 1:2 partial book (>1 lot) -> 1:3 TP
     */
    async analyzePureSupplyDemandMultiTimeframe(targetSymbol = this.symbol) {
        const strategyId = 'PURE_SUPPLY_DEMAND_15M';
        const candles15m = await this.fetchDeltaCandles(targetSymbol, '15', 5);
        if (!Array.isArray(candles15m) || candles15m.length < 215) {
            return {
                symbol: targetSymbol,
                error: 'INSUFFICIENT_DATA',
                message: `Need 215+ 15M candles for Pure Supply & Demand; got ${candles15m?.length || 0}`
            };
        }

        const closedIdx = candles15m.length - 2;
        const b = candles15m[closedIdx];
        const p1 = candles15m[closedIdx - 1];
        const liveCandle = candles15m[candles15m.length - 1];
        const wsTickPrice = this.livePrices ? this.livePrices.get(targetSymbol.toUpperCase()) : null;
        const currentPrice = (typeof wsTickPrice === 'number' && wsTickPrice > 0) ? wsTickPrice : liveCandle.close;

        // Build clean 1H candles from 15M history for HTF fresh Supply/Demand zones
        const c60 = [];
        const c60EndMap = new Array(closedIdx + 1).fill(-1);
        for (let k = 0; k <= closedIdx; k++) {
            const bar = candles15m[k];
            const t60 = Math.floor(bar.time / 3600000) * 3600000;
            if (!c60.length || c60[c60.length - 1].time !== t60) {
                c60.push({ time: t60, open: bar.open, high: bar.high, low: bar.low, close: bar.close, volume: bar.volume || 0 });
            } else {
                const last = c60[c60.length - 1];
                last.high = Math.max(last.high, bar.high);
                last.low = Math.min(last.low, bar.low);
                last.close = bar.close;
                last.volume += (bar.volume || 0);
            }
        }
        let p60 = 0;
        for (let k = 0; k <= closedIdx; k++) {
            const tEnd = candles15m[k].time + 900000;
            while (p60 + 1 < c60.length && c60[p60 + 1].time + 3600000 <= tEnd) p60++;
            if (c60[p60] && c60[p60].time + 3600000 <= tEnd) c60EndMap[k] = p60;
        }

        const zones = [];
        const h1Zones = [];
        let lastH1Added = -1;
        let sdControl = 'NEUTRAL';
        const scanStart = Math.max(25, closedIdx - 200);

        for (let idx = scanStart; idx <= closedIdx; idx++) {
            const cb = candles15m[idx];
            const cp1 = candles15m[idx - 1];
            const cp2 = candles15m[idx - 2];
            const med = this.computeMedianCandleRange(candles15m, idx, 20);
            if (!(med > 0)) continue;

            let aVol = 0;
            for (let k = Math.max(0, idx - 20); k < idx; k++) aVol += (candles15m[k].volume || 0);
            aVol /= 20;

            const idx60 = c60EndMap[idx];
            if (idx60 >= 25 && idx60 !== lastH1Added) {
                lastH1Added = idx60;
                const hB = c60[idx60];
                const hP1 = c60[idx60 - 1];
                const hMed = this.computeMedianCandleRange(c60, idx60, 20);
                let hAvgV = 0;
                for (let k = Math.max(0, idx60 - 20); k < idx60; k++) hAvgV += (c60[k].volume || 0);
                hAvgV /= 20;
                const hP1B = Math.abs(hP1.close - hP1.open);
                const hP1R = Math.max(hP1.high - hP1.low, 1e-9);
                const hBB = Math.abs(hB.close - hB.open);
                const hBR = Math.max(hB.high - hB.low, 1e-9);
                const hDr = this.computeBarDeltaRatio(hB);
                if (hMed > 0 && hP1B <= hMed * 0.85 && hP1R <= hMed * 1.45 && hBB >= hMed * 1.30 && (hBB / hBR) >= 0.52 && (hAvgV <= 0 || (hB.volume || 0) >= hAvgV * 1.15)) {
                    if (hB.close > hB.open && hB.close > hP1.high && hDr >= 0.25) {
                        h1Zones.push({ side: 'BUY', top: hP1.high, bot: Math.min(hP1.low, hB.low), createdIdx: idx, fresh: true, ageMax: 192, origin: '1H Demand' });
                        sdControl = 'BULLISH';
                    } else if (hB.close < hB.open && hB.close < hP1.low && hDr <= -0.25) {
                        h1Zones.push({ side: 'SELL', top: Math.max(hP1.high, hB.high), bot: hP1.low, createdIdx: idx, fresh: true, ageMax: 192, origin: '1H Supply' });
                        sdControl = 'BEARISH';
                    }
                    if (h1Zones.length > 20) h1Zones.shift();
                }
            }

            const p1B = Math.abs(cp1.close - cp1.open);
            const p1R = Math.max(cp1.high - cp1.low, 1e-9);
            const bB = Math.abs(cb.close - cb.open);
            const bR = Math.max(cb.high - cb.low, 1e-9);
            const isSmall1 = p1B <= med * 0.75 && p1R <= med * 1.35;
            const b2Hi = Math.max(cp1.high, cp2.high);
            const b2Lo = Math.min(cp1.low, cp2.low);
            const b2BodyMax = Math.max(p1B, Math.abs(cp2.close - cp2.open));
            const isSmall2 = !isSmall1 && b2BodyMax <= med * 0.85 && (b2Hi - b2Lo) <= med * 1.75;
            const isStrongDep = bB >= med * 1.35 && (bB / bR) >= 0.52 && (aVol <= 0 || (cb.volume || 0) >= aVol * 1.10);

            if ((isSmall1 || isSmall2) && isStrongDep) {
                const baseHi = isSmall1 ? cp1.high : b2Hi;
                const baseLo = isSmall1 ? cp1.low : b2Lo;
                const depDr = this.computeBarDeltaRatio(cb);
                if (cb.close > cb.open && cb.close > baseHi && depDr >= 0.25) {
                    const zBot = Math.min(baseLo, cb.low);
                    if (baseHi > zBot) zones.push({ side: 'BUY', top: baseHi, bot: zBot, createdIdx: idx, fresh: true, ageMax: 72, origin: '15M Demand' });
                    sdControl = 'BULLISH';
                } else if (cb.close < cb.open && cb.close < baseLo && depDr <= -0.25) {
                    const zTop = Math.max(baseHi, cb.high);
                    if (zTop > baseLo) zones.push({ side: 'SELL', top: zTop, bot: baseLo, createdIdx: idx, fresh: true, ageMax: 72, origin: '15M Supply' });
                    sdControl = 'BEARISH';
                }
                if (zones.length > 35) zones.shift();
            }

            // Retire broken, expired, or previously-mitigated zones before final bar evaluation
            for (const list of [zones, h1Zones]) {
                for (const z of list) {
                    if (!z.fresh || z.createdIdx >= idx - 1) continue;
                    if (idx - z.createdIdx > z.ageMax) { z.fresh = false; continue; }
                    if (z.side === 'BUY' && cp1.close < z.bot) z.fresh = false;
                    else if (z.side === 'SELL' && cp1.close > z.top) z.fresh = false;
                    else if (idx < closedIdx) {
                        const tapPrev = z.side === 'BUY' ? (cp1.low <= z.top && cp1.low >= z.bot * 0.996) : (cp1.high >= z.bot && cp1.high <= z.top * 1.004);
                        const tapPast = z.side === 'BUY' ? (cb.low <= z.top && cb.low >= z.bot * 0.996) : (cb.high >= z.bot && cb.high <= z.top * 1.004);
                        if (tapPast && !tapPrev) z.fresh = false;
                    }
                }
            }
        }

        const dIst = new Date(b.time + 19800000);
        const minsIst = dIst.getUTCHours() * 60 + dIst.getUTCMinutes();
        const inDeadZone = minsIst >= 180 && minsIst < 330;

        const medRng = this.computeMedianCandleRange(candles15m, closedIdx, 20);
        const vp = this.computeVolumeProfile(candles15m, closedIdx - 1, 96, 24);
        const vpBig = this.computeVolumeProfile(candles15m, closedIdx - 1, 192, 24);

        let hi120 = -Infinity;
        let lo120 = Infinity;
        let hi48 = -Infinity;
        let lo48 = Infinity;
        for (let k = Math.max(0, closedIdx - 120); k < closedIdx; k++) {
            if (candles15m[k].high > hi120) hi120 = candles15m[k].high;
            if (candles15m[k].low < lo120) lo120 = candles15m[k].low;
            if (k >= closedIdx - 48) {
                if (candles15m[k].high > hi48) hi48 = candles15m[k].high;
                if (candles15m[k].low < lo48) lo48 = candles15m[k].low;
            }
        }
        const mid120 = (hi120 + lo120) / 2;
        const mid48 = (hi48 + lo48) / 2;

        let avgVol = 0;
        for (let k = Math.max(0, closedIdx - 20); k < closedIdx; k++) avgVol += (candles15m[k].volume || 0);
        avgVol /= 20;

        const bRng = Math.max(b.high - b.low, 1e-9);
        const lw = (Math.min(b.open, b.close) - b.low) / bRng;
        const uw = (b.high - Math.max(b.open, b.close)) / bRng;
        const dr = this.computeBarDeltaRatio(b);
        const volOk = avgVol <= 0 || (b.volume || 0) >= avgVol * 0.85;

        const mainBull = b.close > mid120 && (!vpBig || b.close > vpBig.poc);
        const mainBear = b.close < mid120 && (!vpBig || b.close < vpBig.poc);
        const bias = mainBull
            ? 'BULLISH'
            : mainBear
                ? 'BEARISH'
                : 'NEUTRAL';

        const MIN_SL_PCT = 0.009;
        const MAX_SL_PCT = 0.0145;
        const targetRrr = 2.2;
        let targetZone = null;
        let setupStatus = 'NO_DISPLACEMENT_ZONE';
        let setupStatusLabel = inDeadZone
            ? '⏸️ DEAD-ZONE PAUSED (03:00–05:30 IST Fakeout Filter)'
            : '⚪ PURE S&D: TRACKING FRESH DEMAND/SUPPLY ZONES & VAL/VAH';
        let entryOrigin = '';

        const combinedZones = [...h1Zones, ...zones];
        if (!inDeadZone && bias !== 'NEUTRAL') {
            for (let zIdx = combinedZones.length - 1; zIdx >= 0; zIdx--) {
                const z = combinedZones[zIdx];
                if (!z.fresh || z.createdIdx >= closedIdx - 1) continue;
                const tappedNow = z.side === 'BUY' ? (b.low <= z.top && b.low >= z.bot * 0.994) : (b.high >= z.bot && b.high <= z.top * 1.006);
                const tappedPrev = z.side === 'BUY' ? (p1.low <= z.top && p1.low >= z.bot * 0.994) : (p1.high >= z.bot && p1.high <= z.top * 1.006);
                if (!tappedNow && !tappedPrev) continue;
                if ((z.side === 'BUY' && uw > 0.22) || (z.side === 'SELL' && lw > 0.22)) continue;

                const tapLo = Math.min(b.low, p1.low);
                const tapHi = Math.max(b.high, p1.high);

                if (z.side === 'BUY' && bias === 'BULLISH' && b.close > z.top && (b.close > b.open || lw >= 0.35) && dr >= 0.25 && volOk) {
                    const fill = parseFloat(b.close.toFixed(4));
                    const rawSl = Math.min(tapLo, z.bot) - medRng * 0.50;
                    const sl = parseFloat(Math.max(fill * (1 - MAX_SL_PCT), Math.min(rawSl, fill * (1 - MIN_SL_PCT))).toFixed(4));
                    const riskDist = fill - sl;
                    const riskPct = (riskDist / fill) * 100;
                    if (riskDist > 0 && riskPct <= 1.46) {
                        const tp = parseFloat((fill + riskDist * targetRrr).toFixed(4));
                        setupStatus = 'READY_FOR_EXECUTION';
                        entryOrigin = z.origin;
                        setupStatusLabel = `🟩 PURE DEMAND LONG: ${z.origin.toUpperCase()} RETEST`;
                        targetZone = {
                            type: 'DEMAND',
                            side: 'BUY',
                            top: parseFloat(z.top.toFixed(4)),
                            bottom: parseFloat(z.bot.toFixed(4)),
                            entryLimit: fill,
                            sl,
                            tp,
                            riskDist: parseFloat(riskDist.toFixed(4)),
                            rewardDist: parseFloat((riskDist * targetRrr).toFixed(4)),
                            riskPct: parseFloat(riskPct.toFixed(2)),
                            tradeCategory: '🎯 INTRADAY',
                            expectedDuration: '~1 to 5 Hours',
                            timeframe: '15M',
                            strategyTag: strategyId,
                            rrr: '1:2.2 (1:1.5 Book >1 Lot)',
                            rrrNum: targetRrr,
                            rrrLabel: '1:2.2',
                            distanceUsd: parseFloat(Math.abs(currentPrice - fill).toFixed(4)),
                            distancePct: parseFloat((((currentPrice - fill) / currentPrice) * 100).toFixed(2))
                        };
                        break;
                    }
                } else if (z.side === 'SELL' && bias === 'BEARISH' && b.close < z.bot && (b.close < b.open || uw >= 0.35) && dr <= -0.25 && volOk) {
                    const fill = parseFloat(b.close.toFixed(4));
                    const rawSl = Math.max(tapHi, z.top) + medRng * 0.50;
                    const sl = parseFloat(Math.min(fill * (1 + MAX_SL_PCT), Math.max(rawSl, fill * (1 + MIN_SL_PCT))).toFixed(4));
                    const riskDist = sl - fill;
                    const riskPct = (riskDist / fill) * 100;
                    if (riskDist > 0 && riskPct <= 1.46) {
                        const tp = parseFloat((fill - riskDist * targetRrr).toFixed(4));
                        setupStatus = 'READY_FOR_EXECUTION';
                        entryOrigin = z.origin;
                        setupStatusLabel = `🟥 PURE SUPPLY SHORT: ${z.origin.toUpperCase()} RETEST`;
                        targetZone = {
                            type: 'SUPPLY',
                            side: 'SELL',
                            top: parseFloat(z.top.toFixed(4)),
                            bottom: parseFloat(z.bot.toFixed(4)),
                            entryLimit: fill,
                            sl,
                            tp,
                            riskDist: parseFloat(riskDist.toFixed(4)),
                            rewardDist: parseFloat((riskDist * targetRrr).toFixed(4)),
                            riskPct: parseFloat(riskPct.toFixed(2)),
                            tradeCategory: '🎯 INTRADAY',
                            expectedDuration: '~1 to 5 Hours',
                            timeframe: '15M',
                            strategyTag: strategyId,
                            rrr: '1:2.2 (1:1.5 Book >1 Lot)',
                            rrrNum: targetRrr,
                            rrrLabel: '1:2.2',
                            distanceUsd: parseFloat(Math.abs(currentPrice - fill).toFixed(4)),
                            distancePct: parseFloat((((fill - currentPrice) / currentPrice) * 100).toFixed(2))
                        };
                        break;
                    }
                }
            }

            if (!targetZone && vp && vpBig) {
                const lwLo = Math.min(b.low, p1.low);
                const lwHi = Math.max(b.high, p1.high);
                const valLvl = Math.abs(b.close - vpBig.val) < Math.abs(b.close - vp.val) ? vpBig.val : vp.val;
                const vahLvl = Math.abs(b.close - vpBig.vah) < Math.abs(b.close - vp.vah) ? vpBig.vah : vp.vah;
                const valVolOk = avgVol <= 0 || (b.volume || 0) >= avgVol * 1.05;
                const cleanOppWick = (bias === 'BULLISH' && uw <= 0.22) || (bias === 'BEARISH' && lw <= 0.22);

                const buyVal = cleanOppWick && bias === 'BULLISH' && lwLo < valLvl && b.close > valLvl && b.close > b.open && lw >= 0.25 && dr >= 0.25 && valVolOk;
                const sellVah = cleanOppWick && bias === 'BEARISH' && lwHi > vahLvl && b.close < vahLvl && b.close < b.open && uw >= 0.25 && dr <= -0.25 && valVolOk;

                if (buyVal || sellVah) {
                    const side = buyVal ? 'BUY' : 'SELL';
                    const fill = parseFloat(b.close.toFixed(4));
                    const sl = side === 'BUY'
                        ? parseFloat(Math.max(fill * (1 - MAX_SL_PCT), Math.min(lwLo - medRng * 0.50, fill * (1 - MIN_SL_PCT))).toFixed(4))
                        : parseFloat(Math.min(fill * (1 + MAX_SL_PCT), Math.max(lwHi + medRng * 0.50, fill * (1 + MIN_SL_PCT))).toFixed(4));
                    const riskDist = side === 'BUY' ? (fill - sl) : (sl - fill);
                    const riskPct = (riskDist / fill) * 100;
                    if (riskDist > 0 && riskPct <= 1.46) {
                        const tp = parseFloat((side === 'BUY' ? fill + riskDist * targetRrr : fill - riskDist * targetRrr).toFixed(4));
                        setupStatus = 'READY_FOR_EXECUTION';
                        entryOrigin = buyVal ? 'VAL Demand' : 'VAH Supply';
                        setupStatusLabel = buyVal
                            ? `🟩 PURE DEMAND LONG: VALUE AREA (VAL) BOUNCE`
                            : `🟥 PURE SUPPLY SHORT: VALUE AREA (VAH) REJECT`;
                        targetZone = {
                            type: side === 'BUY' ? 'DEMAND' : 'SUPPLY',
                            side,
                            top: side === 'BUY' ? fill : parseFloat(lwHi.toFixed(4)),
                            bottom: side === 'BUY' ? parseFloat(lwLo.toFixed(4)) : fill,
                            entryLimit: fill,
                            sl,
                            tp,
                            riskDist: parseFloat(riskDist.toFixed(4)),
                            rewardDist: parseFloat((riskDist * targetRrr).toFixed(4)),
                            riskPct: parseFloat(riskPct.toFixed(2)),
                            tradeCategory: '🎯 INTRADAY',
                            expectedDuration: '~1 to 5 Hours',
                            timeframe: '15M',
                            strategyTag: strategyId,
                            rrr: '1:2.2 (1:1.5 Book >1 Lot)',
                            rrrNum: targetRrr,
                            rrrLabel: '1:2.2',
                            distanceUsd: parseFloat(Math.abs(currentPrice - fill).toFixed(4)),
                            distancePct: parseFloat((((side === 'BUY' ? currentPrice - fill : fill - currentPrice) / currentPrice) * 100).toFixed(2))
                        };
                    }
                }
            }

            if (!targetZone) {
                const candidates = [];
                for (const z of combinedZones) {
                    if (!z.fresh) continue;
                    if (bias === 'BULLISH' && z.side === 'BUY') {
                        candidates.push({ entry: z.top, slBound: z.bot, label: z.origin });
                    } else if (bias === 'BEARISH' && z.side === 'SELL') {
                        candidates.push({ entry: z.bot, slBound: z.top, label: z.origin });
                    }
                }
                if (vp && vpBig) {
                    if (bias === 'BULLISH') {
                        const vLvl = Math.abs(currentPrice - vpBig.val) < Math.abs(currentPrice - vp.val) ? vpBig.val : vp.val;
                        candidates.push({ entry: vLvl, slBound: vLvl * (1 - MIN_SL_PCT), label: 'VAL Demand' });
                    } else {
                        const vLvl = Math.abs(currentPrice - vpBig.vah) < Math.abs(currentPrice - vp.vah) ? vpBig.vah : vp.vah;
                        candidates.push({ entry: vLvl, slBound: vLvl * (1 + MIN_SL_PCT), label: 'VAH Supply' });
                    }
                }
                candidates.sort((a, c) => Math.abs(currentPrice - a.entry) - Math.abs(currentPrice - c.entry));
                const bestCand = candidates[0];
                if (bestCand && bestCand.entry > 0) {
                    const entryPx = parseFloat(bestCand.entry.toFixed(4));
                    const slPrev = bias === 'BULLISH'
                        ? parseFloat(Math.max(entryPx * (1 - MAX_SL_PCT), Math.min(bestCand.slBound - medRng * 0.50, entryPx * (1 - MIN_SL_PCT))).toFixed(4))
                        : parseFloat(Math.min(entryPx * (1 + MAX_SL_PCT), Math.max(bestCand.slBound + medRng * 0.50, entryPx * (1 + MIN_SL_PCT))).toFixed(4));
                    const rDist = Math.abs(entryPx - slPrev);
                    setupStatus = 'WATCHING_SUPPLY_DEMAND';
                    setupStatusLabel = `⏳ WATCHING NEAREST ${bestCand.label.toUpperCase()} ($${entryPx})`;
                    targetZone = {
                        type: bias === 'BULLISH' ? 'DEMAND' : 'SUPPLY',
                        side: bias === 'BULLISH' ? 'BUY' : 'SELL',
                        top: bias === 'BULLISH' ? entryPx : slPrev,
                        bottom: bias === 'BULLISH' ? slPrev : entryPx,
                        entryLimit: entryPx,
                        sl: slPrev,
                        tp: parseFloat((bias === 'BULLISH' ? entryPx + rDist * targetRrr : entryPx - rDist * targetRrr).toFixed(4)),
                        riskDist: parseFloat(rDist.toFixed(4)),
                        rewardDist: parseFloat((rDist * targetRrr).toFixed(4)),
                        riskPct: parseFloat(((rDist / entryPx) * 100).toFixed(2)),
                        tradeCategory: '🎯 INTRADAY',
                        expectedDuration: '~1 to 5 Hours',
                        timeframe: '15M',
                        strategyTag: strategyId,
                        rrr: '1:2.2 (1:1.5 Book >1 Lot)',
                        rrrNum: targetRrr,
                        rrrLabel: '1:2.2',
                        distanceUsd: parseFloat(Math.abs(currentPrice - entryPx).toFixed(4)),
                        distancePct: parseFloat((((bias === 'BULLISH' ? currentPrice - entryPx : entryPx - currentPrice) / currentPrice) * 100).toFixed(2))
                    };
                }
            }
        }

        const isForex = isForexAnalysisSymbol(targetSymbol);
        const spotRef = this.forexSpotPrices ? (this.forexSpotPrices.get(targetSymbol.toUpperCase()) || null) : null;
        const deltaStr = `${dr >= 0 ? '+' : ''}${(dr * 100).toFixed(0)}%`;
        const pocTxt = vpBig ? `$${vpBig.poc.toFixed(2)}` : 'N/A';
        const ctrlTag = 'Main';
        const stratLabel = 'Pure S&D 15M';
        const simpleExplanation = inDeadZone
            ? 'Dead-zone pause (03:00-05:30 IST). Waiting for liquid session.'
            : targetZone && setupStatus === 'READY_FOR_EXECUTION'
                ? `${stratLabel} ${targetZone.side} (${ctrlTag}): ${entryOrigin} Retest + ${deltaStr} Delta | 12H Mid $${mid48.toFixed(2)} | 48H POC ${pocTxt}.`
                : `${stratLabel} (${ctrlTag}): ${zones.filter(z => z.fresh).length} 15M & ${h1Zones.filter(z => z.fresh).length} 1H Fresh Zones | 12H Mid $${mid48.toFixed(2)} | 48H POC ${pocTxt} | Delta ${deltaStr}.`;

        const payload15M = {
            symbol: targetSymbol,
            activeStrategy: strategyId,
            isAlertOnly: isForex,
            feedSource: isForex ? 'OANDA' : 'Delta Exchange India',
            spotReferencePrice: spotRef,
            timeframe: '15M',
            resolution: '15',
            livePrice: currentPrice,
            liveCandleOpen: liveCandle.open,
            candleClose: b.close,
            candleTime: new Date(b.time).toISOString(),
            trend: bias,
            trendConfluence: bias === 'BULLISH' ? 'BUY_ONLY' : bias === 'BEARISH' ? 'SELL_ONLY' : 'WAIT_ALIGNMENT',
            ema4h: parseFloat(mid120.toFixed(4)),
            ema200: vpBig ? parseFloat(vpBig.poc.toFixed(4)) : parseFloat(mid120.toFixed(4)),
            atr14: parseFloat(medRng.toFixed(4)),
            barDeltaRatio: parseFloat(dr.toFixed(3)),
            setupBuilt: setupStatus === 'READY_FOR_EXECUTION',
            setupStatus,
            setupStatusLabel,
            targetZone,
            tradeCategory: '🎯 INTRADAY',
            expectedDuration: '~1 to 6 Hours',
            simpleExplanation,
            analysisTime: new Date().toISOString()
        };

        return {
            symbol: targetSymbol,
            activeStrategy: strategyId,
            livePrice: currentPrice,
            trend: bias,
            macro4hTrend: bias,
            scalp15m: payload15M,
            intraday1h: payload15M,
            swing4h: null,
            bestSetup: payload15M,
            analysisTime: new Date().toISOString()
        };
    }

    /**
     * Aggregates closed 15M bars into higher timeframe candles (e.g. 1H / 4H)
     * plus an index map pointing strictly to the latest closed HTF candle at each 15M bar.
     */
    buildHigherTfSeries(candles15m, closedIdx, tfMs) {
        const bars = [];
        const endMap = new Array(closedIdx + 1).fill(-1);
        for (let k = 0; k <= closedIdx; k++) {
            const bar = candles15m[k];
            const t = Math.floor(bar.time / tfMs) * tfMs;
            if (!bars.length || bars[bars.length - 1].time !== t) {
                bars.push({ time: t, open: bar.open, high: bar.high, low: bar.low, close: bar.close, volume: bar.volume || 0 });
            } else {
                const last = bars[bars.length - 1];
                last.high = Math.max(last.high, bar.high);
                last.low = Math.min(last.low, bar.low);
                last.close = bar.close;
                last.volume += (bar.volume || 0);
            }
        }
        let p = 0;
        for (let k = 0; k <= closedIdx; k++) {
            const tEnd = candles15m[k].time + 900000;
            while (p + 1 < bars.length && bars[p + 1].time + tfMs <= tEnd) p++;
            if (bars[p] && bars[p].time + tfMs <= tEnd) endMap[k] = p;
        }
        return { bars, endMap };
    }

    /**
     * Pure Zero-Indicator Intraday Strategy #2: SD_FVG_BOS_15M
     * (Based on Institutional Supply & Demand + FVG Imbalance + BOS + Anti-Falling-Knife)
     * - 4H, 1H & 15M Fresh Institutional S&D Base Zones validated by 3-candle Fair Value Gaps (FVG) & Break of Structure (BOS)
     * - Main 120-bar Mid & 48H POC institutional trend alignment
     * - Rejects panic "falling knife" approaches (>= 1.65x-1.85x slam without reclaim)
     * - Enters on calm 15M Body-Engulfing confirmation + clean opposing wick (<= 22%) + Dr >= +-0.25, BE @ +1.15R, 1:2 Book -> 1:3 TP
     */
    async analyzeSdFvgBosMultiTimeframe(targetSymbol = this.symbol) {
        const candles15m = await this.fetchDeltaCandles(targetSymbol, '15', 7);
        if (!Array.isArray(candles15m) || candles15m.length < 215) {
            return {
                symbol: targetSymbol,
                error: 'INSUFFICIENT_DATA',
                message: `Need 215+ 15M candles for Institutional S&D + FVG + BOS; got ${candles15m?.length || 0}`
            };
        }

        const closedIdx = candles15m.length - 2;
        const b = candles15m[closedIdx];
        const p1 = candles15m[closedIdx - 1];
        const p2 = candles15m[closedIdx - 2];
        const liveCandle = candles15m[candles15m.length - 1];
        const wsTickPrice = this.livePrices ? this.livePrices.get(targetSymbol.toUpperCase()) : null;
        const currentPrice = (typeof wsTickPrice === 'number' && wsTickPrice > 0) ? wsTickPrice : liveCandle.close;

        const h1 = this.buildHigherTfSeries(candles15m, closedIdx, 3600000);
        const h4 = this.buildHigherTfSeries(candles15m, closedIdx, 14400000);
        const zones = [];
        let lastH1 = -1;
        let lastH4 = -1;
        const scanStart = Math.max(30, closedIdx - 320);

        for (let idx = scanStart; idx <= closedIdx; idx++) {
            const cb = candles15m[idx];
            const cp1 = candles15m[idx - 1];
            const cp2 = candles15m[idx - 2];
            const med = this.computeMedianCandleRange(candles15m, idx, 20);
            if (!(med > 0)) continue;

            // 1. 4H Fresh Institutional S&D Base + FVG + BOS
            const idx4 = h4.endMap[idx];
            if (idx4 >= 12 && idx4 !== lastH4) {
                lastH4 = idx4;
                const c0 = h4.bars[idx4];
                const c1 = h4.bars[idx4 - 1];
                const c2 = h4.bars[idx4 - 2];
                const m4 = this.computeMedianCandleRange(h4.bars, idx4, 15);
                if (m4 > 0) {
                    const c1B = Math.abs(c1.close - c1.open);
                    const c1R = Math.max(c1.high - c1.low, 1e-9);
                    let lHi = -Infinity;
                    let lLo = Infinity;
                    for (let k = Math.max(0, idx4 - 8); k < idx4 - 1; k++) {
                        if (h4.bars[k].high > lHi) lHi = h4.bars[k].high;
                        if (h4.bars[k].low < lLo) lLo = h4.bars[k].low;
                    }
                    if (c0.low > c2.high && c1.close > c1.open && c1B >= m4 * 0.80 && (c1B / c1R) >= 0.45 && c0.close > lHi) {
                        zones.push({ side: 'BUY', top: c2.high, bot: Math.min(c2.low, c1.low), createdIdx: idx, fresh: true, ageMax: 320, origin: '4H S&D+FVG+BOS' });
                    } else if (c0.high < c2.low && c1.close < c1.open && c1B >= m4 * 0.80 && (c1B / c1R) >= 0.45 && c0.close < lLo) {
                        zones.push({ side: 'SELL', top: Math.max(c2.high, c1.high), bot: c2.low, createdIdx: idx, fresh: true, ageMax: 320, origin: '4H S&D+FVG+BOS' });
                    }
                }
            }

            // 2. 1H Fresh Institutional S&D Base + FVG + BOS
            const idx60 = h1.endMap[idx];
            if (idx60 >= 22 && idx60 !== lastH1) {
                lastH1 = idx60;
                const c0 = h1.bars[idx60];
                const c1 = h1.bars[idx60 - 1];
                const c2 = h1.bars[idx60 - 2];
                const hMed = this.computeMedianCandleRange(h1.bars, idx60, 20);
                if (hMed > 0) {
                    const c1B = Math.abs(c1.close - c1.open);
                    const c1R = Math.max(c1.high - c1.low, 1e-9);
                    let lHi = -Infinity;
                    let lLo = Infinity;
                    for (let k = Math.max(0, idx60 - 10); k < idx60 - 1; k++) {
                        if (h1.bars[k].high > lHi) lHi = h1.bars[k].high;
                        if (h1.bars[k].low < lLo) lLo = h1.bars[k].low;
                    }
                    const bullFvg = c0.low > c2.high && (c0.low - c2.high) >= hMed * 0.08;
                    const bearFvg = c0.high < c2.low && (c2.low - c0.high) >= hMed * 0.08;
                    if (bullFvg && c1.close > c1.open && c1B >= hMed * 0.90 && (c1B / c1R) >= 0.45 && Math.max(c0.close, c1.close) > lHi) {
                        zones.push({ side: 'BUY', top: c2.high, bot: Math.min(c2.low, c1.low), createdIdx: idx, fresh: true, ageMax: 180, origin: '1H S&D+FVG+BOS' });
                    } else if (bearFvg && c1.close < c1.open && c1B >= hMed * 0.90 && (c1B / c1R) >= 0.45 && Math.min(c0.close, c1.close) < lLo) {
                        zones.push({ side: 'SELL', top: Math.max(c2.high, c1.high), bot: c2.low, createdIdx: idx, fresh: true, ageMax: 180, origin: '1H S&D+FVG+BOS' });
                    }
                }
            }

            // 3. 15M Fresh Institutional S&D Base + FVG Imbalance + BOS
            const c1 = cp1;
            const c2 = cp2;
            const c1B = Math.abs(c1.close - c1.open);
            const c1R = Math.max(c1.high - c1.low, 1e-9);
            let lHi15 = -Infinity;
            let lLo15 = Infinity;
            for (let k = Math.max(0, idx - 12); k < idx - 2; k++) {
                if (candles15m[k].high > lHi15) lHi15 = candles15m[k].high;
                if (candles15m[k].low < lLo15) lLo15 = candles15m[k].low;
            }
            const minGap = med * 0.12;
            const bullFvg15 = cb.low > c2.high && (cb.low - c2.high) >= minGap;
            const bearFvg15 = cb.high < c2.low && (c2.low - cb.high) >= minGap;
            if (bullFvg15 && c1.close > c1.open && c1B >= med * 1.25 && (c1B / c1R) >= 0.50 && Math.max(c1.close, cb.close) > lHi15) {
                zones.push({ side: 'BUY', top: c2.high, bot: Math.min(c2.low, c1.low), createdIdx: idx, fresh: true, ageMax: 84, origin: '15M S&D+FVG+BOS' });
            } else if (bearFvg15 && c1.close < c1.open && c1B >= med * 1.25 && (c1B / c1R) >= 0.50 && Math.min(c1.close, cb.close) < lLo15) {
                zones.push({ side: 'SELL', top: Math.max(c2.high, c1.high), bot: c2.low, createdIdx: idx, fresh: true, ageMax: 84, origin: '15M S&D+FVG+BOS' });
            }
            if (zones.length > 50) zones.shift();

            // Retire broken, expired, or previously mitigated zones before final bar check
            for (const z of zones) {
                if (!z.fresh || z.createdIdx >= idx - 1) continue;
                if (idx - z.createdIdx > z.ageMax) { z.fresh = false; continue; }
                if (z.side === 'BUY' && cp1.close < z.bot) z.fresh = false;
                else if (z.side === 'SELL' && cp1.close > z.top) z.fresh = false;
                else if (idx < closedIdx) {
                    const tapPrev = z.side === 'BUY' ? (cp1.low <= z.top && cp1.low >= z.bot * 0.996) : (cp1.high >= z.bot && cp1.high <= z.top * 1.004);
                    const tapPast = z.side === 'BUY' ? (cb.low <= z.top && cb.low >= z.bot * 0.996) : (cb.high >= z.bot && cb.high <= z.top * 1.004);
                    if (tapPast && !tapPrev) z.fresh = false;
                }
            }
        }

        const dIst = new Date(b.time + 19800000);
        const minsIst = dIst.getUTCHours() * 60 + dIst.getUTCMinutes();
        const inDeadZone = minsIst >= 180 && minsIst < 330;

        const medRng = this.computeMedianCandleRange(candles15m, closedIdx, 20);
        const vpBig = this.computeVolumeProfile(candles15m, closedIdx - 1, 192, 24);
        let hi120 = -Infinity;
        let lo120 = Infinity;
        for (let k = Math.max(0, closedIdx - 120); k < closedIdx; k++) {
            if (candles15m[k].high > hi120) hi120 = candles15m[k].high;
            if (candles15m[k].low < lo120) lo120 = candles15m[k].low;
        }
        const mid120 = (hi120 + lo120) / 2;

        let avgVol = 0;
        for (let k = Math.max(0, closedIdx - 20); k < closedIdx; k++) avgVol += (candles15m[k].volume || 0);
        avgVol /= 20;

        const bRng = Math.max(b.high - b.low, 1e-9);
        const lw = (Math.min(b.open, b.close) - b.low) / bRng;
        const uw = (b.high - Math.max(b.open, b.close)) / bRng;
        const dr = this.computeBarDeltaRatio(b);
        const volOk = avgVol <= 0 || (b.volume || 0) >= avgVol * 0.85;

        const mainBull = b.close > mid120 && (!vpBig || b.close > vpBig.poc);
        const mainBear = b.close < mid120 && (!vpBig || b.close < vpBig.poc);
        const bias = mainBull ? 'BULLISH' : mainBear ? 'BEARISH' : 'NEUTRAL';

        // Anti-Falling-Knife guard: block panic high-velocity slams into zone unless price reclaims p1 extreme
        const p1Body = Math.abs(p1.close - p1.open);
        const p2Body = Math.abs(p2.close - p2.open);
        const knifeBear = (p1.close < p1.open && p1Body >= medRng * 1.65) || (p2.close < p2.open && p2Body >= medRng * 1.85);
        const knifeBull = (p1.close > p1.open && p1Body >= medRng * 1.65) || (p2.close > p2.open && p2Body >= medRng * 1.85);

        const MIN_SL_PCT = 0.009;
        const MAX_SL_PCT = 0.0145;
        const targetRrr = 2.2;
        let targetZone = null;
        let setupStatus = 'NO_DISPLACEMENT_ZONE';
        let setupStatusLabel = inDeadZone
            ? '⏸️ DEAD-ZONE PAUSED (03:00–05:30 IST Fakeout Filter)'
            : '⚪ S&D + FVG + BOS: SCANNING FRESH IMBALANCE POCKETS';
        let entryOrigin = '';

        if (!inDeadZone && bias !== 'NEUTRAL') {
            for (let zIdx = zones.length - 1; zIdx >= 0; zIdx--) {
                const z = zones[zIdx];
                if (!z.fresh || z.createdIdx >= closedIdx - 2) continue;
                const tappedNow = z.side === 'BUY' ? (b.low <= z.top && b.low >= z.bot * 0.994) : (b.high >= z.bot && b.high <= z.top * 1.006);
                const tappedPrev = z.side === 'BUY' ? (p1.low <= z.top && p1.low >= z.bot * 0.994) : (p1.high >= z.bot && p1.high <= z.top * 1.006);
                if (!tappedNow && !tappedPrev) continue;

                const tapLo = Math.min(b.low, p1.low, z.bot);
                const tapHi = Math.max(b.high, p1.high, z.top);

                if (z.side === 'BUY' && bias === 'BULLISH') {
                    if (uw > 0.22) continue;
                    if (knifeBear && b.close <= p1.high) continue;
                    const engulfOk = b.close > Math.max(p1.open, p1.close) && b.close > b.open;
                    if (engulfOk && dr >= 0.25 && volOk) {
                        const fill = parseFloat(b.close.toFixed(4));
                        const rawSl = tapLo - medRng * 0.50;
                        const sl = parseFloat(Math.max(fill * (1 - MAX_SL_PCT), Math.min(rawSl, fill * (1 - MIN_SL_PCT))).toFixed(4));
                        const riskDist = fill - sl;
                        const riskPct = (riskDist / fill) * 100;
                        if (riskDist > 0 && riskPct <= 1.46) {
                            const tp = parseFloat((fill + riskDist * targetRrr).toFixed(4));
                            setupStatus = 'READY_FOR_EXECUTION';
                            entryOrigin = z.origin;
                            setupStatusLabel = `🟩 S&D+FVG LONG: ${z.origin} BODY ENGULF`;
                            targetZone = {
                                type: 'DEMAND',
                                side: 'BUY',
                                top: parseFloat(z.top.toFixed(4)),
                                bottom: parseFloat(z.bot.toFixed(4)),
                                entryLimit: fill,
                                sl,
                                tp,
                                riskDist: parseFloat(riskDist.toFixed(4)),
                                rewardDist: parseFloat((riskDist * targetRrr).toFixed(4)),
                                riskPct: parseFloat(riskPct.toFixed(2)),
                                tradeCategory: '🎯 INTRADAY',
                                expectedDuration: '~1 to 5 Hours',
                                timeframe: '15M',
                                strategyTag: 'SD_FVG_BOS_15M',
                                rrr: '1:2.2 (1:1.5 Book >1 Lot)',
                                rrrNum: targetRrr,
                                rrrLabel: '1:2.2',
                                distanceUsd: parseFloat(Math.abs(currentPrice - fill).toFixed(4)),
                                distancePct: parseFloat((((currentPrice - fill) / currentPrice) * 100).toFixed(2))
                            };
                            break;
                        }
                    }
                } else if (z.side === 'SELL' && bias === 'BEARISH') {
                    if (lw > 0.22) continue;
                    if (knifeBull && b.close >= p1.low) continue;
                    const engulfOk = b.close < Math.min(p1.open, p1.close) && b.close < b.open;
                    if (engulfOk && dr <= -0.25 && volOk) {
                        const fill = parseFloat(b.close.toFixed(4));
                        const rawSl = tapHi + medRng * 0.50;
                        const sl = parseFloat(Math.min(fill * (1 + MAX_SL_PCT), Math.max(rawSl, fill * (1 + MIN_SL_PCT))).toFixed(4));
                        const riskDist = sl - fill;
                        const riskPct = (riskDist / fill) * 100;
                        if (riskDist > 0 && riskPct <= 1.46) {
                            const tp = parseFloat((fill - riskDist * targetRrr).toFixed(4));
                            setupStatus = 'READY_FOR_EXECUTION';
                            entryOrigin = z.origin;
                            setupStatusLabel = `🟥 S&D+FVG SHORT: ${z.origin} BODY ENGULF`;
                            targetZone = {
                                type: 'SUPPLY',
                                side: 'SELL',
                                top: parseFloat(z.top.toFixed(4)),
                                bottom: parseFloat(z.bot.toFixed(4)),
                                entryLimit: fill,
                                sl,
                                tp,
                                riskDist: parseFloat(riskDist.toFixed(4)),
                                rewardDist: parseFloat((riskDist * targetRrr).toFixed(4)),
                                riskPct: parseFloat(riskPct.toFixed(2)),
                                tradeCategory: '🎯 INTRADAY',
                                expectedDuration: '~1 to 5 Hours',
                                timeframe: '15M',
                                strategyTag: 'SD_FVG_BOS_15M',
                                rrr: '1:2.2 (1:1.5 Book >1 Lot)',
                                rrrNum: targetRrr,
                                rrrLabel: '1:2.2',
                                distanceUsd: parseFloat(Math.abs(currentPrice - fill).toFixed(4)),
                                distancePct: parseFloat((((fill - currentPrice) / currentPrice) * 100).toFixed(2))
                            };
                            break;
                        }
                    }
                }
            }

            if (!targetZone) {
                const candidates = zones
                    .filter((z) => z.fresh && ((bias === 'BULLISH' && z.side === 'BUY') || (bias === 'BEARISH' && z.side === 'SELL')))
                    .map((z) => ({
                        entry: bias === 'BULLISH' ? z.top : z.bot,
                        slBound: bias === 'BULLISH' ? z.bot : z.top,
                        label: z.origin
                    }))
                    .sort((a, c) => Math.abs(currentPrice - a.entry) - Math.abs(currentPrice - c.entry));

                const bestCand = candidates[0];
                if (bestCand && bestCand.entry > 0) {
                    const entryPx = parseFloat(bestCand.entry.toFixed(4));
                    const slPrev = bias === 'BULLISH'
                        ? parseFloat(Math.max(entryPx * (1 - MAX_SL_PCT), Math.min(bestCand.slBound - medRng * 0.50, entryPx * (1 - MIN_SL_PCT))).toFixed(4))
                        : parseFloat(Math.min(entryPx * (1 + MAX_SL_PCT), Math.max(bestCand.slBound + medRng * 0.50, entryPx * (1 + MIN_SL_PCT))).toFixed(4));
                    const rDist = Math.abs(entryPx - slPrev);
                    setupStatus = 'WATCHING_SD_FVG_BOS';
                    setupStatusLabel = `⏳ WATCHING ${bestCand.label} ($${entryPx})`;
                    targetZone = {
                        type: bias === 'BULLISH' ? 'DEMAND' : 'SUPPLY',
                        side: bias === 'BULLISH' ? 'BUY' : 'SELL',
                        top: bias === 'BULLISH' ? entryPx : slPrev,
                        bottom: bias === 'BULLISH' ? slPrev : entryPx,
                        entryLimit: entryPx,
                        sl: slPrev,
                        tp: parseFloat((bias === 'BULLISH' ? entryPx + rDist * targetRrr : entryPx - rDist * targetRrr).toFixed(4)),
                        riskDist: parseFloat(rDist.toFixed(4)),
                        rewardDist: parseFloat((rDist * targetRrr).toFixed(4)),
                        riskPct: parseFloat(((rDist / entryPx) * 100).toFixed(2)),
                        tradeCategory: '🎯 INTRADAY',
                        expectedDuration: '~1 to 5 Hours',
                        timeframe: '15M',
                        strategyTag: 'SD_FVG_BOS_15M',
                        rrr: '1:2.2 (1:1.5 Book >1 Lot)',
                        rrrNum: targetRrr,
                        rrrLabel: '1:2.2',
                        distanceUsd: parseFloat(Math.abs(currentPrice - entryPx).toFixed(4)),
                        distancePct: parseFloat((((bias === 'BULLISH' ? currentPrice - entryPx : entryPx - currentPrice) / currentPrice) * 100).toFixed(2))
                    };
                }
            }
        }

        const isForex = isForexAnalysisSymbol(targetSymbol);
        const spotRef = this.forexSpotPrices ? (this.forexSpotPrices.get(targetSymbol.toUpperCase()) || null) : null;
        const deltaStr = `${dr >= 0 ? '+' : ''}${(dr * 100).toFixed(0)}%`;
        const pocTxt = vpBig ? `$${vpBig.poc.toFixed(2)}` : 'N/A';
        const simpleExplanation = inDeadZone
            ? 'Dead-zone pause (03:00-05:30 IST). Waiting for liquid session.'
            : targetZone && setupStatus === 'READY_FOR_EXECUTION'
                ? `S&D + FVG + BOS 15M ${targetZone.side}: ${entryOrigin} Body-Engulf + ${deltaStr} Delta | 48H POC ${pocTxt}.`
                : `S&D + FVG + BOS 15M: ${zones.filter(z => z.fresh).length} Fresh Imbalance Zones | 48H POC ${pocTxt} | Delta ${deltaStr}.`;

        const payload15M = {
            symbol: targetSymbol,
            activeStrategy: 'SD_FVG_BOS_15M',
            isAlertOnly: isForex,
            feedSource: isForex ? 'OANDA' : 'Delta Exchange India',
            spotReferencePrice: spotRef,
            timeframe: '15M',
            resolution: '15',
            livePrice: currentPrice,
            liveCandleOpen: liveCandle.open,
            candleClose: b.close,
            candleTime: new Date(b.time).toISOString(),
            trend: bias,
            trendConfluence: bias === 'BULLISH' ? 'BUY_ONLY' : bias === 'BEARISH' ? 'SELL_ONLY' : 'WAIT_ALIGNMENT',
            ema4h: parseFloat(mid120.toFixed(4)),
            ema200: vpBig ? parseFloat(vpBig.poc.toFixed(4)) : parseFloat(mid120.toFixed(4)),
            atr14: parseFloat(medRng.toFixed(4)),
            barDeltaRatio: parseFloat(dr.toFixed(3)),
            setupBuilt: setupStatus === 'READY_FOR_EXECUTION',
            setupStatus,
            setupStatusLabel,
            targetZone,
            tradeCategory: '🎯 INTRADAY',
            expectedDuration: '~1 to 6 Hours',
            simpleExplanation,
            analysisTime: new Date().toISOString()
        };

        return {
            symbol: targetSymbol,
            activeStrategy: 'SD_FVG_BOS_15M',
            livePrice: currentPrice,
            trend: bias,
            macro4hTrend: bias,
            scalp15m: payload15M,
            intraday1h: payload15M,
            swing4h: null,
            bestSetup: payload15M,
            analysisTime: new Date().toISOString()
        };
    }

    /**
     * Strategy #3: AMT_CRYPTO_15M (Chris Kmer Auction Market Theory + 0.618-0.886 Fib + Absorption + Dominance Flip)
     * - Crypto-only: executes strictly on BTCUSD, ETHUSD, XRPUSD.
     * - 24/7 Automated Execution: session filter & 2-consecutive-SL daily cap are removed.
     * - Upgraded 5Y Risk Profile: SL 1.40%-2.10%, +2.0R Lock (+0.50R) -> 1:3.0 TP.
     */
    async analyzeAmtCryptoMultiTimeframe(targetSymbol = this.symbol) {
        const normSym = String(targetSymbol || '').toUpperCase().replace(/\.P$/i, '').trim();
        const isAllowedCrypto = normSym === 'BTCUSD' || normSym === 'ETHUSD' || normSym === 'XRPUSD';
        const candles15m = await this.fetchDeltaCandles(targetSymbol, '15', 5);
        if (!Array.isArray(candles15m) || candles15m.length < 150) {
            return {
                symbol: targetSymbol,
                error: 'INSUFFICIENT_DATA',
                message: `Need 150+ 15M candles for AMT Crypto; got ${candles15m?.length || 0}`
            };
        }

        const closedIdx = candles15m.length - 2;
        const b = candles15m[closedIdx];
        const p1 = candles15m[closedIdx - 1];
        const liveCandle = candles15m[candles15m.length - 1];
        const wsTickPrice = this.livePrices ? this.livePrices.get(targetSymbol.toUpperCase()) : null;
        const currentPrice = (typeof wsTickPrice === 'number' && wsTickPrice > 0) ? wsTickPrice : liveCandle.close;

        const isForex = isForexAnalysisSymbol(targetSymbol);
        const spotRef = this.forexSpotPrices ? (this.forexSpotPrices.get(targetSymbol.toUpperCase()) || null) : null;

        const medRng = this.computeMedianCandleRange(candles15m, closedIdx, 20);
        const vp = this.computeVolumeProfile(candles15m, closedIdx - 1, 96, 24);
        const dr = this.computeBarDeltaRatio(b);

        // Average 15M volume baseline (20 prior bars before p1)
        let volSum = 0;
        let volCnt = 0;
        for (let k = Math.max(0, closedIdx - 21); k < closedIdx - 1; k++) {
            volSum += (candles15m[k].volume || 0);
            volCnt++;
        }
        const avgVol = volCnt > 0 ? (volSum / volCnt) : 0;

        // 36-bar (9H) Value-Up / Value-Down impulse leg prior to p1
        let swingHi = -Infinity;
        let swingLo = Infinity;
        let swingHiIdx = -1;
        let swingLoIdx = -1;
        const legStart = Math.max(0, closedIdx - 36);
        const legEnd = closedIdx - 1;
        for (let k = legStart; k < legEnd; k++) {
            const bar = candles15m[k];
            if (bar.high > swingHi) { swingHi = bar.high; swingHiIdx = k; }
            if (bar.low < swingLo) { swingLo = bar.low; swingLoIdx = k; }
        }
        const swingSpan = swingHi - swingLo;
        const hasValidLeg = Number.isFinite(swingSpan) && swingSpan >= medRng * 3.0 && swingHiIdx >= 0 && swingLoIdx >= 0;
        const bias = !hasValidLeg
            ? 'NEUTRAL'
            : swingLoIdx < swingHiIdx
                ? 'BULLISH'
                : 'BEARISH';

        let setupStatus = !isAllowedCrypto
            ? 'NO_TRADE_ASSET_FILTER'
            : 'SCANNING_AMT_LOCATION';
        let setupStatusLabel = !isAllowedCrypto
            ? '⛔ BTC / ETH / XRP ONLY'
            : '🔍 24/7 AMT SCAN: 0.618-0.886 DISCOUNT/PREMIUM';
        let targetZone = null;

        if (isAllowedCrypto && hasValidLeg && vp) {
            const p1Rng = Math.max(1e-8, p1.high - p1.low);
            const bRng = Math.max(1e-8, b.high - b.low);
            const p1Lw = (Math.min(p1.open, p1.close) - p1.low) / p1Rng;
            const p1Uw = (p1.high - Math.max(p1.open, p1.close)) / p1Rng;
            const bLw = (Math.min(b.open, b.close) - b.low) / bRng;
            const bUw = (b.high - Math.max(b.open, b.close)) / bRng;
            const p1VolOk = avgVol <= 0 || (p1.volume || 0) >= avgVol * 1.05;
            const bVolOk = avgVol <= 0 || (b.volume || 0) >= avgVol * 1.0;

            if (bias === 'BULLISH') {
                const fib618 = swingHi - swingSpan * 0.618;
                const fib705 = swingHi - swingSpan * 0.705;
                const fib886 = swingHi - swingSpan * 0.886;
                const tappedDiscount = p1.low <= fib618 && p1.low >= (fib886 - medRng * 0.25) && p1.close >= fib886 && b.close >= fib886;
                const belowPoc = p1.low <= vp.poc;
                const sellerAbsorbed = p1Lw >= 0.25 && p1VolOk;
                const secondPushHeld = b.low >= (p1.low - medRng * 0.15);
                const buyerDominanceFlip = b.close > b.open && b.close > Math.max(p1.open, p1.close) && dr >= 0.30 && bUw <= 0.22 && bVolOk;

                if (tappedDiscount && belowPoc && sellerAbsorbed && secondPushHeld && buyerDominanceFlip) {
                    const entry = b.close;
                    const tapLo = Math.min(p1.low, b.low);
                    const rawSl = Math.min(tapLo, fib886) - medRng * 0.50;
                    const slDist = Math.min(entry * 0.021, Math.max(entry * 0.014, entry - rawSl));
                    const sl = parseFloat((entry - slDist).toFixed(4));
                    const tp = parseFloat((entry + slDist * 3.0).toFixed(4));
                    setupStatus = 'READY_FOR_EXECUTION';
                    setupStatusLabel = '🟢 READY — BUY AMT ABSORPTION FLIP (24/7)';
                    targetZone = {
                        type: 'AMT_SELLER_ABSORPTION_LONG',
                        side: 'BUY',
                        strategyTag: 'AMT_CRYPTO_15M',
                        tradeCategory: '🎯 INTRADAY',
                        expectedDuration: '~2 to 8 Hours',
                        entryLimit: parseFloat(entry.toFixed(4)),
                        sl,
                        tp,
                        rr: 3.0,
                        distancePct: parseFloat((((entry - currentPrice) / Math.max(1e-8, currentPrice)) * 100).toFixed(2)),
                        fib618: parseFloat(fib618.toFixed(4)),
                        fib705: parseFloat(fib705.toFixed(4)),
                        fib886: parseFloat(fib886.toFixed(4)),
                        poc: parseFloat(vp.poc.toFixed(4))
                    };
                } else if (currentPrice >= fib886 && currentPrice <= fib618 * 1.008) {
                    const watchEntry = parseFloat(fib705.toFixed(4));
                    const rawSl = fib886 - medRng * 0.50;
                    const slDist = Math.min(watchEntry * 0.021, Math.max(watchEntry * 0.014, watchEntry - rawSl));
                    setupStatus = 'WATCHING_AMT_CRYPTO';
                    setupStatusLabel = '👀 WATCHING 0.705 DISCOUNT ABSORPTION';
                    targetZone = {
                        type: 'AMT_DISCOUNT_WATCH_LONG',
                        side: 'BUY',
                        strategyTag: 'AMT_CRYPTO_15M',
                        tradeCategory: '🎯 INTRADAY',
                        expectedDuration: '~2 to 8 Hours',
                        entryLimit: watchEntry,
                        sl: parseFloat((watchEntry - slDist).toFixed(4)),
                        tp: parseFloat((watchEntry + slDist * 3.0).toFixed(4)),
                        rr: 3.0,
                        distancePct: parseFloat((((watchEntry - currentPrice) / Math.max(1e-8, currentPrice)) * 100).toFixed(2))
                    };
                }
            } else if (bias === 'BEARISH') {
                const fib618 = swingLo + swingSpan * 0.618;
                const fib705 = swingLo + swingSpan * 0.705;
                const fib886 = swingLo + swingSpan * 0.886;
                const tappedPremium = p1.high >= fib618 && p1.high <= (fib886 + medRng * 0.25) && p1.close <= fib886 && b.close <= fib886;
                const abovePoc = p1.high >= vp.poc;
                const buyerAbsorbed = p1Uw >= 0.25 && p1VolOk;
                const secondPushHeld = b.high <= (p1.high + medRng * 0.15);
                const sellerDominanceFlip = b.close < b.open && b.close < Math.min(p1.open, p1.close) && dr <= -0.30 && bLw <= 0.22 && bVolOk;

                if (tappedPremium && abovePoc && buyerAbsorbed && secondPushHeld && sellerDominanceFlip) {
                    const entry = b.close;
                    const tapHi = Math.max(p1.high, b.high);
                    const rawSl = Math.max(tapHi, fib886) + medRng * 0.50;
                    const slDist = Math.min(entry * 0.021, Math.max(entry * 0.014, rawSl - entry));
                    const sl = parseFloat((entry + slDist).toFixed(4));
                    const tp = parseFloat((entry - slDist * 3.0).toFixed(4));
                    setupStatus = 'READY_FOR_EXECUTION';
                    setupStatusLabel = '🔴 READY — SELL AMT ABSORPTION FLIP (24/7)';
                    targetZone = {
                        type: 'AMT_BUYER_ABSORPTION_SHORT',
                        side: 'SELL',
                        strategyTag: 'AMT_CRYPTO_15M',
                        tradeCategory: '🎯 INTRADAY',
                        expectedDuration: '~2 to 8 Hours',
                        entryLimit: parseFloat(entry.toFixed(4)),
                        sl,
                        tp,
                        rr: 3.0,
                        distancePct: parseFloat((((entry - currentPrice) / Math.max(1e-8, currentPrice)) * 100).toFixed(2)),
                        fib618: parseFloat(fib618.toFixed(4)),
                        fib705: parseFloat(fib705.toFixed(4)),
                        fib886: parseFloat(fib886.toFixed(4)),
                        poc: parseFloat(vp.poc.toFixed(4))
                    };
                } else if (currentPrice <= fib886 && currentPrice >= fib618 * 0.992) {
                    const watchEntry = parseFloat(fib705.toFixed(4));
                    const rawSl = fib886 + medRng * 0.50;
                    const slDist = Math.min(watchEntry * 0.021, Math.max(watchEntry * 0.014, rawSl - watchEntry));
                    setupStatus = 'WATCHING_AMT_CRYPTO';
                    setupStatusLabel = '👀 WATCHING 0.705 PREMIUM ABSORPTION';
                    targetZone = {
                        type: 'AMT_PREMIUM_WATCH_SHORT',
                        side: 'SELL',
                        strategyTag: 'AMT_CRYPTO_15M',
                        tradeCategory: '🎯 INTRADAY',
                        expectedDuration: '~2 to 8 Hours',
                        entryLimit: watchEntry,
                        sl: parseFloat((watchEntry + slDist).toFixed(4)),
                        tp: parseFloat((watchEntry - slDist * 3.0).toFixed(4)),
                        rr: 3.0,
                        distancePct: parseFloat((((watchEntry - currentPrice) / Math.max(1e-8, currentPrice)) * 100).toFixed(2))
                    };
                }
            }
        }

        const pocTxt = vp ? `$${vp.poc.toFixed(2)}` : 'N/A';
        const deltaStr = `${dr >= 0 ? '+' : ''}${(dr * 100).toFixed(0)}%`;
        const simpleExplanation = !isAllowedCrypto
            ? `AMT Crypto executes on BTCUSD, ETHUSD & XRPUSD only (${targetSymbol} skipped).`
            : targetZone && setupStatus === 'READY_FOR_EXECUTION'
                ? `AMT Crypto 24/7 ${targetZone.side}: 0.618-0.886 Fib Absorption + ${deltaStr} Dominance Flip | 24H POC ${pocTxt} (TP 1:3).`
                : `AMT Crypto 24/7 (${bias}): 9H Swing $${swingLo.toFixed(2)}-$${swingHi.toFixed(2)} | 24H POC ${pocTxt} | Delta ${deltaStr}.`;

        const payload15M = {
            symbol: targetSymbol,
            activeStrategy: 'AMT_CRYPTO_15M',
            isAlertOnly: isForex,
            feedSource: isForex ? 'OANDA' : 'Delta Exchange India',
            spotReferencePrice: spotRef,
            timeframe: '15M',
            resolution: '15',
            livePrice: currentPrice,
            liveCandleOpen: liveCandle.open,
            candleClose: b.close,
            candleTime: new Date(b.time).toISOString(),
            trend: bias,
            trendConfluence: bias === 'BULLISH' ? 'BUY_ONLY' : bias === 'BEARISH' ? 'SELL_ONLY' : 'WAIT_ALIGNMENT',
            ema4h: vp ? parseFloat(vp.poc.toFixed(4)) : parseFloat(((swingHi + swingLo) / 2).toFixed(4)),
            ema200: vp ? parseFloat(vp.poc.toFixed(4)) : parseFloat(((swingHi + swingLo) / 2).toFixed(4)),
            atr14: parseFloat(medRng.toFixed(4)),
            barDeltaRatio: parseFloat(dr.toFixed(3)),
            setupBuilt: setupStatus === 'READY_FOR_EXECUTION',
            setupStatus,
            setupStatusLabel,
            targetZone,
            tradeCategory: '🎯 INTRADAY',
            expectedDuration: '~2 to 8 Hours',
            simpleExplanation,
            analysisTime: new Date().toISOString()
        };

        return {
            symbol: targetSymbol,
            activeStrategy: 'AMT_CRYPTO_15M',
            livePrice: currentPrice,
            trend: bias,
            macro4hTrend: bias,
            scalp15m: payload15M,
            intraday1h: payload15M,
            swing4h: null,
            bestSetup: payload15M,
            analysisTime: new Date().toISOString()
        };
    }

    /**
     * Strategy #4: PATTERN_LIQUIDITY_15M (Institutional Chart Patterns + Liquidity Sweeps)
     * 5-Year Multi-Asset Verified (BTC+ETH+XRP+PAXG, 2021-2026):
     * 6,756 trades (3.70/day), 35.5% WR, +354.6R Net (1.08 PF, -89.7R DD), positive 2022/2023/2024/2025/2026.
     * Detects in real time: Double Bottom/Top, H&S/Inv-H&S Quasimodo, SFP Sweep Reclaim, and Liquidity BOS.
     * Risk/Reward: SL 1.50%-2.20%, locks +0.50R once +2.0R (1:2) hits -> rides to 1:3.0 TP.
     */
    async analyzePatternLiquidityMultiTimeframe(targetSymbol = this.symbol) {
        const candles15m = await this.fetchDeltaCandles(targetSymbol, '15', 5);
        if (!Array.isArray(candles15m) || candles15m.length < 260) {
            return {
                symbol: targetSymbol,
                error: 'INSUFFICIENT_DATA',
                message: `Need 260+ 15M candles for Pattern+Liquidity; got ${candles15m?.length || 0}`
            };
        }

        const closedIdx = candles15m.length - 2;
        const b = candles15m[closedIdx];
        const p1 = candles15m[closedIdx - 1];
        const liveCandle = candles15m[candles15m.length - 1];
        const wsTickPrice = this.livePrices ? this.livePrices.get(targetSymbol.toUpperCase()) : null;
        const currentPrice = (typeof wsTickPrice === 'number' && wsTickPrice > 0) ? wsTickPrice : liveCandle.close;
        const isForex = isForexAnalysisSymbol(targetSymbol);
        const spotRef = this.forexSpotPrices ? (this.forexSpotPrices.get(targetSymbol.toUpperCase()) || null) : null;

        const dIst = new Date(b.time + 19800000);
        const minsIst = dIst.getUTCHours() * 60 + dIst.getUTCMinutes();
        const inDeadZone = minsIst >= 180 && minsIst < 330; // 03:00-05:30 IST low-liquidity dead zone

        const medRng = this.computeMedianCandleRange(candles15m, closedIdx, 20);
        const vpBig = this.computeVolumeProfile(candles15m, closedIdx - 1, 192, 24);
        const dr = this.computeBarDeltaRatio(b);

        let avgVol = 0;
        for (let k = Math.max(0, closedIdx - 20); k < closedIdx; k++) avgVol += (candles15m[k].volume || 0);
        avgVol /= 20;

        let hi192 = -Infinity, lo192 = Infinity;
        for (let k = Math.max(0, closedIdx - 192); k < closedIdx; k++) {
            if (candles15m[k].high > hi192) hi192 = candles15m[k].high;
            if (candles15m[k].low < lo192) lo192 = candles15m[k].low;
        }
        const mid192 = (hi192 + lo192) / 2;

        const c60 = [];
        for (let k = 0; k <= closedIdx; k++) {
            const bar = candles15m[k];
            const t60 = Math.floor(bar.time / 3600000) * 3600000;
            if (!c60.length || c60[c60.length - 1].time !== t60) {
                c60.push({ time: t60, open: bar.open, high: bar.high, low: bar.low, close: bar.close });
            } else {
                const last = c60[c60.length - 1];
                last.high = Math.max(last.high, bar.high);
                last.low = Math.min(last.low, bar.low);
                last.close = bar.close;
            }
        }
        const h1Idx = c60.length - 2;
        let h1Bull = true, h1Bear = true;
        if (h1Idx >= 24) {
            let hHi = -Infinity, hLo = Infinity;
            for (let k = h1Idx - 23; k <= h1Idx; k++) {
                if (c60[k].high > hHi) hHi = c60[k].high;
                if (c60[k].low < hLo) hLo = c60[k].low;
            }
            const hMid = (hHi + hLo) / 2;
            h1Bull = c60[h1Idx].close > hMid;
            h1Bear = c60[h1Idx].close < hMid;
        }

        const bullTrend = b.close > mid192 && (!vpBig || b.close >= vpBig.poc) && h1Bull;
        const bearTrend = b.close < mid192 && (!vpBig || b.close <= vpBig.poc) && h1Bear;
        const bias = bullTrend ? 'BULLISH' : bearTrend ? 'BEARISH' : 'NEUTRAL';

        // Major structural pivots (left=4, right=3) strictly <= closedIdx - 4
        const ph = [], pl = [];
        const pStart = Math.max(4, closedIdx - 90);
        const pEnd = closedIdx - 4;
        for (let i = pStart; i <= pEnd; i++) {
            let isH = true, isL = true;
            for (let j = 1; j <= 4; j++) {
                if (candles15m[i - j].high > candles15m[i].high) isH = false;
                if (candles15m[i - j].low < candles15m[i].low) isL = false;
            }
            for (let j = 1; j <= 3; j++) {
                if (candles15m[i + j].high >= candles15m[i].high) isH = false;
                if (candles15m[i + j].low <= candles15m[i].low) isL = false;
            }
            if (isH) ph.push({ idx: i, price: candles15m[i].high });
            if (isL) pl.push({ idx: i, price: candles15m[i].low });
        }

        const bR = Math.max(1e-9, b.high - b.low);
        const bBody = Math.abs(b.close - b.open) / bR;
        const lw = (Math.min(b.open, b.close) - b.low) / bR;
        const uw = (b.high - Math.max(b.open, b.close)) / bR;
        const volOk = avgVol <= 0 || (b.volume || 0) >= avgVol * 1.05;
        const bullConfirm = !inDeadZone && volOk && b.close > b.open && bBody >= 0.38 && dr >= 0.30 && uw <= 0.24;
        const bearConfirm = !inDeadZone && volOk && b.close < b.open && bBody >= 0.38 && dr <= -0.30 && lw <= 0.24;

        let setupStatus = inDeadZone ? 'WAIT_DEAD_ZONE' : 'SCANNING_PATTERNS';
        let setupStatusLabel = inDeadZone
            ? '⏸️ DEAD-ZONE PAUSED (03:00–05:30 IST Fakeout Filter)'
            : '📐 SCANNING DOUBLE TOP/BOT • H&S/QM • SFP • LIQ BOS';
        let targetZone = null;
        let detectedPattern = 'NONE';

        const makeTrade = (patType, side, slLvl, status, label) => {
            const fill = b.close;
            const rawSl = side === 'BUY' ? slLvl - medRng * 0.6 : slLvl + medRng * 0.6;
            const dist = side === 'BUY' ? fill - rawSl : rawSl - fill;
            const rd = Math.min(fill * 0.022, Math.max(fill * 0.015, dist));
            const sl = parseFloat((side === 'BUY' ? fill - rd : fill + rd).toFixed(4));
            const tp = parseFloat((side === 'BUY' ? fill + rd * 3.0 : fill - rd * 3.0).toFixed(4));
            setupStatus = status;
            setupStatusLabel = label;
            detectedPattern = patType;
            targetZone = {
                type: patType,
                side,
                strategyTag: 'PATTERN_LIQUIDITY_15M',
                tradeCategory: '🎯 INTRADAY',
                expectedDuration: '~2 to 10 Hours',
                entryLimit: parseFloat(fill.toFixed(4)),
                sl,
                tp,
                rr: 3.0,
                distancePct: parseFloat((((fill - currentPrice) / Math.max(1e-8, currentPrice)) * 100).toFixed(2)),
                poc: vpBig ? parseFloat(vpBig.poc.toFixed(4)) : null
            };
        };

        // 1. Double Bottom / Double Top
        if (bullTrend && bullConfirm && pl.length >= 2) {
            const l2 = pl[pl.length - 1], l1 = pl[pl.length - 2];
            if (l2.idx - l1.idx >= 8 && l2.idx - l1.idx <= 65 && closedIdx - l2.idx <= 5 && Math.abs(l2.price - l1.price) <= medRng * 0.95 && b.close > p1.high) {
                let neckHi = -Infinity;
                for (let k = l1.idx; k <= l2.idx; k++) if (candles15m[k].high > neckHi) neckHi = candles15m[k].high;
                if (neckHi - Math.min(l1.price, l2.price) >= medRng * 2.5) {
                    makeTrade('DOUBLE_BOTTOM', 'BUY', Math.min(l1.price, l2.price, p1.low, b.low), 'READY_FOR_EXECUTION', '🟢 READY — DOUBLE BOTTOM + LIQUIDITY RECLAIM');
                }
            }
        }
        if (!targetZone && bearTrend && bearConfirm && ph.length >= 2) {
            const h2 = ph[ph.length - 1], h1 = ph[ph.length - 2];
            if (h2.idx - h1.idx >= 8 && h2.idx - h1.idx <= 65 && closedIdx - h2.idx <= 5 && Math.abs(h2.price - h1.price) <= medRng * 0.95 && b.close < p1.low) {
                let neckLo = Infinity;
                for (let k = h1.idx; k <= h2.idx; k++) if (candles15m[k].low < neckLo) neckLo = candles15m[k].low;
                if (Math.max(h1.price, h2.price) - neckLo >= medRng * 2.5) {
                    makeTrade('DOUBLE_TOP', 'SELL', Math.max(h1.price, h2.price, p1.high, b.high), 'READY_FOR_EXECUTION', '🔴 READY — DOUBLE TOP + LIQUIDITY REJECT');
                }
            }
        }

        // 2. Inverse H&S / Head & Shoulders Quasimodo
        if (!targetZone && bullTrend && bullConfirm && pl.length >= 3) {
            const rs = pl[pl.length - 1], hd = pl[pl.length - 2], ls = pl[pl.length - 3];
            if (closedIdx - rs.idx <= 5 && rs.idx - hd.idx >= 5 && hd.idx - ls.idx >= 5 && hd.price < ls.price - medRng * 0.4 && rs.price > hd.price + medRng * 0.4 && Math.abs(rs.price - ls.price) <= medRng * 1.2 && b.close > p1.high) {
                makeTrade('INV_HS_QM', 'BUY', Math.min(rs.price, p1.low, b.low), 'READY_FOR_EXECUTION', '🟢 READY — INV HEAD & SHOULDERS (QM) LONG');
            }
        }
        if (!targetZone && bearTrend && bearConfirm && ph.length >= 3) {
            const rs = ph[ph.length - 1], hd = ph[ph.length - 2], ls = ph[ph.length - 3];
            if (closedIdx - rs.idx <= 5 && rs.idx - hd.idx >= 5 && hd.idx - ls.idx >= 5 && hd.price > ls.price + medRng * 0.4 && rs.price < hd.price - medRng * 0.4 && Math.abs(rs.price - ls.price) <= medRng * 1.2 && b.close < p1.low) {
                makeTrade('HS_QM', 'SELL', Math.max(rs.price, p1.high, b.high), 'READY_FOR_EXECUTION', '🔴 READY — HEAD & SHOULDERS (QM) SHORT');
            }
        }

        // 3. Stop-Hunt SFP Sweep Reclaim
        if (!targetZone && bullTrend && bullConfirm && pl.length >= 1) {
            const p1R = Math.max(1e-9, p1.high - p1.low);
            const p1Lw = (Math.min(p1.open, p1.close) - p1.low) / p1R;
            for (let pi = pl.length - 1; pi >= 0; pi--) {
                const sw = pl[pi];
                if (closedIdx - sw.idx < 6 || closedIdx - sw.idx > 60) continue;
                if (p1.low < sw.price && p1.low >= sw.price - medRng * 1.2 && p1.close >= sw.price && p1Lw >= 0.28 && b.close > Math.max(p1.high, sw.price) && (avgVol <= 0 || b.volume >= avgVol * 1.25)) {
                    let intact = true;
                    for (let k = sw.idx + 1; k < closedIdx - 1; k++) if (candles15m[k].close < sw.price - medRng * 0.1) { intact = false; break; }
                    if (intact) {
                        makeTrade('SFP_SWEEP_LONG', 'BUY', p1.low, 'READY_FOR_EXECUTION', '🟢 READY — SFP STOP-HUNT SWEEP RECLAIM');
                        break;
                    }
                }
            }
        }
        if (!targetZone && bearTrend && bearConfirm && ph.length >= 1) {
            const p1R = Math.max(1e-9, p1.high - p1.low);
            const p1Uw = (p1.high - Math.max(p1.open, p1.close)) / p1R;
            for (let pi = ph.length - 1; pi >= 0; pi--) {
                const sw = ph[pi];
                if (closedIdx - sw.idx < 6 || closedIdx - sw.idx > 60) continue;
                if (p1.high > sw.price && p1.high <= sw.price + medRng * 1.2 && p1.close <= sw.price && p1Uw >= 0.28 && b.close < Math.min(p1.low, sw.price) && (avgVol <= 0 || b.volume >= avgVol * 1.25)) {
                    let intact = true;
                    for (let k = sw.idx + 1; k < closedIdx - 1; k++) if (candles15m[k].close > sw.price + medRng * 0.1) { intact = false; break; }
                    if (intact) {
                        makeTrade('SFP_SWEEP_SHORT', 'SELL', p1.high, 'READY_FOR_EXECUTION', '🔴 READY — SFP LIQUIDITY GRAB SHORT');
                        break;
                    }
                }
            }
        }

        // 4. Institutional Liquidity BOS
        if (!targetZone && bullTrend && bullConfirm && ph.length >= 1) {
            const h2 = ph[ph.length - 1];
            if (closedIdx - h2.idx >= 5 && closedIdx - h2.idx <= 30 && p1.close <= h2.price && b.close > h2.price + medRng * 0.1 && (avgVol <= 0 || b.volume >= avgVol * 1.25)) {
                let loRec = b.low;
                for (let k = Math.max(0, closedIdx - 6); k <= closedIdx; k++) loRec = Math.min(loRec, candles15m[k].low);
                makeTrade('LIQ_BOS_LONG', 'BUY', loRec, 'READY_FOR_EXECUTION', '🟢 READY — LIQUIDITY BOS BREAKOUT LONG');
            }
        }
        if (!targetZone && bearTrend && bearConfirm && pl.length >= 1) {
            const l2 = pl[pl.length - 1];
            if (closedIdx - l2.idx >= 5 && closedIdx - l2.idx <= 30 && p1.close >= l2.price && b.close < l2.price - medRng * 0.1 && (avgVol <= 0 || b.volume >= avgVol * 1.25)) {
                let hiRec = b.high;
                for (let k = Math.max(0, closedIdx - 6); k <= closedIdx; k++) hiRec = Math.max(hiRec, candles15m[k].high);
                makeTrade('LIQ_BOS_SHORT', 'SELL', hiRec, 'READY_FOR_EXECUTION', '🔴 READY — LIQUIDITY BOS BREAKDOWN SHORT');
            }
        }

        // Real-Time Forming Pattern Watchlist (when no bar-close signal yet)
        if (!targetZone && !inDeadZone) {
            if (bullTrend && pl.length >= 1 && ph.length >= 1) {
                const lastL = pl[pl.length - 1];
                const lastH = ph[ph.length - 1];
                if (currentPrice <= lastL.price + medRng * 1.1 && currentPrice >= lastL.price - medRng * 0.5) {
                    const watchE = parseFloat(lastL.price.toFixed(4));
                    const rd = Math.min(watchE * 0.022, Math.max(watchE * 0.015, medRng * 1.4));
                    setupStatus = 'WATCHING_PATTERN_LIQ';
                    setupStatusLabel = '👀 FORMING DOUBLE BOTTOM / SFP SUPPORT';
                    detectedPattern = 'FORMING_DOUBLE_BOTTOM_SFP';
                    targetZone = {
                        type: 'DOUBLE_BOTTOM_SFP_WATCH',
                        side: 'BUY',
                        strategyTag: 'PATTERN_LIQUIDITY_15M',
                        tradeCategory: '🎯 INTRADAY',
                        expectedDuration: '~2 to 10 Hours',
                        entryLimit: watchE,
                        sl: parseFloat((watchE - rd).toFixed(4)),
                        tp: parseFloat((watchE + rd * 3.0).toFixed(4)),
                        rr: 3.0,
                        distancePct: parseFloat((((watchE - currentPrice) / Math.max(1e-8, currentPrice)) * 100).toFixed(2))
                    };
                } else if (closedIdx - lastH.idx >= 3 && closedIdx - lastH.idx <= 28 && currentPrice <= lastH.price) {
                    const watchE = parseFloat((lastH.price + medRng * 0.1).toFixed(4));
                    const rd = Math.min(watchE * 0.022, Math.max(watchE * 0.015, medRng * 1.5));
                    setupStatus = 'WATCHING_PATTERN_LIQ';
                    setupStatusLabel = '👀 APPROACHING LIQ BOS BREAKOUT LEVEL';
                    detectedPattern = 'FORMING_LIQ_BOS_LONG';
                    targetZone = {
                        type: 'LIQ_BOS_WATCH_LONG',
                        side: 'BUY',
                        strategyTag: 'PATTERN_LIQUIDITY_15M',
                        tradeCategory: '🎯 INTRADAY',
                        expectedDuration: '~2 to 10 Hours',
                        entryLimit: watchE,
                        sl: parseFloat((watchE - rd).toFixed(4)),
                        tp: parseFloat((watchE + rd * 3.0).toFixed(4)),
                        rr: 3.0,
                        distancePct: parseFloat((((watchE - currentPrice) / Math.max(1e-8, currentPrice)) * 100).toFixed(2))
                    };
                }
            } else if (bearTrend && ph.length >= 1 && pl.length >= 1) {
                const lastH = ph[ph.length - 1];
                const lastL = pl[pl.length - 1];
                if (currentPrice >= lastH.price - medRng * 1.1 && currentPrice <= lastH.price + medRng * 0.5) {
                    const watchE = parseFloat(lastH.price.toFixed(4));
                    const rd = Math.min(watchE * 0.022, Math.max(watchE * 0.015, medRng * 1.4));
                    setupStatus = 'WATCHING_PATTERN_LIQ';
                    setupStatusLabel = '👀 FORMING DOUBLE TOP / SFP RESISTANCE';
                    detectedPattern = 'FORMING_DOUBLE_TOP_SFP';
                    targetZone = {
                        type: 'DOUBLE_TOP_SFP_WATCH',
                        side: 'SELL',
                        strategyTag: 'PATTERN_LIQUIDITY_15M',
                        tradeCategory: '🎯 INTRADAY',
                        expectedDuration: '~2 to 10 Hours',
                        entryLimit: watchE,
                        sl: parseFloat((watchE + rd).toFixed(4)),
                        tp: parseFloat((watchE - rd * 3.0).toFixed(4)),
                        rr: 3.0,
                        distancePct: parseFloat((((watchE - currentPrice) / Math.max(1e-8, currentPrice)) * 100).toFixed(2))
                    };
                } else if (closedIdx - lastL.idx >= 3 && closedIdx - lastL.idx <= 28 && currentPrice >= lastL.price) {
                    const watchE = parseFloat((lastL.price - medRng * 0.1).toFixed(4));
                    const rd = Math.min(watchE * 0.022, Math.max(watchE * 0.015, medRng * 1.5));
                    setupStatus = 'WATCHING_PATTERN_LIQ';
                    setupStatusLabel = '👀 APPROACHING LIQ BOS BREAKDOWN LEVEL';
                    detectedPattern = 'FORMING_LIQ_BOS_SHORT';
                    targetZone = {
                        type: 'LIQ_BOS_WATCH_SHORT',
                        side: 'SELL',
                        strategyTag: 'PATTERN_LIQUIDITY_15M',
                        tradeCategory: '🎯 INTRADAY',
                        expectedDuration: '~2 to 10 Hours',
                        entryLimit: watchE,
                        sl: parseFloat((watchE + rd).toFixed(4)),
                        tp: parseFloat((watchE - rd * 3.0).toFixed(4)),
                        rr: 3.0,
                        distancePct: parseFloat((((watchE - currentPrice) / Math.max(1e-8, currentPrice)) * 100).toFixed(2))
                    };
                }
            }
        }

        const pocTxt = vpBig ? `$${vpBig.poc.toFixed(2)}` : 'N/A';
        const deltaStr = `${dr >= 0 ? '+' : ''}${(dr * 100).toFixed(0)}%`;
        const simpleExplanation = inDeadZone
            ? 'Dead-zone pause (03:00-05:30 IST). Waiting for liquid session.'
            : targetZone && setupStatus === 'READY_FOR_EXECUTION'
                ? `Pattern+Liq 15M ${targetZone.type} (${targetZone.side}): Delta ${deltaStr} | 48H POC ${pocTxt} | Lock +0.5R @ 1:2 -> TP 1:3.`
                : `Pattern+Liq 15M (${bias}): ${detectedPattern} | ${ph.length} Swing Highs & ${pl.length} Swing Lows | 48H POC ${pocTxt} | Delta ${deltaStr}.`;

        const payload15M = {
            symbol: targetSymbol,
            activeStrategy: 'PATTERN_LIQUIDITY_15M',
            isAlertOnly: isForex,
            feedSource: isForex ? 'OANDA' : 'Delta Exchange India',
            spotReferencePrice: spotRef,
            timeframe: '15M',
            resolution: '15',
            livePrice: currentPrice,
            liveCandleOpen: liveCandle.open,
            candleClose: b.close,
            candleTime: new Date(b.time).toISOString(),
            trend: bias,
            trendConfluence: bias === 'BULLISH' ? 'BUY_ONLY' : bias === 'BEARISH' ? 'SELL_ONLY' : 'WAIT_ALIGNMENT',
            ema4h: parseFloat(mid192.toFixed(4)),
            ema200: vpBig ? parseFloat(vpBig.poc.toFixed(4)) : parseFloat(mid192.toFixed(4)),
            atr14: parseFloat(medRng.toFixed(4)),
            barDeltaRatio: parseFloat(dr.toFixed(3)),
            setupBuilt: setupStatus === 'READY_FOR_EXECUTION',
            setupStatus,
            setupStatusLabel,
            targetZone,
            tradeCategory: '🎯 INTRADAY',
            expectedDuration: '~2 to 10 Hours',
            simpleExplanation,
            analysisTime: new Date().toISOString()
        };

        return {
            symbol: targetSymbol,
            activeStrategy: 'PATTERN_LIQUIDITY_15M',
            livePrice: currentPrice,
            trend: bias,
            macro4hTrend: bias,
            scalp15m: payload15M,
            intraday1h: payload15M,
            swing4h: null,
            bestSetup: payload15M,
            analysisTime: new Date().toISOString()
        };
    }

    /**
     * Quantora Multi-TF Short-Term Trend Classifier (Zero lookahead: closed 9-bar Window Mid + recent 4v5 bar swings)
     */
    computeQuantoraTfTrend(candles15m, closedIdx, tfHours = 4) {
        const hTf = this.buildHigherTfSeries(candles15m, closedIdx, tfHours * 3600000);
        const hi = hTf.endMap[closedIdx];
        if (hi < 20) return 'NEUTRAL';
        let hHi = -Infinity, hLo = Infinity;
        for (let k = hi - 8; k <= hi; k++) {
            if (hTf.bars[k].high > hHi) hHi = hTf.bars[k].high;
            if (hTf.bars[k].low < hLo) hLo = hTf.bars[k].low;
        }
        let prevHi = -Infinity, prevLo = Infinity, recHi = -Infinity, recLo = Infinity;
        for (let k = hi - 9; k <= hi - 5; k++) {
            if (hTf.bars[k].high > prevHi) prevHi = hTf.bars[k].high;
            if (hTf.bars[k].low < prevLo) prevLo = hTf.bars[k].low;
        }
        for (let k = hi - 4; k <= hi; k++) {
            if (hTf.bars[k].high > recHi) recHi = hTf.bars[k].high;
            if (hTf.bars[k].low < recLo) recLo = hTf.bars[k].low;
        }
        const cl = hTf.bars[hi].close;
        const bull = cl > (hHi + hLo) / 2 && (recHi >= prevHi || recLo > prevLo);
        const bear = cl < (hHi + hLo) / 2 && (recLo <= prevLo || recHi < prevHi);
        return bull ? 'BULLISH' : bear ? 'BEARISH' : 'NEUTRAL';
    }

    computeQuantora4HTrend(candles15m, closedIdx) {
        return this.computeQuantoraTfTrend(candles15m, closedIdx, 4);
    }

    /**
     * Brad Goh BTC Correlation Filter (Cached 5 minutes):
     * Altcoins/Metals never Long if BTC 4H is strictly BEARISH, never Short if BTC 4H is strictly BULLISH.
     */
    async getBtc4hTrend() {
        const now = Date.now();
        if (this.btc4hTrendCache && (now - this.btc4hTrendCache.at) < 300000) {
            return this.btc4hTrendCache.trend;
        }
        try {
            const btc15 = await this.fetchDeltaCandles('BTCUSD', '15', 7);
            if (Array.isArray(btc15) && btc15.length >= 220) {
                const tr = this.computeQuantora4HTrend(btc15, btc15.length - 2);
                this.btc4hTrendCache = { trend: tr, at: now };
                return tr;
            }
        } catch (_) {}
        return this.btc4hTrendCache?.trend || 'NEUTRAL';
    }

    /**
     * Format clean human-readable name for each of Quantora's 3 internal sub-strategies
     */
    formatInternalStrategyName(patType) {
        const key = String(patType || '').toUpperCase();
        if (key === 'ICT_MSS_FVG' || key === 'ICT_FVG_WATCH') {
            return 'ICT Sweep → MSS + FVG';
        }
        if (key === 'SHARK_SWEEP' || key === 'SHARK_SWEEP_WATCH') {
            return 'Shark Liquidity Sweep';
        }
        return key || 'Quantora ICT + Shark 15M';
    }

    /**
     * Single Master Strategy: QUANTORA_ICT_SHARK_15M (Option E: Crypto Reclaim + 1H Fallback + PAXG Strict)
     * 100% Liquidity Sweep First Engine combining ICT Sweep -> MSS + FVG Retest & Shark Rejection/Reclaim Sweeps:
     * - Crypto (BTC/ETH/XRP): 4H Short-36H Trend with 1H Short-9H Fallback + Reclaim Shark (1-bar or 2-bar reclaim, >=38% wick or directional reclaim, >=0.85x vol) + ICT FVG (disp >=1.0x ATR)
     * - Gold/Silver (PAXG/XAU/XAG): Strict 4H Trend Only + Strict Single-Bar Wick Rejection (>=45% wick, >=1.1x vol, >=0.15x ATR sweep) + ICT FVG (disp >=1.1x ATR)
     * - Hard Portfolio Cap: Max 3 Executed Trades / Day (IST) + BTC Correlation Guard + Active Position Guard + Optional Dead-Zone Pause (default OFF)
     */
    async analyzeQuantoraLiqImbMultiTimeframe(targetSymbol = this.symbol, _strategyOverride = null) {
        const activeStrategyId = normalizeStrategyId(loadConfig().risk?.active_strategy);
        const normSym = String(targetSymbol || '').toUpperCase();
        const isBtc = normSym.startsWith('BTC');
        const isMetal = isGoldOrSilverAsset(normSym);
        const useBtcGuard = !isBtc && !isMetal;
        const optE = isMetal
            ? {
                  minSwingAge: 6,
                  sweepAtr: 0.15,
                  minWickIfGreen: 0.45,
                  minWickIfRed: 0.45,
                  allowBodyReclaim: false,
                  maxBodyAtr: 1.5,
                  sharkVol: 1.1,
                  allow2Bar: false,
                  ictDisp: 1.1,
                  fvgMinAtr: 0.15,
                  minDr: 0.25,
                  fallback1h: false,
                  strictEma: true,
                  minSlFloor: 0.0045
              }
            : {
                  minSwingAge: 4,
                  sweepAtr: 0.05,
                  minWickIfGreen: 0.38,
                  minWickIfRed: 0.42,
                  allowBodyReclaim: true,
                  maxBodyAtr: 1.6,
                  sharkVol: 0.85,
                  allow2Bar: true,
                  ictDisp: 1.0,
                  fvgMinAtr: 0.12,
                  minDr: 0.20,
                  fallback1h: true,
                  strictEma: false,
                  minSlFloor: 0.0075
              };

        const candles15m = await this.fetchDeltaCandles(targetSymbol, '15', 7);
        if (!Array.isArray(candles15m) || candles15m.length < 230) {
            return {
                symbol: targetSymbol,
                error: 'INSUFFICIENT_DATA',
                message: `Need 230+ 15M candles for Quantora ICT + Shark Strategy; got ${candles15m?.length || 0}`
            };
        }

        // Check active margin-blocked shadow signals against 15M high/low candles for accurate TP/SL win-rate
        this.reconcileShadowSignalsWithCandles(targetSymbol, candles15m);

        const closedIdx = candles15m.length - 2;
        const b = candles15m[closedIdx];
        const p1 = candles15m[closedIdx - 1];
        const liveCandle = candles15m[candles15m.length - 1];
        const wsTickPrice = this.livePrices ? this.livePrices.get(targetSymbol.toUpperCase()) : null;
        const currentPrice = (typeof wsTickPrice === 'number' && wsTickPrice > 0) ? wsTickPrice : liveCandle.close;
        const isForex = isForexAnalysisSymbol(targetSymbol);
        const spotRef = this.forexSpotPrices ? (this.forexSpotPrices.get(targetSymbol.toUpperCase()) || null) : null;

        const deadZoneEnabled = loadConfig().risk?.dead_zone_enabled === true; // Default OFF (24/7 active)
        const dIst = new Date(b.time + 19800000);
        const minsIst = dIst.getUTCHours() * 60 + dIst.getUTCMinutes();
        const inDeadZone = deadZoneEnabled && minsIst >= 180 && minsIst < 330; // 03:00-05:30 IST fakeout pause

        const atrs = this.computeATR(candles15m, 14);
        const ema20 = this.computeEMA(candles15m, 20);
        const ema50 = this.computeEMA(candles15m, 50);
        const currentAtr = atrs[closedIdx] || this.computeMedianCandleRange(candles15m, closedIdx, 20) || 1e-6;
        const vpBig = this.computeVolumeProfile(candles15m, closedIdx - 1, 192, 24);
        const dr = this.computeBarDeltaRatio(b);

        // Confirmed non-repainting (4,2) 15M Swing Highs / Lows (Liquidity Pools)
        const highs = [];
        const lows = [];
        for (let i = 4; i <= closedIdx - 2; i++) {
            let isH = true;
            let isL = true;
            for (let k = i - 4; k <= i + 2; k++) {
                if (k === i) continue;
                if (candles15m[k].high >= candles15m[i].high) isH = false;
                if (candles15m[k].low <= candles15m[i].low) isL = false;
            }
            if (isH) highs.push({ idx: i, confirmedAt: i + 2, price: candles15m[i].high, swept: false });
            if (isL) lows.push({ idx: i, confirmedAt: i + 2, price: candles15m[i].low, swept: false });
        }

        const activeHighs = [];
        const activeLows = [];
        let shPtr = 0;
        let slPtr = 0;
        let rBull = null;
        let rBear = null;
        const ictZones = [];
        let sharkBullClosed = null;
        let sharkBearClosed = null;

        const walkStart = Math.max(40, closedIdx - 260);
        for (let idx = 4; idx <= closedIdx; idx++) {
            while (shPtr < highs.length && highs[shPtr].confirmedAt <= idx) {
                activeHighs.push({ ...highs[shPtr++] });
                if (activeHighs.length > 24) activeHighs.shift();
            }
            while (slPtr < lows.length && lows[slPtr].confirmedAt <= idx) {
                activeLows.push({ ...lows[slPtr++] });
                if (activeLows.length > 24) activeLows.shift();
            }
            if (idx < walkStart) continue;

            const bar = candles15m[idx];
            const prev = candles15m[idx - 1];
            const atr = atrs[idx] || currentAtr;
            let av = 0;
            for (let k = Math.max(0, idx - 20); k < idx; k++) av += (candles15m[k].volume || 0);
            av /= 20;

            const rng = Math.max(1e-9, bar.high - bar.low);
            const lw = (Math.min(bar.open, bar.close) - bar.low) / rng;
            const uw = (bar.high - Math.max(bar.open, bar.close)) / rng;
            const body = Math.abs(bar.close - bar.open);
            let sBull = null;
            let sBear = null;

            // Sell-Side Liquidity Sweep
            for (let k = activeLows.length - 1; k >= 0; k--) {
                const sw = activeLows[k];
                if (idx - sw.idx > 96 || idx - sw.idx < optE.minSwingAge) continue;
                if (!sw.swept && bar.low < sw.price - atr * optE.sweepAtr) {
                    sw.swept = true;
                    const bullWickOrBody = bar.close > bar.open
                        ? (lw >= optE.minWickIfGreen || optE.allowBodyReclaim)
                        : (!optE.strictEma ? lw >= optE.minWickIfRed : false);
                    const metalGreenStrict = optE.strictEma ? (bar.close >= bar.open && lw >= optE.minWickIfGreen) : true;
                    if (bar.close > sw.price && bullWickOrBody && metalGreenStrict && body <= atr * optE.maxBodyAtr && (av <= 0 || (bar.volume || 0) >= av * optE.sharkVol)) {
                        sBull = { sweepLow: bar.low, sweptLvl: sw.price };
                    }
                    const pSH = activeHighs.filter(h => h.idx < idx && h.idx >= sw.idx - 20).slice(-1)[0] || activeHighs[activeHighs.length - 1];
                    if (pSH) rBull = { sweepLow: bar.low, sweepBar: idx, chochLevel: pSH.price, sweptLvl: sw.price };
                    break;
                }
            }
            if (optE.allow2Bar && !sBull && rBull && idx - rBull.sweepBar === 1 && bar.close > rBull.sweptLvl && bar.close > bar.open && bar.close > prev.close && (av <= 0 || (bar.volume || 0) >= av * optE.sharkVol)) {
                sBull = { sweepLow: Math.min(rBull.sweepLow, bar.low), sweptLvl: rBull.sweptLvl };
            }
            if (rBull) {
                if (idx - rBull.sweepBar > 12) rBull = null;
                else if (bar.low < rBull.sweepLow) rBull.sweepLow = bar.low;
            }

            // Buy-Side Liquidity Sweep
            for (let k = activeHighs.length - 1; k >= 0; k--) {
                const sw = activeHighs[k];
                if (idx - sw.idx > 96 || idx - sw.idx < optE.minSwingAge) continue;
                if (!sw.swept && bar.high > sw.price + atr * optE.sweepAtr) {
                    sw.swept = true;
                    const bearWickOrBody = bar.close < bar.open
                        ? (uw >= optE.minWickIfGreen || optE.allowBodyReclaim)
                        : (!optE.strictEma ? uw >= optE.minWickIfRed : false);
                    const metalRedStrict = optE.strictEma ? (bar.close <= bar.open && uw >= optE.minWickIfGreen) : true;
                    if (bar.close < sw.price && bearWickOrBody && metalRedStrict && body <= atr * optE.maxBodyAtr && (av <= 0 || (bar.volume || 0) >= av * optE.sharkVol)) {
                        sBear = { sweepHigh: bar.high, sweptLvl: sw.price };
                    }
                    const pSL = activeLows.filter(l => l.idx < idx && l.idx >= sw.idx - 20).slice(-1)[0] || activeLows[activeLows.length - 1];
                    if (pSL) rBear = { sweepHigh: bar.high, sweepBar: idx, chochLevel: pSL.price, sweptLvl: sw.price };
                    break;
                }
            }
            if (optE.allow2Bar && !sBear && rBear && idx - rBear.sweepBar === 1 && bar.close < rBear.sweptLvl && bar.close < bar.open && bar.close < prev.close && (av <= 0 || (bar.volume || 0) >= av * optE.sharkVol)) {
                sBear = { sweepHigh: Math.max(rBear.sweepHigh, bar.high), sweptLvl: rBear.sweptLvl };
            }
            if (rBear) {
                if (idx - rBear.sweepBar > 12) rBear = null;
                else if (bar.high > rBear.sweepHigh) rBear.sweepHigh = bar.high;
            }

            // ICT Step B: Sweep -> MSS/CHoCH Displacement + 15M FVG
            if (rBull && bar.close > rBull.chochLevel && bar.close > bar.open) {
                let fvg = null;
                let hasDisp = false;
                for (let m = Math.max(2, rBull.sweepBar); m <= idx; m++) {
                    const cm = candles15m[m];
                    if (cm.close > cm.open && (cm.close - cm.open) >= (atrs[m] || atr) * optE.ictDisp) hasDisp = true;
                    if (cm.low > candles15m[m - 2].high && (cm.low - candles15m[m - 2].high) >= atr * optE.fvgMinAtr) {
                        fvg = { top: cm.low, bot: candles15m[m - 2].high, mid: (cm.low + candles15m[m - 2].high) / 2 };
                    }
                }
                if (hasDisp && fvg) {
                    ictZones.push({ side: 'BUY', createdAt: idx, ...fvg, slAnchor: rBull.sweepLow, sweptLvl: rBull.sweptLvl, chochLevel: rBull.chochLevel, mitigated: false });
                }
                rBull = null;
            }
            if (rBear && bar.close < rBear.chochLevel && bar.close < bar.open) {
                let fvg = null;
                let hasDisp = false;
                for (let m = Math.max(2, rBear.sweepBar); m <= idx; m++) {
                    const cm = candles15m[m];
                    if (cm.open > cm.close && (cm.open - cm.close) >= (atrs[m] || atr) * optE.ictDisp) hasDisp = true;
                    if (cm.high < candles15m[m - 2].low && (candles15m[m - 2].low - cm.high) >= atr * optE.fvgMinAtr) {
                        fvg = { top: candles15m[m - 2].low, bot: cm.high, mid: (candles15m[m - 2].low + cm.high) / 2 };
                    }
                }
                if (hasDisp && fvg) {
                    ictZones.push({ side: 'SELL', createdAt: idx, ...fvg, slAnchor: rBear.sweepHigh, sweptLvl: rBear.sweptLvl, chochLevel: rBear.chochLevel, mitigated: false });
                }
                rBear = null;
            }

            if (idx === closedIdx) {
                sharkBullClosed = sBull;
                sharkBearClosed = sBear;
            } else {
                // Chronologically mitigate or invalidate prior ICT zones strictly before closedIdx
                for (const z of ictZones) {
                    if (!z.mitigated && idx > z.createdAt) {
                        if (z.side === 'BUY' && (bar.close < z.slAnchor || (bar.low <= z.mid && bar.close > prev.close && bar.close > bar.open))) {
                            z.mitigated = true;
                        }
                        if (z.side === 'SELL' && (bar.close > z.slAnchor || (bar.high >= z.mid && bar.close < prev.close && bar.close < bar.open))) {
                            z.mitigated = true;
                        }
                    }
                }
            }
        }

        const trend4h = this.computeQuantoraTfTrend(candles15m, closedIdx, 4);
        const trend1h = this.computeQuantoraTfTrend(candles15m, closedIdx, 1);
        const effectiveBias = trend4h !== 'NEUTRAL' ? trend4h : (optE.fallback1h ? trend1h : 'NEUTRAL');
        const biasSourceLabel = trend4h !== 'NEUTRAL' ? `4H ${trend4h}` : (optE.fallback1h && trend1h !== 'NEUTRAL' ? `1H ${trend1h}` : 'NEUTRAL');
        const btc4hTrend = useBtcGuard ? await this.getBtc4hTrend() : null;
        const btcAllowsLong = !useBtcGuard || btc4hTrend !== 'BEARISH';
        const btcAllowsShort = !useBtcGuard || btc4hTrend !== 'BULLISH';

        let avgVol = 0;
        for (let k = Math.max(0, closedIdx - 20); k < closedIdx; k++) avgVol += (candles15m[k].volume || 0);
        avgVol /= 20;

        const ictBullOk = !inDeadZone && b.close > b.open && dr >= optE.minDr && (avgVol <= 0 || (b.volume || 0) >= avgVol * 0.50);
        const ictBearOk = !inDeadZone && b.close < b.open && dr <= -optE.minDr && (avgVol <= 0 || (b.volume || 0) >= avgVol * 0.50);
        const emaBull = optE.strictEma
            ? (ema20[closedIdx] > ema50[closedIdx] && b.close > ema50[closedIdx])
            : (b.close > ema50[closedIdx] && ema20[closedIdx] >= ema50[closedIdx] * 0.995);
        const emaBear = optE.strictEma
            ? (ema20[closedIdx] < ema50[closedIdx] && b.close < ema50[closedIdx])
            : (b.close < ema50[closedIdx] && ema20[closedIdx] <= ema50[closedIdx] * 1.005);

        const istDayNow = this.getIstDayKey(Date.now());
        const dailyTradesToday = this.getTodayExecutedTradeCount(istDayNow);
        const dailyCapReached = !isForex && dailyTradesToday >= this.maxDailyTradesIst;

        let setupStatus = inDeadZone
            ? 'WAIT_DEAD_ZONE'
            : dailyCapReached
                ? 'DAILY_CAP_REACHED'
                : effectiveBias === 'NEUTRAL'
                    ? 'WAIT_4H_TREND'
                    : 'SCANNING_IMBALANCE_LIQ';
        let setupStatusLabel = inDeadZone
            ? '⏸️ DEAD-ZONE PAUSED (03:00–05:30 IST Fakeout Filter)'
            : dailyCapReached
                ? `🛑 DAILY CAP REACHED (${dailyTradesToday}/${this.maxDailyTradesIst} IST Executed Today)`
                : effectiveBias === 'NEUTRAL'
                    ? (optE.fallback1h ? '⏳ CHOP FILTER: 4H & 1H BOTH NEUTRAL' : '⏳ 4H CHOP FILTER: WAITING FOR HH/HL OR LH/LL TREND')
                    : (!btcAllowsLong && effectiveBias === 'BULLISH') || (!btcAllowsShort && effectiveBias === 'BEARISH')
                        ? `🛡️ BTC CORRELATION GUARD (BTC 4H ${btc4hTrend})`
                        : `🦈 SCANNING ICT + SHARK LIQUIDITY SWEEPS (${biasSourceLabel})`;
        let targetZone = null;

        const makeTrade = (patType, side, slLvl, status, label, overrideEntry = null, extraMeta = {}) => {
            const fill = overrideEntry !== null ? overrideEntry : b.close;
            const rawSl = side === 'BUY' ? slLvl - currentAtr * 0.6 : slLvl + currentAtr * 0.6;
            const dist = side === 'BUY' ? fill - rawSl : rawSl - fill;
            const rd = Math.min(fill * 0.022, Math.max(fill * optE.minSlFloor, dist));
            const sl = parseFloat((side === 'BUY' ? fill - rd : fill + rd).toFixed(4));
            const tp = parseFloat((side === 'BUY' ? fill + rd * 2.0 : fill - rd * 2.0).toFixed(4));
            const actualRisk = Math.abs(fill - sl);
            const actualReward = Math.abs(tp - fill);
            if (!(actualRisk > 0) || (actualReward / actualRisk) < 1.99) return;
            const subStrategyName = this.formatInternalStrategyName(patType);
            setupStatus = status;
            setupStatusLabel = label;
            targetZone = {
                type: patType,
                internalStrategy: patType,
                internalStrategyName: subStrategyName,
                side,
                strategyTag: activeStrategyId,
                tradeCategory: `🎯 INTRADAY • ${subStrategyName}`,
                expectedDuration: '~2 to 12 Hours',
                entryLimit: parseFloat(fill.toFixed(4)),
                sl,
                tp,
                rrrNum: 2.0,
                rrrLabel: '1:2.0',
                rr: 2.0,
                distancePct: parseFloat((((fill - currentPrice) / Math.max(1e-8, currentPrice)) * 100).toFixed(2)),
                poc: vpBig ? parseFloat(vpBig.poc.toFixed(4)) : null,
                ...extraMeta
            };
        };

        // LEG B (Priority 1): ICT Liquidity Sweep -> MSS Displacement -> 15M FVG Retest + Reversal Close
        if (!inDeadZone && !dailyCapReached) {
            for (let zi = ictZones.length - 1; zi >= 0; zi--) {
                const z = ictZones[zi];
                if (z.mitigated || closedIdx <= z.createdAt || closedIdx - z.createdAt > 48) continue;
                if (z.side === 'BUY' && effectiveBias === 'BULLISH' && btcAllowsLong && ictBullOk && Math.min(b.low, p1.low) <= z.top && b.close >= z.bot && b.close > p1.close) {
                    makeTrade('ICT_MSS_FVG', 'BUY', Math.min(z.slAnchor, b.low), 'READY_FOR_EXECUTION', `🟢 READY — ICT SWEEP → MSS FVG LONG (${biasSourceLabel})`, null, { sweptLevel: z.sweptLvl, chochLevel: z.chochLevel });
                    break;
                }
                if (z.side === 'SELL' && effectiveBias === 'BEARISH' && btcAllowsShort && ictBearOk && Math.max(b.high, p1.high) >= z.bot && b.close <= z.top && b.close < p1.close) {
                    makeTrade('ICT_MSS_FVG', 'SELL', Math.max(z.slAnchor, b.high), 'READY_FOR_EXECUTION', `🔴 READY — ICT SWEEP → MSS FVG SHORT (${biasSourceLabel})`, null, { sweptLevel: z.sweptLvl, chochLevel: z.chochLevel });
                    break;
                }
            }
        }

        // LEG A (Priority 2): Shark Institutional Sweep (Crypto Reclaim/2-Bar + 1H Fallback; Metals Strict 4H Rejection)
        if (!targetZone && !inDeadZone && !dailyCapReached) {
            if (sharkBullClosed && effectiveBias === 'BULLISH' && emaBull && btcAllowsLong) {
                makeTrade('SHARK_SWEEP', 'BUY', sharkBullClosed.sweepLow, 'READY_FOR_EXECUTION', `🟢 READY — SHARK LIQUIDITY SWEEP LONG (${biasSourceLabel})`, null, { sweptLevel: sharkBullClosed.sweptLvl });
            } else if (sharkBearClosed && effectiveBias === 'BEARISH' && emaBear && btcAllowsShort) {
                makeTrade('SHARK_SWEEP', 'SELL', sharkBearClosed.sweepHigh, 'READY_FOR_EXECUTION', `🔴 READY — SHARK LIQUIDITY SWEEP SHORT (${biasSourceLabel})`, null, { sweptLevel: sharkBearClosed.sweptLvl });
            }
        }

        // WATCHING: Nearest aligned ICT Sweep->MSS FVG zone OR upcoming Shark Liquidity Pool
        if (!targetZone && !inDeadZone && !dailyCapReached) {
            const bullIctW = (effectiveBias === 'BULLISH' && btcAllowsLong)
                ? [...ictZones].reverse().find(z => !z.mitigated && z.side === 'BUY' && closedIdx - z.createdAt <= 48 && currentPrice >= z.slAnchor)
                : null;
            const bearIctW = (effectiveBias === 'BEARISH' && btcAllowsShort)
                ? [...ictZones].reverse().find(z => !z.mitigated && z.side === 'SELL' && closedIdx - z.createdAt <= 48 && currentPrice <= z.slAnchor)
                : null;
            const poolLowW = (effectiveBias === 'BULLISH' && btcAllowsLong)
                ? [...activeLows].reverse().find(sw => !sw.swept && closedIdx - sw.idx >= optE.minSwingAge && closedIdx - sw.idx <= 96 && sw.price < currentPrice)
                : null;
            const poolHighW = (effectiveBias === 'BEARISH' && btcAllowsShort)
                ? [...activeHighs].reverse().find(sw => !sw.swept && closedIdx - sw.idx >= optE.minSwingAge && closedIdx - sw.idx <= 96 && sw.price > currentPrice)
                : null;

            if (bullIctW) {
                makeTrade('ICT_FVG_WATCH', 'BUY', bullIctW.slAnchor, 'WATCHING_QUANTORA_SETUP', '👀 WATCHING ICT SWEEP → MSS FVG ZONE', bullIctW.mid);
            } else if (bearIctW) {
                makeTrade('ICT_FVG_WATCH', 'SELL', bearIctW.slAnchor, 'WATCHING_QUANTORA_SETUP', '👀 WATCHING ICT SWEEP → MSS FVG ZONE', bearIctW.mid);
            } else if (poolLowW) {
                makeTrade('SHARK_SWEEP_WATCH', 'BUY', poolLowW.price - currentAtr * 0.35, 'WATCHING_QUANTORA_SETUP', '🦈 WATCHING SELL-SIDE LIQ POOL SWEEP', poolLowW.price);
            } else if (poolHighW) {
                makeTrade('SHARK_SWEEP_WATCH', 'SELL', poolHighW.price + currentAtr * 0.35, 'WATCHING_QUANTORA_SETUP', '🦈 WATCHING BUY-SIDE LIQ POOL SWEEP', poolHighW.price);
            }
        }

        const pocTxt = vpBig ? `$${vpBig.poc.toFixed(2)}` : 'N/A';
        const deltaStr = `${dr >= 0 ? '+' : ''}${(dr * 100).toFixed(0)}%`;
        const corrCtx = isMetal ? 'Gold/Silver Strict 4H' : isBtc ? 'BTC Primary' : `BTC:${btc4hTrend}`;
        const activeIctBull = ictZones.filter(z => !z.mitigated && z.side === 'BUY' && closedIdx - z.createdAt <= 48).length;
        const activeIctBear = ictZones.filter(z => !z.mitigated && z.side === 'SELL' && closedIdx - z.createdAt <= 48).length;
        const capTxt = isForex ? 'Alert-Only' : `Cap ${dailyTradesToday}/${this.maxDailyTradesIst} IST`;
        const simpleExplanation = inDeadZone
            ? 'Dead-zone pause (03:00-05:30 IST). Waiting for liquid session.'
            : dailyCapReached
                ? `Daily limit reached (${dailyTradesToday}/${this.maxDailyTradesIst} trades executed today IST). Resumes next IST day.`
                : targetZone && setupStatus === 'READY_FOR_EXECUTION'
                    ? `Quantora [${targetZone.internalStrategyName}] (${targetZone.side}): ${biasSourceLabel} | ${corrCtx} | ${capTxt} | Delta ${deltaStr} | SL/TP 1:2.0 (if >1 lot: 50%@1:2 -> 1:3.5).`
                    : `Quantora [Option E • ICT+Shark] (${biasSourceLabel} | ${corrCtx} | ${capTxt}): ${activeIctBull} Bull & ${activeIctBear} Bear ICT FVGs | ${activeLows.filter(x => !x.swept).length}L/${activeHighs.filter(x => !x.swept).length}H Pools | 48H POC ${pocTxt} | Delta ${deltaStr}.`;

        const payload15M = {
            symbol: targetSymbol,
            activeStrategy: activeStrategyId,
            isAlertOnly: isForex,
            feedSource: isForex ? 'OANDA' : 'Delta Exchange India',
            spotReferencePrice: spotRef,
            timeframe: '15M',
            resolution: '15',
            livePrice: currentPrice,
            liveCandleOpen: liveCandle.open,
            candleClose: b.close,
            candleTime: new Date(b.time).toISOString(),
            trend: effectiveBias,
            macro4hTrend: trend4h,
            trend1h,
            trendConfluence: effectiveBias === 'BULLISH' ? 'BUY_ONLY' : effectiveBias === 'BEARISH' ? 'SELL_ONLY' : 'WAIT_ALIGNMENT',
            ema4h: vpBig ? parseFloat(vpBig.poc.toFixed(4)) : parseFloat(b.close.toFixed(4)),
            ema200: vpBig ? parseFloat(vpBig.poc.toFixed(4)) : parseFloat(b.close.toFixed(4)),
            atr14: parseFloat(currentAtr.toFixed(4)),
            barDeltaRatio: parseFloat(dr.toFixed(3)),
            setupBuilt: setupStatus === 'READY_FOR_EXECUTION',
            setupStatus,
            setupStatusLabel,
            targetZone,
            tradeCategory: '🎯 INTRADAY',
            expectedDuration: '~2 to 12 Hours',
            simpleExplanation,
            analysisTime: new Date().toISOString()
        };

        return {
            symbol: targetSymbol,
            activeStrategy: activeStrategyId,
            livePrice: currentPrice,
            trend: effectiveBias,
            macro4hTrend: trend4h,
            trend1h,
            scalp15m: payload15M,
            intraday1h: payload15M,
            swing4h: null,
            bestSetup: payload15M,
            analysisTime: new Date().toISOString()
        };
    }

    /**
     * Strategy #2: QUANTORA_MATH_1H_15M (C13 — Pure Indicator-Free Mathematical MTF Engine)
     * Zero Indicators (No EMA/RSI/MACD/ATR):
     * 1. 1H Pure (4,2) HH+HL / LH+LL Swing Structure
     * 2. 15M Liquidity Sweep -> Market Structure Shift (MSS/CHoCH) + Displacement FVG
     * 3. 50% FVG Equilibrium Limit Entry with MedR(20) SL Buffer (min 0.70% Crypto / 0.45% Gold) & 1:2.0 R:R
     */
    async analyzePureMath1h15m(targetSymbol = this.symbol) {
        const activeStrategyId = 'QUANTORA_MATH_1H_15M';
        const normSym = String(targetSymbol || '').toUpperCase();
        const isMetal = isGoldOrSilverAsset(normSym);
        const minSlFloor = isMetal ? 0.0045 : 0.007;

        const candles15m = await this.fetchDeltaCandles(targetSymbol, '15', 10);
        if (!Array.isArray(candles15m) || candles15m.length < 230) {
            return {
                symbol: targetSymbol,
                error: 'INSUFFICIENT_DATA',
                message: `Need 230+ 15M candles for Pure-Math 1H->15M Strategy; got ${candles15m?.length || 0}`
            };
        }

        this.reconcileShadowSignalsWithCandles(targetSymbol, candles15m);

        const closedIdx = candles15m.length - 2;
        const b = candles15m[closedIdx];
        const liveCandle = candles15m[candles15m.length - 1];
        const wsTickPrice = this.livePrices ? this.livePrices.get(normSym) : null;
        const currentPrice = (typeof wsTickPrice === 'number' && wsTickPrice > 0) ? wsTickPrice : liveCandle.close;
        const isForex = isForexAnalysisSymbol(targetSymbol);
        const spotRef = this.forexSpotPrices ? (this.forexSpotPrices.get(normSym) || null) : null;

        const deadZoneEnabled = loadConfig().risk?.dead_zone_enabled === true;
        const dIst = new Date(b.time + 19800000);
        const minsIst = dIst.getUTCHours() * 60 + dIst.getUTCMinutes();
        const inDeadZone = deadZoneEnabled && minsIst >= 180 && minsIst < 330;

        // 1. Causal 1H Strict Swing Structure (HH+HL vs LH+LL, zero indicators)
        const htf1h = this.buildHigherTfSeries(candles15m, closedIdx, 3600000);
        const h1Idx = htf1h.endMap[closedIdx];
        let strict1hTrend = 'NEUTRAL';
        if (h1Idx >= 12) {
            const hBars = htf1h.bars;
            const swH = [];
            const swL = [];
            for (let i = 4; i <= h1Idx - 2; i++) {
                let isH = true;
                let isL = true;
                for (let k = i - 4; k <= i + 2; k++) {
                    if (k === i) continue;
                    if (hBars[k].high >= hBars[i].high) isH = false;
                    if (hBars[k].low <= hBars[i].low) isL = false;
                }
                if (isH) swH.push(hBars[i].high);
                if (isL) swL.push(hBars[i].low);
            }
            if (swH.length >= 2 && swL.length >= 2) {
                const h2 = swH[swH.length - 1];
                const h1 = swH[swH.length - 2];
                const l2 = swL[swL.length - 1];
                const l1 = swL[swL.length - 2];
                const c1h = hBars[h1Idx].close;
                if (h2 > h1 && l2 > l1 && c1h > l2) strict1hTrend = 'BULLISH';
                else if (h2 < h1 && l2 < l1 && c1h < h2) strict1hTrend = 'BEARISH';
            }
        }

        // 2. Causal 15M Swings -> Sweep -> MSS/CHoCH Break + FVG Detection (pure MedR geometry)
        const medRange = this.computeMedianCandleRange(candles15m, closedIdx + 1, 20) || Math.max(1e-6, b.high - b.low);
        const highs = [];
        const lows = [];
        for (let i = 4; i <= closedIdx - 2; i++) {
            let isH = true;
            let isL = true;
            for (let k = i - 4; k <= i + 2; k++) {
                if (k === i) continue;
                if (candles15m[k].high >= candles15m[i].high) isH = false;
                if (candles15m[k].low <= candles15m[i].low) isL = false;
            }
            if (isH) highs.push({ idx: i, confirmedAt: i + 2, price: candles15m[i].high, swept: false });
            if (isL) lows.push({ idx: i, confirmedAt: i + 2, price: candles15m[i].low, swept: false });
        }

        const activeHighs = [];
        const activeLows = [];
        let shPtr = 0;
        let slPtr = 0;
        let rBull = null;
        let rBear = null;
        const mssZones = [];

        const walkStart = Math.max(40, closedIdx - 280);
        for (let idx = 4; idx <= closedIdx; idx++) {
            while (shPtr < highs.length && highs[shPtr].confirmedAt <= idx) {
                activeHighs.push({ ...highs[shPtr++] });
                if (activeHighs.length > 24) activeHighs.shift();
            }
            while (slPtr < lows.length && lows[slPtr].confirmedAt <= idx) {
                activeLows.push({ ...lows[slPtr++] });
                if (activeLows.length > 24) activeLows.shift();
            }
            if (idx < walkStart) continue;

            const bar = candles15m[idx];
            const med = this.computeMedianCandleRange(candles15m, idx + 1, 20) || medRange;

            for (let k = activeLows.length - 1; k >= 0; k--) {
                const sw = activeLows[k];
                if (idx - sw.idx > 96 || idx - sw.idx < 4) continue;
                if (!sw.swept && bar.low < sw.price - med * 0.08) {
                    sw.swept = true;
                    const oppH = activeHighs.filter(h => h.idx < idx && h.idx >= sw.idx - 20).slice(-1)[0] || activeHighs[activeHighs.length - 1];
                    if (oppH) rBull = { sweepBar: idx, sweepLow: bar.low, choch: oppH.price, sweptLvl: sw.price };
                    break;
                }
            }
            if (rBull) {
                if (idx - rBull.sweepBar > 14) rBull = null;
                else if (bar.low < rBull.sweepLow) rBull.sweepLow = bar.low;
            }

            for (let k = activeHighs.length - 1; k >= 0; k--) {
                const sw = activeHighs[k];
                if (idx - sw.idx > 96 || idx - sw.idx < 4) continue;
                if (!sw.swept && bar.high > sw.price + med * 0.08) {
                    sw.swept = true;
                    const oppL = activeLows.filter(l => l.idx < idx && l.idx >= sw.idx - 20).slice(-1)[0] || activeLows[activeLows.length - 1];
                    if (oppL) rBear = { sweepBar: idx, sweepHigh: bar.high, choch: oppL.price, sweptLvl: sw.price };
                    break;
                }
            }
            if (rBear) {
                if (idx - rBear.sweepBar > 14) rBear = null;
                else if (bar.high > rBear.sweepHigh) rBear.sweepHigh = bar.high;
            }

            if (rBull && bar.close > rBull.choch && bar.close > bar.open) {
                let fvg = null;
                for (let m = Math.max(2, rBull.sweepBar); m <= idx; m++) {
                    const cm = candles15m[m];
                    const p2 = candles15m[m - 2];
                    if (cm.low > p2.high && cm.low - p2.high >= med * 0.15) {
                        fvg = { top: cm.low, bot: p2.high, mid: (cm.low + p2.high) / 2 };
                    }
                }
                if (fvg) {
                    mssZones.push({ side: 'BUY', createdAt: idx, ...fvg, slAnchor: rBull.sweepLow, sweptLvl: rBull.sweptLvl, chochLevel: rBull.choch, mitigated: false, tappedOnClosedBar: false });
                }
                rBull = null;
            }

            if (rBear && bar.close < rBear.choch && bar.close < bar.open) {
                let fvg = null;
                for (let m = Math.max(2, rBear.sweepBar); m <= idx; m++) {
                    const cm = candles15m[m];
                    const p2 = candles15m[m - 2];
                    if (cm.high < p2.low && p2.low - cm.high >= med * 0.15) {
                        fvg = { top: p2.low, bot: cm.high, mid: (p2.low + cm.high) / 2 };
                    }
                }
                if (fvg) {
                    mssZones.push({ side: 'SELL', createdAt: idx, ...fvg, slAnchor: rBear.sweepHigh, sweptLvl: rBear.sweptLvl, chochLevel: rBear.choch, mitigated: false, tappedOnClosedBar: false });
                }
                rBear = null;
            }

            for (const z of mssZones) {
                if (z.mitigated || idx <= z.createdAt) continue;
                if (z.side === 'BUY') {
                    if (bar.close < z.slAnchor) z.mitigated = true;
                    else if (idx < closedIdx && bar.low <= z.mid) z.mitigated = true;
                    else if (idx === closedIdx && bar.low <= z.mid && bar.close >= z.slAnchor) z.tappedOnClosedBar = true;
                } else {
                    if (bar.close > z.slAnchor) z.mitigated = true;
                    else if (idx < closedIdx && bar.high >= z.mid) z.mitigated = true;
                    else if (idx === closedIdx && bar.high >= z.mid && bar.close <= z.slAnchor) z.tappedOnClosedBar = true;
                }
            }
        }

        let setupStatus = inDeadZone
            ? 'WAIT_DEAD_ZONE'
            : strict1hTrend === 'NEUTRAL'
                ? 'WAIT_1H_STRUCTURE'
                : 'SCANNING_MSS_FVG_50';
        let setupStatusLabel = inDeadZone
            ? '⏸️ DEAD-ZONE PAUSED (03:00–05:30 IST Fakeout Filter)'
            : strict1hTrend === 'NEUTRAL'
                ? '⏳ 1H PURE STRUCTURE NEUTRAL (Awaiting Confirmed HH+HL or LH+LL)'
                : `📐 PURE-MATH SCANNING 15M SWEEP → MSS + 50% FVG (1H ${strict1hTrend})`;
        let targetZone = null;

        const buildMathTrade = (z, status, label) => {
            const fill = z.mid;
            const rawDist = z.side === 'BUY'
                ? fill - (Math.min(z.slAnchor, b.low) - medRange * 0.4)
                : (Math.max(z.slAnchor, b.high) + medRange * 0.4) - fill;
            const dist = Math.min(fill * 0.025, Math.max(fill * minSlFloor, rawDist));
            const slVal = parseFloat((z.side === 'BUY' ? fill - dist : fill + dist).toFixed(4));
            const tpVal = parseFloat((z.side === 'BUY' ? fill + dist * 2.0 : fill - dist * 2.0).toFixed(4));
            const actualRisk = Math.abs(fill - slVal);
            const actualReward = Math.abs(tpVal - fill);
            if (!(actualRisk > 0) || (actualReward / actualRisk) < 1.99) return;
            const distUsd = parseFloat((fill - currentPrice).toFixed(4));
            const distPct = parseFloat(((distUsd / Math.max(1e-8, currentPrice)) * 100).toFixed(2));
            setupStatus = status;
            setupStatusLabel = label;
            targetZone = {
                type: status === 'READY_FOR_EXECUTION' ? 'PURE_MATH_MSS_FVG' : 'PURE_MATH_FVG_WATCH',
                internalStrategy: 'PURE_MATH_MSS_FVG',
                internalStrategyName: 'Pure-Math 1H→15M MSS + 50% FVG',
                side: z.side,
                top: parseFloat(z.top.toFixed(4)),
                bottom: parseFloat(z.bot.toFixed(4)),
                strategyTag: activeStrategyId,
                tradeCategory: '🎯 INTRADAY • Pure-Math 1H→15M',
                expectedDuration: '~2 to 10 Hours',
                timeframe: '15M',
                entryLimit: parseFloat(fill.toFixed(4)),
                sl: slVal,
                tp: tpVal,
                riskDist: parseFloat(actualRisk.toFixed(4)),
                rewardDist: parseFloat(actualReward.toFixed(4)),
                riskPct: parseFloat(((actualRisk / fill) * 100).toFixed(2)),
                rr: 2.0,
                rrr: '1:2',
                sweptLevel: z.sweptLvl,
                chochLevel: z.chochLevel,
                time: candles15m[z.createdAt]?.time || b.time,
                createdIdx: z.createdAt,
                distanceUsd: distUsd,
                distancePct: distPct
            };
        };

        if (!inDeadZone && strict1hTrend !== 'NEUTRAL') {
            for (let zi = mssZones.length - 1; zi >= 0; zi--) {
                const z = mssZones[zi];
                if (z.mitigated || (closedIdx - z.createdAt) > 48) continue;
                const liveLowHit = Math.min(liveCandle.low, currentPrice) <= z.mid && liveCandle.low >= z.slAnchor && currentPrice >= z.slAnchor;
                const liveHighHit = Math.max(liveCandle.high, currentPrice) >= z.mid && liveCandle.high <= z.slAnchor && currentPrice <= z.slAnchor;
                if (z.side === 'BUY' && strict1hTrend === 'BULLISH' && (z.tappedOnClosedBar || liveLowHit)) {
                    buildMathTrade(z, 'READY_FOR_EXECUTION', '🟢 READY — PURE-MATH 15M SWEEP → MSS 50% FVG LONG (1H BULLISH)');
                    break;
                }
                if (z.side === 'SELL' && strict1hTrend === 'BEARISH' && (z.tappedOnClosedBar || liveHighHit)) {
                    buildMathTrade(z, 'READY_FOR_EXECUTION', '🔴 READY — PURE-MATH 15M SWEEP → MSS 50% FVG SHORT (1H BEARISH)');
                    break;
                }
            }
            if (!targetZone) {
                const watchZ = [...mssZones].reverse().find(z =>
                    !z.mitigated &&
                    (closedIdx - z.createdAt) <= 48 &&
                    ((z.side === 'BUY' && strict1hTrend === 'BULLISH' && currentPrice >= z.slAnchor) ||
                     (z.side === 'SELL' && strict1hTrend === 'BEARISH' && currentPrice <= z.slAnchor))
                );
                if (watchZ) {
                    buildMathTrade(watchZ, 'WATCHING_QUANTORA_SETUP', `👀 WATCHING 50% MSS FVG LIMIT ZONE ($${watchZ.mid.toFixed(4)})`);
                }
            }
        }

        const activeBullCount = mssZones.filter(z => !z.mitigated && z.side === 'BUY' && (closedIdx - z.createdAt) <= 48).length;
        const activeBearCount = mssZones.filter(z => !z.mitigated && z.side === 'SELL' && (closedIdx - z.createdAt) <= 48).length;
        const simpleExplanation = inDeadZone
            ? 'Dead-zone pause (03:00-05:30 IST). Waiting for liquid session.'
            : (targetZone && setupStatus === 'READY_FOR_EXECUTION')
                ? `Pure-Math C13 (${targetZone.side}): 1H Strict ${strict1hTrend} | 15M Sweep → MSS + 50% FVG Fill @ $${targetZone.entryLimit} | 0 Indicators | SL/TP 1:2.0.`
                : `Pure-Math 1H→15M C13 (1H ${strict1hTrend} | 0 Indicators): ${activeBullCount} Bull & ${activeBearCount} Bear MSS FVGs | MedR(20) $${medRange.toFixed(4)}.`;

        const payload15M = {
            symbol: targetSymbol,
            activeStrategy: activeStrategyId,
            isAlertOnly: isForex,
            feedSource: isForex ? 'OANDA' : 'Delta Exchange India',
            spotReferencePrice: spotRef,
            timeframe: '15M',
            resolution: '15',
            livePrice: currentPrice,
            liveCandleOpen: liveCandle.open,
            candleClose: b.close,
            candleTime: new Date(b.time).toISOString(),
            trend: strict1hTrend,
            trendConfluence: strict1hTrend === 'BULLISH' ? 'BUY_ONLY' : (strict1hTrend === 'BEARISH' ? 'SELL_ONLY' : 'WAIT_ALIGNMENT'),
            ema4h: parseFloat(b.close.toFixed(4)),
            ema200: parseFloat(b.close.toFixed(4)),
            atr14: parseFloat(medRange.toFixed(4)),
            setupBuilt: setupStatus === 'READY_FOR_EXECUTION',
            setupStatus,
            setupStatusLabel,
            targetZone,
            tradeCategory: '🎯 INTRADAY',
            expectedDuration: '~2 to 10 Hours',
            simpleExplanation,
            analysisTime: new Date().toISOString()
        };

        return {
            symbol: targetSymbol,
            activeStrategy: activeStrategyId,
            isAlertOnly: isForex,
            feedSource: isForex ? 'OANDA' : 'Delta Exchange India',
            spotReferencePrice: spotRef,
            livePrice: currentPrice,
            trend: strict1hTrend,
            macro4hTrend: strict1hTrend,
            trend1h: strict1hTrend,
            scalp15m: payload15M,
            intraday1h: payload15M,
            swing4h: null,
            bestSetup: payload15M,
            analysisTime: new Date().toISOString()
        };
    }

    /**
     * Strategy #3: QUANTORA_SD_MQL5_15M (MQL5 Supply & Demand Normal 1:3 Strategy - S8 Tuned)
     * 1. Zones: Origin + 1.5x ATR Displacement (1..6 bars) + FVG + BOS + Flip zone detection
     * 2. Structure: (3,3) Swing High/Low alignment
     * 3. Execution: London/NY Session (08:00-21:00 UTC), Fresh Only, Falling-Knife Guard (1.8x ATR), ENTRY_NORMAL, SL buffer >= 0.40%, 1:3.0 TP w/ OppZone cap (>= 1:2.0)
     */
    async analyzeSupplyDemandMql5(targetSymbol = this.symbol) {
        const activeStrategyId = 'QUANTORA_SD_MQL5_15M';
        const normSym = String(targetSymbol || '').toUpperCase();
        const candles15m = await this.fetchDeltaCandles(targetSymbol, '15', 7);
        if (!Array.isArray(candles15m) || candles15m.length < 180) {
            return {
                symbol: targetSymbol,
                error: 'INSUFFICIENT_DATA',
                message: `Need 180+ 15M candles for MQL5 Supply & Demand Strategy; got ${candles15m?.length || 0}`
            };
        }

        this.reconcileShadowSignalsWithCandles(targetSymbol, candles15m);

        const closedIdx = candles15m.length - 2;
        const b = candles15m[closedIdx];
        const liveCandle = candles15m[candles15m.length - 1];
        const wsTickPrice = this.livePrices ? this.livePrices.get(normSym) : null;
        const currentPrice = (typeof wsTickPrice === 'number' && wsTickPrice > 0) ? wsTickPrice : liveCandle.close;
        const isForex = isForexAnalysisSymbol(targetSymbol);
        const spotRef = this.forexSpotPrices ? (this.forexSpotPrices.get(normSym) || null) : null;

        const deadZoneEnabled = loadConfig().risk?.dead_zone_enabled === true;
        const dIst = new Date(b.time + 19800000);
        const minsIst = dIst.getUTCHours() * 60 + dIst.getUTCMinutes();
        const inDeadZone = deadZoneEnabled && minsIst >= 180 && minsIst < 330;

        const hrUtc = new Date(b.time).getUTCHours();
        const inSession = hrUtc >= 8 && hrUtc < 21;

        const atrs = this.computeATR(candles15m, 14);
        const currentAtr = atrs[closedIdx] || Math.max(1e-6, b.high - b.low);

        const allSwings = [];
        for (let s = 3; s <= closedIdx - 3; s++) {
            const hS = candles15m[s].high;
            const lS = candles15m[s].low;
            let isH = true;
            let isL = true;
            for (let k = 1; k <= 3; k++) {
                if (candles15m[s - k].high >= hS) isH = false;
                if (candles15m[s - k].low <= lS) isL = false;
                if (candles15m[s + k].high > hS) isH = false;
                if (candles15m[s + k].low < lS) isL = false;
            }
            if (isH) allSwings.push({ idx: s, confirmedAt: s + 3, time: candles15m[s].time, price: hS, isHigh: true });
            if (isL) allSwings.push({ idx: s, confirmedAt: s + 3, time: candles15m[s].time, price: lS, isHigh: false });
        }
        allSwings.sort((a, b2) => a.confirmedAt - b2.confirmedAt || a.idx - b2.idx);

        let swPtr = 0;
        const visibleSwings = [];
        const zones = [];
        let nextZoneId = 1;
        let currentTrend = 'NEUTRAL';

        const hasFvgInLeg = (originIdx, endIdx, isDemand) => {
            for (let i = endIdx; i >= originIdx + 2; i--) {
                if (isDemand && candles15m[i].low > candles15m[i - 2].high) return true;
                if (!isDemand && candles15m[i].high < candles15m[i - 2].low) return true;
            }
            return false;
        };

        for (let i = 40; i <= closedIdx; i++) {
            while (swPtr < allSwings.length && allSwings[swPtr].confirmedAt <= i) {
                visibleSwings.push(allSwings[swPtr++]);
                if (visibleSwings.length > 60) visibleSwings.shift();
            }

            let lastSH = 0, prevSH = 0, lastSL = 0, prevSL = 0, shC = 0, slC = 0;
            for (let k = visibleSwings.length - 1; k >= 0; k--) {
                const sw = visibleSwings[k];
                if (sw.isHigh && shC < 2) {
                    if (shC === 0) lastSH = sw.price; else prevSH = sw.price;
                    shC++;
                } else if (!sw.isHigh && slC < 2) {
                    if (slC === 0) lastSL = sw.price; else prevSL = sw.price;
                    slC++;
                }
                if (shC === 2 && slC === 2) break;
            }
            currentTrend = (shC === 2 && slC === 2)
                ? ((lastSH > prevSH && lastSL > prevSL) ? 'BULLISH' : (lastSH < prevSH && lastSL < prevSL) ? 'BEARISH' : 'NEUTRAL')
                : 'NEUTRAL';

            const bar = candles15m[i];
            const atr = atrs[i] || currentAtr;

            for (const z of zones) {
                if (!z.isValid || (i - z.originIdx) <= 2) continue;
                if (z.isDemand) {
                    if (bar.close < z.bottom) { z.isValid = false; continue; }
                    if (bar.low <= z.top && bar.high >= z.bottom) {
                        z.hasTapped = true;
                        z.touches++;
                        if (z.touches > 1) z.isFresh = false;
                    }
                } else {
                    if (bar.close > z.top) { z.isValid = false; continue; }
                    if (bar.high >= z.bottom && bar.low <= z.top) {
                        z.hasTapped = true;
                        z.touches++;
                        if (z.touches > 1) z.isFresh = false;
                    }
                }
            }

            for (let legLen = 1; legLen <= 6; legLen++) {
                const oIdx = i - legLen;
                if (oIdx < 20) continue;
                const orig = candles15m[oIdx];
                if (orig.close === orig.open) continue;
                const isDemand = orig.close < orig.open;
                if (zones.some(z => z.originTime === orig.time && z.isDemand === isDemand)) continue;

                const oAtr = atrs[oIdx] || atr;
                let largeCount = 0;
                for (let s = oIdx + 1; s <= i; s++) {
                    const cb = candles15m[s];
                    const body = Math.abs(cb.close - cb.open);
                    const dirOk = isDemand ? (cb.close > cb.open) : (cb.close < cb.open);
                    if (dirOk && body >= oAtr * 1.5) largeCount++;
                }
                if (largeCount < 1 || !hasFvgInLeg(oIdx, i, isDemand)) continue;

                let refLvl = null;
                for (let k = visibleSwings.length - 1; k >= 0; k--) {
                    if (visibleSwings[k].time >= orig.time) continue;
                    if (isDemand && visibleSwings[k].isHigh) { refLvl = visibleSwings[k].price; break; }
                    if (!isDemand && !visibleSwings[k].isHigh) { refLvl = visibleSwings[k].price; break; }
                }
                if (refLvl === null) {
                    refLvl = isDemand ? candles15m[oIdx - 1].high : candles15m[oIdx - 1].low;
                    for (let k = 2; k <= 15 && oIdx - k >= 0; k++) {
                        refLvl = isDemand ? Math.max(refLvl, candles15m[oIdx - k].high) : Math.min(refLvl, candles15m[oIdx - k].low);
                    }
                }
                let bosOk = false;
                for (let s = oIdx + 1; s <= i; s++) {
                    if ((isDemand && candles15m[s].close > refLvl) || (!isDemand && candles15m[s].close < refLvl)) {
                        bosOk = true;
                        break;
                    }
                }
                if (!bosOk) continue;

                const isFlip = zones.some(z => !z.isValid && z.isDemand !== isDemand && orig.high >= z.bottom && orig.low <= z.top);
                if (zones.length >= 30) {
                    const inv = zones.findIndex(z => !z.isValid);
                    zones.splice(inv >= 0 ? inv : 0, 1);
                }
                zones.push({
                    id: nextZoneId++,
                    isDemand,
                    originIdx: oIdx,
                    originTime: orig.time,
                    top: orig.high,
                    bottom: orig.low,
                    isValid: true,
                    isFresh: true,
                    isFlip,
                    hasTapped: false,
                    touches: 0
                });
                break;
            }
        }

        let setupStatus = inDeadZone
            ? 'WAIT_DEAD_ZONE'
            : !inSession
                ? 'WAIT_SESSION_WINDOW'
                : currentTrend === 'NEUTRAL'
                    ? 'WAIT_MARKET_STRUCTURE'
                    : 'SCANNING_SD_ZONES';
        let setupStatusLabel = inDeadZone
            ? '⏸️ DEAD-ZONE PAUSED (03:00–05:30 IST)'
            : !inSession
                ? '🕒 OUTSIDE LONDON/NY SESSION (08:00–21:00 UTC)'
                : currentTrend === 'NEUTRAL'
                    ? '⏳ 15M MARKET STRUCTURE NEUTRAL (Awaiting (3,3) HH+HL or LH+LL)'
                    : `📦 SCANNING MQL5 S&D ZONES (${currentTrend} STRUCTURE)`;
        let targetZone = null;

        const buildMql5Trade = (z, entryPrice, status, label) => {
            const slBuf = Math.max(currentAtr * 0.25, entryPrice * 0.004);
            const slVal = parseFloat((z.isDemand ? (z.bottom - slBuf) : (z.top + slBuf)).toFixed(4));
            const risk = Math.abs(entryPrice - slVal);
            if (!(risk > 0) || (risk / entryPrice) < 0.002 || (risk / entryPrice) > 0.03) return;

            let tpRaw = z.isDemand ? (entryPrice + risk * 3.0) : (entryPrice - risk * 3.0);
            let opp = 0;
            for (const oz of zones) {
                if (!oz.isValid) continue;
                if (z.isDemand && !oz.isDemand && oz.bottom > entryPrice && (opp === 0 || oz.bottom < opp)) opp = oz.bottom;
                if (!z.isDemand && oz.isDemand && oz.top < entryPrice && (opp === 0 || oz.top > opp)) opp = oz.top;
            }
            if (opp > 0) {
                if (z.isDemand && opp > entryPrice && opp < tpRaw) tpRaw = opp - currentAtr * 0.1;
                if (!z.isDemand && opp < entryPrice && opp > tpRaw) tpRaw = opp + currentAtr * 0.1;
            }
            const actualRR = Math.abs(tpRaw - entryPrice) / risk;
            if (actualRR < 2.0) return;

            const tpVal = parseFloat(tpRaw.toFixed(4));
            const distUsd = parseFloat((entryPrice - currentPrice).toFixed(4));
            const distPct = parseFloat(((distUsd / Math.max(1e-8, currentPrice)) * 100).toFixed(2));
            setupStatus = status;
            setupStatusLabel = label;
            targetZone = {
                type: status === 'READY_FOR_EXECUTION' ? 'SD_MQL5_NORMAL' : 'SD_MQL5_WATCH',
                internalStrategy: 'SD_MQL5_NORMAL',
                internalStrategyName: z.isFlip ? 'MQL5 S&D Flip Zone (Normal)' : 'MQL5 Supply & Demand (Normal)',
                side: z.isDemand ? 'BUY' : 'SELL',
                top: parseFloat(z.top.toFixed(4)),
                bottom: parseFloat(z.bottom.toFixed(4)),
                strategyTag: activeStrategyId,
                tradeCategory: '🎯 INTRADAY • MQL5 Supply & Demand',
                expectedDuration: '~2 to 10 Hours',
                timeframe: '15M',
                entryLimit: parseFloat(entryPrice.toFixed(4)),
                sl: slVal,
                tp: tpVal,
                riskDist: parseFloat(risk.toFixed(4)),
                rewardDist: parseFloat(Math.abs(tpVal - entryPrice).toFixed(4)),
                riskPct: parseFloat(((risk / entryPrice) * 100).toFixed(2)),
                rr: parseFloat(actualRR.toFixed(2)),
                rrr: `1:${actualRR.toFixed(1)}`,
                isFlip: z.isFlip,
                isFresh: z.isFresh,
                time: z.originTime,
                createdIdx: z.originIdx,
                distanceUsd: distUsd,
                distancePct: distPct
            };
        };

        if (!inDeadZone && inSession && currentTrend !== 'NEUTRAL') {
            const barBody = Math.abs(b.close - b.open);
            const cands = zones.filter(z => {
                if (!z.isValid || !z.isFresh || !z.hasTapped) return false;
                if ((z.isDemand && currentTrend !== 'BULLISH') || (!z.isDemand && currentTrend !== 'BEARISH')) return false;
                const knife = z.isDemand ? (b.close < b.open && barBody >= currentAtr * 1.8) : (b.close > b.open && barBody >= currentAtr * 1.8);
                if (knife) return false;
                return z.isDemand ? (b.close > z.top && b.close > b.open) : (b.close < z.bottom && b.close < b.open);
            });

            if (cands.length > 0) {
                let best = cands[cands.length - 1];
                for (const z of cands) {
                    if (z.isFlip && !best.isFlip) best = z;
                }
                buildMql5Trade(
                    best,
                    b.close,
                    'READY_FOR_EXECUTION',
                    `${best.isDemand ? '🟢' : '🔴'} READY — MQL5 S&D NORMAL ${best.isDemand ? 'DEMAND' : 'SUPPLY'}${best.isFlip ? ' FLIP' : ''}`
                );
            }

            if (!targetZone) {
                const freshAligned = [...zones].reverse().find(z =>
                    z.isValid && z.isFresh &&
                    ((z.isDemand && currentTrend === 'BULLISH') || (!z.isDemand && currentTrend === 'BEARISH'))
                );
                if (freshAligned) {
                    const refEntry = freshAligned.isDemand ? freshAligned.top : freshAligned.bottom;
                    buildMql5Trade(
                        freshAligned,
                        refEntry,
                        'WATCHING_QUANTORA_SETUP',
                        `👀 WATCHING FRESH MQL5 ${freshAligned.isDemand ? 'DEMAND' : 'SUPPLY'} ZONE ($${refEntry.toFixed(4)})`
                    );
                }
            }
        }

        const validCount = zones.filter(z => z.isValid && z.isFresh).length;
        const simpleExplanation = inDeadZone
            ? 'Dead-zone pause (03:00-05:30 IST). Waiting for liquid session.'
            : !inSession
                ? 'Outside London/NY Session (08:00-21:00 UTC / 13:30-02:30 IST).'
                : (targetZone && setupStatus === 'READY_FOR_EXECUTION')
                    ? `MQL5 S&D (${targetZone.side}): Structure ${currentTrend} | 1.5x ATR Disp + FVG + BOS | Normal Close Outside | ${targetZone.rrr} TP.`
                    : `MQL5 S&D (${currentTrend} | London/NY): ${validCount} Fresh Valid Zones (1.5x ATR + FVG + BOS).`;

        const payload15M = {
            symbol: targetSymbol,
            activeStrategy: activeStrategyId,
            isAlertOnly: isForex,
            feedSource: isForex ? 'OANDA' : 'Delta Exchange India',
            spotReferencePrice: spotRef,
            timeframe: '15M',
            resolution: '15',
            livePrice: currentPrice,
            liveCandleOpen: liveCandle.open,
            candleClose: b.close,
            candleTime: new Date(b.time).toISOString(),
            trend: currentTrend,
            trendConfluence: currentTrend === 'BULLISH' ? 'BUY_ONLY' : (currentTrend === 'BEARISH' ? 'SELL_ONLY' : 'WAIT_ALIGNMENT'),
            ema4h: parseFloat(b.close.toFixed(4)),
            ema200: parseFloat(b.close.toFixed(4)),
            atr14: parseFloat(currentAtr.toFixed(4)),
            setupBuilt: setupStatus === 'READY_FOR_EXECUTION',
            setupStatus,
            setupStatusLabel,
            targetZone,
            tradeCategory: '🎯 INTRADAY',
            expectedDuration: '~2 to 10 Hours',
            simpleExplanation,
            analysisTime: new Date().toISOString()
        };

        return {
            symbol: targetSymbol,
            activeStrategy: activeStrategyId,
            isAlertOnly: isForex,
            feedSource: isForex ? 'OANDA' : 'Delta Exchange India',
            spotReferencePrice: spotRef,
            livePrice: currentPrice,
            trend: currentTrend,
            macro4hTrend: currentTrend,
            trend1h: currentTrend,
            scalp15m: payload15M,
            intraday1h: payload15M,
            swing4h: null,
            bestSetup: payload15M,
            analysisTime: new Date().toISOString()
        };
    }

    /**
     * Strategy #4: QUANTORA_4H_15M_5M_FVG (E2 — Zero Indicators: 4H Macro + 15M Big-Body FVG/S&D + 5M 50% Entry)
     * 180d Verified Backtest: +16.1R (40.6% Win, PF 1.25, 1:2.0 R:R, 0 indicators).
     */
    async analyze4h15m5mBigFvg(targetSymbol = this.symbol) {
        const activeStrategyId = 'QUANTORA_4H_15M_5M_FVG';
        const normSym = String(targetSymbol || '').toUpperCase();
        const isMetal = isGoldOrSilverAsset(normSym);
        const minSlFloor = isMetal ? 0.0045 : 0.007;
        const isForex = isForexAnalysisSymbol(targetSymbol);
        const spotRef = this.forexSpotPrices ? (this.forexSpotPrices.get(normSym) || null) : null;

        const [candles240m, candles15m, candles5m] = await Promise.all([
            this.fetchDeltaCandles(targetSymbol, '240', 30),
            this.fetchDeltaCandles(targetSymbol, '15', 10),
            this.fetchDeltaCandles(targetSymbol, '5', 2)
        ]);

        if (!Array.isArray(candles240m) || candles240m.length < 30 || !Array.isArray(candles15m) || candles15m.length < 180 || !Array.isArray(candles5m) || candles5m.length < 100) {
            return {
                symbol: targetSymbol,
                error: 'INSUFFICIENT_DATA',
                message: `Need 4H/15M/5M candles for E2 Strategy (got 4H=${candles240m?.length || 0}, 15M=${candles15m?.length || 0}, 5M=${candles5m?.length || 0})`
            };
        }

        this.reconcileShadowSignalsWithCandles(targetSymbol, candles5m);

        const closed4Idx = candles240m.length - 2;
        const closed15Idx = candles15m.length - 2;
        const closed5Idx = candles5m.length - 2;
        const b5 = candles5m[closed5Idx];
        const live5 = candles5m[candles5m.length - 1];
        const wsTickPrice = this.livePrices ? this.livePrices.get(normSym) : null;
        const currentPrice = (typeof wsTickPrice === 'number' && wsTickPrice > 0) ? wsTickPrice : live5.close;

        const deadZoneEnabled = loadConfig().risk?.dead_zone_enabled === true;
        const dIst = new Date(b5.time + 19800000);
        const minsIst = dIst.getUTCHours() * 60 + dIst.getUTCMinutes();
        const inDeadZone = deadZoneEnabled && minsIst >= 180 && minsIst < 330;

        // 1. Causal 4H Strict (3,3) Swing Structure (HH+HL or LH+LL, zero indicators)
        let strict4hTrend = 'NEUTRAL';
        if (closed4Idx >= 10) {
            const swH = [];
            const swL = [];
            for (let i = 3; i <= closed4Idx - 3; i++) {
                let isH = true;
                let isL = true;
                for (let k = 1; k <= 3; k++) {
                    if (candles240m[i - k].high >= candles240m[i].high || candles240m[i + k].high > candles240m[i].high) isH = false;
                    if (candles240m[i - k].low <= candles240m[i].low || candles240m[i + k].low < candles240m[i].low) isL = false;
                }
                if (isH) swH.push(candles240m[i].high);
                if (isL) swL.push(candles240m[i].low);
            }
            if (swH.length >= 2 && swL.length >= 2) {
                const h2 = swH[swH.length - 1];
                const h1 = swH[swH.length - 2];
                const l2 = swL[swL.length - 1];
                const l1 = swL[swL.length - 2];
                const c4h = candles240m[closed4Idx].close;
                if (h2 > h1 && l2 > l1 && c4h > l2) strict4hTrend = 'BULLISH';
                else if (h2 < h1 && l2 < l1 && c4h < h2) strict4hTrend = 'BEARISH';
            }
        }

        // 2. Causal 15M Swings -> Sweep -> MSS + Big-Body FVG (body >= 1.0x MedR(20), bodyRatio >= 0.48, gap >= 0.12x MedR)
        const medRange15 = this.computeMedianCandleRange(candles15m, closed15Idx + 1, 20) || Math.max(1e-6, candles15m[closed15Idx].high - candles15m[closed15Idx].low);
        const highs = [];
        const lows = [];
        for (let i = 4; i <= closed15Idx - 2; i++) {
            let isH = true;
            let isL = true;
            for (let k = i - 4; k <= i + 2; k++) {
                if (k === i) continue;
                if (candles15m[k].high >= candles15m[i].high) isH = false;
                if (candles15m[k].low <= candles15m[i].low) isL = false;
            }
            if (isH) highs.push({ idx: i, confirmedAt: i + 2, price: candles15m[i].high, swept: false });
            if (isL) lows.push({ idx: i, confirmedAt: i + 2, price: candles15m[i].low, swept: false });
        }

        const visH = [];
        const visL = [];
        let shPtr = 0;
        let slPtr = 0;
        let rBull = null;
        let rBear = null;
        const zones = [];

        const walkStart = Math.max(30, closed15Idx - 240);
        for (let idx = 4; idx <= closed15Idx; idx++) {
            while (shPtr < highs.length && highs[shPtr].confirmedAt <= idx) {
                visH.push({ ...highs[shPtr++] });
                if (visH.length > 24) visH.shift();
            }
            while (slPtr < lows.length && lows[slPtr].confirmedAt <= idx) {
                visL.push({ ...lows[slPtr++] });
                if (visL.length > 24) visL.shift();
            }
            if (idx < walkStart) continue;

            const bar = candles15m[idx];
            const med = this.computeMedianCandleRange(candles15m, idx + 1, 20) || medRange15;

            for (let k = visL.length - 1; k >= 0; k--) {
                const sw = visL[k];
                if (!sw.swept && idx - sw.idx >= 4 && idx - sw.idx <= 96 && bar.low < sw.price - med * 0.06) {
                    sw.swept = true;
                    const oppH = visH.filter(h => h.idx < idx && h.idx >= sw.idx - 20).slice(-1)[0] || visH[visH.length - 1];
                    if (oppH) rBull = { sweepBar: idx, sweepLow: bar.low, choch: oppH.price, sweptLvl: sw.price };
                    break;
                }
            }
            if (rBull) {
                if (idx - rBull.sweepBar > 14) rBull = null;
                else if (bar.low < rBull.sweepLow) rBull.sweepLow = bar.low;
            }

            for (let k = visH.length - 1; k >= 0; k--) {
                const sw = visH[k];
                if (!sw.swept && idx - sw.idx >= 4 && idx - sw.idx <= 96 && bar.high > sw.price + med * 0.06) {
                    sw.swept = true;
                    const oppL = visL.filter(l => l.idx < idx && l.idx >= sw.idx - 20).slice(-1)[0] || visL[visL.length - 1];
                    if (oppL) rBear = { sweepBar: idx, sweepHigh: bar.high, choch: oppL.price, sweptLvl: sw.price };
                    break;
                }
            }
            if (rBear) {
                if (idx - rBear.sweepBar > 14) rBear = null;
                else if (bar.high > rBear.sweepHigh) rBear.sweepHigh = bar.high;
            }

            if (rBull && bar.close > rBull.choch && bar.close > bar.open) {
                let fvg = null;
                for (let m = Math.max(2, rBull.sweepBar); m <= idx; m++) {
                    const cm = candles15m[m];
                    const midBar = candles15m[m - 1];
                    const orig = candles15m[m - 2];
                    const mBody = Math.abs(midBar.close - midBar.open);
                    const mRng = Math.max(1e-9, midBar.high - midBar.low);
                    if (cm.low > orig.high && midBar.close > midBar.open && mBody >= med * 1.0 && mBody / mRng >= 0.48 && (cm.low - orig.high) >= med * 0.12) {
                        fvg = { fvgTop: cm.low, fvgBot: orig.high, fvgMid: (cm.low + orig.high) / 2 };
                    }
                }
                if (fvg) {
                    zones.push({
                        side: 'BUY',
                        createdIdx: idx,
                        createdTime: bar.time + 900000,
                        ...fvg,
                        slAnchor: rBull.sweepLow,
                        sweptLvl: rBull.sweptLvl,
                        chochLevel: rBull.choch,
                        med15: med,
                        invalidated: false,
                        usedBeforeLatest: false,
                        tappedOnClosed5m: false,
                        touchLowOrHigh5m: fvg.fvgMid
                    });
                }
                rBull = null;
            }

            if (rBear && bar.close < rBear.choch && bar.close < bar.open) {
                let fvg = null;
                for (let m = Math.max(2, rBear.sweepBar); m <= idx; m++) {
                    const cm = candles15m[m];
                    const midBar = candles15m[m - 1];
                    const orig = candles15m[m - 2];
                    const mBody = Math.abs(midBar.close - midBar.open);
                    const mRng = Math.max(1e-9, midBar.high - midBar.low);
                    if (cm.high < orig.low && midBar.close < midBar.open && mBody >= med * 1.0 && mBody / mRng >= 0.48 && (orig.low - cm.high) >= med * 0.12) {
                        fvg = { fvgTop: orig.low, fvgBot: cm.high, fvgMid: (orig.low + cm.high) / 2 };
                    }
                }
                if (fvg) {
                    zones.push({
                        side: 'SELL',
                        createdIdx: idx,
                        createdTime: bar.time + 900000,
                        ...fvg,
                        slAnchor: rBear.sweepHigh,
                        sweptLvl: rBear.sweptLvl,
                        chochLevel: rBear.choch,
                        med15: med,
                        invalidated: false,
                        usedBeforeLatest: false,
                        tappedOnClosed5m: false,
                        touchLowOrHigh5m: fvg.fvgMid
                    });
                }
                rBear = null;
            }
        }

        // 3. Causal 5M Entry Evaluation (12h zone expiry)
        const expiryMs = 12 * 3600000;
        for (const z of zones) {
            if (b5.time - z.createdTime > expiryMs) {
                z.invalidated = true;
                continue;
            }
            for (let j = 0; j <= closed5Idx; j++) {
                const c5 = candles5m[j];
                if (c5.time + 300000 <= z.createdTime) continue;
                if (z.side === 'BUY') {
                    if (c5.close < z.slAnchor) {
                        z.invalidated = true;
                        break;
                    }
                    if (c5.low <= z.fvgMid) {
                        if (j === closed5Idx) {
                            z.tappedOnClosed5m = true;
                            z.touchLowOrHigh5m = c5.low;
                        } else {
                            z.usedBeforeLatest = true;
                        }
                    }
                } else {
                    if (c5.close > z.slAnchor) {
                        z.invalidated = true;
                        break;
                    }
                    if (c5.high >= z.fvgMid) {
                        if (j === closed5Idx) {
                            z.tappedOnClosed5m = true;
                            z.touchLowOrHigh5m = c5.high;
                        } else {
                            z.usedBeforeLatest = true;
                        }
                    }
                }
            }
        }

        let setupStatus = 'NO_DISPLACEMENT_ZONE';
        let setupStatusLabel = `⏳ 4H ${strict4hTrend} — SCANNING 15M SWEEP + BIG-BODY FVG FOR 5M 50% ENTRY`;
        let targetZone = null;

        const buildE2Trade = (z, status, label) => {
            const fill = z.fvgMid;
            const rawDist = z.side === 'BUY'
                ? fill - (Math.min(z.slAnchor, z.touchLowOrHigh5m) - z.med15 * 0.35)
                : (Math.max(z.slAnchor, z.touchLowOrHigh5m) + z.med15 * 0.35) - fill;
            const dist = Math.min(fill * 0.025, Math.max(fill * minSlFloor, rawDist));
            const slVal = parseFloat((z.side === 'BUY' ? fill - dist : fill + dist).toFixed(4));
            const tpVal = parseFloat((z.side === 'BUY' ? fill + dist * 2.0 : fill - dist * 2.0).toFixed(4));
            const actualRisk = Math.abs(fill - slVal);
            const actualReward = Math.abs(tpVal - fill);
            const distUsd = parseFloat(Math.abs(currentPrice - fill).toFixed(4));
            const distPct = parseFloat((((z.side === 'BUY' ? currentPrice - fill : fill - currentPrice) / Math.max(1e-9, currentPrice)) * 100).toFixed(2));

            setupStatus = status;
            setupStatusLabel = label;
            targetZone = {
                type: z.side === 'BUY' ? 'DEMAND' : 'SUPPLY',
                strategyTag: activeStrategyId,
                internalStrategyName: '4H Macro • 15M Big-Body FVG → 5M 50%',
                tradeCategory: '🎯 INTRADAY • 4H→15M→5M FVG',
                expectedDuration: '~2 to 12 Hours',
                timeframe: '5M',
                side: z.side,
                top: parseFloat(z.fvgTop.toFixed(4)),
                bottom: parseFloat(z.fvgBot.toFixed(4)),
                entryLimit: parseFloat(fill.toFixed(4)),
                sl: slVal,
                tp: tpVal,
                riskDist: parseFloat(actualRisk.toFixed(4)),
                rewardDist: parseFloat(actualReward.toFixed(4)),
                riskPct: parseFloat(((actualRisk / fill) * 100).toFixed(2)),
                rr: 2.0,
                rrr: '1:2',
                sweptLevel: z.sweptLvl,
                chochLevel: z.chochLevel,
                time: z.createdTime - 900000,
                createdIdx: z.createdIdx,
                distanceUsd: distUsd,
                distancePct: distPct
            };
        };

        if (!inDeadZone && strict4hTrend !== 'NEUTRAL') {
            for (let zi = zones.length - 1; zi >= 0; zi--) {
                const z = zones[zi];
                if (z.invalidated || z.usedBeforeLatest) continue;
                const liveLowHit = Math.min(live5.low, currentPrice) <= z.fvgMid && live5.low >= z.slAnchor && currentPrice >= z.slAnchor;
                const liveHighHit = Math.max(live5.high, currentPrice) >= z.fvgMid && live5.high <= z.slAnchor && currentPrice <= z.slAnchor;
                if (z.side === 'BUY' && strict4hTrend === 'BULLISH' && (z.tappedOnClosed5m || liveLowHit)) {
                    if (!z.tappedOnClosed5m) z.touchLowOrHigh5m = Math.min(live5.low, currentPrice);
                    buildE2Trade(z, 'READY_FOR_EXECUTION', '🟢 READY — 4H BULLISH • 15M BIG-FVG 5M 50% LONG');
                    break;
                }
                if (z.side === 'SELL' && strict4hTrend === 'BEARISH' && (z.tappedOnClosed5m || liveHighHit)) {
                    if (!z.tappedOnClosed5m) z.touchLowOrHigh5m = Math.max(live5.high, currentPrice);
                    buildE2Trade(z, 'READY_FOR_EXECUTION', '🔴 READY — 4H BEARISH • 15M BIG-FVG 5M 50% SHORT');
                    break;
                }
            }

            if (!targetZone) {
                const watchZ = [...zones].reverse().find(z =>
                    !z.invalidated &&
                    !z.usedBeforeLatest &&
                    ((z.side === 'BUY' && strict4hTrend === 'BULLISH' && currentPrice >= z.slAnchor) ||
                     (z.side === 'SELL' && strict4hTrend === 'BEARISH' && currentPrice <= z.slAnchor))
                );
                if (watchZ) {
                    buildE2Trade(watchZ, 'WATCHING_QUANTORA_SETUP', `👀 WATCHING 15M BIG-FVG 50% ZONE FOR 5M ENTRY ($${watchZ.fvgMid.toFixed(4)})`);
                }
            }
        }

        const activeBull = zones.filter(z => !z.invalidated && !z.usedBeforeLatest && z.side === 'BUY').length;
        const activeBear = zones.filter(z => !z.invalidated && !z.usedBeforeLatest && z.side === 'SELL').length;
        const simpleExplanation = inDeadZone
            ? 'Dead-zone pause (03:00-05:30 IST). Waiting for liquid session.'
            : (targetZone && setupStatus === 'READY_FOR_EXECUTION')
                ? `E2 (${targetZone.side}): 4H Strict ${strict4hTrend} | 15M Sweep → MSS Big-Body FVG | 5M 50% Fill @ $${targetZone.entryLimit} | 0 Indicators | 1:2.0.`
                : `E2 4H→15M→5M (4H ${strict4hTrend} | 0 Indicators): ${activeBull} Bull & ${activeBear} Bear 15M Big-Body FVGs awaiting 5M 50% tap.`;

        const payload5M = {
            symbol: targetSymbol,
            activeStrategy: activeStrategyId,
            isAlertOnly: isForex,
            feedSource: isForex ? 'OANDA' : 'Delta Exchange India',
            spotReferencePrice: spotRef,
            timeframe: '5M',
            resolution: '5',
            livePrice: currentPrice,
            liveCandleOpen: live5.open,
            candleClose: b5.close,
            candleTime: new Date(b5.time).toISOString(),
            trend: strict4hTrend,
            trendConfluence: strict4hTrend === 'BULLISH' ? 'BUY_ONLY' : (strict4hTrend === 'BEARISH' ? 'SELL_ONLY' : 'WAIT_ALIGNMENT'),
            ema4h: parseFloat(candles240m[closed4Idx].close.toFixed(4)),
            ema200: parseFloat(b5.close.toFixed(4)),
            atr14: parseFloat(medRange15.toFixed(4)),
            setupBuilt: setupStatus === 'READY_FOR_EXECUTION',
            setupStatus,
            setupStatusLabel,
            targetZone,
            tradeCategory: '🎯 INTRADAY',
            expectedDuration: '~2 to 12 Hours',
            simpleExplanation,
            analysisTime: new Date().toISOString()
        };

        return {
            symbol: targetSymbol,
            activeStrategy: activeStrategyId,
            isAlertOnly: isForex,
            feedSource: isForex ? 'OANDA' : 'Delta Exchange India',
            spotReferencePrice: spotRef,
            livePrice: currentPrice,
            trend: strict4hTrend,
            macro4hTrend: strict4hTrend,
            trend1h: strict4hTrend,
            scalp15m: payload5M,
            intraday1h: payload5M,
            swing4h: null,
            bestSetup: payload5M,
            analysisTime: new Date().toISOString()
        };
    }

    /**
     * Single Unified Master Strategy: QUANTORA_TOPDOWN_SD_15M
     * Top-Down S&D Cascade (6M -> 3M -> 1W -> 1D -> 4H -> 1H -> 15M) + War/Macro News Guard
     * 1-Yr Backtest (365d, 0.05% fee): 52.4% Win Rate, 2.19/day, +74.2R, PF 1.18 (Positive H1 +52.6R & H2 +21.5R).
     */
    async analyzeSmcObFvg15m(targetSymbol = this.symbol) {
        const activeStrategyId = 'QUANTORA_TOPDOWN_SD_15M';
        const normSym = String(targetSymbol || '').toUpperCase();
        const isMetal = isGoldOrSilverAsset(normSym);
        const minSlFloor = isMetal ? 0.0045 : 0.007;
        const isForex = isForexAnalysisSymbol(targetSymbol);
        const spotRef = this.forexSpotPrices ? (this.forexSpotPrices.get(normSym) || null) : null;
        const liveConf = loadConfig();
        const newsGuardEnabled = liveConf.risk?.war_news_guard_enabled !== false && (!liveConf.news_filter || liveConf.news_filter.enabled !== false);

        const [candlesDaily, candles240m, candles60m, candles15m, newsRegime] = await Promise.all([
            this.fetchDeltaCandles(targetSymbol, 'D', 730).catch(() => []),
            this.fetchDeltaCandles(targetSymbol, '240', 30),
            this.fetchDeltaCandles(targetSymbol, '60', 14).catch(() => []),
            this.fetchDeltaCandles(targetSymbol, '15', 10),
            getGeopoliticalNewsRegime().catch(() => null)
        ]);

        if (!Array.isArray(candles240m) || candles240m.length < 30 || !Array.isArray(candles15m) || candles15m.length < 180) {
            return {
                symbol: targetSymbol,
                error: 'INSUFFICIENT_DATA',
                message: `Need 4H/15M candles for Top-Down S&D Strategy (got 4H=${candles240m?.length || 0}, 15M=${candles15m?.length || 0})`
            };
        }

        this.reconcileShadowSignalsWithCandles(targetSymbol, candles15m);

        const closed4Idx = candles240m.length - 2;
        const closed1Idx = Array.isArray(candles60m) && candles60m.length >= 20 ? candles60m.length - 2 : -1;
        const closed15Idx = candles15m.length - 2;
        const b15 = candles15m[closed15Idx];
        const prev15 = candles15m[closed15Idx - 1];
        const live15 = candles15m[candles15m.length - 1];
        const wsTickPrice = this.livePrices ? this.livePrices.get(normSym) : null;
        const currentPrice = (typeof wsTickPrice === 'number' && wsTickPrice > 0) ? wsTickPrice : live15.close;

        const deadZoneEnabled = liveConf.risk?.dead_zone_enabled === true;
        const dIst = new Date(b15.time + 19800000);
        const minsIst = dIst.getUTCHours() * 60 + dIst.getUTCMinutes();
        const inDeadZone = deadZoneEnabled && minsIst >= 180 && minsIst < 330;

        // Step 1: Top-Down S&D Map (6M -> 3M -> 1W -> 1D -> 4H -> 1H)
        const snap6m = this.buildTopDownSdSnapshot(this.aggregateCandlesByDays(candlesDaily, 180), '6M', 1, 1, 0.9);
        const snap3m = this.buildTopDownSdSnapshot(this.aggregateCandlesByDays(candlesDaily, 90), '3M', 1, 1, 1.0);
        const snap1w = this.buildTopDownSdSnapshot(this.aggregateCandlesByDays(candlesDaily, 7), '1W', 2, 2, 1.2);
        const snap1d = this.buildTopDownSdSnapshot(candlesDaily, '1D', 2, 2, 1.3);
        const snap4h = this.buildTopDownSdSnapshot(candles240m, '4H', 3, 3, 1.35);
        const snap1h = this.buildTopDownSdSnapshot(candles60m, '1H', 3, 3, 1.35);
        const topDownSnapshots = [snap6m, snap3m, snap1w, snap1d, snap4h, snap1h];
        const topDownLevels = topDownSnapshots.map(s => s.summary);

        const str4h = this.computeStrictSwingStructureEq(candles240m, closed4Idx);
        const strict4hTrend = str4h.trend;
        const strict1hTrend = closed1Idx >= 10
            ? this.computeStrictSwingStructureEq(candles60m, closed1Idx).trend
            : strict4hTrend;

        // Step 2-4: Causal 15M Liquidity Sweep -> Order Block + FVG Confluence
        const medRange15 = this.computeMedianCandleRange(candles15m, closed15Idx + 1, 20) || Math.max(1e-6, b15.high - b15.low);
        const highs = [];
        const lows = [];
        for (let i = 4; i <= closed15Idx - 2; i++) {
            let isH = true;
            let isL = true;
            for (let k = i - 4; k <= i + 2; k++) {
                if (k === i) continue;
                if (candles15m[k].high >= candles15m[i].high) isH = false;
                if (candles15m[k].low <= candles15m[i].low) isL = false;
            }
            if (isH) highs.push({ idx: i, confirmedAt: i + 2, price: candles15m[i].high, swept: false });
            if (isL) lows.push({ idx: i, confirmedAt: i + 2, price: candles15m[i].low, swept: false });
        }

        const visH = [];
        const visL = [];
        let shPtr = 0;
        let slPtr = 0;
        let rBull = null;
        let rBear = null;
        const zones = [];

        const walkStart = Math.max(30, closed15Idx - 240);
        for (let idx = 4; idx <= closed15Idx; idx++) {
            while (shPtr < highs.length && highs[shPtr].confirmedAt <= idx) {
                visH.push({ ...highs[shPtr++] });
                if (visH.length > 24) visH.shift();
            }
            while (slPtr < lows.length && lows[slPtr].confirmedAt <= idx) {
                visL.push({ ...lows[slPtr++] });
                if (visL.length > 24) visL.shift();
            }
            if (idx < walkStart) continue;

            const bar = candles15m[idx];
            const med = this.computeMedianCandleRange(candles15m, idx + 1, 20) || medRange15;

            for (let k = visL.length - 1; k >= 0; k--) {
                const sw = visL[k];
                if (!sw.swept && idx - sw.idx >= 4 && idx - sw.idx <= 96 && bar.low < sw.price - med * 0.06) {
                    sw.swept = true;
                    const oppH = visH.filter(h => h.idx < idx && h.idx >= sw.idx - 20).slice(-1)[0] || visH[visH.length - 1];
                    if (oppH) rBull = { sweepBar: idx, sweepLow: bar.low, sweepVol: bar.volume || 0, choch: oppH.price, sweptLvl: sw.price, obIdx: idx };
                    break;
                }
            }
            if (rBull) {
                if (idx - rBull.sweepBar > 14) rBull = null;
                else {
                    if (bar.low < rBull.sweepLow) {
                        rBull.sweepLow = bar.low;
                        rBull.sweepVol = Math.max(rBull.sweepVol, bar.volume || 0);
                    }
                    if (bar.close <= bar.open) rBull.obIdx = idx;
                }
            }

            for (let k = visH.length - 1; k >= 0; k--) {
                const sw = visH[k];
                if (!sw.swept && idx - sw.idx >= 4 && idx - sw.idx <= 96 && bar.high > sw.price + med * 0.06) {
                    sw.swept = true;
                    const oppL = visL.filter(l => l.idx < idx && l.idx >= sw.idx - 20).slice(-1)[0] || visL[visL.length - 1];
                    if (oppL) rBear = { sweepBar: idx, sweepHigh: bar.high, sweepVol: bar.volume || 0, choch: oppL.price, sweptLvl: sw.price, obIdx: idx };
                    break;
                }
            }
            if (rBear) {
                if (idx - rBear.sweepBar > 14) rBear = null;
                else {
                    if (bar.high > rBear.sweepHigh) {
                        rBear.sweepHigh = bar.high;
                        rBear.sweepVol = Math.max(rBear.sweepVol, bar.volume || 0);
                    }
                    if (bar.close >= bar.open) rBear.obIdx = idx;
                }
            }

            if (rBull && bar.close > rBull.choch && bar.close > bar.open) {
                const ob = candles15m[rBull.obIdx];
                const obBodyTop = Math.max(ob.open, ob.close);
                const obHigh = ob.high;
                let hasFvgNearOb = false;
                let fvgInObMid = null;
                let hasStrongDisp = false;
                let maxDispVol = bar.volume || 0;

                for (let m = Math.max(2, rBull.sweepBar); m <= idx; m++) {
                    const cm = candles15m[m];
                    const mid = candles15m[m - 1];
                    const orig = candles15m[m - 2];
                    maxDispVol = Math.max(maxDispVol, cm.volume || 0, mid.volume || 0);
                    const mb = Math.abs(mid.close - mid.open);
                    if (mid.close > mid.open && mb >= med * 1.0) hasStrongDisp = true;
                    if (cm.low > orig.high && (cm.low - orig.high) >= med * 0.12 && mid.close > mid.open && mb >= med * 1.0) {
                        const fvgBot = orig.high;
                        const fvgTop = cm.low;
                        const fvgMid = (fvgBot + fvgTop) / 2;
                        if (fvgBot <= obHigh + med * 0.4 && m - 2 >= rBull.obIdx - 1) hasFvgNearOb = true;
                        if (fvgBot <= obHigh && fvgTop >= rBull.sweepLow) {
                            fvgInObMid = Math.min(obHigh, Math.max(rBull.sweepLow, fvgMid));
                        }
                    }
                }

                if (hasFvgNearOb || hasStrongDisp) {
                    const entryPrice = fvgInObMid !== null ? fvgInObMid : obBodyTop;
                    zones.push({
                        side: 'BUY',
                        createdIdx: idx,
                        createdTime: bar.time + 900000,
                        entryPrice,
                        obTop: obBodyTop,
                        obBot: rBull.sweepLow,
                        slAnchor: rBull.sweepLow,
                        sweptLvl: rBull.sweptLvl,
                        chochLevel: rBull.choch,
                        entryModeLabel: fvgInObMid !== null ? 'FVG-in-OB Confluence' : 'Order Block Body Origin',
                        med15: med,
                        mitigated: false,
                        tappedOnClosedBar: false,
                        touchExtreme: entryPrice
                    });
                }
                rBull = null;
            }

            if (rBear && bar.close < rBear.choch && bar.close < bar.open) {
                const ob = candles15m[rBear.obIdx];
                const obBodyBot = Math.min(ob.open, ob.close);
                const obLow = ob.low;
                let hasFvgNearOb = false;
                let fvgInObMid = null;
                let hasStrongDisp = false;
                let maxDispVol = bar.volume || 0;

                for (let m = Math.max(2, rBear.sweepBar); m <= idx; m++) {
                    const cm = candles15m[m];
                    const mid = candles15m[m - 1];
                    const orig = candles15m[m - 2];
                    maxDispVol = Math.max(maxDispVol, cm.volume || 0, mid.volume || 0);
                    const mb = Math.abs(mid.close - mid.open);
                    if (mid.close < mid.open && mb >= med * 1.0) hasStrongDisp = true;
                    if (cm.high < orig.low && (orig.low - cm.high) >= med * 0.12 && mid.close < mid.open && mb >= med * 1.0) {
                        const fvgTop = orig.low;
                        const fvgBot = cm.high;
                        const fvgMid = (fvgBot + fvgTop) / 2;
                        if (fvgTop >= obLow - med * 0.4 && m - 2 >= rBear.obIdx - 1) hasFvgNearOb = true;
                        if (fvgTop >= obLow && fvgBot <= rBear.sweepHigh) {
                            fvgInObMid = Math.max(obLow, Math.min(rBear.sweepHigh, fvgMid));
                        }
                    }
                }

                if (hasFvgNearOb || hasStrongDisp) {
                    const entryPrice = fvgInObMid !== null ? fvgInObMid : obBodyBot;
                    zones.push({
                        side: 'SELL',
                        createdIdx: idx,
                        createdTime: bar.time + 900000,
                        entryPrice,
                        obTop: rBear.sweepHigh,
                        obBot: obBodyBot,
                        slAnchor: rBear.sweepHigh,
                        sweptLvl: rBear.sweptLvl,
                        chochLevel: rBear.choch,
                        entryModeLabel: fvgInObMid !== null ? 'FVG-in-OB Confluence' : 'Order Block Body Origin',
                        med15: med,
                        mitigated: false,
                        tappedOnClosedBar: false,
                        touchExtreme: entryPrice
                    });
                }
                rBear = null;
            }

            for (const z of zones) {
                if (z.mitigated || idx <= z.createdIdx) continue;
                if (idx - z.createdIdx > 96) {
                    z.mitigated = true;
                    continue;
                }
                if (z.side === 'BUY') {
                    if (bar.close < z.slAnchor) {
                        z.mitigated = true;
                    } else if (idx < closed15Idx && bar.low <= z.entryPrice) {
                        z.mitigated = true;
                    } else if (idx === closed15Idx && bar.low <= z.entryPrice && bar.close >= z.slAnchor) {
                        z.tappedOnClosedBar = true;
                        z.touchExtreme = bar.low;
                    }
                } else {
                    if (bar.close > z.slAnchor) {
                        z.mitigated = true;
                    } else if (idx < closed15Idx && bar.high >= z.entryPrice) {
                        z.mitigated = true;
                    } else if (idx === closed15Idx && bar.high >= z.entryPrice && bar.close <= z.slAnchor) {
                        z.tappedOnClosedBar = true;
                        z.touchExtreme = bar.high;
                    }
                }
            }
        }

        let setupStatus = 'NO_DISPLACEMENT_ZONE';
        let setupStatusLabel = `⏳ 4H ${strict4hTrend} — SCANNING 15M LQ SWEEP → ORDER BLOCK + FVG`;
        let targetZone = null;

        const buildSmcTrade = (z, status, label) => {
            const fill = z.entryPrice;
            const rawDist = z.side === 'BUY'
                ? fill - (Math.min(z.slAnchor, z.touchExtreme) - z.med15 * 0.35)
                : (Math.max(z.slAnchor, z.touchExtreme) + z.med15 * 0.35) - fill;
            const dist = Math.min(fill * 0.025, Math.max(fill * minSlFloor, rawDist));
            const slVal = parseFloat((z.side === 'BUY' ? fill - dist : fill + dist).toFixed(4));
            const tpVal = parseFloat((z.side === 'BUY' ? fill + dist * 2.0 : fill - dist * 2.0).toFixed(4));
            const actualRisk = Math.abs(fill - slVal);
            const actualReward = Math.abs(tpVal - fill);
            const distUsd = parseFloat(Math.abs(currentPrice - fill).toFixed(4));
            const distPct = parseFloat((((z.side === 'BUY' ? currentPrice - fill : fill - currentPrice) / Math.max(1e-9, currentPrice)) * 100).toFixed(2));

            setupStatus = status;
            setupStatusLabel = label;
            targetZone = {
                type: z.side === 'BUY' ? 'DEMAND' : 'SUPPLY',
                strategyTag: activeStrategyId,
                internalStrategyName: `SMC Sweep → ${z.entryModeLabel}`,
                tradeCategory: '🎯 INTRADAY • SMC Sweep→OB+FVG',
                expectedDuration: '~2 to 24 Hours',
                timeframe: '15M',
                side: z.side,
                top: parseFloat(z.obTop.toFixed(4)),
                bottom: parseFloat(z.obBot.toFixed(4)),
                entryLimit: parseFloat(fill.toFixed(4)),
                sl: slVal,
                tp: tpVal,
                riskDist: parseFloat(actualRisk.toFixed(4)),
                rewardDist: parseFloat(actualReward.toFixed(4)),
                riskPct: parseFloat(((actualRisk / fill) * 100).toFixed(2)),
                rr: 2.0,
                rrr: '1:2',
                sweptLevel: z.sweptLvl,
                chochLevel: z.chochLevel,
                time: z.createdTime - 900000,
                createdIdx: z.createdIdx,
                distanceUsd: distUsd,
                distancePct: distPct
            };
        };

        const isWarRiskOff = newsGuardEnabled && newsRegime?.regime === 'WAR_RISK_OFF';
        const warFastBuy = isWarRiskOff && isMetal && strict1hTrend === 'BULLISH';
        const warFastSell = isWarRiskOff && !isMetal && strict1hTrend === 'BEARISH';
        const warAllowBuy = !isWarRiskOff || isMetal || (snap1d.bias === 'BULLISH' && strict4hTrend === 'BULLISH');
        const warAllowSell = !isWarRiskOff || !isMetal;

        const allowBuy = (strict4hTrend !== 'BEARISH' || warFastBuy) && warAllowBuy;
        const allowSell = (strict4hTrend !== 'BULLISH' || warFastSell) && warAllowSell;
        const macroSnapshots = [snap6m, snap3m, snap1w, snap1d];

        if (!inDeadZone) {
            // Engine A: 15M LQ Sweep -> OB + FVG Confluence (guarded against 6M/3M/1W/1D opposing walls)
            for (let zi = zones.length - 1; zi >= 0; zi--) {
                const z = zones[zi];
                if (z.mitigated || (closed15Idx - z.createdIdx) > 96) continue;
                const wallCheck = this.findTopDownSdMatch(z.entryPrice, z.side, macroSnapshots, 0.002);
                if (wallCheck.nearOpposing) continue;
                const liveLowHit = Math.min(live15.low, currentPrice) <= z.entryPrice && live15.low >= z.slAnchor && currentPrice >= z.slAnchor;
                const liveHighHit = Math.max(live15.high, currentPrice) >= z.entryPrice && live15.high <= z.slAnchor && currentPrice <= z.slAnchor;
                if (z.side === 'BUY' && allowBuy && (z.tappedOnClosedBar || liveLowHit)) {
                    if (!z.tappedOnClosedBar) z.touchExtreme = Math.min(live15.low, currentPrice);
                    buildSmcTrade(z, 'READY_FOR_EXECUTION', `🟢 READY — TOP-DOWN S&D → ${z.entryModeLabel.toUpperCase()} LONG`);
                    break;
                }
                if (z.side === 'SELL' && allowSell && (z.tappedOnClosedBar || liveHighHit)) {
                    if (!z.tappedOnClosedBar) z.touchExtreme = Math.max(live15.high, currentPrice);
                    buildSmcTrade(z, 'READY_FOR_EXECUTION', `🔴 READY — TOP-DOWN S&D → ${z.entryModeLabel.toUpperCase()} SHORT`);
                    break;
                }
            }

            // Engine B: Top-Down 6M..1H S&D POI Touch + 15M High-Volume Engulfing
            if (!targetZone && prev15) {
                const medVol15 = this.computeMedianMetric(candles15m, closed15Idx + 1, (c) => c.volume || 0, 20);
                const barRange = b15.high - b15.low;
                const volSpike = medVol15 <= 0 || (b15.volume || 0) >= medVol15 * 1.1;
                const bullEngulf = b15.close > b15.open && prev15.close < prev15.open &&
                    b15.close >= prev15.open && b15.open <= prev15.close &&
                    barRange >= medRange15 * 0.9 && volSpike;
                const bearEngulf = b15.close < b15.open && prev15.close > prev15.open &&
                    b15.close <= prev15.open && b15.open >= prev15.close &&
                    barRange >= medRange15 * 0.9 && volSpike;

                const engineBBuyOk = (snap1d.bias !== 'BEARISH' && strict4hTrend === 'BULLISH' && strict1hTrend !== 'BEARISH') ||
                    (warFastBuy && strict4hTrend !== 'BEARISH');
                const engineBSellOk = (snap1d.bias !== 'BULLISH' && strict4hTrend === 'BEARISH' && strict1hTrend !== 'BULLISH') ||
                    (warFastSell && strict4hTrend !== 'BULLISH');

                if (bullEngulf && warAllowBuy && engineBBuyOk) {
                    const poi = this.findTopDownSdMatch(b15.low, 'BUY', topDownSnapshots, 0.0025);
                    if (poi.alignedZone && !poi.nearOpposing) {
                        const zSynthetic = {
                            side: 'BUY',
                            createdIdx: closed15Idx,
                            createdTime: b15.time + 900000,
                            entryPrice: currentPrice,
                            obTop: Math.max(b15.open, b15.close),
                            obBot: Math.min(b15.low, prev15.low),
                            slAnchor: Math.min(b15.low, prev15.low),
                            sweptLvl: poi.alignedZone.bottom,
                            chochLevel: b15.high,
                            entryModeLabel: `${poi.alignedZone.tf} Demand + 15M Vol Engulfing`,
                            med15: medRange15,
                            mitigated: false,
                            tappedOnClosedBar: true,
                            touchExtreme: Math.min(b15.low, prev15.low)
                        };
                        buildSmcTrade(zSynthetic, 'READY_FOR_EXECUTION', `🟢 READY — ${poi.alignedZone.tf} DEMAND → 15M VOL ENGULFING LONG`);
                    }
                } else if (bearEngulf && warAllowSell && engineBSellOk) {
                    const poi = this.findTopDownSdMatch(b15.high, 'SELL', topDownSnapshots, 0.0025);
                    if (poi.alignedZone && !poi.nearOpposing) {
                        const zSynthetic = {
                            side: 'SELL',
                            createdIdx: closed15Idx,
                            createdTime: b15.time + 900000,
                            entryPrice: currentPrice,
                            obTop: Math.max(b15.high, prev15.high),
                            obBot: Math.min(b15.open, b15.close),
                            slAnchor: Math.max(b15.high, prev15.high),
                            sweptLvl: poi.alignedZone.top,
                            chochLevel: b15.low,
                            entryModeLabel: `${poi.alignedZone.tf} Supply + 15M Vol Engulfing`,
                            med15: medRange15,
                            mitigated: false,
                            tappedOnClosedBar: true,
                            touchExtreme: Math.max(b15.high, prev15.high)
                        };
                        buildSmcTrade(zSynthetic, 'READY_FOR_EXECUTION', `🔴 READY — ${poi.alignedZone.tf} SUPPLY → 15M VOL ENGULFING SHORT`);
                    }
                }

                // Engine C: Strict 4H+1D Broken Important Level Flip Retest -> Next Important Level (71.4% Verified Win Rate)
                if (!targetZone) {
                    const majorBreaks = [...(snap1d.brokenLevels || []), ...(snap4h.brokenLevels || [])].filter(
                        br => (b15.time + 900000) - br.breakTime <= 48 * 3600000
                    );
                    for (let bi = majorBreaks.length - 1; bi >= 0; bi--) {
                        const br = majorBreaks[bi];
                        if (br.dir === 'BUY' && bullEngulf && warAllowBuy && strict4hTrend === 'BULLISH' && strict1hTrend === 'BULLISH' &&
                            b15.low <= br.top * 1.003 && b15.close > br.bottom) {
                            const anchor = Math.min(b15.low, prev15.low);
                            const slDist = Math.min(currentPrice * 0.025, Math.max(currentPrice * minSlFloor, currentPrice - (anchor - medRange15 * 0.35)));
                            const nextTgt = this.findNextOpposingSdTarget(currentPrice, 'BUY', topDownSnapshots);
                            if (!nextTgt || (nextTgt.price - currentPrice) / slDist >= 2.0) {
                                const zBreak = {
                                    side: 'BUY', createdIdx: closed15Idx, createdTime: b15.time + 900000,
                                    entryPrice: currentPrice, obTop: Math.max(b15.open, b15.close), obBot: anchor,
                                    slAnchor: anchor, sweptLvl: br.top, chochLevel: nextTgt ? nextTgt.price : b15.high,
                                    entryModeLabel: `Broke ${br.tf} Supply → Flip Buy${nextTgt ? ` to ${nextTgt.label}` : ''}`,
                                    med15: medRange15, mitigated: false, tappedOnClosedBar: true, touchExtreme: anchor
                                };
                                buildSmcTrade(zBreak, 'READY_FOR_EXECUTION', `🟢 READY — BROKE ${br.tf} SUPPLY → NEXT ${nextTgt?.label || 'LEVEL'} LONG`);
                                break;
                            }
                        } else if (br.dir === 'SELL' && bearEngulf && warAllowSell && strict4hTrend === 'BEARISH' && strict1hTrend === 'BEARISH' &&
                            b15.high >= br.bottom * 0.997 && b15.close < br.top) {
                            const anchor = Math.max(b15.high, prev15.high);
                            const slDist = Math.min(currentPrice * 0.025, Math.max(currentPrice * minSlFloor, (anchor + medRange15 * 0.35) - currentPrice));
                            const nextTgt = this.findNextOpposingSdTarget(currentPrice, 'SELL', topDownSnapshots);
                            if (!nextTgt || (currentPrice - nextTgt.price) / slDist >= 2.0) {
                                const zBreak = {
                                    side: 'SELL', createdIdx: closed15Idx, createdTime: b15.time + 900000,
                                    entryPrice: currentPrice, obTop: anchor, obBot: Math.min(b15.open, b15.close),
                                    slAnchor: anchor, sweptLvl: br.bottom, chochLevel: nextTgt ? nextTgt.price : b15.low,
                                    entryModeLabel: `Broke ${br.tf} Demand → Flip Sell${nextTgt ? ` to ${nextTgt.label}` : ''}`,
                                    med15: medRange15, mitigated: false, tappedOnClosedBar: true, touchExtreme: anchor
                                };
                                buildSmcTrade(zBreak, 'READY_FOR_EXECUTION', `🔴 READY — BROKE ${br.tf} DEMAND → NEXT ${nextTgt?.label || 'LEVEL'} SHORT`);
                                break;
                            }
                        }
                    }
                }
            }

            if (!targetZone) {
                const watchZ = [...zones].reverse().find(z =>
                    !z.mitigated &&
                    (closed15Idx - z.createdIdx) <= 96 &&
                    !this.findTopDownSdMatch(z.entryPrice, z.side, macroSnapshots, 0.002).nearOpposing &&
                    ((z.side === 'BUY' && allowBuy && currentPrice >= z.slAnchor) ||
                     (z.side === 'SELL' && allowSell && currentPrice <= z.slAnchor))
                );
                if (watchZ) {
                    buildSmcTrade(watchZ, 'WATCHING_QUANTORA_SETUP', `👀 WATCHING ${watchZ.entryModeLabel.toUpperCase()} ($${watchZ.entryPrice.toFixed(4)})`);
                }
            }
        }

        const activeBull = zones.filter(z => !z.mitigated && (closed15Idx - z.createdIdx) <= 96 && z.side === 'BUY').length;
        const activeBear = zones.filter(z => !z.mitigated && (closed15Idx - z.createdIdx) <= 96 && z.side === 'SELL').length;
        const stratDisplay = 'Quantora Top-Down S&D';
        const newsTag = !newsGuardEnabled
            ? ' | 📰 WAR GUARD OFF'
            : (isWarRiskOff
                ? (isMetal ? ' | 🛡️ WAR RISK-OFF (GOLD 1H+ BUY)' : ' | 🛡️ WAR RISK-OFF (CRYPTO 1H+ SELL)')
                : '');
        const alignmentSummary = `6M:${snap6m.bias} 1W:${snap1w.bias} 1D:${snap1d.bias} 4H:${strict4hTrend} 1H:${strict1hTrend}${newsTag}`;
        const simpleExplanation = inDeadZone
            ? 'Dead-zone pause (03:00-05:30 IST). Waiting for liquid session.'
            : (targetZone && setupStatus === 'READY_FOR_EXECUTION')
                ? `${stratDisplay} (${targetZone.side}): ${alignmentSummary} | ${targetZone.internalStrategyName} @ $${targetZone.entryLimit} | 52.4% Win · Fixed 2R (+1.25R Partial).`
                : `${stratDisplay} (${alignmentSummary} | 0 Indicators): ${activeBull} Bull & ${activeBear} Bear 15M OB/FVG zones active (24h window).`;

        const recentBreaksForMap = [...(snap1d.brokenLevels || []), ...(snap4h.brokenLevels || []), ...(snap1h.brokenLevels || [])]
            .filter(br => (b15.time + 900000) - br.breakTime <= 48 * 3600000)
            .sort((a, b) => b.breakTime - a.breakTime);
        const latestBrk = recentBreaksForMap[0] || null;
        let levelBreakProjection = null;
        if (latestBrk) {
            const nextTgt = this.findNextOpposingSdTarget(currentPrice, latestBrk.dir, topDownSnapshots);
            const brokenRef = parseFloat((latestBrk.dir === 'BUY' ? latestBrk.top : latestBrk.bottom).toFixed(4));
            const nextPrice = nextTgt ? parseFloat(nextTgt.price.toFixed(4)) : null;
            levelBreakProjection = {
                tf: latestBrk.tf,
                dir: latestBrk.dir,
                brokenFrom: latestBrk.brokenFrom,
                brokenPrice: brokenRef,
                nextTargetPrice: nextPrice,
                nextTargetLabel: nextTgt?.label || null,
                summary: nextTgt
                    ? `Broke ${latestBrk.tf} ${latestBrk.brokenFrom} ($${brokenRef}) → Next ${nextTgt.label} ($${nextPrice})`
                    : `Broke ${latestBrk.tf} ${latestBrk.brokenFrom} ($${brokenRef}) → Open Run`
            };
        }

        const payload15M = {
            symbol: targetSymbol,
            activeStrategy: activeStrategyId,
            isAlertOnly: isForex,
            feedSource: isForex ? 'OANDA' : 'Delta Exchange India',
            spotReferencePrice: spotRef,
            timeframe: '15M',
            resolution: '15',
            livePrice: currentPrice,
            liveCandleOpen: live15.open,
            candleClose: b15.close,
            candleTime: new Date(b15.time).toISOString(),
            trend: strict4hTrend,
            trendConfluence: strict4hTrend === 'BULLISH' ? 'BUY_ONLY' : (strict4hTrend === 'BEARISH' ? 'SELL_ONLY' : 'WAIT_ALIGNMENT'),
            ema4h: parseFloat(candles240m[closed4Idx].close.toFixed(4)),
            ema200: parseFloat(b15.close.toFixed(4)),
            atr14: parseFloat(medRange15.toFixed(4)),
            setupBuilt: setupStatus === 'READY_FOR_EXECUTION',
            setupStatus,
            setupStatusLabel,
            targetZone,
            topDownLevels,
            levelBreakProjection,
            newsRegime,
            tradeCategory: '🎯 INTRADAY',
            expectedDuration: '~2 to 16 Hours',
            simpleExplanation,
            analysisTime: new Date().toISOString()
        };

        return {
            symbol: targetSymbol,
            activeStrategy: activeStrategyId,
            isAlertOnly: isForex,
            feedSource: isForex ? 'OANDA' : 'Delta Exchange India',
            spotReferencePrice: spotRef,
            livePrice: currentPrice,
            trend: strict4hTrend,
            macro4hTrend: strict4hTrend,
            trend1h: strict1hTrend,
            topDownLevels,
            levelBreakProjection,
            newsRegime,
            scalp15m: payload15M,
            intraday1h: payload15M,
            swing4h: null,
            bestSetup: payload15M,
            analysisTime: new Date().toISOString()
        };
    }

    /**
     * Strategy #2: QUANTORA_DLE_4H_1H_15M (Direction -> Location -> Execution, 3R)
     * 1-Yr Backtest (365d): +10.9R (29.4% Win, PF 1.07, fixed 3.0R target).
     */
    async analyzeDle4h1h15m(targetSymbol = this.symbol) {
        const activeStrategyId = 'QUANTORA_DLE_4H_1H_15M';
        const normSym = String(targetSymbol || '').toUpperCase();
        const isMetal = isGoldOrSilverAsset(normSym);
        const minSlFloor = isMetal ? 0.0045 : 0.007;
        const isForex = isForexAnalysisSymbol(targetSymbol);
        const spotRef = this.forexSpotPrices ? (this.forexSpotPrices.get(normSym) || null) : null;

        const [candles240m, candles60m, candles15m] = await Promise.all([
            this.fetchDeltaCandles(targetSymbol, '240', 30),
            this.fetchDeltaCandles(targetSymbol, '60', 14),
            this.fetchDeltaCandles(targetSymbol, '15', 7)
        ]);

        if (!Array.isArray(candles240m) || candles240m.length < 30 || !Array.isArray(candles60m) || candles60m.length < 50 || !Array.isArray(candles15m) || candles15m.length < 120) {
            return {
                symbol: targetSymbol,
                error: 'INSUFFICIENT_DATA',
                message: `Need 4H/1H/15M candles for DLE Strategy (got 4H=${candles240m?.length || 0}, 1H=${candles60m?.length || 0}, 15M=${candles15m?.length || 0})`
            };
        }

        this.reconcileShadowSignalsWithCandles(targetSymbol, candles15m);

        const closed4Idx = candles240m.length - 2;
        const closed1Idx = candles60m.length - 2;
        const closed15Idx = candles15m.length - 2;
        const b15 = candles15m[closed15Idx];
        const prev15 = candles15m[closed15Idx - 1];
        const live15 = candles15m[candles15m.length - 1];
        const wsTickPrice = this.livePrices ? this.livePrices.get(normSym) : null;
        const currentPrice = (typeof wsTickPrice === 'number' && wsTickPrice > 0) ? wsTickPrice : live15.close;

        const deadZoneEnabled = loadConfig().risk?.dead_zone_enabled === true;
        const dIst = new Date(b15.time + 19800000);
        const minsIst = dIst.getUTCHours() * 60 + dIst.getUTCMinutes();
        const inDeadZone = deadZoneEnabled && minsIst >= 180 && minsIst < 330;

        // Step 1: 4H Direction + Working Swing Range (50% Equilibrium)
        let trend4h = 'NEUTRAL';
        let eq4h = null;
        if (closed4Idx >= 10) {
            const swH = [];
            const swL = [];
            for (let i = 3; i <= closed4Idx - 3; i++) {
                let isH = true;
                let isL = true;
                for (let k = 1; k <= 3; k++) {
                    if (candles240m[i - k].high >= candles240m[i].high || candles240m[i + k].high > candles240m[i].high) isH = false;
                    if (candles240m[i - k].low <= candles240m[i].low || candles240m[i + k].low < candles240m[i].low) isL = false;
                }
                if (isH) swH.push(candles240m[i].high);
                if (isL) swL.push(candles240m[i].low);
            }
            if (swH.length >= 2 && swL.length >= 2) {
                const h2 = swH[swH.length - 1];
                const h1 = swH[swH.length - 2];
                const l2 = swL[swL.length - 1];
                const l1 = swL[swL.length - 2];
                const c4h = candles240m[closed4Idx].close;
                if (h2 > h1 && l2 > l1 && c4h > l2) {
                    trend4h = 'BULLISH';
                    eq4h = (l2 + Math.max(h2, c4h)) / 2;
                } else if (h2 < h1 && l2 < l1 && c4h < h2) {
                    trend4h = 'BEARISH';
                    eq4h = (h2 + Math.min(l2, c4h)) / 2;
                }
            }
        }

        // Step 2: 1H Location POIs (S&D / OB / Flip / Sweep + BOS + FVG/Flip/Sweep)
        const sw1H = [];
        const sw1L = [];
        for (let i = 3; i <= closed1Idx - 2; i++) {
            let isH = true;
            let isL = true;
            for (let k = i - 3; k <= i + 2; k++) {
                if (k === i) continue;
                if (candles60m[k].high >= candles60m[i].high) isH = false;
                if (candles60m[k].low <= candles60m[i].low) isL = false;
            }
            if (isH) sw1H.push({ idx: i, confirmedAt: i + 2, price: candles60m[i].high });
            if (isL) sw1L.push({ idx: i, confirmedAt: i + 2, price: candles60m[i].low });
        }

        const vis1H = [];
        const vis1L = [];
        let p1H = 0;
        let p1L = 0;
        const pois = [];
        const brokenPois = [];

        for (let i = 15; i <= closed1Idx; i++) {
            while (p1H < sw1H.length && sw1H[p1H].confirmedAt <= i) {
                vis1H.push(sw1H[p1H++]);
                if (vis1H.length > 20) vis1H.shift();
            }
            while (p1L < sw1L.length && sw1L[p1L].confirmedAt <= i) {
                vis1L.push(sw1L[p1L++]);
                if (vis1L.length > 20) vis1L.shift();
            }
            const med1h = this.computeMedianCandleRange(candles60m, i + 1, 20) || Math.max(1e-6, candles60m[i].high - candles60m[i].low);
            const barI = candles60m[i];

            for (const old of pois) {
                if (!old.broken && ((old.side === 'BUY' && barI.close < old.fullBot) || (old.side === 'SELL' && barI.close > old.fullTop))) {
                    old.broken = true;
                    brokenPois.push(old);
                    if (brokenPois.length > 20) brokenPois.shift();
                }
            }

            for (let legLen = 1; legLen <= 4; legLen++) {
                const origIdx = i - legLen;
                if (origIdx < 4) continue;
                const orig = candles60m[origIdx];
                const origRed = orig.close < orig.open;
                const origGreen = orig.close > orig.open;
                if (!origRed && !origGreen) continue;
                const side = origRed ? 'BUY' : 'SELL';

                let strongBars = 0;
                let hasFvg = false;
                for (let m = origIdx + 1; m <= i; m++) {
                    const bm = candles60m[m];
                    const body = Math.abs(bm.close - bm.open);
                    if ((side === 'BUY' ? bm.close > bm.open : bm.close < bm.open) && body >= med1h * 1.0) strongBars++;
                    if (m >= origIdx + 2) {
                        if (side === 'BUY' && bm.low > candles60m[m - 2].high) hasFvg = true;
                        if (side === 'SELL' && bm.high < candles60m[m - 2].low) hasFvg = true;
                    }
                }
                if (strongBars < 1) continue;

                const refH = vis1H.filter(h => h.idx < origIdx).slice(-1)[0]?.price ?? Math.max(...candles60m.slice(Math.max(0, origIdx - 8), origIdx).map(x => x.high));
                const refL = vis1L.filter(l => l.idx < origIdx).slice(-1)[0]?.price ?? Math.min(...candles60m.slice(Math.max(0, origIdx - 8), origIdx).map(x => x.low));
                if (!(side === 'BUY' ? barI.close > refH : barI.close < refL)) continue;

                const fullTop = orig.high;
                const fullBot = orig.low;
                const top = side === 'BUY' ? Math.max(orig.open, orig.close) : orig.high;
                const bot = side === 'BUY' ? orig.low : Math.min(orig.open, orig.close);
                const isFlip = brokenPois.some(op => op.side !== side && fullTop >= op.fullBot && fullBot <= op.fullTop);
                const sweptRecent = side === 'BUY'
                    ? vis1L.some(l => l.idx < origIdx && (origIdx - l.idx) <= 20 && Math.min(orig.low, candles60m[origIdx - 1].low) < l.price)
                    : vis1H.some(h => h.idx < origIdx && (origIdx - h.idx) <= 20 && Math.max(orig.high, candles60m[origIdx - 1].high) > h.price);

                if (!isFlip && !sweptRecent && !hasFvg) continue;

                if (!pois.some(p => p.origTime === orig.time && p.side === side)) {
                    pois.push({
                        closeTime: barI.time + 3600000,
                        origTime: orig.time,
                        side,
                        top,
                        bot,
                        fullTop,
                        fullBot,
                        isFlip,
                        sweptRecent,
                        hasFvg,
                        broken: false,
                        inv: false,
                        tapped: false,
                        tapBar: -1,
                        tapLow: Infinity,
                        tapHigh: -Infinity,
                        mitigatedBeforeLatest: false
                    });
                }
                break;
            }
        }

        const med15 = this.computeMedianCandleRange(candles15m, closed15Idx + 1, 20) || Math.max(1e-6, b15.high - b15.low);
        for (const p of pois) {
            if (b15.time - p.closeTime > 48 * 3600000) {
                p.inv = true;
                continue;
            }
            for (let j = 0; j <= closed15Idx; j++) {
                const bj = candles15m[j];
                if (bj.time + 900000 <= p.closeTime) continue;
                if (p.side === 'BUY') {
                    if (bj.close < p.fullBot) {
                        p.inv = true;
                        break;
                    }
                    if (bj.low <= p.top && bj.high >= p.fullBot) {
                        if (!p.tapped) {
                            p.tapped = true;
                            p.tapBar = j;
                        }
                        p.tapLow = Math.min(p.tapLow, bj.low);
                        if (j < closed15Idx && bj.low <= (p.top + p.fullBot) / 2) {
                            p.mitigatedBeforeLatest = true;
                        }
                    } else if (p.tapped && (j - p.tapBar) > 12) {
                        p.tapped = false;
                        p.tapLow = Infinity;
                    }
                } else {
                    if (bj.close > p.fullTop) {
                        p.inv = true;
                        break;
                    }
                    if (bj.high >= p.bot && bj.low <= p.fullTop) {
                        if (!p.tapped) {
                            p.tapped = true;
                            p.tapBar = j;
                        }
                        p.tapHigh = Math.max(p.tapHigh, bj.high);
                        if (j < closed15Idx && bj.high >= (p.fullTop + p.bot) / 2) {
                            p.mitigatedBeforeLatest = true;
                        }
                    } else if (p.tapped && (j - p.tapBar) > 12) {
                        p.tapped = false;
                        p.tapHigh = -Infinity;
                    }
                }
            }
        }

        let setupStatus = 'NO_DISPLACEMENT_ZONE';
        let setupStatusLabel = `⏳ 4H ${trend4h} — WAITING FOR 1H DISCOUNT/PREMIUM POI + 15M CONFIRM`;
        let targetZone = null;

        const buildDleTrade = (p, status, label, entryRef) => {
            const fill = entryRef;
            const slRef = p.side === 'BUY' ? Math.min(p.fullBot, p.tapLow) : Math.max(p.fullTop, p.tapHigh);
            const rawDist = p.side === 'BUY' ? fill - (slRef - med15 * 0.35) : (slRef + med15 * 0.35) - fill;
            const dist = Math.min(fill * 0.03, Math.max(fill * minSlFloor, rawDist));
            const slVal = parseFloat((p.side === 'BUY' ? fill - dist : fill + dist).toFixed(4));
            const tpVal = parseFloat((p.side === 'BUY' ? fill + dist * 3.0 : fill - dist * 3.0).toFixed(4));
            const actualRisk = Math.abs(fill - slVal);
            const actualReward = Math.abs(tpVal - fill);
            const poiLabel = p.isFlip ? '1H Flip Zone' : (p.sweptRecent ? '1H Sweep+S&D' : '1H S&D + FVG');
            const distUsd = parseFloat(Math.abs(currentPrice - fill).toFixed(4));
            const distPct = parseFloat((((p.side === 'BUY' ? currentPrice - fill : fill - currentPrice) / Math.max(1e-9, currentPrice)) * 100).toFixed(2));

            setupStatus = status;
            setupStatusLabel = label;
            targetZone = {
                type: p.side === 'BUY' ? 'DEMAND' : 'SUPPLY',
                strategyTag: activeStrategyId,
                internalStrategyName: `DLE 4H→1H→15M (${poiLabel})`,
                tradeCategory: '🎯 INTRADAY • DLE 4H→1H→15M',
                expectedDuration: '~4 to 36 Hours',
                timeframe: '15M',
                side: p.side,
                top: parseFloat((p.side === 'BUY' ? p.top : p.fullTop).toFixed(4)),
                bottom: parseFloat((p.side === 'BUY' ? p.fullBot : p.bot).toFixed(4)),
                entryLimit: parseFloat(fill.toFixed(4)),
                sl: slVal,
                tp: tpVal,
                riskDist: parseFloat(actualRisk.toFixed(4)),
                rewardDist: parseFloat(actualReward.toFixed(4)),
                riskPct: parseFloat(((actualRisk / fill) * 100).toFixed(2)),
                rr: 3.0,
                rrr: '1:3',
                time: p.origTime,
                createdIdx: closed15Idx,
                distanceUsd: distUsd,
                distancePct: distPct
            };
        };

        if (!inDeadZone && trend4h !== 'NEUTRAL') {
            for (let zi = pois.length - 1; zi >= 0; zi--) {
                const p = pois[zi];
                if (p.inv) continue;
                if (p.side === 'BUY' && trend4h === 'BULLISH' && (eq4h === null || p.top <= eq4h) && p.tapped) {
                    const rng = Math.max(1e-9, b15.high - b15.low);
                    const body = b15.close - b15.open;
                    const lowWick = Math.min(b15.open, b15.close) - b15.low;
                    const prevLowWick = Math.min(prev15.open, prev15.close) - prev15.low;
                    const prevRng = Math.max(1e-9, prev15.high - prev15.low);
                    const conf1 = (b15.close > b15.open && prev15.close < prev15.open && b15.close >= prev15.open && body >= rng * 0.45) || (lowWick / rng >= 0.45 && b15.close > b15.open) || (prevLowWick / prevRng >= 0.45 && b15.close > b15.open && body >= med15 * 0.7);
                    const conf2 = b15.close > prev15.high;
                    const conf3 = b15.low >= p.tapLow && b15.close > p.fullBot;
                    if ((conf1 || conf2) && conf3 && b15.close > b15.open && b15.close > prev15.open) {
                        buildDleTrade(p, 'READY_FOR_EXECUTION', '🟢 READY — 4H BULLISH • 1H DISCOUNT POI + 15M CONFIRM (3R)', b15.close);
                        break;
                    }
                } else if (p.side === 'SELL' && trend4h === 'BEARISH' && (eq4h === null || p.bot >= eq4h) && p.tapped) {
                    const rng = Math.max(1e-9, b15.high - b15.low);
                    const body = b15.open - b15.close;
                    const upWick = b15.high - Math.max(b15.open, b15.close);
                    const prevUpWick = prev15.high - Math.max(prev15.open, prev15.close);
                    const prevRng = Math.max(1e-9, prev15.high - prev15.low);
                    const conf1 = (b15.close < b15.open && prev15.close > prev15.open && b15.close <= prev15.open && body >= rng * 0.45) || (upWick / rng >= 0.45 && b15.close < b15.open) || (prevUpWick / prevRng >= 0.45 && b15.close < b15.open && body >= med15 * 0.7);
                    const conf2 = b15.close < prev15.low;
                    const conf3 = b15.high <= p.tapHigh && b15.close < p.fullTop;
                    if ((conf1 || conf2) && conf3 && b15.close < b15.open && b15.close < prev15.open) {
                        buildDleTrade(p, 'READY_FOR_EXECUTION', '🔴 READY — 4H BEARISH • 1H PREMIUM POI + 15M CONFIRM (3R)', b15.close);
                        break;
                    }
                }
            }

            if (!targetZone) {
                const watchPoi = [...pois].reverse().find(p =>
                    !p.inv &&
                    !p.mitigatedBeforeLatest &&
                    ((p.side === 'BUY' && trend4h === 'BULLISH' && (eq4h === null || p.top <= eq4h)) ||
                     (p.side === 'SELL' && trend4h === 'BEARISH' && (eq4h === null || p.bot >= eq4h)))
                );
                if (watchPoi) {
                    const poiMid = (watchPoi.top + watchPoi.bot) / 2;
                    buildDleTrade(watchPoi, 'WATCHING_QUANTORA_SETUP', `👀 WATCHING 1H ${watchPoi.side === 'BUY' ? 'DISCOUNT DEMAND' : 'PREMIUM SUPPLY'} POI ($${poiMid.toFixed(4)})`, poiMid);
                }
            }
        }

        const validBull = pois.filter(p => !p.inv && p.side === 'BUY' && (eq4h === null || p.top <= eq4h)).length;
        const validBear = pois.filter(p => !p.inv && p.side === 'SELL' && (eq4h === null || p.bot >= eq4h)).length;
        const eqTxt = eq4h !== null ? `Eq $${eq4h.toFixed(2)}` : 'No 4H Eq';
        const simpleExplanation = inDeadZone
            ? 'Dead-zone pause (03:00-05:30 IST). Waiting for liquid session.'
            : (targetZone && setupStatus === 'READY_FOR_EXECUTION')
                ? `DLE (${targetZone.side}): 4H ${trend4h} (${eqTxt}) | ${targetZone.internalStrategyName} tapped + 15M Confirm @ $${targetZone.entryLimit} | 3.0R.`
                : `DLE 4H→1H→15M (4H ${trend4h}, ${eqTxt}): ${validBull} Discount Demand & ${validBear} Premium Supply 1H POIs active (48h).`;

        const payload15M = {
            symbol: targetSymbol,
            activeStrategy: activeStrategyId,
            isAlertOnly: isForex,
            feedSource: isForex ? 'OANDA' : 'Delta Exchange India',
            spotReferencePrice: spotRef,
            timeframe: '15M',
            resolution: '15',
            livePrice: currentPrice,
            liveCandleOpen: live15.open,
            candleClose: b15.close,
            candleTime: new Date(b15.time).toISOString(),
            trend: trend4h,
            trendConfluence: trend4h === 'BULLISH' ? 'BUY_ONLY' : (trend4h === 'BEARISH' ? 'SELL_ONLY' : 'WAIT_ALIGNMENT'),
            ema4h: parseFloat(candles240m[closed4Idx].close.toFixed(4)),
            ema200: parseFloat(b15.close.toFixed(4)),
            atr14: parseFloat(med15.toFixed(4)),
            setupBuilt: setupStatus === 'READY_FOR_EXECUTION',
            setupStatus,
            setupStatusLabel,
            targetZone,
            tradeCategory: '🎯 INTRADAY',
            expectedDuration: '~4 to 36 Hours',
            simpleExplanation,
            analysisTime: new Date().toISOString()
        };

        return {
            symbol: targetSymbol,
            activeStrategy: activeStrategyId,
            isAlertOnly: isForex,
            feedSource: isForex ? 'OANDA' : 'Delta Exchange India',
            spotReferencePrice: spotRef,
            livePrice: currentPrice,
            trend: trend4h,
            macro4hTrend: trend4h,
            trend1h: trend4h,
            scalp15m: payload15M,
            intraday1h: payload15M,
            swing4h: null,
            bestSetup: payload15M,
            analysisTime: new Date().toISOString()
        };
    }

    /**
     * Single Unified Quantora Top-Down S&D Strategy Dispatcher (6M -> 3M -> 1W -> 1D -> 4H -> 1H -> 15M)
     */
    async analyzeMultiTimeframe(targetSymbol = this.symbol, _strategyOverride = null) {
        try {
            return await this.analyzeSmcObFvg15m(targetSymbol);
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

            const liveConf = loadConfig();
            const activeStrategy = normalizeStrategyId(liveConf.risk?.active_strategy);
            const multiStepEnabled = liveConf.risk?.multi_step_trailing !== false;
            const halfShieldEnabled = liveConf.risk?.half_risk_shield === true;
            const dynamicTpEnabled = liveConf.risk?.dynamic_tp_extension === true;
            const maxTrackLockR = dynamicTpEnabled
                ? 4.55
                : (activeStrategy === 'QUANTORA_TOPDOWN_SD_15M' || activeStrategy === 'QUANTORA_SMC_OB_FVG_15M' || activeStrategy === 'QUANTORA_PRO_52_DAILY2' || activeStrategy === 'QUANTORA_PRO_SNIPER_15M' || activeStrategy === 'QUANTORA_DLE_4H_1H_15M' || activeStrategy === 'QUANTORA_ICT_SHARK_15M' || activeStrategy === 'QUANTORA_MATH_1H_15M' || activeStrategy === 'QUANTORA_SD_MQL5_15M' || activeStrategy === 'QUANTORA_4H_15M_5M_FVG' || activeStrategy === 'QUANTORA_LIQ_IMB_15M' || activeStrategy === 'QUANTORA_IMBALANCE_15M')
                    ? 3.95
                    : (multiStepEnabled ? 1.65 : (halfShieldEnabled ? -0.45 : -999));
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
                    const seenAcctKeys = new Set();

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
                        const posKey = `${acct.userId}_${slOrder.id}`;
                        seenAcctKeys.add(posKey);
                        const isBuy = pos.side === 'BUY';

                        let oneR = this.positionInitialOneR.get(posKey);
                        if (!oneR || oneR <= 0) {
                            const slDist = Math.abs(pos.entryPrice - oldSl);
                            const tpDist = tpPrice > 0 ? Math.abs(tpPrice - pos.entryPrice) : 0;
                            const slIsLossSide = isBuy ? oldSl < pos.entryPrice : oldSl > pos.entryPrice;
                            const baseRrr = isGoldOrSilverAsset(sym) ? 2.2 : 2.5;
                            // Always use actual Entry->SL distance when SL is still on the loss side (unless SL was already halved/buffered below ~0.35R before a restart).
                            if (slIsLossSide && slDist > 0 && (tpDist <= 0 || (tpDist / slDist) <= 3.5)) {
                                oneR = slDist;
                            } else if (tpDist > 0) {
                                oneR = tpDist / baseRrr;
                            } else {
                                oneR = slDist;
                            }
                            if (oneR > 0) {
                                this.positionInitialOneR.set(posKey, oneR);
                            }
                        }
                        if (!oneR || oneR <= 0) continue;

                        const currentLockR = isBuy
                            ? (oldSl - pos.entryPrice) / oneR
                            : (pos.entryPrice - oldSl) / oneR;
                        const currentTpR = tpPrice > 0
                            ? (isBuy ? (tpPrice - pos.entryPrice) / oneR : (pos.entryPrice - tpPrice) / oneR)
                            : 0;
                        let initialTpR = this.positionInitialTpR.get(posKey);
                        if ((!initialTpR || initialTpR <= 0) && currentTpR > 0) {
                            initialTpR = currentTpR;
                            this.positionInitialTpR.set(posKey, initialTpR);
                        }

                        if (currentLockR >= maxTrackLockR) continue;

                        const list = newMap.get(sym) || [];
                        list.push({
                            symbol: sym,
                            userId: acct.userId,
                            role: acct.role,
                            accountConfig: acct.config,
                            lockKey: posKey,
                            productId: Number(slOrder.product_id),
                            side: pos.side,
                            positionSize: Math.max(1, Math.round(Number(pos.size || 1))),
                            entryPrice: pos.entryPrice,
                            slOrderId: Number(slOrder.id),
                            slLimitPrice: slOrder.limit_price ? parseFloat(slOrder.limit_price) : null,
                            oldSl,
                            currentSl: oldSl,
                            currentLockR,
                            oneR,
                            tpPrice: tpPrice || null,
                            tpOrderId: tpOrder && tpOrder.id ? Number(tpOrder.id) : null,
                            tpProductId: tpOrder && tpOrder.product_id ? Number(tpOrder.product_id) : Number(slOrder.product_id),
                            tpHasStopPrice: Boolean(tpOrder && tpOrder.stop_price && parseFloat(tpOrder.stop_price) > 0),
                            tpLimitPrice: tpOrder && tpOrder.limit_price ? parseFloat(tpOrder.limit_price) : null,
                            currentTpR,
                            initialTpR: initialTpR || currentTpR
                        });
                        newMap.set(sym, list);
                    }

                    const acctPrefix = `${acct.userId}_`;
                    for (const cachedKey of this.positionInitialOneR.keys()) {
                        if (cachedKey.startsWith(acctPrefix) && !seenAcctKeys.has(cachedKey)) {
                            this.positionInitialOneR.delete(cachedKey);
                            this.positionInitialTpR.delete(cachedKey);
                            this.partialBookedLocks.delete(cachedKey);
                        }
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
        const activeStrategy = normalizeStrategyId(config.risk?.active_strategy);
        const multiStepEnabled = config.risk?.multi_step_trailing !== false;
        const halfShieldEnabled = config.risk?.half_risk_shield === true;
        const dynamicTpEnabled = config.risk?.dynamic_tp_extension === true;

        for (const item of list) {
            const lockKey = item.lockKey || String(item.slOrderId);
            if (this.breakevenLocks.has(lockKey)) continue;

            const isBuy = item.side === 'BUY';
            const liveR = isBuy
                ? (livePrice - item.entryPrice) / item.oneR
                : (item.entryPrice - livePrice) / item.oneR;

            let targetStep = null;

            if (activeStrategy === 'QUANTORA_TOPDOWN_SD_15M' || activeStrategy === 'QUANTORA_PRO_52_DAILY2') {
                // V4 Top-Down S&D Unified Strategy (52.4% Win, 2.19/d, +74.2R, PF 1.18, Positive H1 + H2):
                // >1 lot: at +1.25R bank 50% partial profit & lock SL to +0.10R, letting runner complete 1:2.0 TP cleanly.
                // 1 lot: lock SL to +0.10R once +1.50R hits (safe E3 shield).
                if (item.positionSize > 1) {
                    if (liveR >= 1.25 && !this.partialBookedLocks.has(lockKey)) {
                        targetStep = {
                            triggerR: 1.25,
                            lockR: 0.10,
                            tpR: null,
                            partialBookAt2R: true,
                            tag: 'QUANTORA_TOPDOWN_PARTIAL_1_25R',
                            label: '+1.25R Hit -> 50% Partial Booked & SL Locked +0.10R (Runner -> 1:2.0)'
                        };
                    } else if (halfShieldEnabled && liveR >= 0.75 && item.currentLockR < -0.55) {
                        targetStep = { triggerR: 0.75, lockR: -0.5, tpR: null, tag: 'SHIELD_HALF_R', label: '+0.75R Hit -> -0.5R Half-Risk Shield' };
                    }
                } else if (liveR >= 1.50 && item.currentLockR < 0.08) {
                    targetStep = {
                        triggerR: 1.50,
                        lockR: 0.10,
                        tpR: null,
                        tag: 'QUANTORA_TOPDOWN_1LOT_BE_1_50R',
                        label: '+1.50R Hit -> SL Locked +0.10R (1-Lot E3 Shield)'
                    };
                } else if (halfShieldEnabled && liveR >= 0.75 && item.currentLockR < -0.55) {
                    targetStep = { triggerR: 0.75, lockR: -0.5, tpR: null, tag: 'SHIELD_HALF_R', label: '+0.75R Hit -> -0.5R Half-Risk Shield' };
                }
            } else if (item.positionSize > 1) {
                // Multi-Lot (> 1 Lot) Mode: Initial SL & TP placed at 1:2.0.
                // Just before 1:2 (1.88R), extend exchange TP to 3.5R so all lots aren't auto-closed before partial booking;
                // at 2.00R (1:2 complete), book 50% partial profit, lock SL at +0.50R, and extend remaining TP to 1:3.5 -> 1:4.0.
                if (liveR >= 3.30 && this.partialBookedLocks.has(lockKey) && (item.currentLockR < 1.95 || (item.tpOrderId && item.currentTpR < 3.9))) {
                    targetStep = {
                        triggerR: 3.30,
                        lockR: 2.00,
                        tpR: 4.0,
                        tag: 'QUANTORA_EXT_4R',
                        label: '+3.30R Runner -> SL Locked +2.00R & TP Extended to 1:4.0'
                    };
                } else if (liveR >= 2.00 && !this.partialBookedLocks.has(lockKey)) {
                    targetStep = {
                        triggerR: 2.00,
                        lockR: 0.50,
                        tpR: 3.5,
                        partialBookAt2R: true,
                        tag: 'QUANTORA_1_2_PARTIAL_EXT',
                        label: '1:2.0 Booked (50% Partial) -> SL +0.50R & TP Extended to 1:3.5'
                    };
                } else if (liveR >= 1.88 && !this.partialBookedLocks.has(lockKey) && item.tpOrderId && item.currentTpR < 3.2) {
                    targetStep = {
                        triggerR: 1.88,
                        lockR: item.currentLockR,
                        tpR: 3.5,
                        tag: 'QUANTORA_PRE_2R_TP_EXT',
                        label: '+1.88R Near 1:2 -> Extending Multi-Lot TP to 1:3.5 for Partial Booking'
                    };
                } else if (multiStepEnabled && liveR >= 1.50 && item.currentLockR < 0.08) {
                    targetStep = {
                        triggerR: 1.50,
                        lockR: 0.10,
                        tpR: null,
                        tag: 'QUANTORA_PRO_BE_1_5R',
                        label: '+1.50R Hit -> SL Locked +0.10R Pro Breakeven'
                    };
                } else if (halfShieldEnabled && liveR >= 0.75 && item.currentLockR < -0.55) {
                    targetStep = { triggerR: 0.75, lockR: -0.5, tpR: null, tag: 'SHIELD_HALF_R', label: '+0.75R Hit -> -0.5R Half-Risk Shield' };
                }
            } else if (multiStepEnabled && liveR >= 1.50 && item.currentLockR < 0.08) {
                // Pro Breakeven Shield (E3 Verified +80.0R, 47.3% W+BE, PF 1.20): lock +0.10R once price reaches +1.50R
                targetStep = {
                    triggerR: 1.50,
                    lockR: 0.10,
                    tpR: null,
                    tag: 'QUANTORA_PRO_BE_1_5R',
                    label: '+1.50R Hit -> SL Locked +0.10R Pro Breakeven'
                };
            } else if (halfShieldEnabled && liveR >= 0.75 && item.currentLockR < -0.55) {
                // Single-Lot (1 Lot): Keep fixed initial SL/TP at 1:2.0 and book full 1:2 profit cleanly
                targetStep = { triggerR: 0.75, lockR: -0.5, tpR: null, tag: 'SHIELD_HALF_R', label: '+0.75R Hit -> -0.5R Half-Risk Shield' };
            }

            if (!targetStep) continue;

            const decimals = item.entryPrice < 5 ? 4 : item.entryPrice < 200 ? 3 : 2;
            const newSlRaw = isBuy
                ? item.entryPrice + (item.oneR * targetStep.lockR)
                : item.entryPrice - (item.oneR * targetStep.lockR);
            const newSl = parseFloat(newSlRaw.toFixed(decimals));
            const needsSlUpdate = (item.currentLockR < targetStep.lockR - 0.05) && (isBuy ? newSl > item.currentSl : newSl < item.currentSl);

            const needsTpExtend = Boolean(
                targetStep.tpR &&
                item.tpOrderId &&
                item.currentTpR < (targetStep.tpR - 0.08)
            );

            if (!needsSlUpdate && !needsTpExtend) {
                item.currentLockR = Math.max(item.currentLockR, targetStep.lockR);
                continue;
            }

            this.breakevenLocks.add(lockKey);
            try {
                let remainingSizeForBracket = null;
                // 0. If 1:2 complete and more than 1 lot open, book 50% partial profit at market & trail remainder to 1:3
                if (targetStep.partialBookAt2R && item.positionSize > 1 && !this.partialBookedLocks.has(lockKey)) {
                    this.partialBookedLocks.add(lockKey);
                    const bookLots = Math.max(1, Math.floor(item.positionSize / 2));
                    const remainLots = Math.max(1, item.positionSize - bookLots);
                    const closeRes = await sendDeltaOrder(
                        {
                            product_id: item.productId,
                            size: bookLots,
                            side: isBuy ? 'sell' : 'buy',
                            order_type: 'market_order',
                            reduce_only: true
                        },
                        item.accountConfig || config
                    );
                    const bookOk = Boolean(closeRes && (closeRes.response?.success || (closeRes.http_status >= 200 && closeRes.http_status < 300)));
                    if (bookOk) {
                        item.positionSize = remainLots;
                        remainingSizeForBracket = remainLots;
                        this.logMessage(`💰 [${targetStep.triggerR}R PARTIAL BOOK - ${item.role || 'ADMIN'} - ${sym}] Closed ${bookLots} lot(s) at +${liveR.toFixed(2)}R ($${livePrice}); holding ${remainLots} lot(s) to 1:${targetStep.tpR || '2.0'}.`);
                        if (item.tpOrderId) {
                            await editDeltaTakeProfitOrder(item.accountConfig || config, {
                                orderId: item.tpOrderId,
                                productId: item.tpProductId || item.productId,
                                size: remainLots
                            }).catch(() => {});
                        }
                    } else {
                        this.partialBookedLocks.delete(lockKey);
                        this.logMessage(`⚠️ [1:2 PARTIAL BOOK FAILED - ${item.role || 'ADMIN'} - ${sym}] ${closeRes?.error || closeRes?.response?.error?.message || 'Exchange rejected reduce-only close'}`);
                    }
                }

                // 1. Push Take-Profit further out first so price doesn't clip old ceiling during strong impulse
                if (needsTpExtend) {
                    const newTpRaw = isBuy
                        ? item.entryPrice + (item.oneR * targetStep.tpR)
                        : item.entryPrice - (item.oneR * targetStep.tpR);
                    const newTp = parseFloat(newTpRaw.toFixed(decimals));
                    const improvesTp = !item.tpPrice || (isBuy ? newTp > item.tpPrice : newTp < item.tpPrice);
                    if (improvesTp) {
                        const tpRes = await editDeltaTakeProfitOrder(item.accountConfig || config, {
                            orderId: item.tpOrderId,
                            productId: item.tpProductId || item.productId,
                            stopPrice: (item.tpHasStopPrice || !item.tpLimitPrice) ? newTp : null,
                            limitPrice: item.tpLimitPrice ? newTp : null
                        });
                        if (tpRes.success) {
                            const prevTp = item.tpPrice;
                            item.tpPrice = newTp;
                            item.currentTpR = targetStep.tpR;
                            this.logMessage(`🚀 [DYN TP STEP-UP - ${item.role || 'ADMIN'} - ${sym}] ${targetStep.label} (Live $${livePrice})! Extended TP #${item.tpOrderId} from $${prevTp} -> $${newTp} (+${targetStep.tpR}R).`);
                        } else {
                            this.logMessage(`⚠️ [DYN TP EDIT SKIPPED - ${item.role || 'ADMIN'} - ${sym}] Delta TP edit failed: ${tpRes.error}`);
                        }
                    } else {
                        item.currentTpR = Math.max(item.currentTpR, targetStep.tpR);
                    }
                }

                // 2. Simultaneously lock trailing Stop-Loss profit
                if (needsSlUpdate) {
                    const res = await editDeltaStopLossOrder(item.accountConfig || config, {
                        orderId: item.slOrderId,
                        productId: item.productId,
                        stopPrice: newSl,
                        limitPrice: item.slLimitPrice ? newSl : null,
                        size: remainingSizeForBracket || undefined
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
                } else if (!isBuy ? newSl >= item.currentSl : newSl <= item.currentSl) {
                    item.currentLockR = Math.max(item.currentLockR, targetStep.lockR);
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

    getIstDayKey(tsMs = Date.now()) {
        const ms = Number.isFinite(Number(tsMs)) ? Number(tsMs) : Date.now();
        return new Date(ms + 19800000).toISOString().slice(0, 10);
    }

    buildDailySignalSlotKey(sym, side, tsMs = Date.now()) {
        const cleanSym = String(sym || 'UNKNOWN').toUpperCase();
        const cleanSide = String(side || 'BUY').toUpperCase();
        const bucket5m = Math.floor((Number(tsMs) || Date.now()) / 300000);
        return `${cleanSym}_${cleanSide}_${bucket5m}`;
    }

    recordExecutedDailySlot(sym, side, tsMs = Date.now()) {
        const dayKey = this.getIstDayKey(tsMs);
        const slotKey = this.buildDailySignalSlotKey(sym, side, tsMs);
        if (!this.dailyExecutedSlots.has(dayKey)) {
            if (this.dailyExecutedSlots.size > 4) {
                const oldest = [...this.dailyExecutedSlots.keys()].sort()[0];
                if (oldest) this.dailyExecutedSlots.delete(oldest);
            }
            this.dailyExecutedSlots.set(dayKey, new Set());
        }
        this.dailyExecutedSlots.get(dayKey).add(slotKey);
        return this.dailyExecutedSlots.get(dayKey).size;
    }

    getTodayExecutedTradeCount(dayKey = this.getIstDayKey()) {
        const set = this.dailyExecutedSlots.get(dayKey);
        return set ? set.size : 0;
    }

    resetHistoryFrom(fromIso) {
        const parsed = fromIso ? new Date(fromIso) : new Date('2026-12-26T00:00:00+05:30');
        const cutoffMs = Number.isNaN(parsed.getTime()) ? new Date('2026-12-26T00:00:00+05:30').getTime() : parsed.getTime();
        this.statsStartIso = new Date(cutoffMs).toISOString();
        this.statsStartMs = cutoffMs;
        this.executionAuditLogs = this.executionAuditLogs.filter(x => new Date(x.time || 0).getTime() >= cutoffMs);
        this.shadowSignals = this.shadowSignals.filter(x => new Date(x.time || 0).getTime() >= cutoffMs);
        this.dailyExecutedSlots.clear();
        for (const r of this.executionAuditLogs) {
            if (String(r.status || '').toUpperCase() === 'EXECUTED' && !isForexAnalysisSymbol(r.symbol)) {
                this.recordExecutedDailySlot(r.symbol, r.side, new Date(r.time || 0).getTime());
            }
        }
        if (this.latestStatus?.lastSignal?.time && new Date(this.latestStatus.lastSignal.time).getTime() < cutoffMs) {
            this.latestStatus.lastSignal = null;
        }
        this.logMessage(`🧹 [HISTORY RESET] Tracking trades & win rate cleanly from ${this.statsStartIso}`);
    }

    deleteUnexecutedLogs({ mode = '', id = '', symbol = '', createdAt = '' } = {}) {
        const cleanMode = String(mode || '').trim().toUpperCase();
        const cleanId = String(id || '').trim();
        const cleanSym = String(symbol || '').trim().toUpperCase();
        const targetMs = createdAt ? new Date(createdAt).getTime() : NaN;

        const isUnexecuted = (r) => {
            const st = String(r?.status || '').toUpperCase();
            return st === 'BLOCKED_MARGIN' || st === 'REJECTED';
        };
        const isMargin = (r) => {
            const st = String(r?.status || '').toUpperCase();
            const rsn = String(r?.rejectReason || r?.errorMessage || r?.reason || '').toUpperCase();
            return st === 'BLOCKED_MARGIN' || rsn.includes('MARGIN') || rsn.includes('LIQUIDATION');
        };
        const shouldRemove = (r) => {
            if (!isUnexecuted(r)) return false;
            if (cleanMode === 'MARGIN') return isMargin(r);
            if (cleanMode === 'OTHER') return String(r?.status || '').toUpperCase() === 'REJECTED' && !isMargin(r);
            if (cleanMode === 'ALL') return true;
            if (cleanId && !cleanId.startsWith('sh_') && String(r?.id || '') === cleanId) return true;
            if (cleanSym && Number.isFinite(targetMs)) {
                const rSym = String(r?.symbol || '').toUpperCase();
                const rMs = new Date(r?.time || r?.createdAt || 0).getTime();
                if (rSym === cleanSym && Number.isFinite(rMs) && Math.abs(rMs - targetMs) <= 90000) return true;
            }
            return false;
        };

        const beforeAudit = this.executionAuditLogs.length;
        const beforeShadow = this.shadowSignals.length;
        this.executionAuditLogs = this.executionAuditLogs.filter(r => !shouldRemove(r));
        this.shadowSignals = this.shadowSignals.filter(r => !shouldRemove(r));
        const removedAudit = beforeAudit - this.executionAuditLogs.length;
        const removedShadow = beforeShadow - this.shadowSignals.length;

        if (this.latestStatus?.lastSignal && shouldRemove(this.latestStatus.lastSignal)) {
            this.latestStatus.lastSignal = null;
        }
        return { removedAudit, removedShadow };
    }

    async loadExecutionAuditLogs() {
        try {
            const rows = await getRecentExecutionAuditFromDb(150, this.statsStartIso);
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
                    rejectReason: r.errorMessage || null,
                    shadowOutcome: r.shadowOutcome || null,
                    shadowExitPrice: r.shadowExitPrice || null,
                    shadowClosedAt: r.shadowClosedAt ? new Date(r.shadowClosedAt).toISOString() : null
                }));
                this.dailyExecutedSlots.clear();
                for (const r of this.executionAuditLogs) {
                    if (String(r.status || '').toUpperCase() === 'EXECUTED' && !isForexAnalysisSymbol(r.symbol)) {
                        this.recordExecutedDailySlot(r.symbol, r.side, new Date(r.time || 0).getTime());
                    }
                }
                this.shadowSignals = this.executionAuditLogs.filter(r => {
                    const st = String(r.status || '').toUpperCase();
                    return (st === 'BLOCKED_MARGIN' || st === 'REJECTED') &&
                        Number(r.entryPrice) > 0 && Number(r.stopLoss) > 0 && Number(r.takeProfit) > 0;
                }).map(r => ({
                    ...r,
                    shadowOutcome: r.shadowOutcome || 'OPEN'
                }));
            }
        } catch (_) {}
    }

    async checkShadowSignalsOnTick(sym, livePrice) {
        if (!Array.isArray(this.shadowSignals) || this.shadowSignals.length === 0) return;
        const symUp = String(sym || '').toUpperCase();
        const px = Number(livePrice);
        if (!(px > 0)) return;
        const nowIso = new Date().toISOString();
        for (const sig of this.shadowSignals) {
            if (String(sig.symbol || '').toUpperCase() !== symUp) continue;
            if (sig.shadowOutcome && sig.shadowOutcome !== 'OPEN') continue;
            const sl = Number(sig.stopLoss || 0);
            const tp = Number(sig.takeProfit || 0);
            if (!(sl > 0 && tp > 0)) continue;

            let hit = null;
            let exitPx = null;
            if (sig.side === 'BUY') {
                if (px <= sl) { hit = 'SL_HIT'; exitPx = sl; }
                else if (px >= tp) { hit = 'TP_HIT'; exitPx = tp; }
            } else {
                if (px >= sl) { hit = 'SL_HIT'; exitPx = sl; }
                else if (px <= tp) { hit = 'TP_HIT'; exitPx = tp; }
            }
            if (!hit) continue;
            sig.shadowOutcome = hit;
            sig.shadowExitPrice = exitPx;
            sig.shadowClosedAt = nowIso;
            const auditRow = this.executionAuditLogs.find(a => a.id === sig.id);
            if (auditRow) {
                auditRow.shadowOutcome = hit;
                auditRow.shadowExitPrice = exitPx;
                auditRow.shadowClosedAt = nowIso;
            }
            this.logMessage(`📊 [SHADOW TRACKER ${symUp}] ${sig.side} Unexecuted Signal ${hit === 'TP_HIT' ? '✅ HIT TP' : '❌ HIT SL'} @ $${exitPx}`);
            updateShadowSignalOutcomeInDb(sig.id, hit, exitPx, nowIso).catch(() => {});
        }
    }

    reconcileShadowSignalsWithCandles(sym, candles15m) {
        if (!Array.isArray(this.shadowSignals) || !Array.isArray(candles15m) || candles15m.length === 0) return;
        const symUp = String(sym || '').toUpperCase();
        for (const sig of this.shadowSignals) {
            if (String(sig.symbol || '').toUpperCase() !== symUp) continue;
            if (sig.shadowOutcome && sig.shadowOutcome !== 'OPEN') continue;
            const sl = Number(sig.stopLoss || 0);
            const tp = Number(sig.takeProfit || 0);
            if (!(sl > 0 && tp > 0)) continue;
            const startMs = new Date(sig.time || 0).getTime();
            for (const bar of candles15m) {
                if (!bar || (Number.isFinite(startMs) && bar.time + 900000 < startMs)) continue;
                let hit = null;
                let exitPx = null;
                if (sig.side === 'BUY') {
                    if (bar.low <= sl) { hit = 'SL_HIT'; exitPx = sl; }
                    else if (bar.high >= tp) { hit = 'TP_HIT'; exitPx = tp; }
                } else {
                    if (bar.high >= sl) { hit = 'SL_HIT'; exitPx = sl; }
                    else if (bar.low <= tp) { hit = 'TP_HIT'; exitPx = tp; }
                }
                if (hit) {
                    const closedIso = new Date(bar.time + 900000).toISOString();
                    sig.shadowOutcome = hit;
                    sig.shadowExitPrice = exitPx;
                    sig.shadowClosedAt = closedIso;
                    const auditRow = this.executionAuditLogs.find(a => a.id === sig.id);
                    if (auditRow) {
                        auditRow.shadowOutcome = hit;
                        auditRow.shadowExitPrice = exitPx;
                        auditRow.shadowClosedAt = closedIso;
                    }
                    updateShadowSignalOutcomeInDb(sig.id, hit, exitPx, closedIso).catch(() => {});
                    break;
                }
            }
        }
    }

    recordExecutionAudit(entry) {
        const rawStatus = String(entry.status || 'REJECTED').toUpperCase();
        const isUnexecuted = rawStatus === 'BLOCKED_MARGIN' || rawStatus === 'REJECTED';
        const hasBracket = Number(entry.entryPrice) > 0 && Number(entry.stopLoss) > 0 && Number(entry.takeProfit) > 0;
        const normalized = {
            id: entry.id || `bot_${Date.now()}_${Math.random().toString(36).slice(2, 6)}`,
            time: entry.time || new Date().toISOString(),
            symbol: String(entry.symbol || 'UNKNOWN').toUpperCase(),
            side: String(entry.side || 'BUY').toUpperCase(),
            tradeCategory: entry.tradeCategory || '🎯 INTRADAY',
            internalStrategy: entry.internalStrategy || null,
            internalStrategyName: entry.internalStrategyName || null,
            entryPrice: Number(entry.entryPrice) || 0,
            stopLoss: Number(entry.stopLoss) || 0,
            takeProfit: Number(entry.takeProfit) || 0,
            size: entry.size || 1,
            leverage: entry.leverage || 10,
            orderId: entry.orderId || null,
            status: rawStatus,
            rejectReason: entry.rejectReason || null,
            triggerSource: entry.triggerSource || 'WS_REALTIME_TICK',
            shadowOutcome: isUnexecuted && hasBracket ? (entry.shadowOutcome || 'OPEN') : null,
            shadowExitPrice: entry.shadowExitPrice || null,
            shadowClosedAt: entry.shadowClosedAt || null
        };
        if (rawStatus === 'EXECUTED' && !isForexAnalysisSymbol(normalized.symbol)) {
            this.recordExecutedDailySlot(normalized.symbol, normalized.side, new Date(normalized.time).getTime());
        }
        if (!entry.skipGlobalMemory) {
            this.executionAuditLogs.unshift(normalized);
            if (this.executionAuditLogs.length > 80) this.executionAuditLogs.pop();

            if (isUnexecuted && hasBracket) {
                const nowMs = Date.now();
                const dup = this.shadowSignals.some(s =>
                    s.symbol === normalized.symbol &&
                    s.side === normalized.side &&
                    Math.abs(nowMs - new Date(s.time || 0).getTime()) < 20 * 60 * 1000 &&
                    Math.abs(s.entryPrice - normalized.entryPrice) / Math.max(1e-8, normalized.entryPrice) < 0.005
                );
                if (!dup) {
                    this.shadowSignals.unshift({ ...normalized });
                    if (this.shadowSignals.length > 80) this.shadowSignals.pop();
                }
            }
        }

        recordExecutionAuditToDb({
            id: normalized.id,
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
            errorMessage: normalized.rejectReason,
            shadowOutcome: normalized.shadowOutcome
        }).catch(() => {});

        return normalized;
    }

    /**
     * Run multi-asset scan across all configured watchlists (BTC, ETH, XRP, Gold, Silver)
     */
    async scanOnce() {
        if (!this._bootPolicyLoaded) {
            this._bootPolicyLoaded = true;
            await loadRuntimeDeltaKeysFromDb().catch(() => {});
        }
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
        const activeStrategy = normalizeStrategyId(loadConfig().risk?.active_strategy);
        if (activeStrategy === 'MERGE_SMC_PLUS_SHARK') {
            await this.checkSharkLiquiditySweeps().catch(() => {});
        }
    }

    /**
     * Arm a 15M Supply/Demand zone tap and wait for 5M candle-close confirmation before entering
     */
    armZoneTap(symbol, zone, tapPrice, atr14 = 0) {
        const sym = String(symbol || '').toUpperCase();
        if (!sym || !zone || !this.isRunning) return;
        const zoneCat = String(zone.tradeCategory || '').toUpperCase();
        const zoneTf = String(zone.timeframe || '').toUpperCase();
        if (zoneCat.includes('SWING') || zoneTf === '4H') return;

        const zoneKey = `${sym}_${zone.side}_${zone.entryLimit}_${zone.sl}`;
        const baseZoneKey = `${sym}_${zone.side}_BASE_${zone.time || zone.createdIdx}`;
        const prevExec = this.executedZones.get(zoneKey);
        const prevBaseExec = this.executedZones.get(baseZoneKey);
        const nowMs = Date.now();
        if (
            this.executingSymbols.has(sym) ||
            (prevExec && (nowMs - prevExec) < (12 * 60 * 60 * 1000)) ||
            (prevBaseExec && (nowMs - prevBaseExec) < (12 * 60 * 60 * 1000))
        ) {
            return;
        }

        const px = Number(tapPrice || zone.entryLimit);
        const existing = this.armedZoneTaps.get(sym);
        if (existing && (existing.zoneKey === zoneKey || existing.baseZoneKey === baseZoneKey)) {
            if (Number.isFinite(px) && px > 0) {
                existing.tapLow = Math.min(existing.tapLow, px);
                existing.tapHigh = Math.max(existing.tapHigh, px);
            }
            if (atr14 > 0) existing.atr14 = atr14;
            return;
        }

        const candle5mStart = Math.floor(nowMs / 300000) * 300000;
        this.armedZoneTaps.set(sym, {
            symbol: sym,
            zone: { ...zone },
            atr14: Number(atr14) || Math.abs(zone.entryLimit - zone.sl),
            zoneKey,
            baseZoneKey,
            armedAtMs: nowMs,
            armedCandle5mStart: candle5mStart,
            lastChecked5mTime: 0,
            tapLow: Number.isFinite(px) && px > 0 ? px : zone.entryLimit,
            tapHigh: Number.isFinite(px) && px > 0 ? px : zone.entryLimit
        });

        const waitCandleType = zone.side === 'BUY' ? 'BULLISH (green)' : 'BEARISH (red)';
        this.logMessage(
            `🟠 [ZONE TAPPED - ${sym}] ${zone.type} @ $${zone.entryLimit} (Live: $${px}) — Waiting for 5M ${waitCandleType} candle close to confirm anti-hunt entry.`
        );
    }

    /**
     * Evaluate closed 5-minute candles for every armed 15M zone tap
     */
    async checkArmed5mConfirmations() {
        if (!this.isRunning || this.armedZoneTaps.size === 0) return;
        if (normalizeStrategyId(loadConfig().risk?.active_strategy) !== 'MERGE_SMC_PLUS_SHARK') {
            this.armedZoneTaps.clear();
            return;
        }
        const nowMs = Date.now();

        for (const [sym, armed] of Array.from(this.armedZoneTaps.entries())) {
            if (this.executingSymbols.has(sym)) continue;
            if ((nowMs - armed.armedAtMs) > (35 * 60 * 1000)) {
                this.armedZoneTaps.delete(sym);
                this.logMessage(`⌛ [5M EXPIRED - ${sym}] 15M ${armed.zone.type} tap expired after 35m without 5M confirmation close.`);
                continue;
            }

            try {
                const candles5m = await this.fetchDeltaCandles(sym, '5', 2);
                if (!Array.isArray(candles5m) || candles5m.length < 3) continue;

                // candles5m[-1] is currently forming; candles5m[-2] is the most recently CLOSED 5M candle
                const closed5m = candles5m[candles5m.length - 2];
                if (!closed5m || closed5m.time < armed.armedCandle5mStart) continue;
                if (closed5m.time === armed.lastChecked5mTime) continue;
                armed.lastChecked5mTime = closed5m.time;

                for (const b of candles5m) {
                    if (b.time >= armed.armedCandle5mStart && b.time <= closed5m.time) {
                        armed.tapLow = Math.min(armed.tapLow, b.low);
                        armed.tapHigh = Math.max(armed.tapHigh, b.high);
                    }
                }

                // Invalidation check if closed 5M candle breaks past zone SL
                if (armed.zone.side === 'BUY' && closed5m.close <= armed.zone.sl * 0.996) {
                    this.armedZoneTaps.delete(sym);
                    this.logMessage(`❌ [5M INVALIDATED - ${sym}] 5M candle closed below Demand SL ($${closed5m.close} <= $${armed.zone.sl}). Skipped.`);
                    continue;
                }
                if (armed.zone.side === 'SELL' && closed5m.close >= armed.zone.sl * 1.004) {
                    this.armedZoneTaps.delete(sym);
                    this.logMessage(`❌ [5M INVALIDATED - ${sym}] 5M candle closed above Supply SL ($${closed5m.close} >= $${armed.zone.sl}). Skipped.`);
                    continue;
                }

                const isBull5 = closed5m.close > closed5m.open;
                const isBear5 = closed5m.close < closed5m.open;
                const atr14 = armed.atr14 || Math.abs(armed.zone.entryLimit - armed.zone.sl);
                const body5 = Math.abs(closed5m.close - closed5m.open);
                if (atr14 > 0 && body5 > atr14 * 1.5) {
                    // Wait out violent spike bar instead of entering on runaway candle
                    continue;
                }

                const confirmedBuy = armed.zone.side === 'BUY' &&
                    isBull5 &&
                    closed5m.close > armed.zone.sl &&
                    (closed5m.close - armed.zone.entryLimit) <= atr14 * 0.85;

                const confirmedSell = armed.zone.side === 'SELL' &&
                    isBear5 &&
                    closed5m.close < armed.zone.sl &&
                    (armed.zone.entryLimit - closed5m.close) <= atr14 * 0.85;

                if (!confirmedBuy && !confirmedSell) {
                    continue;
                }

                // Confirmed by closed 5M directional candle! Compute sweep-protected anti-hunt SL & TP
                const lastComboAt = this.lastComboTradeAt.get(sym) || 0;
                if ((nowMs - lastComboAt) < (30 * 60 * 1000)) {
                    this.armedZoneTaps.delete(sym);
                    this.logMessage(`⏭️ [5M COOLDOWN - ${sym}] Skipped Zone C5 close (within 30m of previous Shark/Zone trade).`);
                    continue;
                }

                const fillEntry = parseFloat(Number(closed5m.close).toFixed(4));
                const isMetal = isGoldOrSilverAsset(sym);
                const targetRrr = isMetal ? 2.2 : 2.5;
                const rrrLabel = isMetal ? '1:2.2' : '1:2.5';
                const minSlFloor = 0.0065; // 0.65% minimum anti-hunt floor
                const sweepAtrMult = 0.50;

                const finalSl = confirmedBuy
                    ? Math.min(armed.zone.sl, armed.tapLow - (atr14 * sweepAtrMult), fillEntry * (1 - minSlFloor))
                    : Math.max(armed.zone.sl, armed.tapHigh + (atr14 * sweepAtrMult), fillEntry * (1 + minSlFloor));

                const riskDist = Math.abs(fillEntry - finalSl);
                const riskPct = (riskDist / fillEntry) * 100;
                if (riskDist <= 0 || riskPct > 1.95) {
                    this.armedZoneTaps.delete(sym);
                    this.logMessage(`⏭️ [5M SKIPPED - ${sym}] Sweep-protected SL distance (${riskPct.toFixed(2)}%) exceeds 1.95% safety cap.`);
                    continue;
                }

                const finalTp = confirmedBuy
                    ? fillEntry + (riskDist * targetRrr)
                    : fillEntry - (riskDist * targetRrr);

                const confirmedZone = {
                    ...armed.zone,
                    entryLimit: fillEntry,
                    sl: parseFloat(finalSl.toFixed(4)),
                    tp: parseFloat(finalTp.toFixed(4)),
                    rrrNum: targetRrr,
                    rrrLabel,
                    rrr: `${rrrLabel} (+1.15R BE)`,
                    riskDist: parseFloat(riskDist.toFixed(4)),
                    rewardDist: parseFloat((riskDist * targetRrr).toFixed(4)),
                    riskPct: parseFloat(riskPct.toFixed(2))
                };

                this.armedZoneTaps.delete(sym);

                // Keep UI status synchronized
                const st = this.symbolStatuses.get(sym);
                if (st?.scalp15m) {
                    st.scalp15m.setupStatus = 'READY_FOR_EXECUTION';
                    st.scalp15m.setupStatusLabel = '🟢 SETUP READY: 5M CLOSE CONFIRMED';
                    st.scalp15m.targetZone = confirmedZone;
                }

                this.logMessage(
                    `✅ [5M ${confirmedBuy ? 'BULLISH' : 'BEARISH'} CLOSE CONFIRMED - ${sym}] Close: $${fillEntry} | Anti-Hunt Sweep SL: $${confirmedZone.sl} (${confirmedZone.riskPct}%) | TP: $${confirmedZone.tp} (${rrrLabel})`
                );

                await this.processReadySignal(sym, confirmedZone, fillEntry, 'M5_CONFIRMED_CLOSE');
            } catch (err) {
                console.warn(`[5M Confirmation - ${sym}]`, err.message);
            }
        }
    }

    /**
     * Leg A (COMBO): Shark Liquidity Sweep Detector (2h 5M + 6h 15M swing sweep + 5M snap-back close)
     */
    async checkSharkLiquiditySweeps() {
        if (!this.isRunning) return;
        if (normalizeStrategyId(loadConfig().risk?.active_strategy) !== 'MERGE_SMC_PLUS_SHARK') return;
        const nowMs = Date.now();
        const expectedClosed5mStart = (Math.floor(nowMs / 300000) - 1) * 300000;

        for (const sym of this.symbols) {
            if (this.executingSymbols.has(sym)) continue;
            const st = this.symbolStatuses.get(sym);
            const scalp = st?.scalp15m;
            if (!scalp || (scalp.trend !== 'BULLISH' && scalp.trend !== 'BEARISH')) continue;

            const lastSweepEval = this.last5mSweepEvaluated.get(sym) || 0;
            if (lastSweepEval >= expectedClosed5mStart) continue;

            const sweepTrend = scalp.strongTrend || scalp.trend;
            if (sweepTrend !== 'BULLISH' && sweepTrend !== 'BEARISH') continue;

            const lastComboAt = this.lastComboTradeAt.get(`MERGE_SMC_PLUS_SHARK_${sym}`) || 0;
            if ((nowMs - lastComboAt) < (60 * 60 * 1000)) {
                this.last5mSweepEvaluated.set(sym, expectedClosed5mStart);
                continue;
            }

            try {
                const candles5m = await this.fetchDeltaCandles(sym, '5', 2);
                if (!Array.isArray(candles5m) || candles5m.length < 28) continue;

                const closedIdx = candles5m.length - 2;
                const bar5 = candles5m[closedIdx];
                if (!bar5) continue;
                if (bar5.time <= lastSweepEval) continue;
                this.last5mSweepEvaluated.set(sym, bar5.time);

                // Compute local 2-hour 5M swing highs/lows [closedIdx-24 .. closedIdx-3]
                let localHi = -Infinity;
                let localLo = Infinity;
                for (let k = Math.max(0, closedIdx - 24); k <= closedIdx - 3; k++) {
                    if (candles5m[k].high > localHi) localHi = candles5m[k].high;
                    if (candles5m[k].low < localLo) localLo = candles5m[k].low;
                }

                const keySwHigh = Math.max(localHi, scalp.swingHigh15 || -Infinity);
                const keySwLow = Math.min(localLo, scalp.swingLow15 || Infinity);
                if (!Number.isFinite(keySwHigh) || !Number.isFinite(keySwLow)) continue;

                const atr14 = Number(scalp.atr14) || Math.abs(keySwHigh - keySwLow) * 0.25;
                if (!atr14 || atr14 <= 0) continue;

                const rng5 = Math.max(bar5.high - bar5.low, 1e-9);
                const body5 = Math.abs(bar5.close - bar5.open);
                const upperWickPct = (bar5.high - Math.max(bar5.open, bar5.close)) / rng5;
                const lowerWickPct = (Math.min(bar5.open, bar5.close) - bar5.low) / rng5;
                const isBull5 = bar5.close > bar5.open;
                const isBear5 = bar5.close < bar5.open;

                const bullSweep = sweepTrend === 'BULLISH' &&
                    bar5.low < keySwLow &&
                    bar5.close > keySwLow &&
                    (isBull5 || lowerWickPct >= 0.42) &&
                    body5 <= atr14 * 1.4;

                const bearSweep = sweepTrend === 'BEARISH' &&
                    bar5.high > keySwHigh &&
                    bar5.close < keySwHigh &&
                    (isBear5 || upperWickPct >= 0.42) &&
                    body5 <= atr14 * 1.4;

                if (!bullSweep && !bearSweep) continue;

                const fillEntry = parseFloat(Number(bar5.close).toFixed(4));
                const isMetal = isGoldOrSilverAsset(sym);
                const targetRrr = isMetal ? 2.2 : 2.5;
                const rrrLabel = isMetal ? '1:2.2' : '1:2.5';
                const minFloor = 0.0065; // 0.65% minimum SL floor
                const sweepBufferAtr = 0.50;

                const finalSl = bullSweep
                    ? Math.min(bar5.low - (atr14 * sweepBufferAtr), fillEntry * (1 - minFloor))
                    : Math.max(bar5.high + (atr14 * sweepBufferAtr), fillEntry * (1 + minFloor));

                const riskDist = Math.abs(fillEntry - finalSl);
                const riskPct = (riskDist / fillEntry) * 100;
                if (riskDist <= 0 || riskPct > 1.95) continue;

                const finalTp = bullSweep
                    ? fillEntry + (riskDist * targetRrr)
                    : fillEntry - (riskDist * targetRrr);
                const tradeClass = this.classifyTrade(riskPct, '15');

                const sharkZone = {
                    type: bullSweep ? 'DEMAND' : 'SUPPLY',
                    side: bullSweep ? 'BUY' : 'SELL',
                    top: parseFloat(Math.max(bar5.high, keySwHigh).toFixed(4)),
                    bottom: parseFloat(Math.min(bar5.low, keySwLow).toFixed(4)),
                    entryLimit: fillEntry,
                    sl: parseFloat(finalSl.toFixed(4)),
                    tp: parseFloat(finalTp.toFixed(4)),
                    rrrNum: targetRrr,
                    rrrLabel,
                    rrr: `${rrrLabel} (+1.15R BE)`,
                    riskDist: parseFloat(riskDist.toFixed(4)),
                    rewardDist: parseFloat((riskDist * targetRrr).toFixed(4)),
                    riskPct: parseFloat(riskPct.toFixed(2)),
                    tradeCategory: tradeClass.category,
                    expectedDuration: tradeClass.duration,
                    timeframe: '15M',
                    strategyTag: 'MERGE_SMC_PLUS_SHARK',
                    time: bar5.time,
                    createdIdx: closedIdx
                };

                this.armedZoneTaps.delete(sym);

                if (st?.scalp15m) {
                    st.scalp15m.setupStatus = 'READY_FOR_EXECUTION';
                    st.scalp15m.setupStatusLabel = '🦈 SHARK SWEEP: LIQUIDITY GRAB CONFIRMED';
                    st.scalp15m.targetZone = sharkZone;
                }

                this.logMessage(
                    `🦈 [SHARK LIQUIDITY SWEEP - ${sym}] Swept ${bullSweep ? `Low $${keySwLow} -> Low $${bar5.low}` : `High $${keySwHigh} -> High $${bar5.high}`} & snapped back to $${fillEntry} | Anti-Hunt SL: $${sharkZone.sl} (${sharkZone.riskPct}%) | TP: $${sharkZone.tp} (${rrrLabel})`
                );

                await this.processReadySignal(sym, sharkZone, fillEntry, 'SHARK_SWEEP_5M');
            } catch (err) {
                console.warn(`[Shark Sweep - ${sym}]`, err.message);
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

        const activeStrategy = mtf.activeStrategy || normalizeStrategyId(loadConfig().risk?.active_strategy);
        const liveStrategyNow = normalizeStrategyId(loadConfig().risk?.active_strategy);
        if (activeStrategy !== liveStrategyNow) {
            this.logMessage(`⏭️ [STRATEGY CHANGED MID-SCAN - ${sym}] Discarded stale ${activeStrategy} result; active strategy is now ${liveStrategyNow}.`);
            return;
        }
        const analysis = mtf.bestSetup || mtf.scalp15m || mtf.intraday1h;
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
            activeStrategy,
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
            this.logMessage(`[${tag} - ${sym}] [${analysis.timeframe || '15M'} ${analysis.tradeCategory || '🎯 INTRADAY'}] Live: $${analysis.livePrice} | Close: $${analysis.candleClose} | Trend: ${analysis.trend === 'BULLISH' ? '🟢 BULLISH' : analysis.trend === 'BEARISH' ? '🔴 BEARISH' : '⚪ NEUTRAL'}`);
        }

        const effectiveExecStrategy = analysis.targetZone?.strategyTag || analysis.activeStrategy || activeStrategy;

        if (analysis.setupStatus === 'READY_FOR_EXECUTION' && analysis.targetZone) {
            if (analysis.candleTime && this.last15mQuantoraEvaluated.get(sym) !== analysis.candleTime) {
                this.last15mQuantoraEvaluated.set(sym, analysis.candleTime);
                this.logMessage(
                    `🚀 [${effectiveExecStrategy} - ${sym}] ${analysis.targetZone.side} (${analysis.targetZone.type}) @ $${analysis.targetZone.entryLimit} (SL: $${analysis.targetZone.sl} | TP: $${analysis.targetZone.tp}) | ${analysis.simpleExplanation}`
                );
                await this.processReadySignal(sym, analysis.targetZone, analysis.candleClose, effectiveExecStrategy);
            }
        } else if (analysis.targetZone) {
            const dist = analysis.targetZone.distancePct;
            const nowMs = Date.now();
            const proxPct = getAssetProximityPct(sym);
            const isCloseToEntry = dist !== null && dist !== undefined && Math.abs(dist) <= proxPct;
            const canAlertWindow = isWithinPreAlertExecutionWindow(effectiveExecStrategy, nowMs);
            if (isNewBar || isCloseToEntry) {
                this.logMessage(`[TARGET - ${sym}] [${analysis.targetZone.tradeCategory || '🎯 INTRADAY'}] ${analysis.targetZone.type}: $${analysis.targetZone.entryLimit} (SL: $${analysis.targetZone.sl} | TP: $${analysis.targetZone.tp}) | Distance: ${dist}%`);
            }

            // Approaching WhatsApp alerts suppressed: notify ONLY when retest/execution triggers.
            void isCloseToEntry;
            void canAlertWindow;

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
        const activeStrategy = normalizeStrategyId(loadConfig().risk?.active_strategy);
        const zoneStrategy = normalizeStrategyId(zone.strategyTag || activeStrategy);
        if (zoneStrategy !== activeStrategy) {
            this.logMessage(`⏭️ [STRATEGY ISOLATION - ${sym}] Ignored ${zoneStrategy} signal while ${activeStrategy} is active.`);
            return;
        }
        const zoneCat = String(zone.tradeCategory || '').toUpperCase();
        const zoneTf = String(zone.timeframe || '').toUpperCase();
        if (zoneCat.includes('SWING') || zoneTf === '4H') {
            this.logMessage(`⏭️ [SWING DISABLED - ${sym}] Ignored 4H Swing signal (Swing execution & WhatsApp alerts disabled).`);
            return;
        }
        const zoneKey = `${activeStrategy}_${sym}_${zone.side}_${zone.entryLimit}_${zone.sl}`;
        const baseZoneKey = `${activeStrategy}_${sym}_${zone.side}_BASE_${zone.time || zone.createdIdx}`;
        const cooldownKey = `${activeStrategy}_${sym}`;
        const nowMs = Date.now();
        const prevExec = this.executedZones.get(zoneKey);
        const prevBaseExec = this.executedZones.get(baseZoneKey);

        const lastComboAt = this.lastComboTradeAt.get(cooldownKey) || 0;

        const cooldownWindowMs = 45 * 60 * 1000;

        // Strict concurrency & cooldown deduplication (isolated per strategy)
        if (
            this.executingSymbols.has(sym) ||
            (prevExec && (nowMs - prevExec) < (12 * 60 * 60 * 1000)) ||
            (prevBaseExec && (nowMs - prevBaseExec) < (12 * 60 * 60 * 1000)) ||
            (lastComboAt && (nowMs - lastComboAt) < cooldownWindowMs)
        ) {
            return;
        }

        this.executingSymbols.add(sym);
        this.executedZones.set(zoneKey, nowMs);
        this.executedZones.set(baseZoneKey, nowMs);
        this.lastComboTradeAt.set(cooldownKey, nowMs);

        const subStrategyName = zone.internalStrategyName || this.formatInternalStrategyName(zone.type);
        const richTradeCategory = zone.tradeCategory && String(zone.tradeCategory).includes(subStrategyName)
            ? zone.tradeCategory
            : `🎯 INTRADAY • ${subStrategyName}`;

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
                        tradeCategory: richTradeCategory,
                        internalStrategy: subStrategyName,
                        patternType: zone.type,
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
                              capital_risk_percent: Number(globalConf.risk?.capital_risk_percent || 2.0)
                          }
                      ];

            // Strict Minimum 1:2.0 Risk-to-Reward Guard: NEVER give or execute a trade below 1:2.0
            const liveRiskDist = zone.side === 'BUY' ? (triggerPrice - zone.sl) : (zone.sl - triggerPrice);
            const liveRewardDist = zone.side === 'BUY' ? (zone.tp - triggerPrice) : (triggerPrice - zone.tp);
            const liveActualRrr = liveRiskDist > 0 ? parseFloat((liveRewardDist / liveRiskDist).toFixed(2)) : 0;
            if (!(liveRiskDist > 0 && liveRewardDist > 0) || liveActualRrr < 2.0) {
                this.logMessage(
                    `⏭️ [SKIPPED < 1:2.0 RRR - ${sym}] Live R:R is 1:${liveActualRrr.toFixed(2)} (< minimum 1:2.0). No trade given.`
                );
                return;
            }

            // Hard Portfolio Daily Cap (Max 3 Executed Trades / Day IST)
            const istDay = this.getIstDayKey(nowMs);
            const tradesTodayCount = this.getTodayExecutedTradeCount(istDay);
            if (tradesTodayCount >= this.maxDailyTradesIst) {
                this.logMessage(
                    `🛑 [DAILY CAP ${tradesTodayCount}/${this.maxDailyTradesIst} IST - ${sym}] Daily portfolio limit (${this.maxDailyTradesIst} trades/day IST) reached for ${istDay}. Skipping ${zone.side} (${subStrategyName}).`
                );
                return;
            }

            this.logMessage(
                `🔥 [${triggerSource} - ${sym}] Signal triggered (${zone.type} @ $${zone.entryLimit}, Live: $${triggerPrice}, R:R 1:${liveActualRrr.toFixed(2)})! Executing across ${targetAccounts.length} active account(s)...`
            );

            const execAlertKey = `${zoneKey}_EXECUTED`;
            const lastExec = this.alertedZones.get(execAlertKey);
            const canAlert = !lastExec || (nowMs - lastExec) > (12 * 60 * 60 * 1000);
            const rrrText = zone.rrrLabel || '1:2.0';

            await Promise.all(
                targetAccounts.map(async (acct) => {
                    const isMasterAdmin = acct.role === 'ADMIN';
                    const acctLabel = isMasterAdmin ? 'ADMIN' : `TRADER(${acct.email || acct.userId || '2'})`;
                    const customRiskPct = Number(acct.capital_risk_percent || globalConf.risk?.capital_risk_percent || 2.0);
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

                    const [balRes, posRes] = await Promise.all([
                        fetchDeltaBalance(acctConfig),
                        fetchDeltaPositions(acctConfig).catch(() => ({ success: false, positions: [] }))
                    ]);
                    const deltaBalErr = balRes.success
                        ? null
                        : (balRes.response?.error?.code || balRes.reason || balRes.error || 'DELTA_API_AUTH_FAILED');

                    // Active Open Position Guard: never stack or open an opposing trade on a symbol already holding a live position
                    const liveOpenPos = posRes?.success && Array.isArray(posRes.positions)
                        ? posRes.positions.find(p => String(p.symbol || p.product_symbol || '').toUpperCase() === sym && Number(p.size || 0) !== 0)
                        : null;
                    const acctUidKey = acct.userId || 'admin';
                    const trackedFallbackPos = !posRes?.success
                        ? (this.trackedPositions.get(sym) || []).find(p =>
                              String(p.lockKey || '').startsWith(`${acctUidKey}_`) && Number(p.positionSize || 0) > 0
                          )
                        : null;
                    const activePosMatch = liveOpenPos || trackedFallbackPos;
                    if (activePosMatch) {
                        const posDir = activePosMatch.direction || (activePosMatch.side === 'BUY' ? 'LONG' : 'SHORT');
                        const posQty = activePosMatch.size || activePosMatch.positionSize || 1;
                        const posEntry = activePosMatch.entryPrice || 0;
                        this.logMessage(
                            `⏭️ [ACTIVE POSITION GUARD - ${acctLabel} - ${sym}] Already holding open ${posDir} (${posQty} lot @ $${posEntry}). Skipping ${zone.side} (${subStrategyName}) until closed.`
                        );
                        return;
                    }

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
                        const errLower = String(deltaBalErr || '').toLowerCase();
                        const isExchange5xx = (
                            (balRes.http_status && balRes.http_status >= 500) ||
                            errLower.includes('internal_server_error') ||
                            errLower.includes('service_unavailable') ||
                            errLower.includes('network_error') ||
                            errLower.includes('parse_error') ||
                            errLower.includes('timeout')
                        );
                        const rejectReason = isExchange5xx
                            ? `EXCHANGE_SERVER_ERROR: ${deltaBalErr} (Temporary Delta India server hiccup — API key is valid)`
                            : `API_KEY_ERROR: ${deltaBalErr} (Sync valid Delta API key in Web Vault)`;
                        this.logMessage(`❌ [REJECTED - ${acctLabel} - ${sym}] ${rejectReason}`);
                        this.recordExecutionAudit({
                            userId: acct.userId,
                            skipGlobalMemory: !isMasterAdmin,
                            symbol: sym,
                            side: zone.side,
                            tradeCategory: richTradeCategory,
                            internalStrategy: zone.type,
                            internalStrategyName: subStrategyName,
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
                                    tradeCategory: richTradeCategory,
                                    internalStrategy: subStrategyName,
                                    patternType: zone.type,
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

                    // 2. Smart 2% Default Risk + Auto Single-Lot Sizing & Leverage Adaptation
                    const balance = balRes.available_balance;
                    const multiplier = getContractMultiplier(sym);
                    const notional = triggerPrice * multiplier;
                    const userLevCap = maxLevCap > 0 ? maxLevCap : 50;
                    const riskDistance = Math.abs(triggerPrice - zone.sl);
                    const riskPerContract = riskDistance * multiplier;
                    const allowedRiskUsd = balance * (customRiskPct / 100);
                    const dynamicLots = (balance > 0 && riskPerContract > 0) ? Math.floor(allowedRiskUsd / riskPerContract) : 1;
                    const guardPre = evaluateLiquidationGuard({
                        entryPrice: triggerPrice,
                        stopLoss: zone.sl,
                        side: zone.side,
                        lotSize: 1,
                        multiplier,
                        leverage: userLevCap,
                        availableBalance: balance
                    });
                    const safeLevCap = Math.max(1, Math.min(userLevCap, guardPre.maxSafeLeverage));
                    let targetLots = 1;
                    if (dynamicLots >= 1) {
                        const maxAffLots = Math.max(1, Math.floor((balance * 0.90 * safeLevCap) / Math.max(1e-8, notional)));
                        targetLots = Math.min(dynamicLots, maxAffLots);
                    }
                    const totalNotional = targetLots * notional;
                    const effectiveLeverage = totalNotional <= balance * 0.90
                        ? 1
                        : Math.min(calculateAdaptiveLeverage(totalNotional, balance, 1, sym, safeLevCap), safeLevCap);
                    const reqMargin = totalNotional / effectiveLeverage;
                    const guardFinal = evaluateLiquidationGuard({
                        entryPrice: triggerPrice,
                        stopLoss: zone.sl,
                        side: zone.side,
                        lotSize: targetLots,
                        multiplier,
                        leverage: effectiveLeverage,
                        availableBalance: balance
                    });
                    const effectiveRiskPct = balance > 0 ? parseFloat(((guardFinal.dollarRisk1R / balance) * 100).toFixed(2)) : customRiskPct;
                    const isMarginIssue = reqMargin > balance || guardFinal.unsafe;

                    if (isMarginIssue) {
                        const rejectReason = reqMargin > balance
                            ? `INSUFFICIENT_SAFE_MARGIN: Required $${reqMargin.toFixed(2)} at safe ${effectiveLeverage}x (SL ${(guardFinal.slPct * 100).toFixed(2)}% max ${safeLevCap}x) > Available $${balance.toFixed(2)}`
                            : guardFinal.slBeyondLiq
                                ? `SL_BEYOND_LIQUIDATION: SL (${(guardFinal.slPct * 100).toFixed(2)}%) reaches est. liquidation (~${(guardFinal.estLiqDistPct * 100).toFixed(2)}% at ${effectiveLeverage}x)`
                                : `SL_BEYOND_LIQUIDATION: 1R risk ($${guardFinal.dollarRisk1R.toFixed(2)}) exceeds 85% of wallet ($${balance.toFixed(2)})`;
                        this.logMessage(`⚠️ [MARGIN BLOCKED - ${acctLabel} - ${sym}] ${rejectReason}`);
                        this.recordExecutionAudit({
                            userId: acct.userId,
                            skipGlobalMemory: !isMasterAdmin,
                            symbol: sym,
                            side: zone.side,
                            tradeCategory: richTradeCategory,
                            internalStrategy: zone.type,
                            internalStrategyName: subStrategyName,
                            entryPrice: triggerPrice,
                            stopLoss: zone.sl,
                            takeProfit: zone.tp,
                            size: targetLots,
                            leverage: effectiveLeverage,
                            status: 'BLOCKED_MARGIN',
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
                                    tradeCategory: richTradeCategory,
                                    internalStrategy: subStrategyName,
                                    patternType: zone.type,
                                    expectedDuration: zone.expectedDuration,
                                    entry_price: triggerPrice,
                                    stop_loss: zone.sl,
                                    take_profit: zone.tp,
                                    rrr: rrrText,
                                    capital_risk_percent: `${effectiveRiskPct}%`,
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
                    const execResult = await this.executeStrategySignal(zone, triggerPrice, sym, effectiveLeverage, balance, { ...acct, capital_risk_percent: customRiskPct });
                    const isExecuted = Boolean(execResult && execResult.verdict === 'EXECUTED');
                    const finalOrderId = execResult?.order_id ? String(execResult.order_id) : null;
                    const rejectReason = isExecuted ? null : (execResult?.reject_reason || execResult?.verdict || 'EXECUTION_FAILED');
                    const actualSize = execResult?.steps?.margin_and_sizing_check?.lot_size || targetLots;
                    const actualLev = parseInt(String(execResult?.steps?.margin_and_sizing_check?.leverage || effectiveLeverage), 10) || effectiveLeverage;
                    const actualRiskPctStr = execResult?.steps?.margin_and_sizing_check?.capital_risk_percent || `${effectiveRiskPct}%`;
                    const finalTp = Number(execResult?.steps?.signal_and_risk_filter?.trade_details?.take_profit || zone.tp);

                    this.recordExecutionAudit({
                        userId: acct.userId,
                        skipGlobalMemory: !isMasterAdmin,
                        symbol: sym,
                        side: zone.side,
                        tradeCategory: richTradeCategory,
                        internalStrategy: zone.type,
                        internalStrategyName: subStrategyName,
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
                                tradeCategory: richTradeCategory,
                                internalStrategy: subStrategyName,
                                patternType: zone.type,
                                expectedDuration: zone.expectedDuration,
                                trade_category: richTradeCategory,
                                expected_duration: zone.expectedDuration,
                                entry_price: triggerPrice,
                                stop_loss: zone.sl,
                                take_profit: finalTp,
                                rrr: rrrText,
                                capital_risk_percent: actualRiskPctStr,
                                is_rejected: !isExecuted,
                                status: isExecuted ? 'EXECUTED' : 'REJECTED',
                                reject_reason: rejectReason,
                                order_type: `Market (${actualLev}x • Quantora 15M)`,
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
                        // Brad Goh Mark Price Awareness: prioritize Mark Price for liquidation/SL accuracy
                        const livePrice = parseFloat(msg.mark_price ?? msg.close ?? msg.spot_price);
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
        // Check active unexecuted margin-blocked shadow signals for real-time TP HIT / SL HIT
        this.checkShadowSignalsOnTick(sym, livePrice).catch(() => {});

        const cached = this.symbolStatuses.get(sym);
        if (!cached) return;
        const activeStrategy = normalizeStrategyId(loadConfig().risk?.active_strategy);
        if (cached.activeStrategy && cached.activeStrategy !== activeStrategy) return;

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

        // Approaching live-tick WhatsApp alerts disabled: WhatsApp alerts fire strictly upon confirmed retest/execution.
        void cached;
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

        const rrrTarget = Number(zone.rrrNum) || 2.0;
        const payload = {
            symbol: sym,
            side: zone.side,
            entry_price: entryPrice,
            stop_loss: zone.sl,
            take_profit: zone.tp,
            rrr: rrrTarget,
            size: 1, // Dynamically sized by handleTradeSignal (2% default or auto 1-lot floor)
            leverage: customLeverage || 1,
            capital_risk_percent: accountOverride?.capital_risk_percent ? Number(accountOverride.capital_risk_percent) : undefined,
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
            const clean = symbol.toUpperCase().replace('GOLD', 'PAXGUSD');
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
            const safeStratLev = Math.min(maxLev, 39); // Safe leverage ceiling for max 1.95% SL (+0.6% liq buffer)
            const notionalUsd = liveP > 0 ? parseFloat((liveP * mult).toFixed(2)) : null;
            const minMarginUsd = notionalUsd !== null
                ? parseFloat(Math.max(notionalUsd / safeStratLev, (notionalUsd * 0.0195) / 0.85).toFixed(4))
                : null;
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
        const activeStrategy = normalizeStrategyId(liveConf.risk?.active_strategy);
        return {
            ...baseStatus,
            running: this.isRunning,
            wsConnected: this.wsConnected,
            wsLastTickAt: this.wsLastTickAt,
            activeStrategy,
            executionMode: 'REALTIME_WS_60S_CANDLES',
            scanIntervalSeconds: Math.round(this.intervalMs / 1000),
            dailyDayIst: this.getIstDayKey(),
            dailyTradesToday: this.getTodayExecutedTradeCount(),
            dailyTradeLimit: this.maxDailyTradesIst,
            riskPolicy: {
                activeStrategy,
                capitalRiskPercent: Number(liveConf.risk?.capital_risk_percent || 2.0),
                maxLeverage: Number(liveConf.risk?.max_leverage_cap || 50),
                multiStepTrailingEnabled: liveConf.risk?.multi_step_trailing !== false,
                halfRiskShieldEnabled: liveConf.risk?.half_risk_shield === true,
                dynamicTpExtensionEnabled: liveConf.risk?.dynamic_tp_extension === true,
                deadZoneEnabled: liveConf.risk?.dead_zone_enabled === true,
                warNewsGuardEnabled: liveConf.risk?.war_news_guard_enabled !== false,
                maxDailyTradesIst: this.maxDailyTradesIst
            },
            livePrices: livePricesObj,
            forexSpotPrices: forexSpotPricesObj,
            assetSummaries,
            assetReadiness,
            accountHealth: this.lastBalanceCheck,
            executionLogs: this.executionAuditLogs.filter(x => new Date(x.time || 0).getTime() >= this.statsStartMs),
            shadowSignals: this.shadowSignals.filter(x => new Date(x.time || 0).getTime() >= this.statsStartMs),
            statsStartDate: this.statsStartIso,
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
        this.m5CheckTimer = setInterval(() => {
            if (!this.isRunning) return;
            if (normalizeStrategyId(loadConfig().risk?.active_strategy) !== 'MERGE_SMC_PLUS_SHARK') return;
            this.checkSharkLiquiditySweeps().catch(() => {});
        }, 15000);
        this.forexTimer = setInterval(() => this.pollForexQuotes().catch(() => {}), 20000);
        this.startWebSocket();
    }

    stop() {
        if (this.timer) {
            clearInterval(this.timer);
            this.timer = null;
        }
        if (this.m5CheckTimer) {
            clearInterval(this.m5CheckTimer);
            this.m5CheckTimer = null;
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
