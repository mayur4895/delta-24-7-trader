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

function isGoldOrSilverAsset(sym) {
    const clean = String(sym || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
    return clean === 'XAUUSD' || clean === 'XAGUSD' || clean === 'PAXGUSD' || clean === 'GOLD';
}

class StrategyScanner {
    constructor(options = {}) {
        const defaultSyms = ['BTCUSD', 'ETHUSD', 'XRPUSD', 'PAXGUSD', 'XAUUSD', 'XAGUSD'];
        const rawSymbols = options.symbols || (options.symbol ? [options.symbol] : (process.env.SCAN_SYMBOLS ? process.env.SCAN_SYMBOLS.split(',') : defaultSyms));
        const normalized = rawSymbols.map(s => s.trim().toUpperCase()).filter(s => s && s !== 'SOLUSD' && s !== 'SLVONUSD');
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
        this.last15mPureSharpEvaluated = new Map(); // symbol -> closed 15M bar checked for PURE_SHARP_COIL_15M
        this.last15mPureSweepEvaluated = new Map(); // symbol -> closed 15M bar checked for PURE_LIQ_SWEEP_15M
        this.last15mPureSdEvaluated = new Map(); // symbol -> closed 15M bar checked for PURE_SUPPLY_DEMAND_15M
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
                : symUpper;
            const now = Math.floor(Date.now() / 1000);
            const days = lookbackDays || (resolution === '240' ? 30 : (resolution === '60' ? 14 : (resolution === '5' ? 2 : 4)));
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
        this.last15mPureSharpEvaluated.clear();
        this.last15mPureSweepEvaluated.clear();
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
    computeMedianCandleRange(candles, endIdx, period = 20) {
        const arr = [];
        const start = Math.max(0, endIdx - period);
        for (let k = start; k < endIdx; k++) {
            arr.push(Math.max(candles[k].high - candles[k].low, 1e-9));
        }
        if (arr.length === 0) return 0;
        arr.sort((a, b) => a - b);
        const mid = Math.floor(arr.length / 2);
        return arr.length % 2 === 0 ? (arr[mid - 1] + arr[mid]) / 2 : arr[mid];
    }

    /**
     * Pure Zero-Indicator Intraday Strategy #1: PURE_SHARP_COIL_15M
     * - Zero Indicators (No EMA, No ATR, No RSI, No VWAP)
     * - Uses 120-bar Price Midpoint + 48H Volume Profile POC + Tight 16-bar Box Coil (<= 5.8x Median Range)
     * - Sharp 15M Breakout Candle + Bar Delta >= ±0.48 + CVD Thrust, plus Sharp POC Sweep Reclaim
     * - Target 1:3 RRR with automated 50% partial profit book at 1:2 when lots > 1
     */
    async analyzePureSharpCoilMultiTimeframe(targetSymbol = this.symbol) {
        const candles15m = await this.fetchDeltaCandles(targetSymbol, '15', 5);
        if (!Array.isArray(candles15m) || candles15m.length < 215) {
            return {
                symbol: targetSymbol,
                error: 'INSUFFICIENT_DATA',
                message: `Need 215+ 15M candles for Pure Sharp Coil; got ${candles15m?.length || 0}`
            };
        }

        const closedIdx = candles15m.length - 2;
        const b = candles15m[closedIdx];
        const p1 = candles15m[closedIdx - 1];
        const liveCandle = candles15m[candles15m.length - 1];
        const wsTickPrice = this.livePrices ? this.livePrices.get(targetSymbol.toUpperCase()) : null;
        const currentPrice = (typeof wsTickPrice === 'number' && wsTickPrice > 0) ? wsTickPrice : liveCandle.close;

        const dIst = new Date(b.time + 19800000);
        const minsIst = dIst.getUTCHours() * 60 + dIst.getUTCMinutes();
        const inDeadZone = minsIst >= 180 && minsIst < 330; // 03:00-05:30 IST fakeout block

        const medRng = this.computeMedianCandleRange(candles15m, closedIdx, 20);
        const vp = this.computeVolumeProfile(candles15m, closedIdx - 1, 96, 24);
        const vpBig = this.computeVolumeProfile(candles15m, closedIdx - 1, 192, 24);

        let hi120 = -Infinity;
        let lo120 = Infinity;
        for (let k = Math.max(0, closedIdx - 120); k < closedIdx; k++) {
            if (candles15m[k].high > hi120) hi120 = candles15m[k].high;
            if (candles15m[k].low < lo120) lo120 = candles15m[k].low;
        }
        const mid120 = (hi120 + lo120) / 2;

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
        for (let k = Math.max(0, closedIdx - 20); k <= closedIdx - 2; k++) {
            if (candles15m[k].low < swLo) { swLo = candles15m[k].low; swLoIdx = k; }
            if (candles15m[k].high > swHi) { swHi = candles15m[k].high; swHiIdx = k; }
        }

        let avgVol = 0;
        for (let k = Math.max(0, closedIdx - 20); k < closedIdx; k++) {
            avgVol += (candles15m[k].volume || 0);
        }
        avgVol /= 20;

        let cvdNow = 0, cvd6Ago = 0, cvd12Ago = 0, cvdSwLo = 0, cvdSwHi = 0, cum = 0;
        const idx6 = Math.max(0, closedIdx - 6);
        const idx12 = Math.max(0, closedIdx - 12);
        const cvdSeries = new Map();
        for (let k = Math.max(0, closedIdx - 48); k <= closedIdx; k++) {
            cum += this.computeBarDeltaRatio(candles15m[k]) * (candles15m[k].volume || 1);
            cvdSeries.set(k, cum);
            if (k === idx6) cvd6Ago = cum;
            if (k === idx12) cvd12Ago = cum;
            if (k === swLoIdx) cvdSwLo = cum;
            if (k === swHiIdx) cvdSwHi = cum;
            if (k === closedIdx) cvdNow = cum;
        }

        const body = Math.abs(b.close - b.open);
        const rng = Math.max(b.high - b.low, 1e-9);
        const bodyPct = body / rng;
        const lw = (Math.min(b.open, b.close) - b.low) / rng;
        const uw = (b.high - Math.max(b.open, b.close)) / rng;
        const dr = this.computeBarDeltaRatio(b);
        const volRatio = avgVol > 0 ? (b.volume || 0) / avgVol : 1;

        const isCoil = medRng > 0 && (hh16 - ll16) <= medRng * 5.8;
        const isSharp = medRng > 0 && body >= medRng * 1.05 && body <= medRng * 2.4 && bodyPct >= 0.55;
        const isVol = volRatio >= 1.25;

        const bias = vpBig
            ? (b.close > mid120 && b.close > vpBig.poc ? 'BULLISH' : (b.close < mid120 && b.close < vpBig.poc ? 'BEARISH' : 'NEUTRAL'))
            : (b.close > mid120 ? 'BULLISH' : (b.close < mid120 ? 'BEARISH' : 'NEUTRAL'));

        const buySq = !inDeadZone && vpBig && isCoil && isSharp && isVol &&
            bias === 'BULLISH' && b.close > hh16 && dr >= 0.48 && cvdNow > cvd6Ago;
        const sellSq = !inDeadZone && vpBig && isCoil && isSharp && isVol &&
            bias === 'BEARISH' && b.close < ll16 && dr <= -0.48 && cvdNow < cvd6Ago;

        const sweepLo = Math.min(b.low, p1.low);
        const sweepHi = Math.max(b.high, p1.high);
        const swVol = avgVol > 0 ? Math.max(b.volume || 0, p1.volume || 0) / avgVol : 1;

        const buySwp = !inDeadZone && !buySq && !sellSq && vp && vpBig &&
            bias === 'BULLISH' && sweepLo < Math.min(swLo, vp.poc) && b.close > swLo &&
            (b.close > b.open || lw >= 0.35) && dr >= 0.35 && swVol >= 1.15 &&
            body <= medRng * 2.0 && cvdNow > cvdSwLo && cvdNow > cvd12Ago;
        const sellSwp = !inDeadZone && !buySq && !sellSq && vp && vpBig &&
            bias === 'BEARISH' && sweepHi > Math.max(swHi, vp.poc) && b.close < swHi &&
            (b.close < b.open || uw >= 0.35) && dr <= -0.35 && swVol >= 1.15 &&
            body <= medRng * 2.0 && cvdNow < cvdSwHi && cvdNow < cvd12Ago;

        // Path C (F2): Post-Impulse Tight Flag Breakout — captures next move after a big spike (>=2.0x medRng)
        let buyFlag = false;
        let sellFlag = false;
        let flagHi = -Infinity;
        let flagLo = Infinity;
        let flagRim = null;
        if (!inDeadZone && vpBig && medRng > 0 && bias !== 'NEUTRAL') {
            let impIdx = -1;
            const impBodyMin = medRng * 2.0;
            for (let k = closedIdx - 2; k >= Math.max(20, closedIdx - 10); k--) {
                const cb = candles15m[k];
                const cBody = Math.abs(cb.close - cb.open);
                const cVolOk = avgVol <= 0 || (cb.volume || 0) >= avgVol * 1.5;
                const dirMatch = bias === 'BULLISH' ? cb.close > cb.open : cb.close < cb.open;
                if (dirMatch && cBody >= impBodyMin && cVolOk) {
                    impIdx = k;
                    break;
                }
            }
            if (impIdx !== -1) {
                const imp = candles15m[impIdx];
                const impMid = (imp.open + imp.close) / 2;
                const barsSince = closedIdx - impIdx;
                if (barsSince >= 2 && barsSince <= 8) {
                    for (let k = impIdx + 1; k < closedIdx; k++) {
                        flagHi = Math.max(flagHi, candles15m[k].high);
                        flagLo = Math.min(flagLo, candles15m[k].low);
                    }
                    const cvdImp = cvdSeries.get(impIdx) ?? 0;
                    const tightFlag = Number.isFinite(flagHi) && Number.isFinite(flagLo) && (flagHi - flagLo) <= medRng * 3.5;
                    if (!buySq && !sellSq && !buySwp && !sellSwp && tightFlag) {
                        buyFlag = bias === 'BULLISH' && flagLo >= impMid * 0.998 &&
                            b.close > flagHi && b.close > imp.high && volRatio >= 1.15 &&
                            dr >= 0.42 && body <= medRng * 2.2 && cvdNow > cvdImp;
                        sellFlag = bias === 'BEARISH' && flagHi <= impMid * 1.002 &&
                            b.close < flagLo && b.close < imp.low && volRatio >= 1.15 &&
                            dr <= -0.42 && body <= medRng * 2.2 && cvdNow < cvdImp;
                    }
                    if (!buyFlag && !sellFlag && tightFlag) {
                        if (bias === 'BULLISH' && flagLo >= impMid * 0.998) {
                            flagRim = { rim: Math.max(flagHi, imp.high), slBound: flagLo - medRng * 0.3 };
                        } else if (bias === 'BEARISH' && flagHi <= impMid * 1.002) {
                            flagRim = { rim: Math.min(flagLo, imp.low), slBound: flagHi + medRng * 0.3 };
                        }
                    }
                }
            }
        }

        // Path D (T1): Pre-Impulse Trifecta — catches tight 6-bar HL/LH coil + CVD lead at POC right before big spike
        const p2 = candles15m[closedIdx - 2];
        let hi6 = -Infinity;
        let lo6 = Infinity;
        for (let k = Math.max(0, closedIdx - 6); k < closedIdx; k++) {
            if (candles15m[k].high > hi6) hi6 = candles15m[k].high;
            if (candles15m[k].low < lo6) lo6 = candles15m[k].low;
        }
        const cvd1Ago = cvdSeries.get(closedIdx - 1) ?? 0;
        const tight6 = medRng > 0 && (hi6 - lo6) <= medRng * 2.5;
        const nearPocPre = vp && vpBig && Math.min(Math.abs(b.close - vp.poc), Math.abs(b.close - vpBig.poc)) / b.close <= 0.005;
        const preBodyOk = medRng > 0 && body >= medRng * 0.5 && body <= medRng * 1.4 && volRatio >= 0.95;
        const noPriorPath = !inDeadZone && !buySq && !sellSq && !buySwp && !sellSwp && !buyFlag && !sellFlag;
        const buyPre = noPriorPath && tight6 && nearPocPre && preBodyOk && bias === 'BULLISH' &&
            b.low > p1.low && p1.low > p2.low && b.close > b.open && b.close > Math.max(p1.high, p2.high) &&
            dr >= 0.50 && cvdNow > cvd6Ago && cvd1Ago > cvd6Ago;
        const sellPre = noPriorPath && tight6 && nearPocPre && preBodyOk && bias === 'BEARISH' &&
            b.high < p1.high && p1.high < p2.high && b.close < b.open && b.close < Math.min(p1.low, p2.low) &&
            dr <= -0.50 && cvdNow < cvd6Ago && cvd1Ago < cvd6Ago;

        // Path E (Nearest Recent Behavior): When outer 16-bar coil is wide/far (>0.75%), use tight 6-bar micro-coil near 24H/48H POC
        const outerDistPx = bias === 'BULLISH' ? Math.abs(hh16 - p1.close) / p1.close : Math.abs(p1.close - ll16) / p1.close;
        const outerFarS1 = !isCoil || outerDistPx > 0.0075;
        const tightLocal6 = medRng > 0 && (hi6 - lo6) <= medRng * 2.6;
        const nearPocLocal = vp && vpBig && Math.min(Math.abs(b.close - vp.poc), Math.abs(b.close - vpBig.poc)) / b.close <= 0.004;
        const noPriorBeforeE = noPriorPath && !buyPre && !sellPre;
        const buyNear = noPriorBeforeE && outerFarS1 && tightLocal6 && nearPocLocal && bias === 'BULLISH' &&
            b.close > hi6 && body >= medRng * 0.7 && body <= medRng * 2.0 && bodyPct >= 0.52 &&
            volRatio >= 1.20 && dr >= 0.50 && cvdNow > cvd6Ago;
        const sellNear = noPriorBeforeE && outerFarS1 && tightLocal6 && nearPocLocal && bias === 'BEARISH' &&
            b.close < lo6 && body >= medRng * 0.7 && body <= medRng * 2.0 && bodyPct >= 0.52 &&
            volRatio >= 1.20 && dr <= -0.50 && cvdNow < cvd6Ago;

        const MIN_SL_PCT = 0.015;
        const targetRrr = 3.0;
        let targetZone = null;
        let setupStatus = 'NO_DISPLACEMENT_ZONE';
        let setupStatusLabel = inDeadZone
            ? '⏸️ DEAD-ZONE PAUSED (03:00–05:30 IST Fakeout Filter)'
            : '⚪ ZERO-INDICATOR SHARP COIL: MONITORING RANGE & 48H POC';

        if (buySq || sellSq) {
            const side = buySq ? 'BUY' : 'SELL';
            const fill = parseFloat(b.close.toFixed(4));
            const sl = side === 'BUY'
                ? parseFloat(Math.max(fill * 0.9805, Math.min(ll16, fill * (1 - MIN_SL_PCT))).toFixed(4))
                : parseFloat(Math.min(fill * 1.0195, Math.max(hh16, fill * (1 + MIN_SL_PCT))).toFixed(4));
            const riskDist = side === 'BUY' ? (fill - sl) : (sl - fill);
            const riskPct = (riskDist / fill) * 100;
            if (riskDist > 0 && riskPct <= 1.95) {
                const tp = parseFloat((side === 'BUY' ? fill + riskDist * targetRrr : fill - riskDist * targetRrr).toFixed(4));
                setupStatus = 'READY_FOR_EXECUTION';
                setupStatusLabel = `⚡ PURE SHARP COIL ${side === 'BUY' ? 'LONG' : 'SHORT'}: 15M IMPULSE BREAKOUT`;
                targetZone = {
                    type: side === 'BUY' ? 'DEMAND' : 'SUPPLY',
                    side,
                    top: side === 'BUY' ? fill : parseFloat(hh16.toFixed(4)),
                    bottom: side === 'BUY' ? parseFloat(ll16.toFixed(4)) : fill,
                    entryLimit: fill,
                    sl,
                    tp,
                    riskDist: parseFloat(riskDist.toFixed(4)),
                    rewardDist: parseFloat((riskDist * targetRrr).toFixed(4)),
                    riskPct: parseFloat(riskPct.toFixed(2)),
                    tradeCategory: '🎯 INTRADAY',
                    expectedDuration: '~1 to 6 Hours',
                    timeframe: '15M',
                    strategyTag: 'PURE_SHARP_COIL_15M',
                    rrr: '1:3 (1:2 Book >1 Lot)',
                    rrrNum: targetRrr,
                    rrrLabel: '1:3',
                    distanceUsd: parseFloat(Math.abs(currentPrice - fill).toFixed(4)),
                    distancePct: parseFloat((((side === 'BUY' ? currentPrice - fill : fill - currentPrice) / currentPrice) * 100).toFixed(2))
                };
            }
        } else if (buySwp || sellSwp) {
            const side = buySwp ? 'BUY' : 'SELL';
            const fill = parseFloat(b.close.toFixed(4));
            const sl = side === 'BUY'
                ? parseFloat(Math.max(fill * 0.9805, Math.min(sweepLo - medRng * 0.5, fill * (1 - MIN_SL_PCT))).toFixed(4))
                : parseFloat(Math.min(fill * 1.0195, Math.max(sweepHi + medRng * 0.5, fill * (1 + MIN_SL_PCT))).toFixed(4));
            const riskDist = side === 'BUY' ? (fill - sl) : (sl - fill);
            const riskPct = (riskDist / fill) * 100;
            if (riskDist > 0 && riskPct <= 1.95) {
                const tp = parseFloat((side === 'BUY' ? fill + riskDist * targetRrr : fill - riskDist * targetRrr).toFixed(4));
                setupStatus = 'READY_FOR_EXECUTION';
                setupStatusLabel = `⚡ PURE SHARP POC SWEEP ${side === 'BUY' ? 'LONG' : 'SHORT'}: CVD RECLAIM`;
                targetZone = {
                    type: side === 'BUY' ? 'DEMAND' : 'SUPPLY',
                    side,
                    top: side === 'BUY' ? fill : parseFloat(sweepHi.toFixed(4)),
                    bottom: side === 'BUY' ? parseFloat(sweepLo.toFixed(4)) : fill,
                    entryLimit: fill,
                    sl,
                    tp,
                    riskDist: parseFloat(riskDist.toFixed(4)),
                    rewardDist: parseFloat((riskDist * targetRrr).toFixed(4)),
                    riskPct: parseFloat(riskPct.toFixed(2)),
                    tradeCategory: '🎯 INTRADAY',
                    expectedDuration: '~1 to 6 Hours',
                    timeframe: '15M',
                    strategyTag: 'PURE_SHARP_COIL_15M',
                    rrr: '1:3 (1:2 Book >1 Lot)',
                    rrrNum: targetRrr,
                    rrrLabel: '1:3',
                    distanceUsd: parseFloat(Math.abs(currentPrice - fill).toFixed(4)),
                    distancePct: parseFloat((((side === 'BUY' ? currentPrice - fill : fill - currentPrice) / currentPrice) * 100).toFixed(2))
                };
            }
        } else if (buyFlag || sellFlag) {
            const side = buyFlag ? 'BUY' : 'SELL';
            const fill = parseFloat(b.close.toFixed(4));
            const sl = side === 'BUY'
                ? parseFloat(Math.max(fill * 0.9805, Math.min(flagLo - medRng * 0.3, fill * (1 - MIN_SL_PCT))).toFixed(4))
                : parseFloat(Math.min(fill * 1.0195, Math.max(flagHi + medRng * 0.3, fill * (1 + MIN_SL_PCT))).toFixed(4));
            const riskDist = side === 'BUY' ? (fill - sl) : (sl - fill);
            const riskPct = (riskDist / fill) * 100;
            if (riskDist > 0 && riskPct <= 1.95) {
                const tp = parseFloat((side === 'BUY' ? fill + riskDist * targetRrr : fill - riskDist * targetRrr).toFixed(4));
                setupStatus = 'READY_FOR_EXECUTION';
                setupStatusLabel = `⚡ PURE SHARP FLAG ${side === 'BUY' ? 'LONG' : 'SHORT'}: POST-IMPULSE CONTINUATION`;
                targetZone = {
                    type: side === 'BUY' ? 'DEMAND' : 'SUPPLY',
                    side,
                    top: side === 'BUY' ? fill : parseFloat(flagHi.toFixed(4)),
                    bottom: side === 'BUY' ? parseFloat(flagLo.toFixed(4)) : fill,
                    entryLimit: fill,
                    sl,
                    tp,
                    riskDist: parseFloat(riskDist.toFixed(4)),
                    rewardDist: parseFloat((riskDist * targetRrr).toFixed(4)),
                    riskPct: parseFloat(riskPct.toFixed(2)),
                    tradeCategory: '🎯 INTRADAY',
                    expectedDuration: '~1 to 6 Hours',
                    timeframe: '15M',
                    strategyTag: 'PURE_SHARP_COIL_15M',
                    rrr: '1:3 (1:2 Book >1 Lot)',
                    rrrNum: targetRrr,
                    rrrLabel: '1:3',
                    distanceUsd: parseFloat(Math.abs(currentPrice - fill).toFixed(4)),
                    distancePct: parseFloat((((side === 'BUY' ? currentPrice - fill : fill - currentPrice) / currentPrice) * 100).toFixed(2))
                };
            }
        } else if (buyPre || sellPre) {
            const side = buyPre ? 'BUY' : 'SELL';
            const fill = parseFloat(b.close.toFixed(4));
            const sl = side === 'BUY'
                ? parseFloat(Math.max(fill * 0.9805, Math.min(lo6 - medRng * 0.35, fill * (1 - MIN_SL_PCT))).toFixed(4))
                : parseFloat(Math.min(fill * 1.0195, Math.max(hi6 + medRng * 0.35, fill * (1 + MIN_SL_PCT))).toFixed(4));
            const riskDist = side === 'BUY' ? (fill - sl) : (sl - fill);
            const riskPct = (riskDist / fill) * 100;
            if (riskDist > 0 && riskPct <= 1.95) {
                const tp = parseFloat((side === 'BUY' ? fill + riskDist * targetRrr : fill - riskDist * targetRrr).toFixed(4));
                setupStatus = 'READY_FOR_EXECUTION';
                setupStatusLabel = `⚡ PURE PRE-IMPULSE ${side === 'BUY' ? 'LONG' : 'SHORT'}: COIL SQUEEZE + CVD IGNITION`;
                targetZone = {
                    type: side === 'BUY' ? 'DEMAND' : 'SUPPLY',
                    side,
                    top: side === 'BUY' ? fill : parseFloat(hi6.toFixed(4)),
                    bottom: side === 'BUY' ? parseFloat(lo6.toFixed(4)) : fill,
                    entryLimit: fill,
                    sl,
                    tp,
                    riskDist: parseFloat(riskDist.toFixed(4)),
                    rewardDist: parseFloat((riskDist * targetRrr).toFixed(4)),
                    riskPct: parseFloat(riskPct.toFixed(2)),
                    tradeCategory: '🎯 INTRADAY',
                    expectedDuration: '~1 to 6 Hours',
                    timeframe: '15M',
                    strategyTag: 'PURE_SHARP_COIL_15M',
                    rrr: '1:3 (1:2 Book >1 Lot)',
                    rrrNum: targetRrr,
                    rrrLabel: '1:3',
                    distanceUsd: parseFloat(Math.abs(currentPrice - fill).toFixed(4)),
                    distancePct: parseFloat((((side === 'BUY' ? currentPrice - fill : fill - currentPrice) / currentPrice) * 100).toFixed(2))
                };
            }
        } else if (buyNear || sellNear) {
            const side = buyNear ? 'BUY' : 'SELL';
            const fill = parseFloat(b.close.toFixed(4));
            const sl = side === 'BUY'
                ? parseFloat(Math.max(fill * 0.9805, Math.min(lo6 - medRng * 0.3, fill * (1 - MIN_SL_PCT))).toFixed(4))
                : parseFloat(Math.min(fill * 1.0195, Math.max(hi6 + medRng * 0.3, fill * (1 + MIN_SL_PCT))).toFixed(4));
            const riskDist = side === 'BUY' ? (fill - sl) : (sl - fill);
            const riskPct = (riskDist / fill) * 100;
            if (riskDist > 0 && riskPct <= 1.95) {
                const tp = parseFloat((side === 'BUY' ? fill + riskDist * targetRrr : fill - riskDist * targetRrr).toFixed(4));
                setupStatus = 'READY_FOR_EXECUTION';
                setupStatusLabel = `⚡ NEAREST MICRO COIL ${side === 'BUY' ? 'LONG' : 'SHORT'}: RECENT 6-BAR + POC`;
                targetZone = {
                    type: side === 'BUY' ? 'DEMAND' : 'SUPPLY',
                    side,
                    top: side === 'BUY' ? fill : parseFloat(hi6.toFixed(4)),
                    bottom: side === 'BUY' ? parseFloat(lo6.toFixed(4)) : fill,
                    entryLimit: fill,
                    sl,
                    tp,
                    riskDist: parseFloat(riskDist.toFixed(4)),
                    rewardDist: parseFloat((riskDist * targetRrr).toFixed(4)),
                    riskPct: parseFloat(riskPct.toFixed(2)),
                    tradeCategory: '🎯 INTRADAY',
                    expectedDuration: '~1 to 6 Hours',
                    timeframe: '15M',
                    strategyTag: 'PURE_SHARP_COIL_15M',
                    rrr: '1:3 (1:2 Book >1 Lot)',
                    rrrNum: targetRrr,
                    rrrLabel: '1:3',
                    distanceUsd: parseFloat(Math.abs(currentPrice - fill).toFixed(4)),
                    distancePct: parseFloat((((side === 'BUY' ? currentPrice - fill : fill - currentPrice) / currentPrice) * 100).toFixed(2))
                };
            }
        }

        if (!targetZone && !inDeadZone && bias !== 'NEUTRAL') {
            const outerRim = bias === 'BULLISH' ? hh16 : ll16;
            const outerDistCurr = Math.abs(outerRim - currentPrice) / currentPrice;
            const localRim = bias === 'BULLISH' ? hi6 : lo6;
            const useNearRim = !flagRim && outerDistCurr > 0.0075 && Number.isFinite(localRim) && (Math.abs(localRim - currentPrice) / currentPrice) < outerDistCurr;
            const rim = flagRim
                ? parseFloat(flagRim.rim.toFixed(4))
                : parseFloat((useNearRim ? localRim : outerRim).toFixed(4));
            const slPrev = flagRim
                ? (bias === 'BULLISH'
                    ? parseFloat(Math.max(rim * 0.9805, Math.min(flagRim.slBound, rim * (1 - MIN_SL_PCT))).toFixed(4))
                    : parseFloat(Math.min(rim * 1.0195, Math.max(flagRim.slBound, rim * (1 + MIN_SL_PCT))).toFixed(4)))
                : (bias === 'BULLISH'
                    ? parseFloat(Math.max(rim * 0.9805, Math.min(useNearRim ? lo6 : ll16, rim * (1 - MIN_SL_PCT))).toFixed(4))
                    : parseFloat(Math.min(rim * 1.0195, Math.max(useNearRim ? hi6 : hh16, rim * (1 + MIN_SL_PCT))).toFixed(4)));
            const rDist = Math.abs(rim - slPrev);
            setupStatus = 'WATCHING_COMPRESSION_COIL';
            setupStatusLabel = flagRim
                ? `🟡 POST-IMPULSE FLAG ARMED: WATCHING ${bias === 'BULLISH' ? 'UPWARD' : 'DOWNWARD'} 15M CONTINUATION`
                : useNearRim
                    ? `⚡ NEAREST 6-BAR RANGE ARMED: WATCHING ${bias === 'BULLISH' ? 'UPWARD' : 'DOWNWARD'} MICRO EXPANSION`
                    : isCoil
                        ? `🟡 PURE COIL ARMED: WATCHING ${bias === 'BULLISH' ? 'UPWARD' : 'DOWNWARD'} 15M SHARP EXPANSION`
                        : `⏳ WATCHING 15M ${bias === 'BULLISH' ? 'HH16 BREAK / POC' : 'LL16 BREAK / POC'}`;
            targetZone = {
                type: bias === 'BULLISH' ? 'DEMAND' : 'SUPPLY',
                side: bias === 'BULLISH' ? 'BUY' : 'SELL',
                top: bias === 'BULLISH' ? rim : slPrev,
                bottom: bias === 'BULLISH' ? slPrev : rim,
                entryLimit: rim,
                sl: slPrev,
                tp: parseFloat((bias === 'BULLISH' ? rim + rDist * targetRrr : rim - rDist * targetRrr).toFixed(4)),
                riskDist: parseFloat(rDist.toFixed(4)),
                rewardDist: parseFloat((rDist * targetRrr).toFixed(4)),
                riskPct: parseFloat(((rDist / rim) * 100).toFixed(2)),
                tradeCategory: '🎯 INTRADAY',
                expectedDuration: '~1 to 6 Hours',
                timeframe: '15M',
                strategyTag: 'PURE_SHARP_COIL_15M',
                rrr: '1:3 (1:2 Book >1 Lot)',
                rrrNum: targetRrr,
                rrrLabel: '1:3',
                distanceUsd: parseFloat(Math.abs(currentPrice - rim).toFixed(4)),
                distancePct: parseFloat((((bias === 'BULLISH' ? rim - currentPrice : currentPrice - rim) / currentPrice) * 100).toFixed(2))
            };
        }

        const isForex = isForexAnalysisSymbol(targetSymbol);
        const spotRef = this.forexSpotPrices ? (this.forexSpotPrices.get(targetSymbol.toUpperCase()) || null) : null;
        const deltaStr = `${dr >= 0 ? '+' : ''}${(dr * 100).toFixed(0)}%`;
        const pocTxt = vpBig ? `$${vpBig.poc.toFixed(2)}` : 'N/A';
        const simpleExplanation = inDeadZone
            ? 'Dead-zone pause (03:00-05:30 IST). Zero-indicator 15M scanner waiting for liquid session.'
            : targetZone && setupStatus === 'READY_FOR_EXECUTION'
                ? `Pure Sharp 15M ${targetZone.side}: ${buyNear || sellNear ? 'Nearest 6-Bar Micro Coil + POC' : (buyPre || sellPre ? 'Pre-Impulse Coil Squeeze + CVD Lead' : (buyFlag || sellFlag ? 'Post-Impulse Tight Flag Continuation' : (buySwp || sellSwp ? 'POC Liquidity Sweep + CVD' : 'Tight Coil Sharp Breakout')))} | Mid $${mid120.toFixed(2)} | 48H POC ${pocTxt} | Delta ${deltaStr}.`
                : `Pure Sharp 15M (No Indicators): Box [$${ll16.toFixed(2)}-$${hh16.toFixed(2)}] (${flagRim ? 'POST-IMPULSE FLAG' : (isCoil ? 'COILED' : 'WIDE')}) | 30H Mid $${mid120.toFixed(2)} | 48H POC ${pocTxt} | Delta ${deltaStr}.`;

        const payload15M = {
            symbol: targetSymbol,
            activeStrategy: 'PURE_SHARP_COIL_15M',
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
            activeStrategy: 'PURE_SHARP_COIL_15M',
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
     * Pure Zero-Indicator Intraday Strategy #2: PURE_LIQ_SWEEP_15M
     * - Zero Indicators (No EMA, No ATR, No RSI, No VWAP)
     * - Uses 120-bar Price Midpoint + 48H Volume Profile POC + 14-bar Swing Pool Sweep Reclaim
     * - High-win-rate stop-hunt reversal with 1:2 partial profit book (>1 lot) -> 1:3 target
     */
    async analyzePureLiqSweepMultiTimeframe(targetSymbol = this.symbol) {
        const candles15m = await this.fetchDeltaCandles(targetSymbol, '15', 5);
        if (!Array.isArray(candles15m) || candles15m.length < 215) {
            return {
                symbol: targetSymbol,
                error: 'INSUFFICIENT_DATA',
                message: `Need 215+ 15M candles for Pure Liq Sweep; got ${candles15m?.length || 0}`
            };
        }

        const closedIdx = candles15m.length - 2;
        const b = candles15m[closedIdx];
        const p1 = candles15m[closedIdx - 1];
        const liveCandle = candles15m[candles15m.length - 1];
        const wsTickPrice = this.livePrices ? this.livePrices.get(targetSymbol.toUpperCase()) : null;
        const currentPrice = (typeof wsTickPrice === 'number' && wsTickPrice > 0) ? wsTickPrice : liveCandle.close;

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

        let swLo = Infinity;
        let swHi = -Infinity;
        for (let k = Math.max(0, closedIdx - 14); k <= closedIdx - 2; k++) {
            if (candles15m[k].low < swLo) swLo = candles15m[k].low;
            if (candles15m[k].high > swHi) swHi = candles15m[k].high;
        }

        let recLo = Infinity;
        let recHi = -Infinity;
        let recLoIdx = closedIdx - 2;
        let recHiIdx = closedIdx - 2;
        for (let k = Math.max(0, closedIdx - 6); k <= closedIdx - 2; k++) {
            if (candles15m[k].low < recLo) { recLo = candles15m[k].low; recLoIdx = k; }
            if (candles15m[k].high > recHi) { recHi = candles15m[k].high; recHiIdx = k; }
        }

        let avgVol = 0;
        for (let k = Math.max(0, closedIdx - 20); k < closedIdx; k++) {
            avgVol += (candles15m[k].volume || 0);
        }
        avgVol /= 20;

        let cvdNow2 = 0, cvdRecLo = 0, cvdRecHi = 0, cum2 = 0;
        for (let k = Math.max(0, closedIdx - 20); k <= closedIdx; k++) {
            cum2 += this.computeBarDeltaRatio(candles15m[k]) * (candles15m[k].volume || 1);
            if (k === recLoIdx) cvdRecLo = cum2;
            if (k === recHiIdx) cvdRecHi = cum2;
            if (k === closedIdx) cvdNow2 = cum2;
        }

        const body = Math.abs(b.close - b.open);
        const rng = Math.max(b.high - b.low, 1e-9);
        const lw = (Math.min(b.open, b.close) - b.low) / rng;
        const uw = (b.high - Math.max(b.open, b.close)) / rng;
        const dr = this.computeBarDeltaRatio(b);
        const sweepLo = Math.min(b.low, p1.low);
        const sweepHi = Math.max(b.high, p1.high);
        const swVol = avgVol > 0 ? Math.max(b.volume || 0, p1.volume || 0) / avgVol : 1;

        const bias = vpBig
            ? (b.close > mid120 && b.close > vpBig.poc ? 'BULLISH' : (b.close < mid120 && b.close < vpBig.poc ? 'BEARISH' : 'NEUTRAL'))
            : (b.close > mid120 ? 'BULLISH' : (b.close < mid120 ? 'BEARISH' : 'NEUTRAL'));

        const buySwp = !inDeadZone && vpBig && bias === 'BULLISH' &&
            sweepLo < swLo && b.close > swLo &&
            b.close > b.open && lw >= 0.22 && dr >= 0.20 &&
            swVol >= 1.10 && body <= medRng * 1.8;

        const sellSwp = !inDeadZone && vpBig && bias === 'BEARISH' &&
            sweepHi > swHi && b.close < swHi &&
            b.close < b.open && uw >= 0.22 && dr <= -0.20 &&
            swVol >= 1.10 && body <= medRng * 1.8;

        // Nearest Recent-Pool Sweep (when 14-bar pool is >0.75% far): use recent 6-bar swing | 48H POC
        const poolDistS2 = bias === 'BULLISH' ? Math.abs(p1.close - swLo) / p1.close : Math.abs(swHi - p1.close) / p1.close;
        const nearPoolLo = vpBig ? Math.max(recLo, vpBig.poc) : recLo;
        const nearPoolHi = vpBig ? Math.min(recHi, vpBig.poc) : recHi;
        const buyNearSwp = !inDeadZone && !buySwp && !sellSwp && vpBig && bias === 'BULLISH' &&
            poolDistS2 > 0.0075 && sweepLo < nearPoolLo && b.close > nearPoolLo &&
            b.close > b.open && lw >= 0.25 && dr >= 0.28 &&
            swVol >= 1.15 && body <= medRng * 1.8 && cvdNow2 > cvdRecLo;
        const sellNearSwp = !inDeadZone && !buySwp && !sellSwp && vpBig && bias === 'BEARISH' &&
            poolDistS2 > 0.0075 && sweepHi > nearPoolHi && b.close < nearPoolHi &&
            b.close < b.open && uw >= 0.25 && dr <= -0.28 &&
            swVol >= 1.15 && body <= medRng * 1.8 && cvdNow2 < cvdRecHi;

        const MIN_SL_PCT = 0.015;
        const targetRrr = 3.0;
        let targetZone = null;
        let setupStatus = 'NO_DISPLACEMENT_ZONE';
        let setupStatusLabel = inDeadZone
            ? '⏸️ DEAD-ZONE PAUSED (03:00–05:30 IST Fakeout Filter)'
            : '⚪ PURE LIQ SWEEP: TRACKING 14-BAR POOLS & 48H POC';

        if (buySwp || sellSwp || buyNearSwp || sellNearSwp) {
            const side = (buySwp || buyNearSwp) ? 'BUY' : 'SELL';
            const fill = parseFloat(b.close.toFixed(4));
            const sl = side === 'BUY'
                ? parseFloat(Math.max(fill * 0.9805, Math.min(sweepLo - medRng * 0.5, fill * (1 - MIN_SL_PCT))).toFixed(4))
                : parseFloat(Math.min(fill * 1.0195, Math.max(sweepHi + medRng * 0.5, fill * (1 + MIN_SL_PCT))).toFixed(4));
            const riskDist = side === 'BUY' ? (fill - sl) : (sl - fill);
            const riskPct = (riskDist / fill) * 100;
            if (riskDist > 0 && riskPct <= 1.95) {
                const tp = parseFloat((side === 'BUY' ? fill + riskDist * targetRrr : fill - riskDist * targetRrr).toFixed(4));
                setupStatus = 'READY_FOR_EXECUTION';
                setupStatusLabel = (buyNearSwp || sellNearSwp)
                    ? `⚡ NEAREST LIQ SWEEP ${side === 'BUY' ? 'LONG' : 'SHORT'}: 6-BAR / 48H POC RECLAIM`
                    : `🎯 PURE LIQ SWEEP ${side === 'BUY' ? 'LONG' : 'SHORT'}: STOP-HUNT RECLAIM`;
                targetZone = {
                    type: side === 'BUY' ? 'DEMAND' : 'SUPPLY',
                    side,
                    top: side === 'BUY' ? fill : parseFloat(sweepHi.toFixed(4)),
                    bottom: side === 'BUY' ? parseFloat(sweepLo.toFixed(4)) : fill,
                    entryLimit: fill,
                    sl,
                    tp,
                    riskDist: parseFloat(riskDist.toFixed(4)),
                    rewardDist: parseFloat((riskDist * targetRrr).toFixed(4)),
                    riskPct: parseFloat(riskPct.toFixed(2)),
                    tradeCategory: '🎯 INTRADAY',
                    expectedDuration: '~1 to 6 Hours',
                    timeframe: '15M',
                    strategyTag: 'PURE_LIQ_SWEEP_15M',
                    rrr: '1:3 (1:2 Book >1 Lot)',
                    rrrNum: targetRrr,
                    rrrLabel: '1:3',
                    distanceUsd: parseFloat(Math.abs(currentPrice - fill).toFixed(4)),
                    distancePct: parseFloat((((side === 'BUY' ? currentPrice - fill : fill - currentPrice) / currentPrice) * 100).toFixed(2))
                };
            }
        }

        if (!targetZone && !inDeadZone && bias !== 'NEUTRAL') {
            const outerPool = bias === 'BULLISH' ? swLo : swHi;
            const outerPoolDist = Math.abs(currentPrice - outerPool) / currentPrice;
            const candNearPool = bias === 'BULLISH' ? nearPoolLo : nearPoolHi;
            const useNearPool = outerPoolDist > 0.0075 && Number.isFinite(candNearPool) && (Math.abs(currentPrice - candNearPool) / currentPrice) < outerPoolDist;
            const pool = parseFloat((useNearPool ? candNearPool : outerPool).toFixed(4));
            const slPrev = bias === 'BULLISH'
                ? parseFloat((pool * (1 - MIN_SL_PCT)).toFixed(4))
                : parseFloat((pool * (1 + MIN_SL_PCT)).toFixed(4));
            const rDist = Math.abs(pool - slPrev);
            setupStatus = 'WATCHING_LIQUIDITY_POOL';
            setupStatusLabel = useNearPool
                ? `⚡ NEAREST LIQUIDITY POOL: WATCHING 6-BAR / 48H POC ${bias === 'BULLISH' ? 'RECLAIM' : 'REJECT'}`
                : `⏳ WATCHING 15M ${bias === 'BULLISH' ? 'SSL SWEEP' : 'BSL SWEEP'} + 48H POC`;
            targetZone = {
                type: bias === 'BULLISH' ? 'DEMAND' : 'SUPPLY',
                side: bias === 'BULLISH' ? 'BUY' : 'SELL',
                top: bias === 'BULLISH' ? pool : slPrev,
                bottom: bias === 'BULLISH' ? slPrev : pool,
                entryLimit: pool,
                sl: slPrev,
                tp: parseFloat((bias === 'BULLISH' ? pool + rDist * targetRrr : pool - rDist * targetRrr).toFixed(4)),
                riskDist: parseFloat(rDist.toFixed(4)),
                rewardDist: parseFloat((rDist * targetRrr).toFixed(4)),
                riskPct: parseFloat(((rDist / pool) * 100).toFixed(2)),
                tradeCategory: '🎯 INTRADAY',
                expectedDuration: '~1 to 6 Hours',
                timeframe: '15M',
                strategyTag: 'PURE_LIQ_SWEEP_15M',
                rrr: '1:3 (1:2 Book >1 Lot)',
                rrrNum: targetRrr,
                rrrLabel: '1:3',
                distanceUsd: parseFloat(Math.abs(currentPrice - pool).toFixed(4)),
                distancePct: parseFloat((((bias === 'BULLISH' ? currentPrice - pool : pool - currentPrice) / currentPrice) * 100).toFixed(2))
            };
        }

        const isForex = isForexAnalysisSymbol(targetSymbol);
        const spotRef = this.forexSpotPrices ? (this.forexSpotPrices.get(targetSymbol.toUpperCase()) || null) : null;
        const deltaStr = `${dr >= 0 ? '+' : ''}${(dr * 100).toFixed(0)}%`;
        const pocTxt = vpBig ? `$${vpBig.poc.toFixed(2)}` : 'N/A';
        const simpleExplanation = inDeadZone
            ? 'Dead-zone pause (03:00-05:30 IST). Waiting for active liquidity.'
            : targetZone && setupStatus === 'READY_FOR_EXECUTION'
                ? `Pure Liq Sweep 15M ${targetZone.side}: Swept 14-bar pool & reclaimed w/ ${deltaStr} Delta | Mid $${mid120.toFixed(2)} | 48H POC ${pocTxt}.`
                : `Pure Liq Sweep 15M (No Indicators): Watching ${bias === 'BULLISH' ? `SSL $${swLo.toFixed(2)}` : `BSL $${swHi.toFixed(2)}`} | 30H Mid $${mid120.toFixed(2)} | 48H POC ${pocTxt} | Delta ${deltaStr}.`;

        const payload15M = {
            symbol: targetSymbol,
            activeStrategy: 'PURE_LIQ_SWEEP_15M',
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
            activeStrategy: 'PURE_LIQ_SWEEP_15M',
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
     * Pure Zero-Indicator Intraday Strategy #3: PURE_SUPPLY_DEMAND_15M
     * - Simple, clean Supply & Demand only (NO trendlines, NO order block CHoCH/BOS, NO indicators)
     * - Fresh 15M & 1H Supply/Demand zones (1-2 candle resting base + explosive departure >= 1.35x)
     * - Plus 24H/48H VAL (Demand) & VAH (Supply) value boundaries aligned with 30H Mid & 48H POC
     * - Enters on 15M retest + rejection close (Dr >= +-0.25), 1:2 partial book (>1 lot) -> 1:3 TP
     */
    async analyzePureSupplyDemandMultiTimeframe(targetSymbol = this.symbol) {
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
        const shiftBull = b.close > mid48 && (!vp || b.close > vp.poc) && sdControl === 'BULLISH';
        const shiftBear = b.close < mid48 && (!vp || b.close < vp.poc) && sdControl === 'BEARISH';
        const bias = (mainBull || shiftBull) && !mainBear
            ? 'BULLISH'
            : (mainBear || shiftBear) && !mainBull
                ? 'BEARISH'
                : 'NEUTRAL';

        const MIN_SL_PCT = 0.015;
        const targetRrr = 3.0;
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
                const tappedNow = z.side === 'BUY' ? (b.low <= z.top && b.low >= z.bot * 0.996) : (b.high >= z.bot && b.high <= z.top * 1.004);
                const tappedPrev = z.side === 'BUY' ? (p1.low <= z.top && p1.low >= z.bot * 0.996) : (p1.high >= z.bot && p1.high <= z.top * 1.004);
                if (!tappedNow && !tappedPrev) continue;

                if (z.side === 'BUY' && bias === 'BULLISH' && b.close > z.top && (b.close > b.open || lw >= 0.35) && dr >= 0.25 && volOk) {
                    const fill = parseFloat(b.close.toFixed(4));
                    const rawSl = Math.min(b.low, z.bot) - medRng * 0.35;
                    const sl = parseFloat(Math.max(fill * 0.9805, Math.min(rawSl, fill * (1 - MIN_SL_PCT))).toFixed(4));
                    const riskDist = fill - sl;
                    const riskPct = (riskDist / fill) * 100;
                    if (riskDist > 0 && riskPct <= 1.95) {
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
                            expectedDuration: '~1 to 6 Hours',
                            timeframe: '15M',
                            strategyTag: 'PURE_SUPPLY_DEMAND_15M',
                            rrr: '1:3 (1:2 Book >1 Lot)',
                            rrrNum: targetRrr,
                            rrrLabel: '1:3',
                            distanceUsd: parseFloat(Math.abs(currentPrice - fill).toFixed(4)),
                            distancePct: parseFloat((((currentPrice - fill) / currentPrice) * 100).toFixed(2))
                        };
                        break;
                    }
                } else if (z.side === 'SELL' && bias === 'BEARISH' && b.close < z.bot && (b.close < b.open || uw >= 0.35) && dr <= -0.25 && volOk) {
                    const fill = parseFloat(b.close.toFixed(4));
                    const rawSl = Math.max(b.high, z.top) + medRng * 0.35;
                    const sl = parseFloat(Math.min(fill * 1.0195, Math.max(rawSl, fill * (1 + MIN_SL_PCT))).toFixed(4));
                    const riskDist = sl - fill;
                    const riskPct = (riskDist / fill) * 100;
                    if (riskDist > 0 && riskPct <= 1.95) {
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
                            expectedDuration: '~1 to 6 Hours',
                            timeframe: '15M',
                            strategyTag: 'PURE_SUPPLY_DEMAND_15M',
                            rrr: '1:3 (1:2 Book >1 Lot)',
                            rrrNum: targetRrr,
                            rrrLabel: '1:3',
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

                const buyVal = bias === 'BULLISH' && lwLo <= valLvl * 1.001 && b.close > valLvl && b.close > b.open && lw >= 0.25 && dr >= 0.25 && valVolOk;
                const sellVah = bias === 'BEARISH' && lwHi >= vahLvl * 0.999 && b.close < vahLvl && b.close < b.open && uw >= 0.25 && dr <= -0.25 && valVolOk;

                if (buyVal || sellVah) {
                    const side = buyVal ? 'BUY' : 'SELL';
                    const fill = parseFloat(b.close.toFixed(4));
                    const sl = side === 'BUY'
                        ? parseFloat(Math.max(fill * 0.9805, Math.min(lwLo - medRng * 0.4, fill * (1 - MIN_SL_PCT))).toFixed(4))
                        : parseFloat(Math.min(fill * 1.0195, Math.max(lwHi + medRng * 0.4, fill * (1 + MIN_SL_PCT))).toFixed(4));
                    const riskDist = side === 'BUY' ? (fill - sl) : (sl - fill);
                    const riskPct = (riskDist / fill) * 100;
                    if (riskDist > 0 && riskPct <= 1.95) {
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
                            expectedDuration: '~1 to 6 Hours',
                            timeframe: '15M',
                            strategyTag: 'PURE_SUPPLY_DEMAND_15M',
                            rrr: '1:3 (1:2 Book >1 Lot)',
                            rrrNum: targetRrr,
                            rrrLabel: '1:3',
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
                        ? parseFloat(Math.max(entryPx * 0.9805, Math.min(bestCand.slBound - medRng * 0.35, entryPx * (1 - MIN_SL_PCT))).toFixed(4))
                        : parseFloat(Math.min(entryPx * 1.0195, Math.max(bestCand.slBound + medRng * 0.35, entryPx * (1 + MIN_SL_PCT))).toFixed(4));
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
                        expectedDuration: '~1 to 6 Hours',
                        timeframe: '15M',
                        strategyTag: 'PURE_SUPPLY_DEMAND_15M',
                        rrr: '1:3 (1:2 Book >1 Lot)',
                        rrrNum: targetRrr,
                        rrrLabel: '1:3',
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
        const ctrlTag = (bias === 'BULLISH' && !mainBull) || (bias === 'BEARISH' && !mainBear) ? 'Recent Shift' : 'Main';
        const simpleExplanation = inDeadZone
            ? 'Dead-zone pause (03:00-05:30 IST). Waiting for liquid session.'
            : targetZone && setupStatus === 'READY_FOR_EXECUTION'
                ? `Pure S&D 15M ${targetZone.side} (${ctrlTag}): ${entryOrigin} Retest + ${deltaStr} Delta | 12H Mid $${mid48.toFixed(2)} | 48H POC ${pocTxt}.`
                : `Pure S&D 15M (${ctrlTag}): ${zones.filter(z => z.fresh).length} 15M & ${h1Zones.filter(z => z.fresh).length} 1H Fresh Zones | 12H Mid $${mid48.toFixed(2)} | 48H POC ${pocTxt} | Delta ${deltaStr}.`;

        const payload15M = {
            symbol: targetSymbol,
            activeStrategy: 'PURE_SUPPLY_DEMAND_15M',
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
            activeStrategy: 'PURE_SUPPLY_DEMAND_15M',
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
     * Multi-Timeframe Institutional Engine (Pure Zero-Indicator 15M Strategies):
     * Routes cleanly between PURE_SHARP_COIL_15M, PURE_LIQ_SWEEP_15M, and PURE_SUPPLY_DEMAND_15M.
     */
    async analyzeMultiTimeframe(targetSymbol = this.symbol) {
        try {
            const activeStrategy = normalizeStrategyId(loadConfig().risk?.active_strategy);
            if (activeStrategy === 'PURE_SUPPLY_DEMAND_15M') {
                return await this.analyzePureSupplyDemandMultiTimeframe(targetSymbol);
            }
            if (activeStrategy === 'PURE_LIQ_SWEEP_15M') {
                return await this.analyzePureLiqSweepMultiTimeframe(targetSymbol);
            }
            return await this.analyzePureSharpCoilMultiTimeframe(targetSymbol);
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
            const maxTrackLockR = (dynamicTpEnabled || activeStrategy === 'SQUEEZE_SHARP_VWAP' || activeStrategy === 'MASTER_VP_LIQ_FLOW')
                ? 4.55
                : (activeStrategy === 'PURE_SHARP_COIL_15M' || activeStrategy === 'PURE_LIQ_SWEEP_15M')
                    ? 2.95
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

            if (dynamicTpEnabled) {
                // Option A (Just-Before-TP Extension) + Wick-Buffer Protection:
                // Below original TP: +1.25R -> -0.15R buffer, +1.55R -> +0.20R BE, +1.95R -> +1.05R (when Multi-Step ON).
                // Waits until 0.15R before original TP to snap SL right behind TP (-0.30R) while stepping TP out.
                const baseTpR = item.initialTpR > 1.5 ? item.initialTpR : 2.5;
                const preTrigger = parseFloat(Math.max(2.05, baseTpR - 0.15).toFixed(2));
                const preLock = parseFloat(Math.max(1.90, baseTpR - 0.30).toFixed(2));
                const firstExtTpR = parseFloat(Math.max(3.3, baseTpR + 0.8).toFixed(1));

                if (liveR >= 5.5 && (item.currentLockR < 4.55 || (item.tpOrderId && item.currentTpR < 8.4))) {
                    targetStep = { triggerR: 5.5, lockR: 4.6, tpR: 8.5, tag: 'DYN_STEP5_8_5R', label: '+5.50R Breakout -> TP 8.5R & SL +4.6R' };
                } else if (liveR >= 4.2 && (item.currentLockR < 3.45 || (item.tpOrderId && item.currentTpR < 6.4))) {
                    targetStep = { triggerR: 4.2, lockR: 3.5, tpR: 6.5, tag: 'DYN_STEP4_6_5R', label: '+4.20R Hit -> TP 6.5R & SL +3.5R' };
                } else if (liveR >= 3.2 && (item.currentLockR < 2.80 || (item.tpOrderId && item.currentTpR < 4.7))) {
                    targetStep = { triggerR: 3.2, lockR: 2.85, tpR: 4.8, tag: 'DYN_STEP3_4_8R', label: '+3.20R Hit -> TP 4.8R & SL +2.85R' };
                } else if (liveR >= preTrigger && (item.currentLockR < (preLock - 0.05) || (item.tpOrderId && item.currentTpR < (firstExtTpR - 0.1)))) {
                    targetStep = { triggerR: preTrigger, lockR: preLock, tpR: firstExtTpR, tag: 'DYN_STEP2_PRE_TP', label: `+${preTrigger}R Near-TP -> TP ${firstExtTpR}R & SL +${preLock}R` };
                } else if (multiStepEnabled && liveR >= 1.95 && item.currentLockR < 1.00) {
                    targetStep = { triggerR: 1.95, lockR: 1.05, tpR: null, tag: 'STAGE3_1_05R', label: '+1.95R Hit -> +1.05R Profit Locked' };
                } else if (multiStepEnabled && activeStrategy === 'ICT_AMD_VP_CROWD' && liveR >= 1.35 && item.currentLockR < 0.20) {
                    targetStep = { triggerR: 1.35, lockR: 0.25, tpR: null, tag: 'STAGE2_BE_0_25R', label: '+1.35R Hit -> +0.25R Risk-Free BE' };
                } else if (multiStepEnabled && activeStrategy !== 'ICT_AMD_VP_CROWD' && liveR >= 1.55 && item.currentLockR < 0.15) {
                    targetStep = { triggerR: 1.55, lockR: 0.20, tpR: null, tag: 'STAGE2_BE_0_2R', label: '+1.55R Hit -> +0.20R Risk-Free BE' };
                } else if (multiStepEnabled && activeStrategy !== 'ICT_AMD_VP_CROWD' && liveR >= 1.25 && item.currentLockR < -0.20) {
                    targetStep = { triggerR: 1.25, lockR: -0.15, tpR: null, tag: 'STAGE1_WICK_BUF', label: '+1.25R Hit -> -0.15R Wick-Buffer Lock' };
                } else if (halfShieldEnabled && liveR >= 0.75 && item.currentLockR < -0.55) {
                    targetStep = { triggerR: 0.75, lockR: -0.5, tpR: null, tag: 'SHIELD_HALF_R', label: '+0.75R Hit -> -0.5R Half-Risk Shield' };
                }
            } else if (multiStepEnabled && (activeStrategy === 'PURE_SHARP_COIL_15M' || activeStrategy === 'PURE_LIQ_SWEEP_15M' || activeStrategy === 'PURE_SUPPLY_DEMAND_15M')) {
                // Intraday 1:2 Partial Profit Booking (>1 lot) + 1:3 Target Runner:
                // - At +1.35R -> Lock SL to +0.25R Risk-Free BE
                // - At +2.00R (1:2 complete): if >1 lot, book 50% lots via reduce-only market & lock SL to +1.00R for remaining lots to 1:3
                if (liveR >= 2.0 && item.positionSize > 1 && !this.partialBookedLocks.has(lockKey)) {
                    targetStep = {
                        triggerR: 2.0,
                        lockR: 1.0,
                        partialBookAt2R: true,
                        tag: 'PARTIAL_BOOK_1_2',
                        label: `+2.00R (1:2) Hit -> Book 50% & Trail SL +1.0R to 1:3`
                    };
                } else if (liveR >= 2.0 && item.currentLockR < 0.95) {
                    const trailLock = item.positionSize === 1 ? 1.25 : 1.0;
                    targetStep = {
                        triggerR: 2.0,
                        lockR: trailLock,
                        tag: 'LOCK_1_0R_FOR_1_3',
                        label: `+2.00R (1:2) Hit -> SL Locked +${trailLock}R to 1:3`
                    };
                } else if (liveR >= 1.35 && item.currentLockR < 0.20) {
                    targetStep = { triggerR: 1.35, lockR: 0.25, tag: 'STAGE2_BE_0_25R', label: '+1.35R Hit -> +0.25R Risk-Free BE' };
                } else if (halfShieldEnabled && liveR >= 0.75 && item.currentLockR < -0.55) {
                    targetStep = { triggerR: 0.75, lockR: -0.5, tag: 'SHIELD_HALF_R', label: '+0.75R Hit -> -0.5R Half-Risk Shield' };
                }
            } else if (multiStepEnabled && (activeStrategy === 'SQUEEZE_SHARP_VWAP' || activeStrategy === 'MASTER_VP_LIQ_FLOW')) {
                // Runner Trailing: +1.40R -> +0.25R BE, then trail 0.90R behind peak from +2.0R up to +4.5R
                const trailLock = parseFloat((liveR - 0.90).toFixed(2));
                if (liveR >= 2.0 && trailLock >= item.currentLockR + 0.15) {
                    targetStep = { triggerR: parseFloat(liveR.toFixed(2)), lockR: trailLock, tag: 'SQUEEZE_RUNNER_TRAIL', label: `+${liveR.toFixed(2)}R Runner -> SL +${trailLock.toFixed(2)}R` };
                } else if (liveR >= 1.40 && item.currentLockR < 0.20) {
                    targetStep = { triggerR: 1.40, lockR: 0.25, tag: 'STAGE2_BE_0_25R', label: '+1.40R Hit -> +0.25R Risk-Free BE' };
                } else if (halfShieldEnabled && liveR >= 0.75 && item.currentLockR < -0.55) {
                    targetStep = { triggerR: 0.75, lockR: -0.5, tag: 'SHIELD_HALF_R', label: '+0.75R Hit -> -0.5R Half-Risk Shield' };
                }
            } else if (multiStepEnabled) {
                if (liveR >= 2.4 && item.currentLockR < 1.65) {
                    targetStep = { triggerR: 2.4, lockR: 1.7, tag: 'STAGE4_1_7R', label: '+2.40R Hit -> +1.7R Profit Locked' };
                } else if (liveR >= 1.95 && item.currentLockR < 1.00) {
                    targetStep = { triggerR: 1.95, lockR: 1.05, tag: 'STAGE3_1_05R', label: '+1.95R Hit -> +1.05R Profit Locked' };
                } else if (activeStrategy === 'ICT_AMD_VP_CROWD' && liveR >= 1.35 && item.currentLockR < 0.20) {
                    targetStep = { triggerR: 1.35, lockR: 0.25, tag: 'STAGE2_BE_0_25R', label: '+1.35R Hit -> +0.25R Risk-Free BE' };
                } else if (activeStrategy !== 'ICT_AMD_VP_CROWD' && liveR >= 1.55 && item.currentLockR < 0.15) {
                    targetStep = { triggerR: 1.55, lockR: 0.20, tag: 'STAGE2_BE_0_2R', label: '+1.55R Hit -> +0.20R Risk-Free BE' };
                } else if (activeStrategy !== 'ICT_AMD_VP_CROWD' && liveR >= 1.25 && item.currentLockR < -0.20) {
                    targetStep = { triggerR: 1.25, lockR: -0.15, tpR: null, tag: 'STAGE1_WICK_BUF', label: '+1.25R Hit -> -0.15R Wick-Buffer Lock' };
                } else if (halfShieldEnabled && liveR >= 0.75 && item.currentLockR < -0.55) {
                    targetStep = { triggerR: 0.75, lockR: -0.5, tag: 'SHIELD_HALF_R', label: '+0.75R Hit -> -0.5R Half-Risk Shield' };
                }
            } else {
                // Multi-Step Trailing OFF: Keep fixed initial SL (-1R) without forcing early +1R breakeven (only optional Half-Risk Shield).
                if (halfShieldEnabled && liveR >= 0.75 && item.currentLockR < -0.55) {
                    targetStep = { triggerR: 0.75, lockR: -0.5, tag: 'SHIELD_HALF_R', label: '+0.75R Hit -> -0.5R Half-Risk Shield' };
                }
            }

            if (!targetStep) continue;

            const decimals = item.entryPrice < 5 ? 4 : item.entryPrice < 200 ? 3 : 2;
            const newSlRaw = isBuy
                ? item.entryPrice + (item.oneR * targetStep.lockR)
                : item.entryPrice - (item.oneR * targetStep.lockR);
            const newSl = parseFloat(newSlRaw.toFixed(decimals));
            const needsSlUpdate = (item.currentLockR < targetStep.lockR - 0.05) && (isBuy ? newSl > item.currentSl : newSl < item.currentSl);

            const needsTpExtend = Boolean(
                dynamicTpEnabled &&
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
                        this.logMessage(`💰 [1:2 PARTIAL BOOK - ${item.role || 'ADMIN'} - ${sym}] Closed ${bookLots} lot(s) at +${liveR.toFixed(2)}R ($${livePrice}); holding ${remainLots} lot(s) to 1:3.`);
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
            this.logMessage(`[${tag} - ${sym}] [${analysis.timeframe || '15M'} ${analysis.tradeCategory || '🎯 INTRADAY'}] Live: $${analysis.livePrice} | Close: $${analysis.candleClose} | Trend: ${analysis.trend === 'BULLISH' ? '🟢 BULLISH' : '🔴 BEARISH'}`);
        }

        if (analysis.setupStatus === 'READY_FOR_EXECUTION' && analysis.targetZone) {
            if (activeStrategy === 'PURE_SUPPLY_DEMAND_15M') {
                if (analysis.candleTime && this.last15mPureSdEvaluated.get(sym) !== analysis.candleTime) {
                    this.last15mPureSdEvaluated.set(sym, analysis.candleTime);
                    this.logMessage(
                        `🟩 [PURE SUPPLY & DEMAND 15M - ${sym}] ${analysis.targetZone.side} @ $${analysis.targetZone.entryLimit} (SL: $${analysis.targetZone.sl} | TP: $${analysis.targetZone.tp}) | ${analysis.simpleExplanation}`
                    );
                    await this.processReadySignal(sym, analysis.targetZone, analysis.candleClose, 'PURE_SUPPLY_DEMAND_15M');
                }
            } else if (activeStrategy === 'PURE_LIQ_SWEEP_15M') {
                if (analysis.candleTime && this.last15mPureSweepEvaluated.get(sym) !== analysis.candleTime) {
                    this.last15mPureSweepEvaluated.set(sym, analysis.candleTime);
                    this.logMessage(
                        `🎯 [PURE LIQ SWEEP 15M - ${sym}] ${analysis.targetZone.side} @ $${analysis.targetZone.entryLimit} (SL: $${analysis.targetZone.sl} | TP: $${analysis.targetZone.tp}) | ${analysis.simpleExplanation}`
                    );
                    await this.processReadySignal(sym, analysis.targetZone, analysis.candleClose, 'PURE_LIQ_SWEEP_15M');
                }
            } else {
                if (analysis.candleTime && this.last15mPureSharpEvaluated.get(sym) !== analysis.candleTime) {
                    this.last15mPureSharpEvaluated.set(sym, analysis.candleTime);
                    this.logMessage(
                        `⚡ [PURE SHARP COIL 15M - ${sym}] ${analysis.targetZone.side} @ $${analysis.targetZone.entryLimit} (SL: $${analysis.targetZone.sl} | TP: $${analysis.targetZone.tp}) | ${analysis.simpleExplanation}`
                    );
                    await this.processReadySignal(sym, analysis.targetZone, analysis.candleClose, 'PURE_SHARP_COIL_15M');
                }
            }
        } else if (
            activeStrategy === 'MERGE_SMC_PLUS_SHARK' &&
            analysis.shark15mZone &&
            analysis.candleTime &&
            this.last15mSweepEvaluated.get(sym) !== analysis.candleTime &&
            (Date.now() - (this.lastComboTradeAt.get(`MERGE_SMC_PLUS_SHARK_${sym}`) || 0)) >= (60 * 60 * 1000)
        ) {
            this.last15mSweepEvaluated.set(sym, analysis.candleTime);
            this.logMessage(
                `🦈 [SHARK 15M LIQUIDITY SWEEP - ${sym}] ${analysis.shark15mZone.side} @ $${analysis.shark15mZone.entryLimit} (SL: $${analysis.shark15mZone.sl} | TP: $${analysis.shark15mZone.tp})`
            );
            await this.processReadySignal(sym, analysis.shark15mZone, analysis.shark15mZone.entryLimit, 'SHARK_SWEEP_15M');
        } else if (analysis.targetZone) {
            const dist = analysis.targetZone.distancePct;
            const nowMs = Date.now();
            const proxPct = getAssetProximityPct(sym);
            const isCloseToEntry = dist !== null && dist !== undefined && Math.abs(dist) <= proxPct;
            const canAlertWindow = isWithinPreAlertExecutionWindow(activeStrategy, nowMs);
            if (isNewBar || isCloseToEntry) {
                this.logMessage(`[TARGET - ${sym}] [${analysis.targetZone.tradeCategory || '🎯 INTRADAY'}] ${analysis.targetZone.type}: $${analysis.targetZone.entryLimit} (SL: $${analysis.targetZone.sl} | TP: $${analysis.targetZone.tp}) | Distance: ${dist}%`);
            }

            const zoneKey = `${activeStrategy}_${sym}_${analysis.targetZone.side}_${analysis.targetZone.entryLimit}_${analysis.targetZone.sl}`;

            // Stage 2 Approaching WhatsApp Pre-Alert (Unified per-asset threshold + execution window across all strategies)
            if (isCloseToEntry && canAlertWindow) {
                const approachingKey = `${zoneKey}_APPROACHING`;
                const lastAppr = this.alertedZones.get(approachingKey);
                if (!lastAppr || (nowMs - lastAppr) > (12 * 60 * 60 * 1000)) {
                    this.alertedZones.set(approachingKey, nowMs);
                    try {
                        await sendWhatsAppApproachingZoneAlert({
                            symbol: sym,
                            activeStrategy,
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

        const cooldownWindowMs = activeStrategy === 'PURE_SHARP_COIL_15M'
            ? (120 * 60 * 1000)
            : (45 * 60 * 1000);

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

                    // 2. Check REAL balance vs required safe margin & SL-vs-Liquidation clearance (Option 4 Hybrid Guard)
                    const balance = balRes.available_balance;
                    const multiplier = getContractMultiplier(sym);
                    const notional = triggerPrice * multiplier;
                    const userLevCap = maxLevCap > 0 ? maxLevCap : 100;
                    const guardPre = evaluateLiquidationGuard({
                        entryPrice: triggerPrice,
                        stopLoss: zone.sl,
                        side: zone.side,
                        lotSize: 1,
                        multiplier,
                        leverage: userLevCap,
                        availableBalance: balance
                    });
                    const safeLevCap = Math.min(userLevCap, guardPre.maxSafeLeverage);
                    const rawLeverage = calculateAdaptiveLeverage(notional, balance, 10, sym, safeLevCap);
                    const effectiveLeverage = Math.min(rawLeverage, safeLevCap);
                    const reqMargin = notional / effectiveLeverage;
                    const guardFinal = evaluateLiquidationGuard({
                        entryPrice: triggerPrice,
                        stopLoss: zone.sl,
                        side: zone.side,
                        lotSize: 1,
                        multiplier,
                        leverage: effectiveLeverage,
                        availableBalance: balance
                    });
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
                                order_type: `Market (${actualLev}x • ${triggerSource === 'SHARK_SWEEP_15M' ? 'Shark Sweep 15M' : triggerSource === 'SHARK_SWEEP_5M' ? 'Shark Sweep 5M' : triggerSource === 'SMC_OB_RETEST' ? 'SMC OB Retest' : triggerSource === 'M5_CONFIRMED_CLOSE' ? '5M Confirmed Close' : triggerSource === 'ICT_AMD_VP_1H' ? 'ICT AMD+VP 1H' : triggerSource === 'SQUEEZE_SHARP_15M' ? 'Squeeze+VWAP 15M' : 'Real-Time WS'})`,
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

        // Evaluate live ticks for Stage 2 approaching WhatsApp alerts only (execution strictly on 15M closed bar)
        const execFrames = [cached.bestSetup || cached.scalp15m || cached.intraday1h].filter(Boolean);
        for (const tf of execFrames) {
            const z = tf.targetZone;
            if (!z) continue;

            // Trigger Stage 2 Approaching alert across all assets (isolated per strategy, tight per-asset distance + execution window)
            const canWarnApproaching = activeStrategy === 'PURE_SUPPLY_DEMAND_15M'
                ? tf.setupStatus === 'WATCHING_SUPPLY_DEMAND'
                : activeStrategy === 'PURE_LIQ_SWEEP_15M'
                    ? tf.setupStatus === 'WATCHING_LIQUIDITY_POOL'
                    : tf.setupStatus === 'WATCHING_COMPRESSION_COIL';
            const dist = z.distancePct;
            const nowMs = Date.now();
            const proxPct = getAssetProximityPct(sym);
            if (canWarnApproaching && dist !== null && dist !== undefined && Math.abs(dist) <= proxPct && isWithinPreAlertExecutionWindow(activeStrategy, nowMs)) {
                const zoneKey = `${activeStrategy}_${sym}_${z.side}_${z.entryLimit}_${z.sl}`;
                const approachingKey = `${zoneKey}_APPROACHING`;
                const lastAppr = this.alertedZones.get(approachingKey);
                if (!lastAppr || (nowMs - lastAppr) > (12 * 60 * 60 * 1000)) {
                    this.alertedZones.set(approachingKey, nowMs);
                    sendWhatsAppApproachingZoneAlert({
                        symbol: sym,
                        activeStrategy,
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
            riskPolicy: {
                activeStrategy,
                capitalRiskPercent: Number(liveConf.risk?.capital_risk_percent || 5.0),
                maxLeverage: Number(liveConf.risk?.max_leverage_cap || 50),
                multiStepTrailingEnabled: liveConf.risk?.multi_step_trailing !== false,
                halfRiskShieldEnabled: liveConf.risk?.half_risk_shield === true,
                dynamicTpExtensionEnabled: liveConf.risk?.dynamic_tp_extension === true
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
