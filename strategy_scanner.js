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
    getProductId, 
    getContractMultiplier,
    calculateAdaptiveLeverage 
} = require('./delta_bridge');
const { 
    sendWhatsAppSetupFormingAlert, 
    sendWhatsAppApproachingZoneAlert, 
    sendWhatsAppTradeAlert 
} = require('./modules/whatsapp_notifier');

class StrategyScanner {
    constructor(options = {}) {
        const rawSymbols = options.symbols || (options.symbol ? [options.symbol] : (process.env.SCAN_SYMBOLS ? process.env.SCAN_SYMBOLS.split(',') : ['BTCUSD', 'ETHUSD', 'XRPUSD', 'PAXGUSD', 'SLVONUSD']));
        this.symbols = rawSymbols.map(s => s.trim().toUpperCase()).filter(s => s !== 'SOLUSD');
        this.symbol = this.symbols[0] || 'BTCUSD';
        this.intervalMs = options.intervalMs || 60 * 1000; // Check every 60s for new candle
        this.isRunning = false;
        this.timer = null;
        this.activeZones = [];
        this.logs = [];
        this.symbolStatuses = new Map();
        this.lastBarTimes = new Map();
        this.alertedZones = new Map(); // key -> timestamp (strictly prevents multiple duplicate alerts)
        this.executedZones = new Map(); // key -> timestamp (prevents double order firing across WS ticks)
        this.executingSymbols = new Set(); // concurrency lock per symbol during live WS ticks
        this.livePrices = new Map(); // symbol -> latest real-time WebSocket price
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
     * Fetch historical candles from Delta Exchange India
     * resolutions: '15' (15m Scalping), '60' (1h Intraday), '240' (4h Swing)
     */
    fetchDeltaCandles(symbol = this.symbol, resolution = '15', lookbackDays = null) {
        return new Promise((resolve, reject) => {
            const symUpper = (symbol || '').toUpperCase();
            let deltaSymbol = symbol;
            if (symUpper === 'XAUUSD' || symUpper === 'GOLD' || symUpper === 'XAU') deltaSymbol = 'PAXGUSD';
            if (symUpper === 'XAGUSD' || symUpper === 'SILVER' || symUpper === 'SLV') deltaSymbol = 'SLVONUSD';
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
     * Classifies trade setup into Scalping, Intraday, or Swing based on risk percentage, hold time & timeframe:
     * - Scalping: 15M chart / Risk <= 0.60% (~15 to 45 min hold, RRR 1:2 to 1:3)
     * - Intraday: 1H chart / Risk 0.60% to 1.80% (~2 to 8 hours hold, RRR 1:3)
     * - Swing: 4H chart / Risk > 1.80% (~1 to 3 days hold, RRR 1:3 to 1:4)
     */
    classifyTrade(riskPct, resolution = '15') {
        if (resolution === '240') {
            return {
                category: '🌊 SWING',
                duration: '~1 to 3 Days',
                timeframe: '4H',
                typicalRrr: '1:3 to 1:4'
            };
        } else if (resolution === '60') {
            return {
                category: '🎯 INTRADAY',
                duration: '~2 to 8 Hours',
                timeframe: '1H',
                typicalRrr: '1:3'
            };
        } else {
            if (riskPct <= 0.60) {
                return {
                    category: '⚡ SCALPING',
                    duration: '~15 to 45 Minutes',
                    timeframe: '15M',
                    typicalRrr: '1:2 to 1:3'
                };
            } else {
                return {
                    category: '🎯 INTRADAY',
                    duration: '~1 to 3 Hours',
                    timeframe: '15M',
                    typicalRrr: '1:3'
                };
            }
        }
    }

    /**
     * Deep Market Setup Diagnostic for Any Crypto Asset across 15M, 1H, or 4H
     */
    async analyzeMarket(targetSymbol = this.symbol, resolution = '15') {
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

        // 1. Calculate 50 EMA on the active timeframe
        const emaPeriod = Math.min(50, Math.floor(candles.length / 2));
        const emas = this.computeEMA(candles, emaPeriod);
        const atrs = this.computeATR(candles, 14);

        const currentEMA = emas[closedIdx];
        const currentATR = atrs[closedIdx];
        const isBullishTrend = closedCandle.close > currentEMA;

        // 2. Identify Fresh Institutional Supply & Demand Zones
        const detectedZones = [];
        const maxRiskPct = resolution === '240' ? 5.0 : (resolution === '60' ? 2.5 : 1.5);

        for (let i = 3; i <= closedIdx; i++) {
            const p1 = candles[i - 1]; // Displacement candle
            const base = candles[i - 2]; // Base candle
            const atr = atrs[i - 1];
            const p1Body = Math.abs(p1.close - p1.open);

            // Demand Zone (Bullish base before explosive expansion)
            if (p1.close > p1.open && p1Body >= atr * 1.5 && p1.close > base.high) {
                const sl = parseFloat((base.low - (base.low * 0.0008)).toFixed(4));
                const entry = parseFloat(Math.max(base.open, base.close).toFixed(4));
                const risk = Math.abs(entry - sl);
                const riskPct = (risk / entry) * 100;

                // Timeframe-adapted risk limit
                if (riskPct <= maxRiskPct && risk <= atr * 2.5) {
                    const tp = parseFloat((entry + (risk * 3)).toFixed(4));
                    const tradeClass = this.classifyTrade(riskPct, resolution);

                    detectedZones.push({
                        type: 'DEMAND',
                        side: 'BUY',
                        top: Math.max(base.open, base.close),
                        bottom: base.low,
                        sl: sl,
                        entryLimit: entry,
                        tp: tp,
                        riskDist: parseFloat(risk.toFixed(4)),
                        rewardDist: parseFloat((risk * 3).toFixed(4)),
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
                const sl = parseFloat((base.high + (base.high * 0.0008)).toFixed(4));
                const entry = parseFloat(Math.min(base.open, base.close).toFixed(4));
                const risk = Math.abs(sl - entry);
                const riskPct = (risk / entry) * 100;

                // Timeframe-adapted risk limit
                if (riskPct <= maxRiskPct && risk <= atr * 2.5) {
                    const tp = parseFloat((entry - (risk * 3)).toFixed(4));
                    const tradeClass = this.classifyTrade(riskPct, resolution);

                    detectedZones.push({
                        type: 'SUPPLY',
                        side: 'SELL',
                        top: base.high,
                        bottom: Math.min(base.open, base.close),
                        sl: sl,
                        entryLimit: entry,
                        tp: tp,
                        riskDist: parseFloat(risk.toFixed(4)),
                        rewardDist: parseFloat((risk * 3).toFixed(4)),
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

        // Check zone mitigation strictly AFTER zone formation candle
        for (let z = 0; z < detectedZones.length; z++) {
            const zone = detectedZones[z];
            for (let k = zone.createdIdx + 1; k < closedIdx; k++) {
                if (zone.type === 'DEMAND' && candles[k].low <= zone.top) {
                    zone.mitigated = true;
                }
                if (zone.type === 'SUPPLY' && candles[k].high >= zone.bottom) {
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

            // Retest: Candle close touch OR live bar low tapping the zone
            const touchedDemand = (closedCandle.low <= freshDemand.top && closedCandle.close >= freshDemand.bottom) ||
                                  (liveCandle.low <= freshDemand.top && currentPrice >= freshDemand.bottom);
            if (touchedDemand) {
                setupStatus = 'READY_FOR_EXECUTION';
                setupStatusLabel = '🟢 SETUP READY: RETEST CONFIRMED';
                simpleExplanation = `${tfLabel} Bullish trend confirmed (above EMA $${currentEMA.toFixed(2)}). Price touched Demand Zone ($${freshDemand.entryLimit.toFixed(2)}). 1:3 RRR long setup ready for execution.`;
            } else {
                setupStatus = 'WAITING_FOR_RETEST';
                setupStatusLabel = '🟡 SETUP FORMING: WAITING FOR PULLBACK';
                simpleExplanation = `${tfLabel} Macro trend is BULLISH above EMA ($${currentEMA.toFixed(2)}). Fresh Demand Zone at $${freshDemand.entryLimit.toFixed(2)} (SL: $${freshDemand.sl.toFixed(2)} | TP: $${freshDemand.tp.toFixed(2)}). Current price is $${currentPrice.toFixed(2)}, which is ${distPct}% ($${distUsd}) above zone. Awaiting pullback or resting limit order fill.`;
            }
        } else if (!isBullishTrend && freshSupply) {
            targetZone = freshSupply;
            distUsd = parseFloat(Math.abs(freshSupply.entryLimit - currentPrice).toFixed(4));
            distPct = parseFloat((((freshSupply.entryLimit - currentPrice) / currentPrice) * 100).toFixed(2));

            // Retest: Candle close touch OR live bar high tapping the zone
            const touchedSupply = (closedCandle.high >= freshSupply.bottom && closedCandle.close <= freshSupply.top) ||
                                  (liveCandle.high >= freshSupply.bottom && currentPrice <= freshSupply.top);
            if (touchedSupply) {
                setupStatus = 'READY_FOR_EXECUTION';
                setupStatusLabel = '🟢 SETUP READY: RETEST CONFIRMED';
                simpleExplanation = `${tfLabel} Bearish trend confirmed (below EMA $${currentEMA.toFixed(2)}). Price touched Supply Zone ($${freshSupply.entryLimit.toFixed(2)}). 1:3 RRR short setup ready for execution.`;
            } else {
                setupStatus = 'WAITING_FOR_RETEST';
                setupStatusLabel = '🟡 SETUP FORMING: WAITING FOR RALLY';
                simpleExplanation = `${tfLabel} Macro trend is BEARISH below EMA ($${currentEMA.toFixed(2)}). Fresh Supply Zone at $${freshSupply.entryLimit.toFixed(2)} (SL: $${freshSupply.sl.toFixed(2)} | TP: $${freshSupply.tp.toFixed(2)}). Current price is $${currentPrice.toFixed(2)}, which is ${distPct}% ($${distUsd}) below zone. Awaiting rally or resting limit order fill.`;
            }
        } else {
            setupStatus = 'NO_DISPLACEMENT_ZONE';
            setupStatusLabel = '⚪ NO SETUP YET: CONSOLIDATING';
            simpleExplanation = `${tfLabel} Trend is ${isBullishTrend ? 'BULLISH' : 'BEARISH'} (EMA is at $${currentEMA.toFixed(2)}). Market is consolidating without fresh institutional displacement.`;
        }

        // 3. Momentum Continuation Breakout (Option A / Option C institutional trigger)
        // If price hasn't pulled back to deep zone, but is breaking out with strong volume/ATR:
        let recentHigh = -Infinity;
        let recentLow = Infinity;
        const lookback = Math.min(10, closedIdx);
        for (let k = closedIdx - lookback; k < closedIdx; k++) {
            if (candles[k].high > recentHigh) recentHigh = candles[k].high;
            if (candles[k].low < recentLow) recentLow = candles[k].low;
        }
        const bullImpulseCandle = closedCandle.close > closedCandle.open && (closedCandle.close - closedCandle.open) >= (currentATR * 0.7);
        const bearImpulseCandle = closedCandle.open > closedCandle.close && (closedCandle.open - closedCandle.close) >= (currentATR * 0.7);

        if (setupStatus !== 'READY_FOR_EXECUTION') {
            // Bullish Breakout (Entry, SL, TP anchored to structural recentHigh — never drifts with live tick)
            if (isBullishTrend && currentPrice >= recentHigh && bullImpulseCandle) {
                const fixedEntry = parseFloat(recentHigh.toFixed(4));
                const momSl = parseFloat((fixedEntry - (1.2 * currentATR)).toFixed(4));
                const momRisk = Math.abs(fixedEntry - momSl);
                const momTp = parseFloat((fixedEntry + (3 * momRisk)).toFixed(4));
                const momRiskPct = parseFloat(((momRisk / fixedEntry) * 100).toFixed(2));
                const tradeClass = this.classifyTrade(momRiskPct, resolution);
                distUsd = parseFloat(Math.abs(currentPrice - fixedEntry).toFixed(4));
                distPct = parseFloat((((currentPrice - fixedEntry) / currentPrice) * 100).toFixed(2));

                targetZone = {
                    type: 'MOMENTUM_BREAKOUT',
                    side: 'BUY',
                    top: fixedEntry,
                    bottom: momSl,
                    sl: momSl,
                    entryLimit: fixedEntry,
                    tp: momTp,
                    riskDist: parseFloat(momRisk.toFixed(4)),
                    rewardDist: parseFloat((momRisk * 3).toFixed(4)),
                    riskPct: momRiskPct,
                    tradeCategory: tradeClass.category,
                    expectedDuration: tradeClass.duration,
                    timeframe: tradeClass.timeframe,
                    time: closedCandle.time,
                    mitigated: false
                };
                setupStatus = 'READY_FOR_EXECUTION';
                setupStatusLabel = '🟢 SETUP READY: MOMENTUM BREAKOUT';
                simpleExplanation = `${tfLabel} Bullish Momentum Breakout! Price ($${currentPrice.toFixed(2)}) broke above ${lookback}-bar level ($${fixedEntry.toFixed(2)}) with strong ATR expansion. Entry locked at $${fixedEntry.toFixed(2)}.`;
            } else if (!isBullishTrend && currentPrice <= recentLow && bearImpulseCandle) {
                // Bearish Breakdown (Entry, SL, TP anchored to structural recentLow — never drifts with live tick)
                const fixedEntry = parseFloat(recentLow.toFixed(4));
                const momSl = parseFloat((fixedEntry + (1.2 * currentATR)).toFixed(4));
                const momRisk = Math.abs(momSl - fixedEntry);
                const momTp = parseFloat((fixedEntry - (3 * momRisk)).toFixed(4));
                const momRiskPct = parseFloat(((momRisk / fixedEntry) * 100).toFixed(2));
                const tradeClass = this.classifyTrade(momRiskPct, resolution);
                distUsd = parseFloat(Math.abs(fixedEntry - currentPrice).toFixed(4));
                distPct = parseFloat((((fixedEntry - currentPrice) / currentPrice) * 100).toFixed(2));

                targetZone = {
                    type: 'MOMENTUM_BREAKDOWN',
                    side: 'SELL',
                    top: momSl,
                    bottom: fixedEntry,
                    sl: momSl,
                    entryLimit: fixedEntry,
                    tp: momTp,
                    riskDist: parseFloat(momRisk.toFixed(4)),
                    rewardDist: parseFloat((momRisk * 3).toFixed(4)),
                    riskPct: momRiskPct,
                    tradeCategory: tradeClass.category,
                    expectedDuration: tradeClass.duration,
                    timeframe: tradeClass.timeframe,
                    time: closedCandle.time,
                    mitigated: false
                };
                setupStatus = 'READY_FOR_EXECUTION';
                setupStatusLabel = '🟢 SETUP READY: MOMENTUM BREAKDOWN';
                simpleExplanation = `${tfLabel} Bearish Momentum Breakdown! Price ($${currentPrice.toFixed(2)}) broke below ${lookback}-bar level ($${fixedEntry.toFixed(2)}) with strong ATR expansion. Entry locked at $${fixedEntry.toFixed(2)}.`;
            }
        }

        return {
            symbol: targetSymbol,
            timeframe: tfLabel,
            resolution: resolution,
            livePrice: currentPrice,
            candleClose: closedCandle.close,
            candleTime: new Date(closedCandle.time).toISOString(),
            trend: isBullishTrend ? 'BULLISH' : 'BEARISH',
            trendConfluence: isBullishTrend ? 'BUY_ONLY' : 'SELL_ONLY',
            ema4h: parseFloat(currentEMA.toFixed(4)),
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
                rrr: '1:3',
                distanceUsd: distUsd,
                distancePct: distPct
            } : null,
            momentumWatch: {
                recentHigh: Number.isFinite(recentHigh) ? parseFloat(recentHigh.toFixed(4)) : null,
                recentLow: Number.isFinite(recentLow) ? parseFloat(recentLow.toFixed(4)) : null,
                bullImpulseCandle,
                bearImpulseCandle,
                isBullishTrend,
                atr14: parseFloat(currentATR.toFixed(4))
            },
            tradeCategory: targetZone ? (targetZone.tradeCategory || this.classifyTrade(0.5, resolution).category) : this.classifyTrade(0.5, resolution).category,
            expectedDuration: targetZone ? (targetZone.expectedDuration || this.classifyTrade(0.5, resolution).duration) : this.classifyTrade(0.5, resolution).duration,
            simpleExplanation: simpleExplanation,
            analysisTime: new Date().toISOString()
        };
    }

    /**
     * Parallel Multi-Timeframe Institutional Engine: 15M (Scalp), 1H (Intraday), 4H (Swing)
     */
    async analyzeMultiTimeframe(targetSymbol = this.symbol) {
        try {
            const [scalp15m, intraday1h, swing4h] = await Promise.all([
                this.analyzeMarket(targetSymbol, '15'),
                this.analyzeMarket(targetSymbol, '60'),
                this.analyzeMarket(targetSymbol, '240')
            ]);

            // Prioritize: Any setup ready for execution, or whichever setup is closest to retest
            let best = scalp15m;
            if (intraday1h && intraday1h.setupStatus === 'READY_FOR_EXECUTION') {
                best = intraday1h;
            } else if (scalp15m && scalp15m.setupStatus === 'READY_FOR_EXECUTION') {
                best = scalp15m;
            } else if (swing4h && swing4h.setupStatus === 'READY_FOR_EXECUTION') {
                best = swing4h;
            } else if (intraday1h && intraday1h.targetZone && (!best.targetZone || Math.abs(intraday1h.targetZone.distancePct || 999) < Math.abs(best.targetZone.distancePct || 999))) {
                best = intraday1h;
            }

            return {
                symbol: targetSymbol,
                livePrice: (scalp15m && scalp15m.livePrice) || (intraday1h && intraday1h.livePrice) || (swing4h && swing4h.livePrice),
                trend: scalp15m ? scalp15m.trend : 'NEUTRAL',
                scalp15m,
                intraday1h,
                swing4h,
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
     * Run multi-asset scan across all configured watchlists (BTC, ETH, XRP, Gold)
     */
    async scanOnce() {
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

        const analysis = mtf.bestSetup || mtf.scalp15m;
        if (!analysis || analysis.error) {
            this.logMessage(`[SCANNER - ${sym}] ${analysis ? analysis.message : 'No data'}`);
            return;
        }

        const lastBar = this.lastBarTimes.get(sym);
        const isNewBar = analysis.candleTime !== lastBar;
        this.lastBarTimes.set(sym, analysis.candleTime);

        const statusObj = {
            running: this.isRunning,
            symbol: sym,
            lastScanTime: timestampStr,
            lastBarTime: analysis.candleTime,
            candleClose: analysis.candleClose,
            livePrice: analysis.livePrice,
            trend: analysis.trend,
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
            swing4h: mtf.swing4h,
            bestSetup: mtf.bestSetup
        };
        this.symbolStatuses.set(sym, statusObj);

        // Keep latestStatus synced with active symbol or last scanned
        if (sym === this.symbol || !this.latestStatus.symbol) {
            this.latestStatus = statusObj;
        }

        if (isNewBar || analysis.setupStatus === 'READY_FOR_EXECUTION' || (analysis.targetZone && Math.abs(analysis.targetZone.distancePct || 999) <= 1.0)) {
            this.logMessage(`[SCAN - ${sym}] [${analysis.timeframe || '15M'} ${analysis.tradeCategory || '⚡ SCALPING'}] Live: $${analysis.livePrice} | Close: $${analysis.candleClose} | Trend: ${analysis.trend === 'BULLISH' ? '🟢 BULLISH' : '🔴 BEARISH'}`);
        }

        if (analysis.setupStatus === 'READY_FOR_EXECUTION' && analysis.targetZone) {
            await this.processReadySignal(sym, analysis.targetZone, analysis.candleClose, '60S_CANDLE_SCAN');
        } else if (analysis.targetZone) {
            const dist = analysis.targetZone.distancePct;
            if (isNewBar || (dist !== null && Math.abs(dist) <= 0.05)) {
                this.logMessage(`[TARGET - ${sym}] [${analysis.targetZone.tradeCategory || '🎯 INTRADAY'}] ${analysis.targetZone.type}: $${analysis.targetZone.entryLimit} (SL: $${analysis.targetZone.sl} | TP: $${analysis.targetZone.tp}) | Distance: ${dist}%`);
            }

            const zoneKey = `${sym}_${analysis.targetZone.side}_${analysis.targetZone.entryLimit}_${analysis.targetZone.sl}`;
            const nowMs = Date.now();

            // Stage 2 vs Stage 1 Alert Routing:
            // Stage 2: Actual reminder when price approaches within 0.05% of entry (Strictly once per zone)
            if (dist !== null && dist !== undefined && Math.abs(dist) <= 0.05) {
                const approachingKey = `${zoneKey}_APPROACHING`;
                const lastAppr = this.alertedZones.get(approachingKey);
                if (!lastAppr || (nowMs - lastAppr) > (12 * 60 * 60 * 1000)) {
                    this.alertedZones.set(approachingKey, nowMs);
                    try {
                        await sendWhatsAppApproachingZoneAlert({
                            symbol: sym,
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
            } else {
                // Stage 1: Setup Formed (Waiting for Pullback/Rally - Strictly once per zone)
                const formedKey = `${zoneKey}_FORMED`;
                const lastFormed = this.alertedZones.get(formedKey);
                if (!lastFormed || (nowMs - lastFormed) > (12 * 60 * 60 * 1000)) {
                    this.alertedZones.set(formedKey, nowMs);
                    try {
                        await sendWhatsAppSetupFormingAlert({
                            symbol: sym,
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
                        console.error(`[Scanner - ${sym}] WhatsApp Setup Alert Error:`, waErr.message);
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
     * Unified execution & Stage-3 notification pipeline for both 60s candle scans and sub-second WS ticks
     */
    async processReadySignal(sym, zone, triggerPrice, triggerSource = 'WS_REALTIME_TICK') {
        if (!zone || !this.isRunning) return;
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
            const config = loadConfig();
            const customRiskPct = Number(config.risk?.capital_risk_percent || 5.0);
            const maxLevCap = Number(config.risk?.max_leverage_cap || 50);

            this.logMessage(`🔥 [${triggerSource} - ${sym}] Signal triggered (${zone.type} @ $${zone.entryLimit}, Live: $${triggerPrice})! Checking margin & executing...`);

            const balRes = await fetchDeltaBalance(config);
            const balance = balRes.success ? balRes.available_balance : 0.60;
            const multiplier = getContractMultiplier(sym);
            const notional = triggerPrice * multiplier;

            const rawLeverage = calculateAdaptiveLeverage(notional, balance, 10, sym);
            const effectiveLeverage = Math.min(rawLeverage, maxLevCap > 0 ? maxLevCap : 100);
            const reqMargin = notional / effectiveLeverage;
            const isMarginIssue = (balance > 0 && reqMargin > balance);

            const execAlertKey = `${zoneKey}_EXECUTED`;
            const lastExec = this.alertedZones.get(execAlertKey);

            if (!lastExec || (nowMs - lastExec) > (12 * 60 * 60 * 1000)) {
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
                        take_profit: zone.tp,
                        rrr: '1:3',
                        capital_risk_percent: `${customRiskPct.toFixed(1)}%`,
                        is_margin_warning: isMarginIssue,
                        required_margin: reqMargin,
                        available_balance: balance,
                        order_type: `Market (${effectiveLeverage}x • ${triggerSource === '60S_CANDLE_SCAN' ? 'Candle' : 'Real-Time WS'})`,
                        order_id: isMarginIssue ? 'BLOCKED_MARGIN' : ('EXEC_' + Date.now().toString().slice(-6)),
                        entry_time: new Date().toISOString()
                    });
                } catch (waErr) {
                    console.error(`[Scanner - ${sym}] Stage 3 Trigger Alert Error:`, waErr.message);
                }
            }

            if (!isMarginIssue) {
                await this.executeStrategySignal(zone, triggerPrice, sym, effectiveLeverage);
            } else {
                this.logMessage(`⚠️ [MARGIN WARNING - ${sym}] Auto-execution skipped: Required margin ($${reqMargin.toFixed(2)} at ${effectiveLeverage}x) > Available balance ($${balance.toFixed(2)}). WhatsApp alert dispatched.`);
            }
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
     * Real-Time WebSocket Ticker Stream (wss://socket.india.delta.exchange)
     * Evaluates active setups and triggers execution with <1s latency the instant a level is hit.
     */
    startWebSocket() {
        if (!this.isRunning) return;
        if (this.ws && (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING)) {
            return;
        }

        try {
            const ws = new WebSocket('wss://socket.india.delta.exchange');
            this.ws = ws;

            ws.on('open', () => {
                this.wsConnected = true;
                this.latestStatus.wsConnected = true;
                this.logMessage(`⚡ [REAL-TIME WS CONNECTED] Streaming live v2/ticker for: ${this.symbols.join(', ')}`);
                ws.send(JSON.stringify({
                    type: 'subscribe',
                    payload: {
                        channels: [{ name: 'v2/ticker', symbols: this.symbols }]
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

        const cached = this.symbolStatuses.get(sym);
        if (!cached) return;

        cached.livePrice = livePrice;
        if (this.latestStatus && this.latestStatus.symbol === sym) {
            this.latestStatus.livePrice = livePrice;
            this.latestStatus.wsLastTickAt = this.wsLastTickAt;
        }

        const frames = [cached.scalp15m, cached.intraday1h, cached.swing4h].filter(Boolean);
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

        // Check each timeframe setup for instant zone retest or momentum breakout
        for (const tf of frames) {
            const z = tf.targetZone;
            if (tf.setupStatus === 'WAITING_FOR_RETEST' && z) {
                const hitDemand = z.type === 'DEMAND' && z.top !== undefined && livePrice <= z.top && livePrice >= z.bottom;
                const hitSupply = z.type === 'SUPPLY' && z.bottom !== undefined && livePrice >= z.bottom && livePrice <= z.top;

                if (hitDemand || hitSupply) {
                    tf.setupStatus = 'READY_FOR_EXECUTION';
                    tf.setupStatusLabel = '🟢 SETUP READY: REAL-TIME RETEST CONFIRMED';
                    this.processReadySignal(sym, z, livePrice, hitDemand ? 'WS_DEMAND_RETEST' : 'WS_SUPPLY_RETEST')
                        .catch(e => console.error(`[Scanner WS Exec - ${sym}]`, e.message));
                    return;
                }

                // Trigger Stage 2 Approaching alert immediately on tick if within 0.05%
                const dist = z.distancePct;
                if (dist !== null && dist !== undefined && Math.abs(dist) <= 0.05) {
                    const zoneKey = `${sym}_${z.side}_${z.entryLimit}_${z.sl}`;
                    const approachingKey = `${zoneKey}_APPROACHING`;
                    const nowMs = Date.now();
                    const lastAppr = this.alertedZones.get(approachingKey);
                    if (!lastAppr || (nowMs - lastAppr) > (12 * 60 * 60 * 1000)) {
                        this.alertedZones.set(approachingKey, nowMs);
                        sendWhatsAppApproachingZoneAlert({
                            symbol: sym,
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
            } else if (tf.setupStatus !== 'READY_FOR_EXECUTION' && tf.momentumWatch) {
                const mw = tf.momentumWatch;
                const atr = mw.atr14 || tf.atr14 || 0;
                if (atr <= 0) continue;

                if (mw.isBullishTrend && mw.bullImpulseCandle && mw.recentHigh && livePrice >= mw.recentHigh) {
                    const fixedEntry = mw.recentHigh;
                    const momSl = parseFloat((fixedEntry - (1.2 * atr)).toFixed(4));
                    const momRisk = Math.abs(fixedEntry - momSl);
                    const momTp = parseFloat((fixedEntry + (3 * momRisk)).toFixed(4));
                    const momRiskPct = parseFloat(((momRisk / fixedEntry) * 100).toFixed(2));
                    const tradeClass = this.classifyTrade(momRiskPct, tf.resolution);
                    const momZone = {
                        type: 'MOMENTUM_BREAKOUT',
                        side: 'BUY',
                        top: fixedEntry,
                        bottom: momSl,
                        sl: momSl,
                        entryLimit: fixedEntry,
                        tp: momTp,
                        riskDist: parseFloat(momRisk.toFixed(4)),
                        rewardDist: parseFloat((momRisk * 3).toFixed(4)),
                        riskPct: momRiskPct,
                        tradeCategory: tradeClass.category,
                        expectedDuration: tradeClass.duration,
                        timeframe: tradeClass.timeframe
                    };
                    tf.targetZone = momZone;
                    tf.setupStatus = 'READY_FOR_EXECUTION';
                    tf.setupStatusLabel = '🟢 SETUP READY: WS MOMENTUM BREAKOUT';
                    this.processReadySignal(sym, momZone, livePrice, 'WS_MOMENTUM_BREAKOUT')
                        .catch(e => console.error(`[Scanner WS Mom - ${sym}]`, e.message));
                    return;
                } else if (!mw.isBullishTrend && mw.bearImpulseCandle && mw.recentLow && livePrice <= mw.recentLow) {
                    const fixedEntry = mw.recentLow;
                    const momSl = parseFloat((fixedEntry + (1.2 * atr)).toFixed(4));
                    const momRisk = Math.abs(momSl - fixedEntry);
                    const momTp = parseFloat((fixedEntry - (3 * momRisk)).toFixed(4));
                    const momRiskPct = parseFloat(((momRisk / fixedEntry) * 100).toFixed(2));
                    const tradeClass = this.classifyTrade(momRiskPct, tf.resolution);
                    const momZone = {
                        type: 'MOMENTUM_BREAKDOWN',
                        side: 'SELL',
                        top: momSl,
                        bottom: fixedEntry,
                        sl: momSl,
                        entryLimit: fixedEntry,
                        tp: momTp,
                        riskDist: parseFloat(momRisk.toFixed(4)),
                        rewardDist: parseFloat((momRisk * 3).toFixed(4)),
                        riskPct: momRiskPct,
                        tradeCategory: tradeClass.category,
                        expectedDuration: tradeClass.duration,
                        timeframe: tradeClass.timeframe
                    };
                    tf.targetZone = momZone;
                    tf.setupStatus = 'READY_FOR_EXECUTION';
                    tf.setupStatusLabel = '🟢 SETUP READY: WS MOMENTUM BREAKDOWN';
                    this.processReadySignal(sym, momZone, livePrice, 'WS_MOMENTUM_BREAKDOWN')
                        .catch(e => console.error(`[Scanner WS Mom - ${sym}]`, e.message));
                    return;
                }
            }
        }
    }

    /**
     * Dispatch trade signal to delta_bridge execution pipeline
     */
    async executeStrategySignal(zone, entryPrice, targetSymbol = this.symbol, customLeverage = 10) {
        const sym = (targetSymbol || this.symbol).toUpperCase();
        const config = loadConfig();
        const balRes = await fetchDeltaBalance(config);
        const balance = balRes.success ? balRes.available_balance : 0.60;

        const payload = {
            symbol: sym,
            side: zone.side,
            entry_price: entryPrice,
            stop_loss: zone.sl,
            take_profit: zone.tp,
            rrr: 3,
            size: 1, // Auto-sized for margin safety
            leverage: customLeverage || 10,
            account_balance: balance,
            order_type: 'market',
            trade_category: zone.tradeCategory || '🎯 INTRADAY',
            expected_duration: zone.expectedDuration || '~2 to 8 Hours'
        };

        this.logMessage(`[DISPATCHING TO DELTA INDIA] ${zone.side} ${sym} @ $${entryPrice} (${customLeverage}x Leverage | SL: $${zone.sl} | TP: $${zone.tp})`);
        const result = await handleTradeSignal(payload);
        this.logMessage(`[EXECUTION RESULT - ${sym}]: Verdict=${result.verdict} | RejectReason=${result.reject_reason || 'NONE'}`);
        this.latestStatus.lastSignal = {
            time: new Date().toISOString(),
            symbol: sym,
            zone: zone,
            result: result
        };
    }

    getStatus(symbol) {
        let baseStatus = this.latestStatus;
        if (symbol) {
            const clean = symbol.toUpperCase().replace('XAUUSD', 'PAXGUSD').replace('GOLD', 'PAXGUSD');
            if (this.symbolStatuses.has(clean)) {
                baseStatus = this.symbolStatuses.get(clean);
            }
        }
        const livePricesObj = {};
        for (const [k, v] of this.livePrices.entries()) livePricesObj[k] = v;

        const assetSummaries = {};
        for (const [sym, st] of this.symbolStatuses.entries()) {
            assetSummaries[sym] = {
                symbol: sym,
                livePrice: st.livePrice,
                trend: st.trend,
                setupStatus: st.setupStatus,
                targetZone: st.targetZone,
                distancePct: st.distancePct,
                lastScanTime: st.lastScanTime
            };
        }

        return {
            ...baseStatus,
            running: this.isRunning,
            wsConnected: this.wsConnected,
            wsLastTickAt: this.wsLastTickAt,
            executionMode: 'REALTIME_WS_60S_CANDLES',
            scanIntervalSeconds: Math.round(this.intervalMs / 1000),
            livePrices: livePricesObj,
            assetSummaries,
            symbols: this.symbols,
            logs: this.logs.slice(0, 40)
        };
    }

    start() {
        if (this.isRunning) return;
        this.isRunning = true;
        this.latestStatus.running = true;
        this.logMessage(`🚀 [24/7 MULTI-ASSET SCANNER STARTED] Monitoring: ${this.symbols.join(', ')} (Real-Time WS + ${this.intervalMs / 1000}s Candles)`);

        this.scanOnce();
        this.timer = setInterval(() => this.scanOnce(), this.intervalMs);
        this.startWebSocket();
    }

    stop() {
        if (this.timer) {
            clearInterval(this.timer);
            this.timer = null;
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
