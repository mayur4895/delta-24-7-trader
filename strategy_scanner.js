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
        this.latestStatus = {
            running: false,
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
        const currentPrice = liveCandle.close;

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
        if (setupStatus !== 'READY_FOR_EXECUTION') {
            let recentHigh = -Infinity;
            let recentLow = Infinity;
            const lookback = Math.min(10, closedIdx);
            for (let k = closedIdx - lookback; k < closedIdx; k++) {
                if (candles[k].high > recentHigh) recentHigh = candles[k].high;
                if (candles[k].low < recentLow) recentLow = candles[k].low;
            }

            // Bullish Breakout (Entry, SL, TP anchored to structural recentHigh — never drifts with live tick)
            if (isBullishTrend && currentPrice >= recentHigh && closedCandle.close > closedCandle.open && (closedCandle.close - closedCandle.open) >= (currentATR * 0.7)) {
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
            } else if (!isBullishTrend && currentPrice <= recentLow && closedCandle.open > closedCandle.close && (closedCandle.open - closedCandle.close) >= (currentATR * 0.7)) {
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

        if (analysis.setupStatus === 'READY_FOR_EXECUTION') {
            this.logMessage(`🔥 [SIGNAL TRIGGERED - ${sym}] Retest confirmed at ${analysis.targetZone.type} $${analysis.targetZone.entryLimit}! Checking margin & executing...`);
            
            // Check live wallet balance and calculate required margin
            const config = loadConfig();
            const balRes = await fetchDeltaBalance(config);
            const balance = balRes.success ? balRes.available_balance : 0.60;
            const multiplier = getContractMultiplier(sym);
            const notional = analysis.candleClose * multiplier;
            
            // Calculate dynamic adaptive leverage: max 50x if 1 lot fits, or up to 100x if higher leverage is needed & present (e.g. BTC)
            const effectiveLeverage = calculateAdaptiveLeverage(notional, balance, 10, sym);
            const reqMargin = notional / effectiveLeverage;
            const isMarginIssue = (balance > 0 && reqMargin > balance);

            // Stage 3 WhatsApp Alert: Setup Retest Confirmed (With Margin Warning if balance insufficient)
            const zoneKey = `${sym}_${analysis.targetZone.side}_${analysis.targetZone.entryLimit}_${analysis.targetZone.sl}`;
            const execAlertKey = `${zoneKey}_EXECUTED`;
            const nowMs = Date.now();
            const lastExec = this.alertedZones.get(execAlertKey);

            if (!lastExec || (nowMs - lastExec) > (12 * 60 * 60 * 1000)) {
                this.alertedZones.set(execAlertKey, nowMs);
                try {
                    await sendWhatsAppTradeAlert({
                        symbol: sym,
                        side: analysis.targetZone.side,
                        direction: analysis.targetZone.side === 'BUY' ? 'LONG' : 'SHORT',
                        tradeCategory: analysis.targetZone.tradeCategory,
                        expectedDuration: analysis.targetZone.expectedDuration,
                        trade_category: analysis.targetZone.tradeCategory,
                        expected_duration: analysis.targetZone.expectedDuration,
                        entry_price: analysis.candleClose,
                        stop_loss: analysis.targetZone.sl,
                        take_profit: analysis.targetZone.tp,
                        rrr: '1:3',
                        capital_risk_percent: '5.0%',
                        is_margin_warning: isMarginIssue,
                        required_margin: reqMargin,
                        available_balance: balance,
                        order_type: `Market (${effectiveLeverage}x Adaptive Leverage)`,
                        order_id: isMarginIssue ? 'BLOCKED_MARGIN' : ('EXEC_' + Date.now().toString().slice(-6)),
                        entry_time: new Date().toISOString()
                    });
                } catch (waErr) {
                    console.error(`[Scanner - ${sym}] Stage 3 Retest Trigger Alert Error:`, waErr.message);
                }
            }

            if (!isMarginIssue) {
                await this.executeStrategySignal(analysis.targetZone, analysis.candleClose, sym, effectiveLeverage);
            } else {
                this.logMessage(`⚠️ [MARGIN WARNING - ${sym}] Auto-execution skipped: Required margin ($${reqMargin.toFixed(2)} at ${effectiveLeverage}x) > Available balance ($${balance.toFixed(2)}). WhatsApp alert dispatched.`);
            }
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
        return {
            ...baseStatus,
            symbols: this.symbols,
            logs: this.logs.slice(0, 30)
        };
    }

    start() {
        if (this.isRunning) return;
        this.isRunning = true;
        this.latestStatus.running = true;
        this.logMessage(`🚀 [24/7 MULTI-ASSET SCANNER STARTED] Monitoring: ${this.symbols.join(', ')} on 15M`);
        this.logMessage(`Checking candle closes every ${this.intervalMs / 1000}s...`);

        this.scanOnce();
        this.timer = setInterval(() => this.scanOnce(), this.intervalMs);
    }

    stop() {
        if (this.timer) clearInterval(this.timer);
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
