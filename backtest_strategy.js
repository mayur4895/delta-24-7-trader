/**
 * Walk-Forward Historical Backtester for Current Strategy
 * Strategy: Dual-Target Institutional Flow (EMA Trend + 1.5x ATR Displacement S/D Zones + Momentum Breakout, 1:3 RRR)
 * Fetches real OHLCV candles from Delta Exchange India (/v2/chart/history) with zero future lookahead.
 *
 * Usage: node backtest_strategy.js
 */

const StrategyScanner = require('./strategy_scanner');

const SYMBOLS = ['PAXGUSD', 'SLVONUSD', 'XRPUSD', 'BTCUSD', 'ETHUSD'];
const TIMEFRAMES = [
    { resolution: '15', label: '15M', lookbackDays: 14 },
    { resolution: '60', label: '1H', lookbackDays: 30 },
    { resolution: '240', label: '4H', lookbackDays: 60 },
];

const MAX_SIGNAL_FILTER_RISK_PCT = 2.0; // signal_filter.js gate

function evaluateCandleSignalAtBar(scanner, candles, closedIdx, resolution) {
    const closedCandle = candles[closedIdx];
    const currentPrice = closedCandle.close;

    const emaPeriod = Math.min(50, Math.floor((closedIdx + 1) / 2));
    const slice = candles.slice(0, closedIdx + 1);
    const emas = scanner.computeEMA(slice, emaPeriod);
    const atrs = scanner.computeATR(slice, 14);

    const currentEMA = emas[closedIdx];
    const currentATR = atrs[closedIdx];
    if (!currentATR || currentATR <= 0) return null;

    const isBullishTrend = closedCandle.close > currentEMA;
    const maxRiskPct = resolution === '240' ? 5.0 : (resolution === '60' ? 2.5 : 1.5);
    const detectedZones = [];

    for (let i = 3; i <= closedIdx; i++) {
        const p1 = candles[i - 1];
        const base = candles[i - 2];
        const atr = atrs[i - 1];
        if (!atr || atr <= 0) continue;
        const p1Body = Math.abs(p1.close - p1.open);

        if (p1.close > p1.open && p1Body >= atr * 1.5 && p1.close > base.high) {
            const sl = parseFloat((base.low - (base.low * 0.0008)).toFixed(4));
            const entry = parseFloat(Math.max(base.open, base.close).toFixed(4));
            const risk = Math.abs(entry - sl);
            const riskPct = (risk / entry) * 100;
            if (risk > 0 && riskPct <= maxRiskPct && risk <= atr * 2.5) {
                detectedZones.push({
                    type: 'DEMAND',
                    side: 'BUY',
                    top: Math.max(base.open, base.close),
                    bottom: base.low,
                    entryLimit: entry,
                    sl,
                    tp: parseFloat((entry + risk * 3).toFixed(4)),
                    riskDist: risk,
                    riskPct,
                    createdIdx: i,
                    mitigated: false,
                });
            }
        }

        if (p1.open > p1.close && p1Body >= atr * 1.5 && p1.close < base.low) {
            const sl = parseFloat((base.high + (base.high * 0.0008)).toFixed(4));
            const entry = parseFloat(Math.min(base.open, base.close).toFixed(4));
            const risk = Math.abs(sl - entry);
            const riskPct = (risk / entry) * 100;
            if (risk > 0 && riskPct <= maxRiskPct && risk <= atr * 2.5) {
                detectedZones.push({
                    type: 'SUPPLY',
                    side: 'SELL',
                    top: base.high,
                    bottom: Math.min(base.open, base.close),
                    entryLimit: entry,
                    sl,
                    tp: parseFloat((entry - risk * 3).toFixed(4)),
                    riskDist: risk,
                    riskPct,
                    createdIdx: i,
                    mitigated: false,
                });
            }
        }
    }

    for (let z = 0; z < detectedZones.length; z++) {
        const zone = detectedZones[z];
        for (let k = zone.createdIdx + 1; k < closedIdx; k++) {
            if (zone.type === 'DEMAND' && candles[k].low <= zone.top) zone.mitigated = true;
            if (zone.type === 'SUPPLY' && candles[k].high >= zone.bottom) zone.mitigated = true;
        }
    }

    const freshDemand = detectedZones.filter(z => z.type === 'DEMAND' && !z.mitigated).slice(-1)[0];
    const freshSupply = detectedZones.filter(z => z.type === 'SUPPLY' && !z.mitigated).slice(-1)[0];

    if (isBullishTrend && freshDemand) {
        if (closedCandle.low <= freshDemand.top && closedCandle.close >= freshDemand.bottom) {
            return {
                setupKind: 'ZONE_RETEST',
                ...freshDemand,
                entryPrice: freshDemand.entryLimit,
            };
        }
    } else if (!isBullishTrend && freshSupply) {
        if (closedCandle.high >= freshSupply.bottom && closedCandle.close <= freshSupply.top) {
            return {
                setupKind: 'ZONE_RETEST',
                ...freshSupply,
                entryPrice: freshSupply.entryLimit,
            };
        }
    }

    // Momentum Continuation Breakout / Breakdown
    let recentHigh = -Infinity;
    let recentLow = Infinity;
    const lookback = Math.min(10, closedIdx);
    for (let k = closedIdx - lookback; k < closedIdx; k++) {
        if (candles[k].high > recentHigh) recentHigh = candles[k].high;
        if (candles[k].low < recentLow) recentLow = candles[k].low;
    }

    const bullImpulse = closedCandle.close > closedCandle.open && (closedCandle.close - closedCandle.open) >= (currentATR * 0.7);
    const bearImpulse = closedCandle.open > closedCandle.close && (closedCandle.open - closedCandle.close) >= (currentATR * 0.7);

    if (isBullishTrend && currentPrice >= recentHigh && bullImpulse) {
        const fixedEntry = parseFloat(recentHigh.toFixed(4));
        const sl = parseFloat((fixedEntry - 1.2 * currentATR).toFixed(4));
        const risk = Math.abs(fixedEntry - sl);
        return {
            setupKind: 'MOMENTUM',
            type: 'MOMENTUM_BREAKOUT',
            side: 'BUY',
            entryLimit: fixedEntry,
            entryPrice: currentPrice,
            sl,
            tp: parseFloat((currentPrice + 3 * Math.abs(currentPrice - sl)).toFixed(4)),
            riskDist: Math.abs(currentPrice - sl),
            riskPct: parseFloat(((Math.abs(currentPrice - sl) / currentPrice) * 100).toFixed(2)),
        };
    }

    if (!isBullishTrend && currentPrice <= recentLow && bearImpulse) {
        const fixedEntry = parseFloat(recentLow.toFixed(4));
        const sl = parseFloat((fixedEntry + 1.2 * currentATR).toFixed(4));
        const risk = Math.abs(sl - fixedEntry);
        return {
            setupKind: 'MOMENTUM',
            type: 'MOMENTUM_BREAKDOWN',
            side: 'SELL',
            entryLimit: fixedEntry,
            entryPrice: currentPrice,
            sl,
            tp: parseFloat((currentPrice - 3 * Math.abs(sl - currentPrice)).toFixed(4)),
            riskDist: Math.abs(sl - currentPrice),
            riskPct: parseFloat(((Math.abs(sl - currentPrice) / currentPrice) * 100).toFixed(2)),
        };
    }

    return null;
}

function simulateSeries(scanner, symbol, tf, candles) {
    const trades = [];
    const rejectedByRiskCap = [];
    const seenZones = new Set();

    let idx = 55;
    while (idx < candles.length - 1) {
        const sig = evaluateCandleSignalAtBar(scanner, candles, idx, tf.resolution);
        if (!sig) {
            idx++;
            continue;
        }

        const zoneKey = `${sig.side}_${sig.entryLimit}_${sig.sl}`;
        if (seenZones.has(zoneKey)) {
            idx++;
            continue;
        }
        seenZones.add(zoneKey);

        if (sig.riskPct > MAX_SIGNAL_FILTER_RISK_PCT) {
            rejectedByRiskCap.push({
                symbol,
                timeframe: tf.label,
                kind: sig.setupKind,
                riskPct: sig.riskPct,
            });
            idx++;
            continue;
        }

        // Simulate trade outcome conservatively (if both SL & TP hit inside same bar, SL counts first)
        let outcome = 'OPEN';
        let exitIdx = candles.length - 1;
        for (let j = idx + 1; j < candles.length; j++) {
            const bar = candles[j];
            if (sig.side === 'BUY') {
                if (bar.low <= sig.sl) {
                    outcome = 'SL_HIT';
                    exitIdx = j;
                    break;
                }
                if (bar.high >= sig.tp) {
                    outcome = 'TP_HIT';
                    exitIdx = j;
                    break;
                }
            } else {
                if (bar.high >= sig.sl) {
                    outcome = 'SL_HIT';
                    exitIdx = j;
                    break;
                }
                if (bar.low <= sig.tp) {
                    outcome = 'TP_HIT';
                    exitIdx = j;
                    break;
                }
            }
        }

        trades.push({
            symbol,
            timeframe: tf.label,
            kind: sig.setupKind,
            type: sig.type,
            side: sig.side,
            entryTime: new Date(candles[idx].time).toISOString(),
            exitTime: new Date(candles[exitIdx].time).toISOString(),
            entryPrice: sig.entryPrice,
            sl: sig.sl,
            tp: sig.tp,
            riskPct: sig.riskPct,
            outcome,
            rMultiple: outcome === 'TP_HIT' ? 3 : outcome === 'SL_HIT' ? -1 : 0,
        });

        // No overlapping position on the same symbol+timeframe; resume scanning after exit
        idx = exitIdx + 1;
    }

    return { trades, rejectedByRiskCap };
}

function summarize(trades) {
    const closed = trades.filter(t => t.outcome === 'TP_HIT' || t.outcome === 'SL_HIT');
    const wins = closed.filter(t => t.outcome === 'TP_HIT').length;
    const losses = closed.filter(t => t.outcome === 'SL_HIT').length;
    const open = trades.filter(t => t.outcome === 'OPEN').length;
    const winRate = closed.length > 0 ? (wins / closed.length) * 100 : 0;
    const netR = wins * 3 - losses * 1;
    const grossProfitR = wins * 3;
    const grossLossR = losses * 1;
    const profitFactor = grossLossR > 0 ? (grossProfitR / grossLossR) : (grossProfitR > 0 ? Infinity : 0);
    const expectancyR = closed.length > 0 ? netR / closed.length : 0;

    let equity = 0;
    let peak = 0;
    let maxDdR = 0;
    for (const t of closed) {
        equity += t.rMultiple;
        if (equity > peak) peak = equity;
        const dd = peak - equity;
        if (dd > maxDdR) maxDdR = dd;
    }

    return {
        total: trades.length,
        closed: closed.length,
        wins,
        losses,
        open,
        winRate: Number(winRate.toFixed(1)),
        netR,
        profitFactor: profitFactor === Infinity ? 'INF' : Number(profitFactor.toFixed(2)),
        expectancyR: Number(expectancyR.toFixed(2)),
        maxDdR,
    };
}

async function main() {
    const scanner = new StrategyScanner({ symbols: SYMBOLS });
    const allTrades = [];
    const allRejected = [];
    const perSymbol = {};
    const perTf = {};

    for (const tf of TIMEFRAMES) {
        perTf[tf.label] = [];
        for (const sym of SYMBOLS) {
            if (!perSymbol[sym]) perSymbol[sym] = [];
            try {
                const candles = await scanner.fetchDeltaCandles(sym, tf.resolution, tf.lookbackDays);
                if (!candles || candles.length < 60) {
                    console.log(`[SKIP] ${sym} ${tf.label}: only ${candles?.length || 0} candles`);
                    continue;
                }
                const { trades, rejectedByRiskCap } = simulateSeries(scanner, sym, tf, candles);
                allTrades.push(...trades);
                allRejected.push(...rejectedByRiskCap);
                perSymbol[sym].push(...trades);
                perTf[tf.label].push(...trades);
                console.log(`[DATA] ${sym} ${tf.label} (${candles.length} bars, ${new Date(candles[0].time).toISOString().slice(0, 10)} -> ${new Date(candles[candles.length - 1].time).toISOString().slice(0, 10)}): ${trades.length} trades, ${rejectedByRiskCap.length} rejected (>2% SL)`);
            } catch (e) {
                console.error(`[ERR] ${sym} ${tf.label}:`, e.message);
            }
        }
    }

    console.log('\n=== OVERALL BACKTEST SUMMARY (1:3 RRR, <=2% SL Gate) ===');
    console.log(JSON.stringify({
        overall: summarize(allTrades),
        bySetupKind: {
            ZONE_RETEST: summarize(allTrades.filter(t => t.kind === 'ZONE_RETEST')),
            MOMENTUM: summarize(allTrades.filter(t => t.kind === 'MOMENTUM')),
        },
        byTimeframe: Object.fromEntries(Object.entries(perTf).map(([k, v]) => [k, summarize(v)])),
        bySymbol: Object.fromEntries(Object.entries(perSymbol).map(([k, v]) => [k, summarize(v)])),
        rejectedOver2PctCount: allRejected.length,
    }, null, 2));
}

main().catch(err => {
    console.error(err);
    process.exit(1);
});
