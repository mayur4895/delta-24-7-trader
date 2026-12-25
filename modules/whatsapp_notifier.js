/**
 * WhatsApp Linked Device Notification Engine (Powered by Baileys)
 * 
 * Directly connects as a Linked Device to WhatsApp Web.
 * Automatically delivers trade alerts for all assets to:
 * - 8855964895 (918855964895@s.whatsapp.net)
 * - 9022713613 (919022713613@s.whatsapp.net)
 * 
 * Includes:
 * 1. Resilient Outbound Message Queue (Never drops messages during socket reconnects)
 * 2. Stage 1 Alert: Setup Formed (Fresh Supply/Demand Zone)
 * 3. Stage 2 Alert: Approaching Zone (~1-2 min warning before entry)
 * 4. Stage 3 Alert: Setup Retest Confirmed & Order Executed
 * 5. Strict 1:2 to 1:4 RRR Policy and Tight Risk Guard
 */

const { default: makeWASocket, useMultiFileAuthState, DisconnectReason, fetchLatestBaileysVersion } = require('@whiskeysockets/baileys');
const pino = require('pino');
const QRCode = require('qrcode');
const path = require('path');
const fs = require('fs');
const { usePostgresAuthState, hasPostgresAuthConfig } = require('./whatsapp_pg_auth');

const AUTH_DIR = path.join(__dirname, '../auth_info_baileys');
const SETTINGS_FILE = path.join(__dirname, '../whatsapp_settings.json');
const DEFAULT_RECIPIENTS = [
    { phone: '+918855964895', clean: '918855964895', name: 'Primary Admin', enabled: true },
    { phone: '+919022713613', clean: '919022713613', name: 'Secondary Admin', enabled: true }
];

let triggerSettings = {
    enabled: true,
    stage1_setup_formed: true,
    stage2_approaching: true,
    stage3_execution: true
};
let activeRecipients = [...DEFAULT_RECIPIENTS];

function loadWhatsAppSettings() {
    try {
        if (fs.existsSync(SETTINGS_FILE)) {
            const parsed = JSON.parse(fs.readFileSync(SETTINGS_FILE, 'utf-8'));
            if (parsed.triggers) {
                triggerSettings = { ...triggerSettings, ...parsed.triggers };
            }
            if (Array.isArray(parsed.recipients) && parsed.recipients.length > 0) {
                activeRecipients = parsed.recipients.map(r => {
                    const digits = String(r.phone || r.clean || '').replace(/\D/g, '');
                    const clean = digits.length === 10 ? `91${digits}` : digits;
                    return {
                        phone: clean ? `+${clean}` : r.phone,
                        clean,
                        name: r.name || 'Trader Alert',
                        enabled: r.enabled !== false
                    };
                }).filter(r => r.clean.length >= 10);
            }
        }
    } catch (e) {
        console.warn('[WhatsApp Settings] Load warning:', e.message);
    }
}

function saveWhatsAppSettings() {
    try {
        fs.writeFileSync(SETTINGS_FILE, JSON.stringify({
            triggers: triggerSettings,
            recipients: activeRecipients,
            updatedAt: new Date().toISOString()
        }, null, 2));
    } catch (e) {
        console.warn('[WhatsApp Settings] Save warning:', e.message);
    }
}

loadWhatsAppSettings();

let waSocket = null;
let latestQRDataUrl = null;
let latestRawQR = null;
let isConnected = false;
let connectedUser = null;
let connectionStatusText = 'Initializing WhatsApp engine...';
let storageMode = hasPostgresAuthConfig() ? 'postgres' : 'local_ephemeral';
let isInitializing = false;
let reconnectTimer = null;
let clearPgSessionFn = null;
const alertHistory = [];
const sentSignatures = new Map(); // signature_stage -> timestamp
const outboundQueue = []; // In-memory queue for alerts during socket handshake/reconnect
let isFlushingQueue = false;

/**
 * Flush any queued outbound alerts through active socket
 */
async function flushOutboundQueue() {
    if (!isConnected || !waSocket || isFlushingQueue || outboundQueue.length === 0) return;
    isFlushingQueue = true;
    console.log(`[WhatsApp Queue] 🚀 Flushing ${outboundQueue.length} queued alert(s) to WhatsApp...`);

    while (outboundQueue.length > 0 && isConnected && waSocket) {
        const item = outboundQueue.shift();
        try {
            await waSocket.sendMessage(item.jid, { text: item.text });
            console.log(`[WhatsApp Queue] ✅ Flushed queued alert to ${item.phone}`);
            // Brief pause (300ms) between messages to respect rate limits
            await new Promise(r => setTimeout(r, 300));
        } catch (err) {
            console.error(`[WhatsApp Queue] ❌ Error delivering queued message to ${item.phone}:`, err.message);
            if (!isConnected) {
                // Return to queue if connection dropped
                outboundQueue.unshift(item);
                break;
            }
        }
    }
    isFlushingQueue = false;
}

// Check and flush queue periodically if connected
setInterval(() => {
    if (isConnected && waSocket && outboundQueue.length > 0) {
        flushOutboundQueue().catch(() => {});
    }
}, 5000);

/**
 * Send alert immediately or enqueue if socket is still establishing
 */
async function sendOrQueueMessage(recipient, text, alertType = 'ALERT') {
    const jid = `${recipient.clean}@s.whatsapp.net`;
    const waLink = `https://api.whatsapp.com/send?phone=${recipient.clean}&text=${encodeURIComponent(text)}`;

    if (isConnected && waSocket) {
        try {
            await waSocket.sendMessage(jid, { text });
            console.log(`[WhatsApp Notifier] ✅ Delivered ${alertType} to ${recipient.phone}`);
            return {
                phone: recipient.phone,
                clean: recipient.clean,
                name: recipient.name,
                success: true,
                queued: false,
                status: `✅ Delivered to ${recipient.name} (${recipient.phone}) via Linked Device`,
                wa_link: waLink
            };
        } catch (err) {
            console.warn(`[WhatsApp Notifier] ⚠️ Immediate send failed to ${recipient.phone} (${err.message}). Queueing for auto-flush...`);
            outboundQueue.push({ jid, phone: recipient.phone, text, timestamp: Date.now() });
            return {
                phone: recipient.phone,
                clean: recipient.clean,
                name: recipient.name,
                success: true,
                queued: true,
                status: `⏳ Queued for auto-delivery upon connection`,
                wa_link: waLink
            };
        }
    } else {
        console.log(`[WhatsApp Notifier] ⏳ Socket not ready. Queued ${alertType} for ${recipient.phone} (Will deliver automatically once connected)`);
        outboundQueue.push({ jid, phone: recipient.phone, text, timestamp: Date.now() });
        return {
            phone: recipient.phone,
            clean: recipient.clean,
            name: recipient.name,
            success: true,
            queued: true,
            status: `⏳ Queued for auto-delivery upon connection`,
            wa_link: waLink
        };
    }
}

function isForexAssetSymbol(sym) {
    const clean = String(sym || '').toUpperCase().replace(/[^A-Z]/g, '');
    return clean === 'XAUUSD' || clean === 'XAGUSD';
}

function isGoldOrSilverAsset(sym) {
    const clean = String(sym || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
    return clean === 'XAUUSD' || clean === 'XAGUSD' || clean === 'PAXGUSD';
}

const ASSET_PROXIMITY_PCT_MAP = {
    BTCUSD: 0.04,
    PAXGUSD: 0.05,
    XAUUSD: 0.05,
    GOLD: 0.05,
    ETHUSD: 0.06,
    XAGUSD: 0.07,
    XRPUSD: 0.08
};

/**
 * Tight per-asset proximity threshold (%) according to each asset's unit price & spread,
 * applied identically across all strategies so pre-alerts fire right before execution.
 */
function getAssetProximityPct(sym) {
    if (process.env.PROXIMITY_ALERT_PCT !== undefined) {
        const envVal = parseFloat(process.env.PROXIMITY_ALERT_PCT);
        if (Number.isFinite(envVal) && envVal > 0) return envVal;
    }
    const clean = String(sym || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
    return ASSET_PROXIMITY_PCT_MAP[clean] || 0.08;
}

/**
 * Ensures candle-close strategies only send pre-reminders right before candle close execution:
 * - ICT_AMD_VP_CROWD (1H close): last 5 minutes of the hour
 * - SQUEEZE_SHARP_VWAP (15M close): last 2 minutes of the 15M candle
 * - MERGE_SMC_PLUS_SHARK (instant WS touch): anytime price reaches tight proximity
 */
function isWithinPreAlertExecutionWindow(activeStrategy, nowMs = Date.now()) {
    const strat = String(activeStrategy || '').toUpperCase();
    if (
        strat === 'PURE_SUPPLY_DEMAND_15M' ||
        strat === 'SD_FVG_BOS_15M' ||
        strat === 'AMT_CRYPTO_15M' ||
        strat === 'PATTERN_LIQUIDITY_15M'
    ) {
        return (nowMs % 900000) >= (13 * 60 * 1000);
    }
    return true;
}

function getForexLabelMeta(sym) {
    const clean = String(sym || '').toUpperCase().replace(/[^A-Z]/g, '');
    if (clean === 'XAUUSD') {
        return {
            pair: 'XAU/USD (Real Gold)',
            feed: 'OANDA:XAUUSD'
        };
    }
    return {
        pair: 'XAG/USD (Real Silver)',
        feed: 'OANDA:XAGUSD'
    };
}

function getCurrentIstTimestamp(rawTime = null) {
    let dt = new Date();
    if (rawTime) {
        const parsed = new Date(rawTime);
        if (!isNaN(parsed.getTime())) dt = parsed;
    }
    return (
        dt.toLocaleString('en-IN', {
            timeZone: 'Asia/Kolkata',
            day: '2-digit',
            month: 'short',
            year: 'numeric',
            hour: '2-digit',
            minute: '2-digit',
            second: '2-digit',
            hour12: true
        }) + ' IST'
    );
}

/**
 * Dedicated OANDA Forex message formatter (XAUUSD & XAGUSD - Alert Only, NO Auto-Trade)
 */
function formatForexMessage(payload, stage = 'TRIGGERED') {
    const rawSymbol = payload.symbol || 'XAUUSD';
    const meta = getForexLabelMeta(rawSymbol);
    const side = String(payload.direction || payload.side || 'BUY').toUpperCase();
    const isLong = side === 'BUY' || side === 'LONG';
    const directionEmoji = isLong ? '🟢 BUY / LONG' : '🔴 SELL / SHORT';
    const directionPlain = isLong ? 'LONG' : 'SHORT';

    const tradeCategory = payload.tradeCategory || payload.trade_category || '🎯 INTRADAY';
    const expectedDuration = payload.expectedDuration || payload.expected_duration || '~2 to 8 Hours';
    const entry = payload.entry_price || payload.entryLimit || payload.entry || 'N/A';
    const sl = payload.stop_loss || payload.sl || 'N/A';
    const tp = payload.take_profit || payload.tp || 'N/A';
    const currentPrice = payload.currentPrice || payload.livePrice || payload.spotReferencePrice || 'N/A';
    const distPct = payload.distancePct !== undefined ? payload.distancePct : (payload.distPct || '');
    const timeIst = getCurrentIstTimestamp(payload.entry_time || payload.time);

    let header = `🪙 *FOREX (OANDA) SIGNAL TRIGGERED (NO AUTO-TRADE)*`;
    let actionNote = `Action: *Take manually in your Forex account if desired. Delta Auto-Trade is DISABLED for ${rawSymbol}.*`;

    if (stage === 'FORMED') {
        header = `🏛️ *FOREX (OANDA) [ALERT ONLY]: Near Entry Zone*`;
        actionNote = `Status: *${isLong ? '⏳ Price near Demand Zone — Prepare BUY' : '⏳ Price near Supply Zone — Prepare SELL'}*`;
    } else if (stage === 'APPROACHING') {
        header = `⚡ *FOREX (OANDA) PRE-ALERT [ALERT ONLY]: Approaching Entry*`;
        actionNote = `Action: *OANDA price is very close (${distPct}% from entry). Prepare manual execution.*`;
    }

    const distLine = stage !== 'TRIGGERED' && distPct !== '' ? ` (${distPct}% to entry)` : '';

    const message = `${header}

• Pair: *${meta.pair}*
• Data Source: *${meta.feed}*
• Trade Category: *${tradeCategory}*
• Expected Duration: *${expectedDuration}*
• Direction: *${directionEmoji}*
• Entry Price: *$${entry}*
• Stop Loss (1R): *$${sl}*
• Take Profit (3R): *$${tp}*
• Target RRR: *1:3 (Move SL to +0.1R at +1R)*
• Live OANDA Price: *$${currentPrice}*${distLine}
• Execution Mode: *📢 SIGNAL ALERT ONLY (No Auto-Order)*
• ${actionNote}
• Time: *${timeIst}*`;

    return {
        text: message,
        symbol: rawSymbol,
        tradeCategory,
        expectedDuration,
        direction: directionPlain,
        directionEmoji,
        entry,
        sl,
        tp,
        currentPrice,
        distPct,
        timeIst
    };
}

/**
 * Format Stage 1: Setup Formed (Fresh Zone Discovered)
 */
function formatSetupFormingMessage(setup) {
    if (setup.isForexSignal || isForexAssetSymbol(setup.symbol)) {
        return formatForexMessage(setup, 'FORMED');
    }
    const symbol = setup.symbol || 'XRPUSD';
    const side = String(setup.direction || setup.side || 'BUY').toUpperCase();
    const isLong = side === 'BUY' || side === 'LONG';
    const directionEmoji = isLong ? '🟢 LONG (Demand Setup)' : '🔴 SHORT (Supply Setup)';
    const directionPlain = isLong ? 'LONG' : 'SHORT';

    const tradeCategory = setup.tradeCategory || setup.trade_category || '🎯 INTRADAY';
    const expectedDuration = setup.expectedDuration || setup.expected_duration || '~2 to 8 Hours';

    const entry = setup.entry_price || setup.entryLimit || setup.entry || 'N/A';
    const sl = setup.stop_loss || setup.sl || 'N/A';
    const tp = setup.take_profit || setup.tp || 'N/A';
    const currentPrice = setup.currentPrice || setup.livePrice || 'N/A';
    const distPct = setup.distancePct !== undefined ? setup.distancePct : (setup.distPct || '');
    const statusText = isLong ? '⏳ Fresh Demand Zone • Waiting for Pullback' : '⏳ Fresh Supply Zone • Waiting for Rally';

    const now = new Date();
    const timeIst = now.toLocaleString('en-IN', { 
        timeZone: 'Asia/Kolkata', 
        day: '2-digit', 
        month: 'short', 
        year: 'numeric',
        hour: '2-digit', 
        minute: '2-digit', 
        second: '2-digit',
        hour12: true 
    }) + ' IST';

    const message = 
`🟡 *Delta Setup Alert: Setup Formed*

• Asset: *${symbol}*
• Trade Category: *${tradeCategory}*
• Expected Duration: *${expectedDuration}*
• Direction: *${directionEmoji}*
• Status: *${statusText}*
• Planned Entry: *$${entry}*
• Planned Stop Loss: *$${sl}*
• Planned Take Profit: *$${tp}*
• Target RRR: *1:3* (Range: 1:2 to 1:4)
• Current Price: *$${currentPrice}* (${distPct}% to zone)
• Setup Time: *${timeIst}*`;

    return {
        text: message,
        symbol,
        tradeCategory,
        expectedDuration,
        direction: directionPlain,
        directionEmoji,
        entry,
        sl,
        tp,
        currentPrice,
        distPct,
        timeIst
    };
}

/**
 * Format Stage 2: Approaching Entry Zone (1-2 Min Warning)
 */
function formatApproachingZoneMessage(setup) {
    if (setup.isForexSignal || isForexAssetSymbol(setup.symbol)) {
        return formatForexMessage(setup, 'APPROACHING');
    }
    const symbol = setup.symbol || 'XRPUSD';
    const side = String(setup.direction || setup.side || 'BUY').toUpperCase();
    const isLong = side === 'BUY' || side === 'LONG';
    const directionEmoji = isLong ? '🟢 LONG (Demand Retest)' : '🔴 SHORT (Supply Retest)';
    const directionPlain = isLong ? 'LONG' : 'SHORT';

    const tradeCategory = setup.tradeCategory || setup.trade_category || '🎯 INTRADAY';
    const expectedDuration = setup.expectedDuration || setup.expected_duration || '~2 to 8 Hours';

    const entry = setup.entry_price || setup.entryLimit || setup.entry || 'N/A';
    const sl = setup.stop_loss || setup.sl || 'N/A';
    const tp = setup.take_profit || setup.tp || 'N/A';
    const currentPrice = setup.currentPrice || setup.livePrice || 'N/A';
    const distPct = setup.distancePct !== undefined ? setup.distancePct : (setup.distPct || '');

    const now = new Date();
    const timeIst = now.toLocaleString('en-IN', { 
        timeZone: 'Asia/Kolkata', 
        day: '2-digit', 
        month: 'short', 
        year: 'numeric',
        hour: '2-digit', 
        minute: '2-digit', 
        second: '2-digit',
        hour12: true 
    }) + ' IST';

    const actionNote = setup.activeStrategy === 'SD_FVG_BOS_15M'
        ? 'Action: *Price is inside a fresh 4H/1H/15M S&D + FVG Imbalance + BOS pocket. Auto-execution triggers on calm 15M Body-Engulfing confirmation (1:1.5 Book + 1:2.2 TP).*'
        : setup.activeStrategy === 'AMT_CRYPTO_15M'
            ? 'Action: *BTC/ETH/XRP entered 0.618–0.886 Fib Discount/Premium + <=24H POC zone (24/7 Automated). Auto-execution triggers on Absorption + Dominance Flip (SL 1.4%–2.1%, +2.0R Lock -> 1:3.0 TP).*'
            : setup.activeStrategy === 'PATTERN_LIQUIDITY_15M'
                ? 'Action: *Real-time Chart Pattern (Double Top/Bottom, H&S/QM, SFP Sweep, or Liquidity BOS) is aligned at key structure. Auto-execution triggers on 15M Delta confirmation (+2.0R Lock -> 1:3.0 TP).*'
                : 'Action: *Price is tapping a fresh 15M/1H Supply or Demand zone (or VAL/VAH pierce). Auto-execution triggers on 15M rejection close (1:1.5 Book + 1:2.2 TP).*';

    const message = 
`⚡ *Delta Pre-Trade Reminder: Approaching Entry Zone*

• Asset: *${symbol}*
• Trade Category: *${tradeCategory}*
• Expected Duration: *${expectedDuration}*
• Direction: *${directionEmoji}*
• Planned Entry: *$${entry}*
• Planned Stop Loss: *$${sl}*
• Planned Take Profit: *$${tp}*
• Target RRR: *1:2.2* (Fast Intraday • 1:1.5 Partial Book)
• Current Price: *$${currentPrice}* (*${distPct}% from entry*)
• ${actionNote}
• Alert Time: *${timeIst}*`;

    return {
        text: message,
        symbol,
        tradeCategory,
        expectedDuration,
        direction: directionPlain,
        directionEmoji,
        entry,
        sl,
        tp,
        currentPrice,
        distPct,
        timeIst
    };
}

/**
 * Format Stage 3: Setup Retest Confirmed & Executed (or Margin Warning)
 */
function formatTradeAlertMessage(trade) {
    const symbol = trade.symbol || 'XRPUSD';
    const side = String(trade.direction || trade.side || 'BUY').toUpperCase();
    const isLong = side === 'BUY' || side === 'LONG';
    const directionEmoji = isLong ? '🟢 LONG' : '🔴 SHORT';
    const directionPlain = isLong ? 'LONG' : 'SHORT';

    const tradeCategory = trade.tradeCategory || trade.trade_category || '🎯 INTRADAY';
    const expectedDuration = trade.expectedDuration || trade.expected_duration || '~1 to 5 Hours';

    const entry = trade.entry_price || trade.entryPrice || trade.entry || trade.price || 'N/A';
    const sl = trade.stop_loss || trade.stopLoss || trade.sl || 'N/A';
    const tp = trade.take_profit || trade.takeProfit || trade.tp || 'N/A';
    const rrr = trade.rrr || '1:2.2';
    const capitalRiskPct = trade.capital_risk_percent || '5%';
    const orderType = (trade.order_type || trade.orderType || 'Market');
    const orderId = trade.order_id || trade.orderId || 'DELTA_LIVE';

    const isRejected = Boolean(
        trade.is_rejected ||
        trade.status === 'REJECTED' ||
        trade.status === 'FAILED_ON_EXCHANGE' ||
        trade.reject_reason
    );
    const isMarginIssue = !isRejected && (trade.is_margin_warning || (trade.margin_status === 'INSUFFICIENT_MARGIN') || !!trade.margin_warning);

    const header = isRejected
        ? `❌ *Delta Trade Alert: Setup Triggered — Order REJECTED*`
        : isMarginIssue
            ? `⚠️ *Delta Trade Alert: Retest Confirmed (Margin Warning)*`
            : `🔔 *Delta Trade Alert: Retest Confirmed & Executed*`;
    
    const reqMarginStr = trade.required_margin ? `$${parseFloat(trade.required_margin).toFixed(2)}` : 'N/A';
    const availBalStr = trade.available_balance !== undefined ? `$${parseFloat(trade.available_balance).toFixed(2)}` : 'N/A';
    const rejectReason = trade.reject_reason || trade.error || 'Exchange rejected the order';

    const statusLine = isRejected
        ? `• Status: *🔴 NOT Executed on Delta India*\n• Order Type: *${orderType}*\n• Reject Reason: *${rejectReason}*`
        : isMarginIssue
            ? `• Status: *⚠️ Auto-Order Blocked: Insufficient Margin*\n• Required Margin: *${reqMarginStr}*\n• Available Balance: *${availBalStr}*\n• Action: *Deposit funds on Delta Exchange to auto-execute, or enter trade manually.*`
            : `• Status: *🟢 Retest Confirmed & Order Placed on Delta India*\n• Order Type: *${orderType}*\n• Order ID: *#${orderId}*`;
    
    let entryDate = new Date();
    const rawTime = trade.entry_time || trade.entryTime || trade.timestamp || trade.created_at || trade.time;
    if (rawTime) {
        const parsed = new Date(rawTime);
        if (!isNaN(parsed.getTime())) {
            entryDate = parsed;
        }
    }

    const entryTimeIst = entryDate.toLocaleString('en-IN', { 
        timeZone: 'Asia/Kolkata', 
        day: '2-digit', 
        month: 'short', 
        year: 'numeric',
        hour: '2-digit', 
        minute: '2-digit', 
        second: '2-digit',
        hour12: true 
    }) + ' IST';

    const message = 
`${header}

• Asset: *${symbol}*
• Trade Category: *${tradeCategory}*
• Expected Duration: *${expectedDuration}*
• Direction: *${directionEmoji}*
• Entry: *$${entry}*
• Stop Loss: *$${sl}*
• Take Profit: *$${tp}*
• Target RRR: *${rrr}* (Fast Intraday)
• Capital Risk: *${capitalRiskPct}*
${statusLine}
• Entry Time: *${entryTimeIst}*`;

    return {
        text: message,
        symbol,
        tradeCategory,
        expectedDuration,
        direction: directionPlain,
        directionEmoji,
        entry,
        sl,
        tp,
        rrr,
        capitalRiskPct,
        orderType,
        orderId,
        entryTimeIst
    };
}

function isSwingDisabledPayload(payload = {}) {
    const cat = String(payload.tradeCategory || payload.trade_category || '').toUpperCase();
    const tf = String(payload.timeframe || payload.resolution || '').toUpperCase();
    return cat.includes('SWING') || tf === '4H' || tf === '240';
}

/**
 * Send Stage 1 Alert: Setup Formed (Waiting for Retest)
 */
async function sendWhatsAppSetupFormingAlert(setupData) {
    if (!triggerSettings.enabled || !triggerSettings.stage1_setup_formed) {
        return { skipped: true, reason: 'Stage 1 alert disabled in WhatsApp trigger settings' };
    }
    if (isSwingDisabledPayload(setupData)) {
        return { skipped: true, reason: 'Swing alerts disabled' };
    }
    if (isGoldOrSilverAsset(setupData.symbol)) {
        return { skipped: true, reason: 'Gold/Silver assets alert strictly at execution/entry point only' };
    }
    const maxProx = parseFloat(process.env.PROXIMITY_ALERT_PCT || '0.15');
    const rawDist = setupData.distancePct !== undefined ? setupData.distancePct : setupData.distPct;
    if (rawDist !== undefined && rawDist !== null && Number.isFinite(Number(rawDist)) && Math.abs(Number(rawDist)) > maxProx) {
        return { skipped: true, reason: `Price distance (${rawDist}%) exceeds proximity threshold (${maxProx}%)` };
    }
    const symbol = setupData.symbol || 'XRPUSD';
    const entry = setupData.entry_price || setupData.entryLimit || setupData.entry || 'N/A';
    const sl = setupData.stop_loss || setupData.sl || 'N/A';
    const side = (setupData.direction || setupData.side || 'BUY').toUpperCase();

    const signature = `${symbol}_${side}_${entry}_${sl}_FORMED`;
    const lastSent = sentSignatures.get(signature);
    const now = Date.now();

    // Deduplicate: Don't re-send the same setup formed alert for 12 hours - strictly ONE alert per zone
    if (lastSent && (now - lastSent) < (12 * 60 * 60 * 1000)) {
        return { skipped: true, reason: 'Setup formed alert already delivered' };
    }
    sentSignatures.set(signature, now);

    const formatted = formatSetupFormingMessage(setupData);
    console.log(`\n[WhatsApp Notifier] ══════════════════════════════════════════`);
    console.log(`[WhatsApp Notifier] 🟡 Stage 1 Alert: Setup Formed on ${formatted.symbol}...`);

    const results = [];
    for (const r of activeRecipients.filter(x => x.enabled !== false)) {
        const res = await sendOrQueueMessage(r, formatted.text, 'Stage 1 Setup Formed Alert');
        results.push(res);
    }
    console.log(`[WhatsApp Notifier] ══════════════════════════════════════════\n`);

    return { success: true, formatted_message: formatted.text, results };
}

/**
 * Send Stage 2 Alert: Approaching Entry Zone (Tight per-asset proximity & close to execution window)
 */
async function sendWhatsAppApproachingZoneAlert(setupData) {
    if (!triggerSettings.enabled || !triggerSettings.stage2_approaching) {
        return { skipped: true, reason: 'Stage 2 alert disabled in WhatsApp trigger settings' };
    }
    if (isSwingDisabledPayload(setupData)) {
        return { skipped: true, reason: 'Swing alerts disabled' };
    }
    const nowMs = Number.isFinite(Number(setupData.nowMs)) ? Number(setupData.nowMs) : Date.now();
    if (setupData.activeStrategy && !isWithinPreAlertExecutionWindow(setupData.activeStrategy, nowMs)) {
        return { skipped: true, reason: `Not yet inside close-to-execution candle window for ${setupData.activeStrategy}` };
    }
    const maxProx = getAssetProximityPct(setupData.symbol);
    const rawDist = setupData.distancePct !== undefined ? setupData.distancePct : setupData.distPct;
    if (rawDist !== undefined && rawDist !== null && Number.isFinite(Number(rawDist)) && Math.abs(Number(rawDist)) > maxProx) {
        return { skipped: true, reason: `Price distance (${rawDist}%) exceeds ${setupData.symbol} threshold (${maxProx}%)` };
    }
    const symbol = setupData.symbol || 'XRPUSD';
    const entry = setupData.entry_price || setupData.entryLimit || setupData.entry || 'N/A';
    const sl = setupData.stop_loss || setupData.sl || 'N/A';
    const side = (setupData.direction || setupData.side || 'BUY').toUpperCase();
    const strategyPrefix = setupData.activeStrategy ? `${setupData.activeStrategy}_` : '';

    const signature = `${strategyPrefix}${symbol}_${side}_${entry}_${sl}_APPROACHING`;
    const lastSent = sentSignatures.get(signature);
    const now = Date.now();

    // Deduplicate: Strictly ONE approaching reminder per zone (12h cooldown) - no multiple alerts
    if (lastSent && (now - lastSent) < (12 * 60 * 60 * 1000)) {
        return { skipped: true, reason: 'Approaching zone reminder already delivered' };
    }
    sentSignatures.set(signature, now);

    const formatted = formatApproachingZoneMessage(setupData);
    console.log(`\n[WhatsApp Notifier] ══════════════════════════════════════════`);
    console.log(`[WhatsApp Notifier] ⚡ Stage 2 Reminder Alert: Price <= 0.05% from Entry on ${formatted.symbol}...`);

    const results = [];
    for (const r of activeRecipients.filter(x => x.enabled !== false)) {
        const res = await sendOrQueueMessage(r, formatted.text, 'Stage 2 Approaching Zone Alert');
        results.push(res);
    }
    console.log(`[WhatsApp Notifier] ══════════════════════════════════════════\n`);

    return { success: true, formatted_message: formatted.text, results };
}

/**
 * Send Stage 3 Alert: Trade Executed / Retest Confirmed
 */
async function sendWhatsAppTradeAlert(tradeData, config = {}) {
    const isTestAlert = Boolean(config && config.force);
    if (!isTestAlert && (!triggerSettings.enabled || !triggerSettings.stage3_execution)) {
        return { skipped: true, reason: 'Stage 3 alert disabled in WhatsApp trigger settings' };
    }
    if (!isTestAlert && isSwingDisabledPayload(tradeData)) {
        return { skipped: true, reason: 'Swing alerts disabled' };
    }
    const formatted = formatTradeAlertMessage(tradeData);
    const symbol = tradeData.symbol || 'XRPUSD';
    const entry = tradeData.entry_price || tradeData.entryPrice || tradeData.entry || 'N/A';
    const sl = tradeData.stop_loss || tradeData.stopLoss || tradeData.sl || 'N/A';
    const side = (tradeData.direction || tradeData.side || 'BUY').toUpperCase();

    if (!isTestAlert) {
        const signature = `${symbol}_${side}_${entry}_${sl}_EXECUTED`;
        const lastSent = sentSignatures.get(signature);
        const now = Date.now();

        // Deduplicate duplicate triggers within 12 hours - strictly ONE alert per execution
        if (lastSent && (now - lastSent) < (12 * 60 * 60 * 1000)) {
            return { skipped: true, reason: 'Executed alert already delivered' };
        }
        sentSignatures.set(signature, now);
    }

    console.log(`\n[WhatsApp Notifier] ══════════════════════════════════════════`);
    console.log(`[WhatsApp Notifier] 🔔 Stage 3 Alert: Trade Retest Confirmed for ${formatted.symbol}...`);

    const results = [];
    for (const r of activeRecipients.filter(x => x.enabled !== false)) {
        const res = await sendOrQueueMessage(r, formatted.text, 'Stage 3 Trade Executed Alert');
        results.push(res);
    }

    const logEntry = {
        id: 'wa_' + Date.now(),
        timestamp: new Date().toISOString(),
        type: isTestAlert ? 'TEST_ALERT' : 'EXECUTION',
        trade: formatted,
        results: results
    };
    alertHistory.unshift(logEntry);
    if (alertHistory.length > 50) alertHistory.pop();

    console.log(`[WhatsApp Notifier] ══════════════════════════════════════════\n`);

    return {
        success: results.some(r => r.success),
        is_connected: isConnected,
        formatted_message: formatted.text,
        recipients: results
    };
}

/**
 * Send SL Trailing / Breakeven Protection Alert when position advances across protection stages
 */
async function sendWhatsAppBreakevenAlert(info) {
    if (!triggerSettings.enabled || !triggerSettings.stage3_execution) {
        return { skipped: true, reason: 'Execution alerts disabled' };
    }
    const sym = info.symbol || 'ASSET';
    const stageTag = info.lockTag || String(info.newSl || 'BE');
    const signature = `BE_${sym}_${info.orderId || info.entryPrice}_${stageTag}`;
    const lastSent = sentSignatures.get(signature);
    const now = Date.now();
    if (lastSent && (now - lastSent) < (12 * 60 * 60 * 1000)) {
        return { skipped: true, reason: 'SL protection alert already delivered' };
    }
    sentSignatures.set(signature, now);

    const lockLabel = info.lockLabel || '+1.00R Hit -> +0.18R Risk-Free BE';
    const lockRNum = Number(info.lockR);
    const footerNote = Number.isFinite(lockRNum) && lockRNum >= 0.70
        ? `Profit locked (+${lockRNum.toFixed(2)}R guaranteed) — remaining position still targeting 1:2.2 TP.`
        : Number.isFinite(lockRNum) && lockRNum < 0
        ? `Downside cut to ${lockRNum.toFixed(2)}R — remaining room preserved for 1:2.2 Target.`
        : `Risk eliminated — position is now risk-free running toward 1:2.2 Target.`;

    const text =
`🛡️ *Delta SL Trail Activated (${lockLabel})*

• Asset: *${sym}*
• Direction: *${info.side === 'BUY' ? 'LONG' : 'SHORT'}*
• Entry Price: *$${info.entryPrice}*
• Previous Stop-Loss: *$${info.oldSl}*
• New Protected SL: *$${info.newSl}*
• Target (2.2R): *$${info.tp || 'Active'}*

${footerNote}`;

    const results = [];
    for (const r of activeRecipients.filter(x => x.enabled !== false)) {
        const res = await sendOrQueueMessage(r, text, 'SL Trail Lock Alert');
        results.push(res);
    }
    return { success: true, formatted_message: text, results };
}

/**
 * Initialize Baileys WhatsApp Socket
 */
async function initWhatsApp() {
    if (isInitializing) return;
    isInitializing = true;
    if (reconnectTimer) {
        clearTimeout(reconnectTimer);
        reconnectTimer = null;
    }

    try {
        // Cleanly tear down any superseded socket before re-initializing
        if (waSocket) {
            try {
                waSocket.ev.removeAllListeners();
                waSocket.end(undefined);
            } catch (_) {}
            waSocket = null;
        }

        let state;
        let saveCreds;

        if (hasPostgresAuthConfig()) {
            try {
                const pgAuth = await usePostgresAuthState('delta_24_7_trader');
                state = pgAuth.state;
                saveCreds = pgAuth.saveCreds;
                clearPgSessionFn = pgAuth.clearAll;
                storageMode = 'postgres';
                console.log('[WhatsApp Auth] Using persistent Supabase PostgreSQL session store.');
            } catch (pgErr) {
                console.error('[WhatsApp Auth] Postgres store failed, falling back to local files:', pgErr.message);
                storageMode = 'local_ephemeral';
            }
        }

        if (!state) {
            if (!fs.existsSync(AUTH_DIR)) {
                fs.mkdirSync(AUTH_DIR, { recursive: true });
            }
            const fileAuth = await useMultiFileAuthState(AUTH_DIR);
            state = fileAuth.state;
            saveCreds = fileAuth.saveCreds;
            clearPgSessionFn = null;
            storageMode = 'local_ephemeral';
        }

        const { version } = await fetchLatestBaileysVersion().catch(() => ({ version: [2, 3000, 1015901307] }));

        const sock = makeWASocket({
            version,
            auth: state,
            printQRInTerminal: false,
            keepAliveIntervalMs: 25000,
            connectTimeoutMs: 60000,
            logger: pino({ level: 'silent' }),
            browser: ['Delta Trader 24/7', 'Chrome', '1.0.0']
        });
        waSocket = sock;

        sock.ev.on('creds.update', saveCreds);

        sock.ev.on('connection.update', async (update) => {
            if (sock !== waSocket) return; // Ignore events from closed superseded sockets
            const { connection, lastDisconnect, qr } = update;

            if (qr) {
                latestRawQR = qr;
                try {
                    latestQRDataUrl = await QRCode.toDataURL(qr);
                    connectionStatusText = 'Waiting for QR scan... Open WhatsApp -> Linked Devices -> Link a Device';
                    console.log(`\n[WhatsApp] ══════════════════════════════════════════════════`);
                    console.log(`[WhatsApp] 📱 SCAN QR CODE TO LINK WHATSAPP:`);
                    console.log(`[WhatsApp] View QR in dashboard -> WhatsApp Triggers`);
                    console.log(`[WhatsApp] ══════════════════════════════════════════════════\n`);
                } catch(qrErr) {
                    console.error('[WhatsApp] QR generation error:', qrErr.message);
                }
            }

            if (connection === 'close') {
                isConnected = false;
                latestQRDataUrl = null;
                const statusCode = lastDisconnect?.error?.output?.statusCode;
                const shouldReconnect = statusCode !== DisconnectReason.loggedOut;
                
                connectionStatusText = `Disconnected (${statusCode || 'Unknown'}). ${shouldReconnect ? 'Reconnecting...' : 'Logged out.'}`;
                console.log(`[WhatsApp] Connection closed (${statusCode || 'Unknown'}). Should reconnect: ${shouldReconnect}`);

                if (shouldReconnect) {
                    const delay = statusCode === 408 ? 8000 : 4000;
                    if (!reconnectTimer) {
                        reconnectTimer = setTimeout(() => {
                            reconnectTimer = null;
                            initWhatsApp();
                        }, delay);
                    }
                } else {
                    console.log('[WhatsApp] Logged out from WhatsApp. Clearing stored auth to generate fresh QR...');
                    try {
                        if (clearPgSessionFn) await clearPgSessionFn();
                        fs.rmSync(AUTH_DIR, { recursive: true, force: true });
                    } catch(e) {}
                    if (!reconnectTimer) {
                        reconnectTimer = setTimeout(() => {
                            reconnectTimer = null;
                            initWhatsApp();
                        }, 2000);
                    }
                }
            } else if (connection === 'open') {
                isConnected = true;
                latestQRDataUrl = null;
                latestRawQR = null;
                connectedUser = sock.user?.id ? sock.user.id.split(':')[0] : 'Linked';
                connectionStatusText = `Connected as +${connectedUser}`;
                console.log(`\n[WhatsApp] ✅ CONNECTED SUCCESSFULLY! Linked to WhatsApp account +${connectedUser} (${storageMode})`);
                console.log(`[WhatsApp] 🚀 Automatic Trade Alerts are ACTIVE.\n`);

                flushOutboundQueue().catch(err => {
                    console.error('[WhatsApp] Initial queue flush error:', err.message);
                });
            }
        });

    } catch(err) {
        console.error('[WhatsApp] Initialization error:', err.message);
        connectionStatusText = 'Error initializing: ' + err.message;
        if (!reconnectTimer) {
            reconnectTimer = setTimeout(() => {
                reconnectTimer = null;
                initWhatsApp();
            }, 10000);
        }
    } finally {
        isInitializing = false;
    }
}

/**
 * Send Stage 3 Forex Signal Alert (Alert-Only: Never executes on Delta)
 */
async function sendWhatsAppForexAlert(signalData, config = {}) {
    const isTestAlert = Boolean(config && config.force);
    if (!isTestAlert && (!triggerSettings.enabled || !triggerSettings.stage3_execution)) {
        return { skipped: true, reason: 'Stage 3 alert disabled in WhatsApp trigger settings' };
    }
    if (!isTestAlert && isSwingDisabledPayload(signalData)) {
        return { skipped: true, reason: 'Swing alerts disabled' };
    }

    const formatted = formatForexMessage(signalData, 'TRIGGERED');
    const symbol = signalData.symbol || 'XAUUSD';
    const entry = signalData.entry_price || signalData.entryLimit || signalData.entry || 'N/A';
    const sl = signalData.stop_loss || signalData.sl || 'N/A';
    const side = (signalData.direction || signalData.side || 'BUY').toUpperCase();

    if (!isTestAlert) {
        const signature = `FOREX_${symbol}_${side}_${entry}_${sl}_TRIGGERED`;
        const lastSent = sentSignatures.get(signature);
        const now = Date.now();
        if (lastSent && (now - lastSent) < (12 * 60 * 60 * 1000)) {
            return { skipped: true, reason: 'Forex signal alert already delivered' };
        }
        sentSignatures.set(signature, now);
    }

    console.log(`\n[WhatsApp Notifier] ══════════════════════════════════════════`);
    console.log(`[WhatsApp Notifier] 🪙 FOREX ALERT ONLY (${formatted.symbol}) — No Auto-Trade...`);

    const results = [];
    for (const r of activeRecipients.filter(x => x.enabled !== false)) {
        const res = await sendOrQueueMessage(r, formatted.text, 'OANDA Forex Signal Alert');
        results.push(res);
    }

    alertHistory.unshift({
        id: 'wa_fx_' + Date.now(),
        timestamp: new Date().toISOString(),
        type: isTestAlert ? 'FOREX_TEST_ALERT' : 'FOREX_SIGNAL_ONLY',
        trade: formatted,
        results
    });
    if (alertHistory.length > 50) alertHistory.pop();

    console.log(`[WhatsApp Notifier] ══════════════════════════════════════════\n`);

    return {
        success: results.some(r => r.success),
        is_connected: isConnected,
        formatted_message: formatted.text,
        recipients: results
    };
}

/**
 * Send a quick test WhatsApp alert
 */
async function sendTestWhatsAppAlert(customSymbol = 'PAXGUSD') {
    const clean = String(customSymbol || 'PAXGUSD').toUpperCase();
    if (isForexAssetSymbol(clean)) {
        const isGoldFx = clean === 'XAUUSD';
        return await sendWhatsAppForexAlert(
            {
                symbol: clean,
                side: 'BUY',
                direction: 'LONG',
                tradeCategory: '🎯 INTRADAY',
                expectedDuration: '~1 to 6 Hours',
                entry_price: isGoldFx ? 3670.5 : 44.14,
                stop_loss: isGoldFx ? 3662.2 : 43.92,
                take_profit: isGoldFx ? 3695.4 : 44.8,
                livePrice: isGoldFx ? 3670.9 : 44.16,
                isForexSignal: true
            },
            { force: true }
        );
    }

    const isGold = clean.includes('PAXG') || clean.includes('GOLD');
    const testTrade = {
        symbol: isGold ? '🪙 Gold (PAXGUSD)' : clean || 'Ripple (XRPUSD)',
        side: 'BUY',
        direction: 'LONG',
        entry_price: isGold ? 3727.4 : 0.9008,
        stop_loss: isGold ? 3715.2 : 0.8889,
        take_profit: isGold ? 3764.0 : 0.9365,
        rrr: '1:3',
        capital_risk_percent: '5%',
        order_type: 'Market'
    };

    return await sendWhatsAppTradeAlert(testTrade, { force: true });
}

function updateWhatsAppConfig(patch = {}) {
    if (patch.triggers && typeof patch.triggers === 'object') {
        triggerSettings = {
            ...triggerSettings,
            enabled: patch.triggers.enabled !== undefined ? Boolean(patch.triggers.enabled) : triggerSettings.enabled,
            stage1_setup_formed: patch.triggers.stage1_setup_formed !== undefined ? Boolean(patch.triggers.stage1_setup_formed) : triggerSettings.stage1_setup_formed,
            stage2_approaching: patch.triggers.stage2_approaching !== undefined ? Boolean(patch.triggers.stage2_approaching) : triggerSettings.stage2_approaching,
            stage3_execution: patch.triggers.stage3_execution !== undefined ? Boolean(patch.triggers.stage3_execution) : triggerSettings.stage3_execution,
        };
    }
    if (Array.isArray(patch.recipients)) {
        const normalized = patch.recipients.map(r => {
            const digits = String(r.phone || r.clean || '').replace(/\D/g, '');
            const clean = digits.length === 10 ? `91${digits}` : digits;
            return {
                phone: clean ? `+${clean}` : r.phone,
                clean,
                name: String(r.name || 'Trader Alert').slice(0, 40),
                enabled: r.enabled !== false
            };
        }).filter(r => r.clean.length >= 10);
        if (normalized.length > 0) {
            activeRecipients = normalized;
        }
    }
    saveWhatsAppSettings();
    return getWhatsAppStatus();
}

async function resetWhatsAppConnection() {
    try {
        if (reconnectTimer) {
            clearTimeout(reconnectTimer);
            reconnectTimer = null;
        }
        if (waSocket) {
            try {
                waSocket.ev.removeAllListeners();
                waSocket.end(undefined);
            } catch (_) {}
            waSocket = null;
        }
        isConnected = false;
        latestQRDataUrl = null;
        latestRawQR = null;
        connectedUser = null;
        connectionStatusText = 'Generating fresh QR code...';
        try {
            if (clearPgSessionFn) await clearPgSessionFn();
            fs.rmSync(AUTH_DIR, { recursive: true, force: true });
        } catch (_) {}
        setTimeout(initWhatsApp, 500);
        return { success: true, message: 'WhatsApp session reset. QR code will appear in a few seconds.' };
    } catch (e) {
        return { success: false, error: e.message };
    }
}

function getWhatsAppStatus() {
    return {
        is_connected: isConnected,
        connected_user: connectedUser,
        status_text: connectionStatusText,
        storage_mode: storageMode,
        qr_code: latestQRDataUrl,
        recipients: activeRecipients,
        triggers: triggerSettings,
        recent_alerts: alertHistory.slice(0, 10),
        queued_count: outboundQueue.length
    };
}

module.exports = {
    initWhatsApp,
    sendWhatsAppTradeAlert,
    sendWhatsAppForexAlert,
    sendWhatsAppSetupFormingAlert,
    sendWhatsAppApproachingZoneAlert,
    sendWhatsAppBreakevenAlert,
    sendTestWhatsAppAlert,
    updateWhatsAppConfig,
    resetWhatsAppConnection,
    getWhatsAppStatus,
    flushOutboundQueue,
    formatTradeAlertMessage,
    formatForexMessage,
    formatSetupFormingMessage,
    formatApproachingZoneMessage,
    getAssetProximityPct,
    isWithinPreAlertExecutionWindow,
    DEFAULT_RECIPIENTS
};
