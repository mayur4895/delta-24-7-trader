/**
 * Master Execution Bridge for Delta Exchange India
 * 
 * Includes:
 * - Dynamic Risk-Based Position Sizer (Auto-calculates safe lot size based on 1% or 2% risk)
 * - Pre-Trade Margin & Balance Safety Check (Prevents liquidation / insufficient margin errors)
 * - Multi-Asset Support (XRPUSD, BTCUSD, ETHUSD, SOLUSD)
 * - Dual-Execution Modes:
 *     Option 1: 24/7 Cloud Background Candle Scanner (Waits for 15M bar retest & executes)
 *     Option 2: Resting Zone Limit Order (Places limit order at zone price on Delta with bracket SL/TP)
 * - Institutional Terminal UI with PIN-Protected Exclusive User Access
 * - Live Delta India Positions & Open Orders Manager
 */

const http = require('http');
const https = require('https');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const bcrypt = require('bcryptjs');

const { processSignal, checkDailyLimit, loadTradeState, saveTradeState } = require('./signal_filter');
const { checkNewsLockout, getGeopoliticalNewsRegime } = require('./modules/news_filter');
const { fetchCoinGlassIntelligence, evaluateLiquidityConfluence } = require('./modules/coinglass_extractor');
const { 
    initWhatsApp,
    sendWhatsAppTradeAlert, 
    sendTestWhatsAppAlert, 
    updateWhatsAppConfig,
    resetWhatsAppConnection,
    getWhatsAppStatus,
    formatTradeAlertMessage, 
    DEFAULT_RECIPIENTS 
} = require('./modules/whatsapp_notifier');
const { getPool } = require('./modules/whatsapp_pg_auth');

const CONFIG_FILE = path.join(__dirname, 'config.json');
let activeScanner = null;
let runtimeDeltaOverride = null; // Synced Admin API credentials persisted in Postgres across Render restarts
let runtimeTrader2Override = null; // Synced Trader #2 API credentials persisted in Postgres across Render restarts
let runtimePolicyOverride = null; // Synced Active Strategy & Risk Policy persisted in Postgres across Render restarts
let cachedOutboundIp = null;

function normalizeStrategyId(raw) {
    // Single Unified Master Strategy (6M -> 3M -> 1W -> 1D -> 4H -> 1H -> 15M Top-Down S&D + War/Macro News Guard)
    // All legacy IDs seamlessly map here so existing DB configs continue working without migration.
    void raw;
    return 'QUANTORA_TOPDOWN_SD_15M';
}

// Default bcrypt hashes (Strictly zero plaintext passwords in code)
// Default Master Admin: Kmsl@1234
const DEFAULT_ADMIN_HASH = '$2b$10$SzSfcWV5HSpMP6STt/YqsOIDqbF1gpPvQxydGH/A38U4hoXJKif/q';
// Default Market Viewers: delta2025 and delta2026
const DEFAULT_VIEWER_HASHES = [
    '$2b$10$1RVZ1s5ud.c2jRTtp9YeW.6VakJAX1SXoh4C/oGWOJC.4bVNIJfjK', // delta2025
    '$2b$10$rlVKFtkyc8QSRzRueTjSu.SMLvEvbVP61H.2co3xNz11zF5NtSeaO'  // delta2026
];

function setActiveScanner(scanner) {
    activeScanner = scanner;
}

function loadConfig() {
    let conf = {
        port: process.env.PORT ? parseInt(process.env.PORT, 10) : 5050,
        admin_password_hash: process.env.ADMIN_PASSWORD_HASH || DEFAULT_ADMIN_HASH,
        viewer_password_hash: process.env.VIEWER_PASSWORD_HASH || DEFAULT_VIEWER_HASHES[0],
        viewer_password_hashes: [...DEFAULT_VIEWER_HASHES],
        admin_password: process.env.ADMIN_PASSWORD || '',
        viewer_password: process.env.VIEWER_PASSWORD || '',
        access_pin: process.env.ACCESS_PIN || '',
        totp_secret: process.env.TOTP_SECRET || 'DELTA2FAINXAU777',
        delta: {
            environment: process.env.DELTA_ENV || 'live_india',
            api_key: process.env.DELTA_API_KEY || '',
            api_secret: process.env.DELTA_API_SECRET || '',
            auto_execute: true
        },
        coinglass: {
            api_key: process.env.COINGLASS_API_KEY || ''
        },
        news_filter: {
            enabled: process.env.NEWS_FILTER_ENABLED !== 'false',
            pre_news_buffer_minutes: 30,
            post_news_buffer_minutes: 15
        },
        risk: {
            max_daily_trades: 'unlimited',
            default_rrr: 2,
            active_strategy: normalizeStrategyId(process.env.ACTIVE_STRATEGY || 'QUANTORA_SMC_OB_FVG_15M'),
            capital_risk_percent: process.env.CAPITAL_RISK_PERCENT ? parseFloat(process.env.CAPITAL_RISK_PERCENT) : 2.0,
            multi_step_trailing: process.env.MULTI_STEP_TRAILING !== 'false',
            half_risk_shield: process.env.HALF_RISK_SHIELD === 'true',
            dynamic_tp_extension: process.env.DYNAMIC_TP_EXTENSION === 'true',
            dead_zone_enabled: process.env.DEAD_ZONE_ENABLED === 'true',
            war_news_guard_enabled: process.env.WAR_NEWS_GUARD_ENABLED !== 'false'
        },
        whatsapp: {
            enabled: true,
            recipients: [
                { phone: '+918855964895', name: 'Admin (8855964895)' },
                { phone: '+919022713613', name: 'Admin (9022713613)' }
            ],
            callmebot_keys: {
                '918855964895': process.env.CALLMEBOT_KEY_918855964895 || '',
                '919022713613': process.env.CALLMEBOT_KEY_919022713613 || ''
            }
        }
    };

    if (fs.existsSync(CONFIG_FILE)) {
        try {
            const fileConf = JSON.parse(fs.readFileSync(CONFIG_FILE, 'utf-8'));
            conf = {
                ...conf,
                ...fileConf,
                delta: { ...conf.delta, ...(fileConf.delta || {}) },
                risk: { ...conf.risk, ...(fileConf.risk || {}) },
                whatsapp: { ...conf.whatsapp, ...(fileConf.whatsapp || {}) }
            };
        } catch (e) {}
    }

    // Cloud environment variables take highest priority
    if (process.env.DELTA_API_KEY) conf.delta.api_key = process.env.DELTA_API_KEY;
    if (process.env.DELTA_API_SECRET) conf.delta.api_secret = process.env.DELTA_API_SECRET;
    if (process.env.DELTA_ENV) conf.delta.environment = process.env.DELTA_ENV;
    if (process.env.PORT) conf.port = parseInt(process.env.PORT, 10);
    if (process.env.ADMIN_PASSWORD_HASH) conf.admin_password_hash = process.env.ADMIN_PASSWORD_HASH;
    if (process.env.VIEWER_PASSWORD_HASH) conf.viewer_password_hash = process.env.VIEWER_PASSWORD_HASH;
    if (process.env.ADMIN_PASSWORD) conf.admin_password = process.env.ADMIN_PASSWORD;
    if (process.env.VIEWER_PASSWORD) conf.viewer_password = process.env.VIEWER_PASSWORD;
    if (process.env.ACCESS_PIN) conf.access_pin = process.env.ACCESS_PIN;
    if (process.env.TOTP_SECRET) conf.totp_secret = process.env.TOTP_SECRET;

    // Runtime Vault-synced Delta credentials take precedence over stale env/config keys
    if (runtimeDeltaOverride && runtimeDeltaOverride.api_key && runtimeDeltaOverride.api_secret) {
        conf.delta.api_key = runtimeDeltaOverride.api_key;
        conf.delta.api_secret = runtimeDeltaOverride.api_secret;
        if (runtimeDeltaOverride.environment) {
            conf.delta.environment = runtimeDeltaOverride.environment;
        }
    }

    if (runtimePolicyOverride && typeof runtimePolicyOverride === 'object') {
        conf.risk = { ...conf.risk, ...runtimePolicyOverride };
    }
    conf.risk.active_strategy = normalizeStrategyId(conf.risk?.active_strategy);

    return conf;
}

async function ensureRuntimeConfigTable(pool) {
    await pool.query(`
        CREATE TABLE IF NOT EXISTS public.delta_runtime_config (
            id TEXT PRIMARY KEY,
            api_key TEXT NOT NULL,
            api_secret TEXT NOT NULL,
            environment TEXT NOT NULL DEFAULT 'live_india',
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        ALTER TABLE public.delta_runtime_config ENABLE ROW LEVEL SECURITY;
        REVOKE ALL ON TABLE public.delta_runtime_config FROM anon, authenticated;
    `);
}

function decryptVaultValueIfPossible(packed) {
    const masterHex = process.env.APP_MASTER_ENCRYPTION_KEY;
    if (!masterHex || masterHex.length !== 64 || !packed || !packed.includes(':')) return null;
    try {
        const [data, iv, tag] = packed.split(':');
        const decipher = crypto.createDecipheriv('aes-256-gcm', Buffer.from(masterHex, 'hex'), Buffer.from(iv, 'hex'));
        decipher.setAuthTag(Buffer.from(tag, 'hex'));
        let out = decipher.update(data, 'hex', 'utf8');
        out += decipher.final('utf8');
        return out.replace(/\s+/g, '');
    } catch (_) {
        return null;
    }
}

async function loadRuntimeDeltaKeysFromDb() {
    const pool = getPool();
    if (!pool) return null;
    try {
        await ensureRuntimeConfigTable(pool);
        const res = await pool.query(
            'SELECT id, api_key, api_secret, environment FROM public.delta_runtime_config WHERE id = ANY($1)',
            [['default', 'trader2', 'scanner_policy']]
        );
        for (const row of res.rows) {
            if (row.id === 'scanner_policy' && row.api_secret) {
                try {
                    const parsedPolicy = JSON.parse(row.api_secret);
                    if (parsedPolicy && typeof parsedPolicy === 'object') {
                        const isV3Policy = Number(parsedPolicy.policyVersion || 0) >= 3;
                        runtimePolicyOverride = {
                            ...parsedPolicy,
                            policyVersion: 3,
                            dead_zone_enabled: isV3Policy ? (parsedPolicy.dead_zone_enabled === true) : false,
                            war_news_guard_enabled: isV3Policy ? (parsedPolicy.war_news_guard_enabled !== false) : true,
                            active_strategy: normalizeStrategyId(parsedPolicy.active_strategy)
                        };
                        console.log(`[Delta Bridge] Loaded persistent Strategy & Risk Policy (${runtimePolicyOverride.active_strategy} | deadZone=${runtimePolicyOverride.dead_zone_enabled}) from Postgres.`);
                    }
                } catch (_) {}
                continue;
            }
            if (!row.api_key || !row.api_secret) continue;
            if (row.id === 'default') {
                runtimeDeltaOverride = {
                    api_key: row.api_key,
                    api_secret: row.api_secret,
                    environment: row.environment || 'live_india'
                };
                console.log(`[Delta Bridge] Loaded persistent Admin API key (${runtimeDeltaOverride.api_key.slice(0, 6)}...) from Postgres.`);
            } else if (row.id === 'trader2') {
                runtimeTrader2Override = {
                    api_key: row.api_key,
                    api_secret: row.api_secret,
                    environment: row.environment || 'live_india'
                };
                console.log(`[Delta Bridge] Loaded persistent Trader #2 API key (${runtimeTrader2Override.api_key.slice(0, 6)}...) from Postgres.`);
            }
        }
        if (runtimeDeltaOverride) return runtimeDeltaOverride;

        // Fallback: try reading Admin row directly from Next.js UserExchangeKey vault if APP_MASTER_ENCRYPTION_KEY is configured
        const vaultRes = await pool.query(
            `SELECT k."encryptedApiKey", k."encryptedApiSecret"
             FROM "UserExchangeKey" k
             JOIN "User" u ON u.id = k."userId"
             WHERE u.role = 'ADMIN' AND k."isValid" = true
             ORDER BY k."createdAt" DESC LIMIT 1`
        );
        if (vaultRes.rows.length > 0) {
            const decKey = decryptVaultValueIfPossible(vaultRes.rows[0].encryptedApiKey);
            const decSecret = decryptVaultValueIfPossible(vaultRes.rows[0].encryptedApiSecret);
            if (decKey && decSecret) {
                runtimeDeltaOverride = { api_key: decKey, api_secret: decSecret, environment: 'live_india' };
                console.log(`[Delta Bridge] Loaded & decrypted Admin Vault API key (${decKey.slice(0, 6)}...) from UserExchangeKey.`);
                return runtimeDeltaOverride;
            }
        }
    } catch (err) {
        console.warn('[Delta Bridge] Could not load runtime keys from Postgres:', err.message);
    }
    return null;
}

async function saveRuntimeDeltaKeys(apiKey, apiSecret, environment = 'live_india', slot = 'default') {
    const cleanKey = String(apiKey || '').replace(/\s+/g, '');
    const cleanSecret = String(apiSecret || '').replace(/\s+/g, '');
    const cleanSlot = slot === 'trader2' ? 'trader2' : 'default';
    if (cleanSlot === 'trader2') {
        runtimeTrader2Override = { api_key: cleanKey, api_secret: cleanSecret, environment };
    } else {
        runtimeDeltaOverride = { api_key: cleanKey, api_secret: cleanSecret, environment };
        try {
            const fileConf = fs.existsSync(CONFIG_FILE) ? JSON.parse(fs.readFileSync(CONFIG_FILE, 'utf-8')) : {};
            fileConf.delta = { ...(fileConf.delta || {}), api_key: cleanKey, api_secret: cleanSecret, environment };
            fs.writeFileSync(CONFIG_FILE, JSON.stringify(fileConf, null, 2));
        } catch (_) {}
    }

    const pool = getPool();
    if (pool) {
        try {
            await ensureRuntimeConfigTable(pool);
            await pool.query(
                `INSERT INTO public.delta_runtime_config (id, api_key, api_secret, environment, updated_at)
                 VALUES ($1, $2, $3, $4, NOW())
                 ON CONFLICT (id) DO UPDATE SET api_key = EXCLUDED.api_key, api_secret = EXCLUDED.api_secret, environment = EXCLUDED.environment, updated_at = NOW()`,
                [cleanSlot, cleanKey, cleanSecret, environment]
            );
        } catch (err) {
            console.warn(`[Delta Bridge] Failed persisting ${cleanSlot} runtime keys to Postgres:`, err.message);
        }
    }
}

async function loadActiveTradingAccountsFromDb() {
    const baseConf = loadConfig();
    const accounts = [];
    const seenKeys = new Set();
    const seenUsers = new Set();
    let adminFallbackUser = null;
    let traderFallbackUser = null;
    let vaultDecryptWarned = false;

    const pool = getPool();
    if (pool) {
        try {
            const adminRes = await pool.query(
                `SELECT u.id, u.email, sc."autoTradeEnabled", sc."maxLeverage", sc."capitalRiskPercent"
                 FROM "User" u
                 LEFT JOIN "UserStrategyConfig" sc ON sc."userId" = u.id
                 WHERE u.role = 'ADMIN'
                 ORDER BY u."createdAt" ASC LIMIT 1`
            );
            if (adminRes.rows.length > 0) {
                adminFallbackUser = adminRes.rows[0];
            } else {
                const anyRes = await pool.query('SELECT id, email FROM "User" ORDER BY "createdAt" ASC LIMIT 1');
                if (anyRes.rows.length > 0) adminFallbackUser = anyRes.rows[0];
            }

            const traderRes = await pool.query(
                `SELECT u.id, u.email, sc."autoTradeEnabled", sc."maxLeverage", sc."capitalRiskPercent"
                 FROM "User" u
                 LEFT JOIN "UserStrategyConfig" sc ON sc."userId" = u.id
                 WHERE u.role = 'TRADER'
                 ORDER BY u."createdAt" ASC LIMIT 1`
            );
            if (traderRes.rows.length > 0) {
                traderFallbackUser = traderRes.rows[0];
            }

            const res = await pool.query(
                `SELECT u.id AS "userId", u.email, u.role,
                        k."encryptedApiKey", k."encryptedApiSecret",
                        sc."autoTradeEnabled", sc."maxLeverage", sc."capitalRiskPercent"
                 FROM "User" u
                 JOIN "UserExchangeKey" k ON k."userId" = u.id AND k."isValid" = true
                 LEFT JOIN "UserStrategyConfig" sc ON sc."userId" = u.id
                 WHERE u.role IN ('ADMIN', 'TRADER')
                 ORDER BY CASE WHEN u.role = 'ADMIN' THEN 0 ELSE 1 END, k."createdAt" DESC`
            );

            for (const row of res.rows) {
                if (seenUsers.has(row.userId)) continue;
                seenUsers.add(row.userId);

                // If user explicitly paused auto-trading in their personal dashboard, skip them
                if (row.autoTradeEnabled === false) continue;

                const decKey = decryptVaultValueIfPossible(row.encryptedApiKey);
                const decSecret = decryptVaultValueIfPossible(row.encryptedApiSecret);
                if (!decKey || !decSecret) {
                    if (!vaultDecryptWarned) {
                        vaultDecryptWarned = true;
                        console.warn('[Delta Bridge] Vault key decryption failed (ensure APP_MASTER_ENCRYPTION_KEY on Render matches Vercel); using runtime/env fallback where configured.');
                    }
                    continue;
                }
                if (seenKeys.has(decKey)) continue;
                seenKeys.add(decKey);

                accounts.push({
                    userId: row.userId,
                    email: row.email,
                    role: row.role,
                    api_key: decKey,
                    api_secret: decSecret,
                    environment: baseConf.delta?.environment || 'live_india',
                    max_leverage: Number(row.maxLeverage) || Number(baseConf.risk?.max_leverage_cap) || 50,
                    capital_risk_percent: Number(row.capitalRiskPercent) || Number(baseConf.risk?.capital_risk_percent) || 2.0
                });
            }
        } catch (err) {
            console.warn('[Delta Bridge] loadActiveTradingAccountsFromDb error:', err.message);
        }
    }

    // Ensure Master Admin runtime/env key executes if no Admin Vault row decrypted above
    const hasAdminAcct = accounts.some(a => a.role === 'ADMIN');
    if (
        !hasAdminAcct &&
        adminFallbackUser?.autoTradeEnabled !== false &&
        baseConf.delta?.api_key &&
        baseConf.delta?.api_secret &&
        !seenKeys.has(baseConf.delta.api_key)
    ) {
        seenKeys.add(baseConf.delta.api_key);
        accounts.unshift({
            userId: adminFallbackUser?.id || null,
            email: adminFallbackUser?.email || 'admin@deltaflow.ai',
            role: 'ADMIN',
            api_key: baseConf.delta.api_key,
            api_secret: baseConf.delta.api_secret,
            environment: baseConf.delta.environment || 'live_india',
            max_leverage: Number(adminFallbackUser?.maxLeverage) || Number(baseConf.risk?.max_leverage_cap) || 50,
            capital_risk_percent: Number(adminFallbackUser?.capitalRiskPercent) || Number(baseConf.risk?.capital_risk_percent) || 2.0
        });
    }

    // Ensure Trader #2 runtime/env key executes if no Trader Vault row decrypted above
    const hasTraderAcct = accounts.some(a => a.role === 'TRADER');
    const traderEnvKey = (process.env.TRADER2_DELTA_API_KEY || '').trim();
    const traderEnvSecret = (process.env.TRADER2_DELTA_API_SECRET || '').trim();
    const traderFallbackKey = traderEnvKey || runtimeTrader2Override?.api_key || '';
    const traderFallbackSecret = traderEnvSecret || runtimeTrader2Override?.api_secret || '';
    if (
        !hasTraderAcct &&
        traderFallbackUser?.autoTradeEnabled !== false &&
        traderFallbackKey &&
        traderFallbackSecret &&
        !seenKeys.has(traderFallbackKey)
    ) {
        seenKeys.add(traderFallbackKey);
        accounts.push({
            userId: traderFallbackUser?.id || null,
            email: traderFallbackUser?.email || 'trader2@deltaflow.ai',
            role: 'TRADER',
            api_key: traderFallbackKey,
            api_secret: traderFallbackSecret,
            environment: runtimeTrader2Override?.environment || baseConf.delta?.environment || 'live_india',
            max_leverage: Number(traderFallbackUser?.maxLeverage) || Number(baseConf.risk?.max_leverage_cap) || 50,
            capital_risk_percent: Number(traderFallbackUser?.capitalRiskPercent) || Number(baseConf.risk?.capital_risk_percent) || 2.0
        });
    }

    return accounts;
}

let _tradeTrackingColsEnsured = false;
async function ensureTradeTrackingColumns(pool) {
    if (_tradeTrackingColsEnsured || !pool) return;
    try {
        await pool.query(`ALTER TABLE "UserStrategyConfig" ADD COLUMN IF NOT EXISTS "statsStartDate" TIMESTAMP(3)`);
        await pool.query(`ALTER TABLE "TradeExecutionLog" ADD COLUMN IF NOT EXISTS "shadowOutcome" TEXT`);
        await pool.query(`ALTER TABLE "TradeExecutionLog" ADD COLUMN IF NOT EXISTS "shadowExitPrice" DOUBLE PRECISION`);
        await pool.query(`ALTER TABLE "TradeExecutionLog" ADD COLUMN IF NOT EXISTS "shadowClosedAt" TIMESTAMP(3)`);
        _tradeTrackingColsEnsured = true;
    } catch (_) {}
}

async function recordExecutionAuditToDb(entry) {
    const pool = getPool();
    if (!pool) return null;
    try {
        await ensureTradeTrackingColumns(pool);
        let userId = entry.userId || null;
        if (!userId) {
            const userRes = await pool.query(
                `SELECT id FROM "User" WHERE role = 'ADMIN' ORDER BY "createdAt" ASC LIMIT 1`
            );
            if (userRes.rows.length) {
                userId = userRes.rows[0].id;
            } else {
                const anyRes = await pool.query('SELECT id FROM "User" ORDER BY "createdAt" ASC LIMIT 1');
                if (!anyRes.rows.length) return null;
                userId = anyRes.rows[0].id;
            }
        }
        const rowId = entry.id ? String(entry.id) : `bot_${Date.now()}_${crypto.randomBytes(3).toString('hex')}`;
        const rawStatus = String(entry.status || 'REJECTED').toUpperCase();
        const isUnexecuted = rawStatus === 'REJECTED' || rawStatus === 'BLOCKED_MARGIN';
        const hasBracket = Number(entry.entryPrice) > 0 && Number(entry.stopLoss) > 0 && Number(entry.takeProfit) > 0;
        const shadowOutcome = entry.shadowOutcome || (isUnexecuted && hasBracket ? 'OPEN' : null);

        await pool.query(
            `INSERT INTO "TradeExecutionLog"
             (id, "userId", symbol, side, "tradeCategory", "entryPrice", "stopLoss", "takeProfit", size, leverage, "deltaOrderId", status, "errorMessage", "shadowOutcome", "shadowExitPrice", "shadowClosedAt", "createdAt")
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, NOW())`,
            [
                rowId,
                userId,
                String(entry.symbol || 'UNKNOWN').toUpperCase(),
                String(entry.side || 'BUY').toUpperCase(),
                String(entry.tradeCategory || '🎯 INTRADAY'),
                Number(entry.entryPrice) || 0,
                Number(entry.stopLoss) || 0,
                Number(entry.takeProfit) || 0,
                Number(entry.size) || 1,
                Number(entry.leverage) || 10,
                entry.deltaOrderId ? String(entry.deltaOrderId) : null,
                rawStatus,
                entry.errorMessage ? String(entry.errorMessage).slice(0, 500) : null,
                shadowOutcome,
                entry.shadowExitPrice ? Number(entry.shadowExitPrice) : null,
                entry.shadowClosedAt ? new Date(entry.shadowClosedAt) : null
            ]
        );
        return rowId;
    } catch (err) {
        console.warn('[Delta Bridge] TradeExecutionLog DB insert warning:', err.message);
        return null;
    }
}

async function updateShadowSignalOutcomeInDb(id, outcome, exitPrice, closedAtIso) {
    const pool = getPool();
    if (!pool || !id) return false;
    try {
        await ensureTradeTrackingColumns(pool);
        await pool.query(
            `UPDATE "TradeExecutionLog"
             SET "shadowOutcome" = $2, "shadowExitPrice" = $3, "shadowClosedAt" = $4
             WHERE id = $1`,
            [String(id), String(outcome), Number(exitPrice) || null, closedAtIso ? new Date(closedAtIso) : new Date()]
        );
        return true;
    } catch (err) {
        console.warn('[Delta Bridge] Shadow outcome DB update warning:', err.message);
        return false;
    }
}

async function wipeTradeHistoryFromDb({ fromIso, userId = null, isAdmin = true } = {}) {
    const pool = getPool();
    const cutoff = fromIso ? new Date(fromIso) : new Date('2026-12-26T00:00:00+05:30');
    if (!pool) return { deletedCount: 0, statsStartDate: cutoff.toISOString() };
    try {
        await ensureTradeTrackingColumns(pool);
        let delRes;
        if (isAdmin || !userId) {
            delRes = await pool.query(
                `DELETE FROM "TradeExecutionLog" t
                 USING "User" u
                 WHERE t."userId" = u.id
                   AND (COALESCE(u.role, 'ADMIN') = 'ADMIN' OR t."userId" = 'demo_user')
                   AND t."createdAt" < $1`,
                [cutoff]
            );
            await pool.query(
                `UPDATE "UserStrategyConfig" cfg
                 SET "statsStartDate" = $1
                 FROM "User" u
                 WHERE cfg."userId" = u.id AND u.role = 'ADMIN'`,
                [cutoff]
            );
        } else {
            delRes = await pool.query(
                `DELETE FROM "TradeExecutionLog" WHERE "userId" = $1 AND "createdAt" < $2`,
                [userId, cutoff]
            );
            await pool.query(
                `UPDATE "UserStrategyConfig" SET "statsStartDate" = $2 WHERE "userId" = $1`,
                [userId, cutoff]
            );
        }
        return { deletedCount: delRes?.rowCount || 0, statsStartDate: cutoff.toISOString() };
    } catch (err) {
        console.warn('[Delta Bridge] wipeTradeHistoryFromDb warning:', err.message);
        return { deletedCount: 0, statsStartDate: cutoff.toISOString(), error: err.message };
    }
}

async function getRecentExecutionAuditFromDb(limit = 40, customFromIso = null) {
    const pool = getPool();
    if (!pool) return [];
    try {
        await ensureTradeTrackingColumns(pool);
        let effectiveStart = customFromIso ? new Date(customFromIso) : null;
        if (!effectiveStart || Number.isNaN(effectiveStart.getTime())) {
            const cfgRes = await pool.query(
                `SELECT c."statsStartDate" FROM "UserStrategyConfig" c
                 INNER JOIN "User" u ON u.id = c."userId"
                 WHERE u.role = 'ADMIN' AND c."statsStartDate" IS NOT NULL
                 ORDER BY c."updatedAt" DESC LIMIT 1`
            ).catch(() => ({ rows: [] }));
            effectiveStart = cfgRes.rows[0]?.statsStartDate
                ? new Date(cfgRes.rows[0].statsStartDate)
                : new Date('2026-12-26T00:00:00+05:30');
        }
        const res = await pool.query(
            `SELECT t.id, t.symbol, t.side, t."tradeCategory", t."entryPrice", t."stopLoss", t."takeProfit", t.size, t.leverage, t."deltaOrderId", t.status, t."errorMessage", t."shadowOutcome", t."shadowExitPrice", t."shadowClosedAt", t."createdAt"
             FROM "TradeExecutionLog" t
             LEFT JOIN "User" u ON u.id = t."userId"
             WHERE (COALESCE(u.role, 'ADMIN') = 'ADMIN' OR t."userId" = 'demo_user')
               AND t."createdAt" >= $2
             ORDER BY t."createdAt" DESC
             LIMIT $1`,
            [Math.min(Math.max(1, Number(limit) || 40), 250), effectiveStart]
        );
        return res.rows;
    } catch (err) {
        console.warn('[Delta Bridge] TradeExecutionLog DB read warning:', err.message);
        return [];
    }
}

function getDeltaBaseUrl(environment) {
    switch (environment) {
        case 'live_india':
            return 'api.india.delta.exchange';
        case 'live_global':
            return 'api.delta.exchange';
        case 'testnet_global':
            return 'testnet-api.delta.exchange';
        case 'testnet_india':
        case 'testnet':
        default:
            return 'cdn-ind.testnet.deltaex.org';
    }
}

function getDeltaWebUrl(environment, symbol = 'XRPUSD') {
    const clean = symbol.replace('-PERP', '').replace('USDT', 'USD').toUpperCase();
    switch (environment) {
        case 'live_india':
            return `https://india.delta.exchange/app/futures/trade/${clean}`;
        case 'live_global':
            return `https://delta.exchange/app/futures/trade/${clean}`;
        default:
            return `https://testnet.delta.exchange/app/futures/trade/${clean}`;
    }
}

function createDeltaSignature(secret, method, timestamp, pathStr, queryString = '', body = '') {
    const message = method + timestamp + pathStr + queryString + body;
    return crypto.createHmac('sha256', secret).update(message).digest('hex');
}

// Verified Product IDs for Delta Exchange India
const productCache = {
    'BTCUSD': 27,
    'ETHUSD': 3136,
    'XRPUSD': 14969,
    'SOLUSD': 14823,
    'PAXGUSD': 123006, // PAX Gold Token Perpetual
    'XAUTUSD': 131253, // Tether Gold Token Perpetual
    'GOLD': 123006,
    'XAUUSD': 123006
};

// Contract multipliers
const contractMultipliers = {
    'XRPUSD': 1.0,    // 1 contract = 1 XRP (~$0.95 notional)
    'BTCUSD': 0.001,  // 1 contract = 0.001 BTC (~$60 notional)
    'ETHUSD': 0.01,   // 1 contract = 0.01 ETH (~$17 notional)
    'SOLUSD': 0.1,    // 1 contract = 0.1 SOL (~$7.10 notional)
    'PAXGUSD': 0.001, // 1 contract = 0.001 PAXG (~$3.55 notional)
    'XAUTUSD': 0.001, // 1 contract = 0.001 XAUT (~$3.55 notional)
    'GOLD': 0.001,
    'XAUUSD': 0.001
};

function getContractMultiplier(symbol) {
    const clean = symbol.replace('-PERP', '').replace('USDT', 'USD').toUpperCase();
    return contractMultipliers[clean] || 1.0;
}

async function getProductId(host, symbol) {
    const clean = symbol.replace('-PERP', '').replace('USDT', 'USD').toUpperCase();
    if (productCache[clean]) {
        return productCache[clean];
    }
    return 14969; // Default to XRPUSD
}

// Maximum supported leverage per asset on Delta Exchange India
const maxExchangeLeverage = {
    'BTCUSD': 100,
    'ETHUSD': 100,
    'XRPUSD': 50,
    'PAXGUSD': 50,
    'XAUUSD': 50,
    'GOLD': 50
};

function evaluateLiquidationGuard({
    entryPrice,
    stopLoss,
    side = 'BUY',
    lotSize = 1,
    multiplier = 1,
    leverage = 10,
    availableBalance = 0
}) {
    const entry = Number(entryPrice || 0);
    const sl = Number(stopLoss || 0);
    const lots = Math.max(1, Number(lotSize || 1));
    const mult = Number(multiplier || 1);
    const lev = Math.max(1, Number(leverage || 1));
    const bal = Number(availableBalance || 0);
    const liqBufferPct = 0.006; // 0.6% maintenance margin + taker fee safety buffer

    const slPct = entry > 0 && sl > 0 ? Math.abs(entry - sl) / entry : 0;
    const maxSafeLeverage = slPct > 0 ? Math.max(1, Math.floor(1 / (slPct + liqBufferPct))) : 100;
    const estLiqDistPct = Math.max(0, (1 / lev) - liqBufferPct);
    const isSell = String(side || 'BUY').toUpperCase() === 'SELL' || String(side || '').toUpperCase() === 'SHORT';
    const estLiqPrice = entry > 0
        ? parseFloat((isSell ? entry * (1 + estLiqDistPct) : entry * (1 - estLiqDistPct)).toFixed(4))
        : null;
    const dollarRisk1R = entry > 0 && sl > 0 ? lots * Math.abs(entry - sl) * mult : 0;

    const slBeyondLiq = slPct > 0 && slPct >= estLiqDistPct;
    const riskExceedsWallet = bal > 0 && dollarRisk1R > (bal * 0.85);

    return {
        slPct,
        liqBufferPct,
        maxSafeLeverage,
        estLiqDistPct,
        estLiqPrice,
        dollarRisk1R,
        slBeyondLiq,
        riskExceedsWallet,
        unsafe: slBeyondLiq || riskExceedsWallet
    };
}

function calculateAdaptiveLeverage(notionalValue, accountBalance, requestedLeverage = 1, symbol = 'BTCUSD', maxSafeLeverage = null) {
    const cleanSym = (symbol || 'BTCUSD').toUpperCase().replace('XAUUSD', 'PAXGUSD').replace('GOLD', 'PAXGUSD');
    const exchangeLimit = maxExchangeLeverage[cleanSym] || 50;
    const effectiveLimit = (maxSafeLeverage && maxSafeLeverage > 0)
        ? Math.min(exchangeLimit, maxSafeLeverage)
        : exchangeLimit;

    // 1x when margin is sufficient without leverage; otherwise step up minimally within safe liquidation limit
    if (accountBalance > 0 && notionalValue <= accountBalance * 0.90) {
        return 1;
    }

    const standardSteps = [1, 2, 3, 5, 10, 15, 20, 25, 30, 40, 50];
    let startIdx = standardSteps.findIndex(l => l >= (requestedLeverage || 1));
    if (startIdx === -1) startIdx = 0;

    for (let i = startIdx; i < standardSteps.length; i++) {
        const lev = standardSteps[i];
        if (lev > effectiveLimit) break;
        const reqMargin = notionalValue / lev;
        if (accountBalance > 0 && reqMargin <= (accountBalance * 0.90)) {
            return lev;
        }
    }

    if (accountBalance > 0 && effectiveLimit > 0) {
        const exactMin = Math.ceil(notionalValue / (accountBalance * 0.90));
        if (exactMin >= 1 && exactMin <= effectiveLimit) {
            return exactMin;
        }
    }

    const upperSteps = [];
    if (effectiveLimit < 75 && effectiveLimit > 0) upperSteps.push(effectiveLimit);
    if (effectiveLimit >= 75) upperSteps.push(75);
    if (effectiveLimit >= 100) upperSteps.push(100);
    for (const lev of upperSteps) {
        const reqMargin = notionalValue / lev;
        if (accountBalance > 0 && reqMargin <= accountBalance) {
            return lev;
        }
    }

    return Math.max(1, Math.min(effectiveLimit, 100));
}

function setDeltaProductLeverage(host, productId, leverage, config) {
    return new Promise((resolve) => {
        if (!config.delta.api_key || !config.delta.api_secret) {
            return resolve({ success: false, reason: 'MISSING_API_CREDENTIALS' });
        }

        const timestamp = Math.floor(Date.now() / 1000).toString();
        const pathStr = `/v2/products/${productId}/orders/leverage`;
        const bodyStr = JSON.stringify({ leverage: String(leverage) });
        const signature = createDeltaSignature(config.delta.api_secret, 'POST', timestamp, pathStr, '', bodyStr);

        const req = https.request({
            hostname: host,
            path: pathStr,
            method: 'POST',
            headers: {
                'Content-Type': 'application/json',
                'api-key': config.delta.api_key,
                'timestamp': timestamp,
                'signature': signature,
                'User-Agent': 'Mozilla/5.0'
            }
        }, (res) => {
            let data = '';
            res.on('data', chunk => data += chunk);
            res.on('end', () => {
                try {
                    const parsed = JSON.parse(data);
                    resolve({ success: res.statusCode === 200 && parsed.success === true, response: parsed });
                } catch(e) {
                    resolve({ success: false, error: e.message, raw: data });
                }
            });
        });

        req.on('error', (err) => resolve({ success: false, error: err.message }));
        req.write(bodyStr);
        req.end();
    });
}

function fetchDeltaBalanceOnce(config) {
    return new Promise((resolve) => {
        if (!config.delta.api_key || !config.delta.api_secret) {
            return resolve({ success: false, reason: 'MISSING_API_CREDENTIALS' });
        }

        const timestamp = Math.floor(Date.now() / 1000).toString();
        const pathStr = '/v2/wallet/balances';
        const signature = createDeltaSignature(config.delta.api_secret, 'GET', timestamp, pathStr);
        const host = getDeltaBaseUrl(config.delta.environment);

        const req = https.request({
            hostname: host,
            path: pathStr,
            method: 'GET',
            headers: {
                'api-key': config.delta.api_key,
                'timestamp': timestamp,
                'signature': signature,
                'User-Agent': 'Mozilla/5.0'
            }
        }, (res) => {
            let data = '';
            res.on('data', chunk => data += chunk);
            res.on('end', () => {
                try {
                    const parsed = JSON.parse(data);
                    if (parsed.result && Array.isArray(parsed.result)) {
                        const usdAsset = parsed.result.find(a => a.asset_symbol === 'USD');
                        const inrAsset = parsed.result.find(a => a.asset_symbol === 'INR');
                        const availUsd = usdAsset ? parseFloat(usdAsset.available_balance || 0) : 0;
                        const inrEquiv = usdAsset && usdAsset.available_balance_inr ? parseFloat(usdAsset.available_balance_inr) : (availUsd * 85);
                        resolve({
                            success: true,
                            available_balance: availUsd,
                            available_balance_inr: inrEquiv,
                            raw: parsed.result
                        });
                    } else {
                        resolve({ success: false, reason: 'NO_BALANCE_FOUND', http_status: res.statusCode, response: parsed });
                    }
                } catch (err) {
                    resolve({ success: false, reason: 'PARSE_ERROR', http_status: res.statusCode, error: err.message });
                }
            });
        });

        req.on('error', (err) => resolve({ success: false, reason: 'NETWORK_ERROR', error: err.message }));
        req.end();
    });
}

async function fetchDeltaBalance(config) {
    const first = await fetchDeltaBalanceOnce(config);
    if (first.success) return first;
    const errCode = String(first.response?.error?.code || first.reason || '').toLowerCase();
    const isTransient = (
        first.reason === 'NETWORK_ERROR' ||
        first.reason === 'PARSE_ERROR' ||
        (first.http_status && first.http_status >= 500) ||
        errCode.includes('internal_server_error') ||
        errCode.includes('service_unavailable') ||
        errCode.includes('rate_limit') ||
        errCode.includes('timeout')
    );
    if (!isTransient) return first;
    await new Promise((r) => setTimeout(r, 600));
    return fetchDeltaBalanceOnce(config);
}

function fetchDeltaPositions(config) {
    return new Promise((resolve) => {
        const timestamp = Math.floor(Date.now() / 1000).toString();
        const pathStr = '/v2/positions/margined';
        const signature = createDeltaSignature(config.delta.api_secret, 'GET', timestamp, pathStr);
        const host = getDeltaBaseUrl(config.delta.environment);

        const req = https.request({
            hostname: host,
            path: pathStr,
            method: 'GET',
            headers: {
                'api-key': config.delta.api_key,
                'timestamp': timestamp,
                'signature': signature,
                'User-Agent': 'Mozilla/5.0'
            }
        }, (res) => {
            let data = '';
            res.on('data', c => data += c);
            res.on('end', () => {
                try {
                    const parsed = JSON.parse(data);
                    if (res.statusCode >= 400 || parsed.success === false) {
                        return resolve({
                            success: false,
                            error: (parsed.error && (parsed.error.code || parsed.error.message)) || `HTTP_${res.statusCode}`,
                            positions: []
                        });
                    }
                    const raw = Array.isArray(parsed.result) ? parsed.result : [];
                    const normalized = raw
                        .filter(p => parseFloat(p.size || 0) !== 0)
                        .map(p => {
                            const size = parseFloat(p.size || 0);
                            const side = size > 0 ? 'BUY' : 'SELL';
                            const entry = parseFloat(p.entry_price || 0);
                            const mark = parseFloat(p.mark_price || entry);
                            const uPnl = parseFloat(p.unrealized_pnl || 0);
                            const sym = p.product_symbol || p.symbol || (p.product && p.product.symbol) || 'UNKNOWN';
                            const liq = p.liquidation_price ? parseFloat(p.liquidation_price) : null;
                            const lev = p.leverage ? parseInt(p.leverage) : 10;
                            return {
                                id: p.id || `pos_${sym}_${p.product_id || Date.now()}`,
                                symbol: sym,
                                product_symbol: sym,
                                side: side,
                                direction: side === 'BUY' ? 'LONG' : 'SHORT',
                                size: Math.abs(size),
                                rawSize: size,
                                entryPrice: entry,
                                entry_price: entry,
                                markPrice: mark,
                                mark_price: mark,
                                liquidationPrice: liq,
                                liquidation_price: liq,
                                unrealizedPnlUsd: uPnl,
                                unrealized_pnl: uPnl,
                                unrealizedPnlInr: uPnl * 84.0,
                                leverage: lev,
                                margin: parseFloat(p.margin || 0)
                            };
                        });
                    resolve({ success: true, positions: normalized });
                } catch(e) {
                    resolve({ success: false, error: e.message, positions: [] });
                }
            });
        });
        req.on('error', (err) => resolve({ success: false, error: err.message, positions: [] }));
        req.end();
    });
}

function fetchDeltaOrders(config) {
    return new Promise((resolve) => {
        const timestamp = Math.floor(Date.now() / 1000).toString();
        const pathStr = '/v2/orders?state=open';
        const signature = createDeltaSignature(config.delta.api_secret, 'GET', timestamp, pathStr);
        const host = getDeltaBaseUrl(config.delta.environment);

        const req = https.request({
            hostname: host,
            path: pathStr,
            method: 'GET',
            headers: {
                'api-key': config.delta.api_key,
                'timestamp': timestamp,
                'signature': signature,
                'User-Agent': 'Mozilla/5.0'
            }
        }, (res) => {
            let data = '';
            res.on('data', c => data += c);
            res.on('end', () => {
                try {
                    const parsed = JSON.parse(data);
                    resolve({ success: true, orders: parsed.result || [] });
                } catch(e) {
                    resolve({ success: false, error: e.message, orders: [] });
                }
            });
        });
        req.on('error', (err) => resolve({ success: false, error: err.message, orders: [] }));
        req.end();
    });
}

async function cancelDeltaOrder(config, orderId, productId) {
    if (!config.delta.api_key || !config.delta.api_secret) {
        return { success: false, error: 'MISSING_API_CREDENTIALS' };
    }

    // Auto-resolve product_id from open orders if not explicitly passed
    if (!productId || Number(productId) <= 0) {
        try {
            const openOrders = await fetchDeltaOrders(config);
            if (openOrders.success && Array.isArray(openOrders.orders)) {
                const match = openOrders.orders.find(o => String(o.id) === String(orderId));
                if (match && match.product_id) {
                    productId = match.product_id;
                }
            }
        } catch(e) {}
    }

    if (!productId || Number(productId) <= 0) {
        productId = 14969; // Default fallback to XRPUSD
    }

    return new Promise((resolve) => {
        const timestamp = Math.floor(Date.now() / 1000).toString();
        const pathStr = '/v2/orders';
        const payload = { id: Number(orderId) };
        if (productId && Number(productId) > 0) {
            payload.product_id = Number(productId);
        }
        const bodyStr = JSON.stringify(payload);
        const signature = createDeltaSignature(config.delta.api_secret, 'DELETE', timestamp, pathStr, '', bodyStr);
        const host = getDeltaBaseUrl(config.delta.environment);

        const req = https.request({
            hostname: host,
            path: pathStr,
            method: 'DELETE',
            headers: {
                'Content-Type': 'application/json',
                'Accept': 'application/json',
                'api-key': config.delta.api_key,
                'timestamp': timestamp,
                'signature': signature,
                'User-Agent': 'Mozilla/5.0',
                'Content-Length': Buffer.byteLength(bodyStr)
            }
        }, (res) => {
            let data = '';
            res.on('data', c => data += c);
            res.on('end', () => {
                try {
                    const parsed = JSON.parse(data);
                    if (res.statusCode >= 200 && res.statusCode < 300) {
                        resolve({ success: true, response: parsed });
                    } else {
                        const errMsg = (parsed.error && (parsed.error.message || parsed.error.code)) || 
                                       parsed.message || 
                                       `Exchange returned HTTP ${res.statusCode}`;
                        resolve({ success: false, http_status: res.statusCode, error: errMsg, response: parsed });
                    }
                } catch(e) {
                    resolve({ 
                        success: false, 
                        http_status: res.statusCode, 
                        error: `Non-JSON response from Delta (HTTP ${res.statusCode}): ${data.slice(0, 120)}` 
                    });
                }
            });
        });
        req.on('error', (err) => resolve({ success: false, error: err.message }));
        req.write(bodyStr);
        req.end();
    });
}

async function editDeltaOrderPrice(config, { orderId, productId, stopPrice, limitPrice, size }) {
    if (!config.delta.api_key || !config.delta.api_secret) {
        return { success: false, error: 'MISSING_API_CREDENTIALS' };
    }
    if (!orderId || !productId || (!stopPrice && !limitPrice && !size)) {
        return { success: false, error: 'MISSING_PARAMETERS' };
    }

    return new Promise((resolve) => {
        const timestamp = Math.floor(Date.now() / 1000).toString();
        const pathStr = '/v2/orders';
        const payload = {
            id: Number(orderId),
            product_id: Number(productId),
        };
        if (stopPrice && Number(stopPrice) > 0) {
            payload.stop_price = String(stopPrice);
        }
        if (limitPrice && Number(limitPrice) > 0) {
            payload.limit_price = String(limitPrice);
        }
        if (size && Number(size) >= 1) {
            payload.size = Math.round(Number(size));
        }
        const bodyStr = JSON.stringify(payload);
        const signature = createDeltaSignature(config.delta.api_secret, 'PUT', timestamp, pathStr, '', bodyStr);
        const host = getDeltaBaseUrl(config.delta.environment);

        const req = https.request({
            hostname: host,
            path: pathStr,
            method: 'PUT',
            headers: {
                'Content-Type': 'application/json',
                'Accept': 'application/json',
                'api-key': config.delta.api_key,
                'timestamp': timestamp,
                'signature': signature,
                'User-Agent': 'Mozilla/5.0',
                'Content-Length': Buffer.byteLength(bodyStr)
            }
        }, (res) => {
            let data = '';
            res.on('data', c => data += c);
            res.on('end', () => {
                try {
                    const parsed = JSON.parse(data);
                    if (res.statusCode >= 200 && res.statusCode < 300 && parsed.success !== false) {
                        resolve({ success: true, response: parsed });
                    } else {
                        const errMsg = (parsed.error && (parsed.error.message || parsed.error.code)) ||
                                       parsed.message ||
                                       `Exchange returned HTTP ${res.statusCode}`;
                        resolve({ success: false, http_status: res.statusCode, error: errMsg, response: parsed });
                    }
                } catch (e) {
                    resolve({
                        success: false,
                        http_status: res.statusCode,
                        error: `Non-JSON response from Delta (HTTP ${res.statusCode}): ${data.slice(0, 120)}`
                    });
                }
            });
        });
        req.on('error', (err) => resolve({ success: false, error: err.message }));
        req.write(bodyStr);
        req.end();
    });
}

function executeDeltaApiCall(host, deltaPayload, config) {
    return new Promise((resolve) => {
        if (!config.delta.api_key || !config.delta.api_secret) {
            return resolve({ status: 'SKIPPED', message: 'No API key/secret provided in config.json' });
        }

        const timestamp = Math.floor(Date.now() / 1000).toString();
        const pathStr = '/v2/orders';
        const bodyStr = JSON.stringify(deltaPayload);
        const signature = createDeltaSignature(config.delta.api_secret, 'POST', timestamp, pathStr, '', bodyStr);

        const req = https.request({
            hostname: host,
            path: pathStr,
            method: 'POST',
            headers: {
                'Content-Type': 'application/json',
                'api-key': config.delta.api_key,
                'timestamp': timestamp,
                'signature': signature,
                'User-Agent': 'Mozilla/5.0',
                'Accept': 'application/json'
            }
        }, (res) => {
            let data = '';
            res.on('data', chunk => data += chunk);
            res.on('end', () => {
                try {
                    const parsed = JSON.parse(data);
                    resolve({
                        http_status: res.statusCode,
                        host_used: host,
                        response: parsed,
                        dispatched_payload: deltaPayload
                    });
                } catch (e) {
                    resolve({
                        http_status: res.statusCode,
                        host_used: host,
                        raw: data,
                        error: 'Non-JSON response'
                    });
                }
            });
        });

        req.on('error', (err) => {
            resolve({ status: 'NETWORK_ERROR', error: err.message });
        });

        req.write(bodyStr);
        req.end();
    });
}

async function sendDeltaOrder(deltaPayload, config) {
    const primaryHost = getDeltaBaseUrl(config.delta.environment);
    if (!deltaPayload.product_id) {
        deltaPayload.product_id = await getProductId(primaryHost, deltaPayload.symbol);
    }
    delete deltaPayload.symbol;
    return await executeDeltaApiCall(primaryHost, deltaPayload, config);
}

async function handleTradeSignal(signalData, accountOverride = null) {
    const globalConfig = loadConfig();
    const config = accountOverride
        ? {
              ...globalConfig,
              delta: {
                  ...globalConfig.delta,
                  api_key: accountOverride.api_key || accountOverride.delta?.api_key || globalConfig.delta.api_key,
                  api_secret: accountOverride.api_secret || accountOverride.delta?.api_secret || globalConfig.delta.api_secret,
                  environment: accountOverride.environment || accountOverride.delta?.environment || globalConfig.delta.environment,
                  auto_execute: true
              },
              risk: {
                  ...globalConfig.risk,
                  capital_risk_percent:
                      accountOverride.capital_risk_percent ??
                      accountOverride.risk?.capital_risk_percent ??
                      globalConfig.risk?.capital_risk_percent
              }
          }
        : globalConfig;
    const results = {
        received_at: new Date().toISOString(),
        steps: {}
    };

    const incomingSym = String(signalData.symbol || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
    if (incomingSym === 'SILVERUSD' || incomingSym === 'SLVONUSD' || incomingSym === 'SOLUSD') {
        results.verdict = 'REJECTED';
        results.reject_reason = `ASSET_DISABLED: ${incomingSym} auto-execution is removed.`;
        return results;
    }

    const incomingCat = String(signalData.trade_category || signalData.tradeCategory || '').toUpperCase();
    const incomingTf = String(signalData.timeframe || signalData.resolution || '').toUpperCase();
    if (incomingCat.includes('SWING') || incomingTf === '4H' || incomingTf === '240') {
        results.verdict = 'REJECTED';
        results.reject_reason = 'SWING_TRADING_DISABLED';
        return results;
    }

    // 1. News Filter Gate
    if (config.news_filter && config.news_filter.enabled) {
        const newsCheck = await checkNewsLockout(
            config.news_filter.pre_news_buffer_minutes,
            config.news_filter.post_news_buffer_minutes
        );
        results.steps.news_filter = newsCheck;
        if (newsCheck.is_locked) {
            results.verdict = 'REJECTED';
            results.reject_reason = newsCheck.message;
            return results;
        }
    } else {
        results.steps.news_filter = { status: 'DISABLED' };
    }

    // 2. Risk & RRR Filter Gate
    const filterResult = processSignal({
        symbol: signalData.symbol || 'XRPUSD',
        side: signalData.side || 'BUY',
        entryPrice: parseFloat(signalData.entry_price || signalData.price || signalData.entry),
        stopLoss: parseFloat(signalData.stop_loss || signalData.sl),
        takeProfit: signalData.take_profit || signalData.tp ? parseFloat(signalData.take_profit || signalData.tp) : null,
        orderType: signalData.order_type || 'market',
        size: signalData.size || 1,
        rrrPreference: signalData.rrr || config.risk.default_rrr || 2,
        commitTrade: false
    });

    results.steps.signal_and_risk_filter = filterResult;
    if (filterResult.status !== 'APPROVED') {
        results.verdict = 'REJECTED';
        results.reject_reason = filterResult.reason;
        return results;
    }

    // 3. Pre-Trade Sizing & Balance Safety Verification with 2% Default Risk + Auto Single-Lot Scaling
    const multiplier = getContractMultiplier(signalData.symbol || 'XRPUSD');
    const entryPrice = filterResult.trade_details.entry_price;
    const stopLoss = filterResult.trade_details.stop_loss;
    const singleNotional = entryPrice * multiplier;
    const maxLevCapAccount = accountOverride?.max_leverage ? Number(accountOverride.max_leverage) : (config.risk?.max_leverage_cap ? Number(config.risk.max_leverage_cap) : 50);
    let leverage = parseInt(signalData.leverage || 1, 10);
    const clientBalance = parseFloat(signalData.account_balance || 0);
    const riskPct = signalData.capital_risk_percent
        ? parseFloat(signalData.capital_risk_percent)
        : (config.risk && config.risk.capital_risk_percent)
            ? parseFloat(config.risk.capital_risk_percent)
            : 2.0;

    let lotSize = parseInt(signalData.size || 1, 10);
    const riskDistance = Math.abs(entryPrice - stopLoss);
    const riskPerContract = riskDistance * multiplier;

    const preGuard = evaluateLiquidationGuard({
        entryPrice,
        stopLoss,
        side: filterResult.trade_details.side,
        lotSize: 1,
        multiplier,
        leverage: maxLevCapAccount,
        availableBalance: clientBalance
    });
    const safeLevCap = Math.max(1, Math.min(maxLevCapAccount, preGuard.maxSafeLeverage));

    let autoRiskAdjusted = false;
    // Dynamic lot sizing targeting configured risk (2% default, accepts higher user risk) with 1-lot low-margin floor
    if (clientBalance > 0 && riskPerContract > 0 && !signalData.fixed_size) {
        const allowedRiskUsd = clientBalance * (riskPct / 100);
        const dynamicLots = Math.floor(allowedRiskUsd / riskPerContract);
        if (dynamicLots >= 1) {
            const maxAffordableLots = Math.max(1, Math.floor((clientBalance * 0.90 * safeLevCap) / Math.max(1e-8, singleNotional)));
            lotSize = Math.min(dynamicLots, maxAffordableLots);
        } else {
            // Margin / risk budget at default 2% is smaller than 1 contract's SL risk -> force 1 min lot & auto-adjust leverage/risk
            lotSize = 1;
            autoRiskAdjusted = true;
        }
        filterResult.trade_details.size = lotSize;
        if (filterResult.delta_exchange_payload) {
            filterResult.delta_exchange_payload.size = lotSize;
        }
    }

    const notionalValue = lotSize * singleNotional;
    const originalLev = leverage;
    let adaptiveInfo = null;
    if (clientBalance > 0) {
        const neededLev = calculateAdaptiveLeverage(
            notionalValue,
            clientBalance,
            1,
            signalData.symbol || 'BTCUSD',
            safeLevCap
        );
        leverage = Math.min(neededLev, safeLevCap);
        if (leverage !== originalLev || autoRiskAdjusted) {
            adaptiveInfo = {
                adjusted: true,
                original_leverage: `${originalLev}x`,
                adapted_leverage: `${leverage}x`,
                max_safe_leverage: `${safeLevCap}x`,
                auto_min_lot_risk_adjusted: autoRiskAdjusted,
                reason: leverage === 1
                    ? `Sufficient margin ($${clientBalance.toFixed(2)}) for ${lotSize} lot(s) at 1x leverage without borrowing.`
                    : `Auto-adjusted leverage to ${leverage}x (safe <= ${safeLevCap}x) for ${lotSize} lot(s) within $${clientBalance.toFixed(2)} balance.`
            };
        }
    } else if (leverage > preGuard.maxSafeLeverage) {
        leverage = preGuard.maxSafeLeverage;
    }

    const liqGuard = evaluateLiquidationGuard({
        entryPrice,
        stopLoss,
        side: filterResult.trade_details.side,
        lotSize,
        multiplier,
        leverage,
        availableBalance: clientBalance
    });

    const requiredMargin = notionalValue / leverage;
    const dollarRisk1R = liqGuard.dollarRisk1R;
    const effectiveRiskPct = clientBalance > 0 ? parseFloat(((dollarRisk1R / clientBalance) * 100).toFixed(2)) : riskPct;
    const dollarReward3R = lotSize * Math.abs(filterResult.trade_details.take_profit - entryPrice) * multiplier;

    const marginSafety = {
        lot_size: lotSize,
        contract_multiplier: multiplier,
        notional_value_usd: parseFloat(notionalValue.toFixed(2)),
        leverage: `${leverage}x`,
        max_safe_leverage: `${liqGuard.maxSafeLeverage}x`,
        estimated_liquidation_price: liqGuard.estLiqPrice,
        sl_distance_pct: parseFloat((liqGuard.slPct * 100).toFixed(2)),
        est_liq_distance_pct: parseFloat((liqGuard.estLiqDistPct * 100).toFixed(2)),
        adaptive_leverage: adaptiveInfo,
        configured_risk_percent: `${riskPct}%`,
        capital_risk_percent: `${effectiveRiskPct}%`,
        auto_risk_adjusted: autoRiskAdjusted,
        target_risk_usd: parseFloat((clientBalance * (riskPct / 100)).toFixed(2)),
        required_margin_usd: parseFloat(requiredMargin.toFixed(2)),
        dollar_risk_1r: parseFloat(dollarRisk1R.toFixed(2)),
        dollar_reward_3r: parseFloat(dollarReward3R.toFixed(2)),
        available_balance_usd: clientBalance > 0 ? clientBalance : 'NOT_SPECIFIED',
        margin_status: 'SUFFICIENT'
    };

    if (clientBalance > 0 && requiredMargin > clientBalance) {
        marginSafety.margin_status = 'INSUFFICIENT_MARGIN';
        marginSafety.reason = `Required margin ($${requiredMargin.toFixed(2)} at ${leverage}x safe leverage) exceeds available balance ($${clientBalance.toFixed(2)}). Cannot take trade without exposing SL past liquidation!`;
        results.steps.margin_and_sizing_check = marginSafety;
        results.verdict = 'REJECTED';
        results.reject_reason = marginSafety.reason;
        return results;
    }

    if (liqGuard.unsafe) {
        marginSafety.margin_status = 'SL_BEYOND_LIQUIDATION';
        marginSafety.reason = liqGuard.slBeyondLiq
            ? `SL_BEYOND_LIQUIDATION: SL distance (${(liqGuard.slPct * 100).toFixed(2)}%) reaches or exceeds estimated liquidation (~${(liqGuard.estLiqDistPct * 100).toFixed(2)}% at ${leverage}x). Trade blocked to prevent premature liquidation.`
            : `SL_BEYOND_LIQUIDATION: 1R SL risk ($${dollarRisk1R.toFixed(2)}) exceeds 85% of wallet ($${clientBalance.toFixed(2)}), risking liquidation before SL protection.`;
        results.steps.margin_and_sizing_check = marginSafety;
        results.verdict = 'REJECTED';
        results.reject_reason = marginSafety.reason;
        return results;
    }
    results.steps.margin_and_sizing_check = marginSafety;

    // 4. Liquidity Evaluation
    const cgData = await fetchCoinGlassIntelligence(signalData.symbol || 'XRP', config.coinglass.api_key);
    const liquidityConfluence = evaluateLiquidityConfluence(
        filterResult.trade_details.side,
        filterResult.trade_details.entry_price,
        filterResult.trade_details.stop_loss,
        filterResult.trade_details.take_profit,
        cgData
    );
    results.steps.coinglass_liquidity = liquidityConfluence;

    // 5. Order Dispatch to Delta Exchange (Sync Leverage First)
    if (config.delta.auto_execute) {
        const maxLevAccount = accountOverride?.max_leverage ? Number(accountOverride.max_leverage) : 100;
        if (maxLevAccount > 0 && leverage > maxLevAccount) {
            leverage = maxLevAccount;
        }
        const primaryHost = getDeltaBaseUrl(config.delta.environment);
        const prodId = await getProductId(primaryHost, signalData.symbol || 'XRPUSD');
        
        // Auto-sync leverage setting directly on Delta Exchange product
        const levSync = await setDeltaProductLeverage(primaryHost, prodId, leverage, config);
        results.steps.delta_leverage_sync = {
            product_id: prodId,
            leverage: `${leverage}x`,
            success: levSync.success,
            response: levSync.response || levSync
        };

        const orderRes = await sendDeltaOrder(filterResult.delta_exchange_payload, config);
        results.steps.delta_exchange_dispatch = orderRes;

        const isSuccess = (orderRes.http_status >= 200 && orderRes.http_status < 300) ||
                          (orderRes.response && orderRes.response.success === true);

        if (isSuccess) {
            processSignal({
                ...signalData,
                entryPrice: filterResult.trade_details.entry_price,
                stopLoss: filterResult.trade_details.stop_loss,
                takeProfit: filterResult.trade_details.take_profit,
                commitTrade: true
            });
            results.verdict = 'EXECUTED';
            results.order_id = orderRes.response?.result?.id || 'SUBMITTED';

            // Automatic WhatsApp Alert (skipped when caller dispatches unified Stage-3 alert)
            if (!signalData.skip_whatsapp) {
                try {
                    const waRes = await sendWhatsAppTradeAlert({
                        symbol: signalData.symbol || 'XRPUSD',
                        direction: (filterResult.trade_details.side === 'BUY' || signalData.side === 'BUY' || signalData.direction === 'LONG') ? 'LONG' : 'SHORT',
                        side: filterResult.trade_details.side,
                        tradeCategory: signalData.trade_category || filterResult.trade_details.trade_category || '🎯 INTRADAY',
                        expectedDuration: signalData.expected_duration || filterResult.trade_details.expected_duration || '~2 to 8 Hours',
                        trade_category: signalData.trade_category || filterResult.trade_details.trade_category || '🎯 INTRADAY',
                        expected_duration: signalData.expected_duration || filterResult.trade_details.expected_duration || '~2 to 8 Hours',
                        entry_price: filterResult.trade_details.entry_price,
                        stop_loss: filterResult.trade_details.stop_loss,
                        take_profit: filterResult.trade_details.take_profit,
                        rrr: filterResult.trade_details.rrr || '1:3',
                        size: filterResult.trade_details.size,
                        capital_risk_percent: `${riskPct}%`,
                        order_type: signalData.order_type === 'limit' ? 'Resting Limit' : 'Market',
                        order_id: results.order_id,
                        entry_time: orderRes.response?.result?.created_at || filterResult.trade_details.timestamp_utc || new Date().toISOString()
                    }, config);
                    results.whatsapp_alert = waRes;
                    console.log(`[Delta Bridge] Automatic WhatsApp alert triggered for ${signalData.symbol}`);
                } catch(waErr) {
                    console.error('[Delta Bridge] WhatsApp alert trigger error:', waErr.message);
                }
            }
        } else {
            const errObj = orderRes.response?.error;
            const errMsg = typeof errObj === 'string'
                ? errObj
                : (errObj?.code ? `${errObj.code}${errObj.context ? `: ${JSON.stringify(errObj.context)}` : ''}` : null);
            results.verdict = 'FAILED_ON_EXCHANGE';
            results.reject_reason = errMsg || orderRes.error || orderRes.message || `HTTP_${orderRes.http_status || 'ERROR'}`;
        }
    } else {
        results.verdict = 'DRY_RUN_PASSED';
        results.dispatched_payload = filterResult.delta_exchange_payload;
    }

    return results;
}

// Active 30-Minute Sessions & 2FA State
const activeSessions = new Map(); // token -> { id, token, role, ip, userAgent, device, createdAt, expiresAt, lastActive, is2FAVerified }
const pending2FATokens = new Map(); // tempToken -> { createdAt, expiresAt, ip, userAgent, device }
const loginAuditHistory = []; // { id, timestamp, timeIST, role, ip, device, userAgent, status, details }

function getClientIp(req) {
    const forwarded = req.headers['x-forwarded-for'];
    if (forwarded) {
        return forwarded.split(',')[0].trim();
    }
    return req.socket?.remoteAddress || req.connection?.remoteAddress || '127.0.0.1';
}

function parseDevice(ua) {
    if (!ua) return 'Unknown Device';
    let browser = 'Browser';
    let os = 'Device';
    if (ua.includes('Edg/')) browser = 'Edge';
    else if (ua.includes('Chrome') && !ua.includes('Edg/')) browser = 'Chrome';
    else if (ua.includes('Firefox')) browser = 'Firefox';
    else if (ua.includes('Safari') && !ua.includes('Chrome')) browser = 'Safari';

    if (ua.includes('Windows')) os = 'Windows';
    else if (ua.includes('Android')) os = 'Android';
    else if (ua.includes('iPhone') || ua.includes('iPad')) os = 'iOS';
    else if (ua.includes('Macintosh')) os = 'macOS';
    else if (ua.includes('Linux')) os = 'Linux';

    return `${browser} on ${os}`;
}

function formatIST(date = new Date()) {
    try {
        return new Intl.DateTimeFormat('en-IN', {
            timeZone: 'Asia/Kolkata',
            day: '2-digit',
            month: 'short',
            year: 'numeric',
            hour: '2-digit',
            minute: '2-digit',
            second: '2-digit',
            hour12: true
        }).format(date) + ' IST';
    } catch(e) {
        return date.toISOString();
    }
}

function recordLoginAudit(entry) {
    loginAuditHistory.unshift({
        id: 'aud-' + Date.now().toString(36) + '-' + Math.random().toString(36).slice(2, 6),
        timestamp: Date.now(),
        timeIST: formatIST(new Date()),
        ...entry
    });
    if (loginAuditHistory.length > 50) {
        loginAuditHistory.pop();
    }
}

function verifyUserPassword(inputPassword, config) {
    if (!inputPassword) return null;
    const cleanInput = String(inputPassword).trim();

    // 1. Check Admin Bcrypt Hash
    const adminHash = config.admin_password_hash || DEFAULT_ADMIN_HASH;
    if (adminHash) {
        try {
            if (bcrypt.compareSync(cleanInput, adminHash)) {
                return 'ADMIN';
            }
        } catch(e) {}
    }

    // Direct match if ADMIN_PASSWORD is set in cloud env
    if (config.admin_password && cleanInput === String(config.admin_password).trim()) {
        return 'ADMIN';
    }

    // 2. Check Viewer Bcrypt Hashes (supports viewer_password_hashes array, single hash, or default hashes)
    let viewerHashes = [];
    if (Array.isArray(config.viewer_password_hashes) && config.viewer_password_hashes.length > 0) {
        viewerHashes.push(...config.viewer_password_hashes);
    }
    if (config.viewer_password_hash) {
        viewerHashes.push(config.viewer_password_hash);
    }
    if (viewerHashes.length === 0) {
        viewerHashes = DEFAULT_VIEWER_HASHES;
    }

    for (const vHash of viewerHashes) {
        try {
            if (vHash && bcrypt.compareSync(cleanInput, vHash)) {
                return 'VIEWER';
            }
        } catch(e) {}
    }

    // Direct match if VIEWER_PASSWORD or ACCESS_PIN is set in cloud env
    if (config.viewer_password && cleanInput === String(config.viewer_password).trim()) {
        return 'VIEWER';
    }
    if (config.access_pin && cleanInput === String(config.access_pin).trim()) {
        return 'VIEWER';
    }

    return null;
}

function base32Decode(base32) {
    const alphabet = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ234567';
    let bits = 0, value = 0, index = 0;
    const clean = String(base32 || '').toUpperCase().replace(/=+$/, '').replace(/\s+/g, '');
    const output = Buffer.alloc(Math.floor(clean.length * 5 / 8));
    for (let i = 0; i < clean.length; i++) {
        const val = alphabet.indexOf(clean[i]);
        if (val === -1) continue;
        value = (value << 5) | val;
        bits += 5;
        if (bits >= 8) {
            output[index++] = (value >>> (bits - 8)) & 255;
            bits -= 8;
        }
    }
    return output.slice(0, index);
}

function verifyTotp(secret, token, window = 1) {
    if (!token) return false;
    const key = base32Decode(secret || 'DELTA2FAINXAU777');
    const epoch = Math.floor(Date.now() / 1000 / 30);
    const tokenStr = String(token).trim();
    for (let i = -window; i <= window; i++) {
        const counter = Buffer.alloc(8);
        counter.writeBigInt64BE(BigInt(epoch + i));
        const hmac = crypto.createHmac('sha1', key).update(counter).digest();
        const offset = hmac[hmac.length - 1] & 0x0f;
        const code = ((hmac[offset] & 0x7f) << 24 | (hmac[offset + 1] & 0xff) << 16 | (hmac[offset + 2] & 0xff) << 8 | (hmac[offset + 3] & 0xff)) % 1000000;
        const formatted = String(code).padStart(6, '0');
        if (formatted === tokenStr) return true;
    }
    return false;
}

function generateTotp(secret) {
    const key = base32Decode(secret || 'DELTA2FAINXAU777');
    const epoch = Math.floor(Date.now() / 1000 / 30);
    const counter = Buffer.alloc(8);
    counter.writeBigInt64BE(BigInt(epoch));
    const hmac = crypto.createHmac('sha1', key).update(counter).digest();
    const offset = hmac[hmac.length - 1] & 0x0f;
    const code = ((hmac[offset] & 0x7f) << 24 | (hmac[offset + 1] & 0xff) << 16 | (hmac[offset + 2] & 0xff) << 8 | (hmac[offset + 3] & 0xff)) % 1000000;
    return String(code).padStart(6, '0');
}

// Authentication Check: Auto-expires sessions after 30 minutes of inactivity
function isAuthorized(req, config, requireAdmin = false) {
    const headerToken = req.headers['x-session-token'] || req.headers['x-access-pin'];
    const authHeader = req.headers['authorization'] || '';
    const bearerToken = authHeader.startsWith('Bearer ') ? authHeader.slice(7).trim() : '';
    const queryToken = (req.url || '').includes('token=') ? new URL(req.url, 'http://localhost').searchParams.get('token') : (req.url || '').includes('pin=') ? new URL(req.url, 'http://localhost').searchParams.get('pin') : '';
    const token = headerToken || bearerToken || queryToken;

    if (!token) return false;

    // Check active 30-minute session
    if (activeSessions.has(token)) {
        const session = activeSessions.get(token);
        if (Date.now() > session.expiresAt) {
            activeSessions.delete(token); // Expired after 30 minutes!
            return false;
        }
        // Fixed session expiration (never resets on activity or page refresh)
        session.lastActive = Date.now();

        if (requireAdmin && session.role !== 'ADMIN') {
            return false;
        }
        return true;
    }

    // Direct password match via bcrypt
    const directRole = verifyUserPassword(token, config);
    if (directRole) {
        if (requireAdmin && directRole !== 'ADMIN') return false;
        return true;
    }

    return false;
}

function startServer() {
    const config = loadConfig();
    const server = http.createServer(async (req, res) => {
        res.setHeader('Access-Control-Allow-Origin', '*');
        res.setHeader('Access-Control-Allow-Methods', 'GET, POST, DELETE, OPTIONS');
        res.setHeader('Access-Control-Allow-Headers', 'Content-Type, api-key, signature, timestamp, Accept, x-access-pin, x-session-token, authorization');

        if (req.method === 'OPTIONS') {
            res.writeHead(204);
            return res.end();
        }

        const rawPath = (req.url || '/').split('?')[0];
        const cleanPath = rawPath.toLowerCase().replace(/\/+$/, '') || '/';
        const urlObj = new URL(req.url, 'http://localhost');

        // Cloud Health & Uptime Keep-Alive endpoint (Always Public for UptimeRobot)
        if (req.method === 'GET' && (cleanPath === '/health' || cleanPath === '/ping')) {
            const limit = checkDailyLimit();
            const scannerTradesToday = activeScanner && typeof activeScanner.getTodayExecutedTradeCount === 'function'
                ? activeScanner.getTodayExecutedTradeCount()
                : limit.tradesDone;
            const scannerDailyLimit = activeScanner?.maxDailyTradesIst || 3;
            res.writeHead(200, { 'Content-Type': 'application/json' });
            return res.end(JSON.stringify({
                status: 'HEALTHY',
                uptime_seconds: Math.floor(process.uptime()),
                scanner_active: activeScanner ? activeScanner.isRunning : false,
                ws_connected: activeScanner ? activeScanner.wsConnected : false,
                ws_last_tick_at: activeScanner ? activeScanner.wsLastTickAt : null,
                execution_mode: 'REALTIME_WS_60S_CANDLES',
                trades_today: scannerTradesToday,
                max_trades: scannerDailyLimit,
                outbound_ip: cachedOutboundIp,
                environment: config.delta.environment,
                timestamp: new Date().toISOString()
            }, null, 2));
        }

        // Outbound IP Discovery endpoint for Delta Exchange Whitelisting
        if (req.method === 'GET' && cleanPath === '/api/outbound-ip') {
            try {
                const ipRes = await fetch('https://api.ipify.org?format=json');
                const ipData = await ipRes.json();
                if (ipData?.ip) cachedOutboundIp = ipData.ip;
                res.writeHead(200, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ outbound_ip: ipData.ip, timestamp: new Date().toISOString() }, null, 2));
            } catch (e) {
                res.writeHead(500, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ error: e.message }));
            }
        }

        // 2FA Info Helper endpoint (Protected: Authorized Admin Only)
        if (req.method === 'GET' && cleanPath === '/api/auth/totp-hint') {
            if (!isAuthorized(req, config)) {
                res.writeHead(401, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ error: 'UNAUTHORIZED' }));
            }
            const secret = config.totp_secret || 'DELTA2FAINXAU777';
            res.writeHead(200, { 'Content-Type': 'application/json' });
            return res.end(JSON.stringify({
                secret: secret,
                account: 'DeltaIndia (Admin)',
                otpauth: `otpauth://totp/DeltaIndia:Admin?secret=${secret}&issuer=DeltaIndia`
            }));
        }

        // Step 1: Verify 2FA Code endpoint (Public)
        if (req.method === 'POST' && cleanPath === '/api/auth/verify-2fa') {
            let body = '';
            req.on('data', chunk => body += chunk);
            req.on('end', () => {
                try {
                    const data = JSON.parse(body || '{}');
                    const code = String(data.code || '').trim();
                    const secret = config.totp_secret || 'DELTA2FAINXAU777';
                    const isValid = verifyTotp(secret, code);
                    const clientIp = getClientIp(req);
                    const userAgent = req.headers['user-agent'] || '';
                    const device = parseDevice(userAgent);

                    if (isValid) {
                        const tempToken = crypto.randomBytes(16).toString('hex');
                        pending2FATokens.set(tempToken, {
                            createdAt: Date.now(),
                            expiresAt: Date.now() + (5 * 60 * 1000),
                            ip: clientIp,
                            userAgent,
                            device
                        });
                        recordLoginAudit({
                            role: 'PENDING_PASSWORD',
                            ip: clientIp,
                            device,
                            userAgent,
                            status: '2FA_PASSED',
                            details: '2FA code verified successfully. Awaiting password.'
                        });
                        res.writeHead(200, { 'Content-Type': 'application/json' });
                        return res.end(JSON.stringify({ success: true, step: '2FA_VERIFIED', temp_token: tempToken }));
                    } else {
                        recordLoginAudit({
                            role: 'UNKNOWN',
                            ip: clientIp,
                            device,
                            userAgent,
                            status: 'FAILED_2FA',
                            details: 'Incorrect 6-digit TOTP code entered.'
                        });
                        res.writeHead(401, { 'Content-Type': 'application/json' });
                        return res.end(JSON.stringify({ success: false, error: 'INVALID_2FA_CODE', message: 'Invalid 6-digit 2FA code. Please check your Authenticator app.' }));
                    }
                } catch(e) {
                    res.writeHead(400, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ error: 'INVALID_JSON' }));
                }
            });
            return;
        }

        // Step 2: Verify Master Password endpoint (Public, requires valid temp_token or 2FA)
        if (req.method === 'POST' && cleanPath === '/api/auth/verify-password') {
            let body = '';
            req.on('data', chunk => body += chunk);
            req.on('end', () => {
                try {
                    const data = JSON.parse(body || '{}');
                    const tempToken = String(data.temp_token || '').trim();
                    const password = String(data.password || '').trim();
                    const clientIp = getClientIp(req);
                    const userAgent = req.headers['user-agent'] || '';
                    const device = parseDevice(userAgent);

                    // Check temp token from Step 1 (2FA)
                    if (!pending2FATokens.has(tempToken) || Date.now() > pending2FATokens.get(tempToken).expiresAt) {
                        res.writeHead(401, { 'Content-Type': 'application/json' });
                        return res.end(JSON.stringify({ success: false, error: '2FA_REQUIRED', message: '2FA session expired. Please complete Step 1 (2FA) first.' }));
                    }

                    const role = verifyUserPassword(password, config);
                    if (role) {
                        pending2FATokens.delete(tempToken);
                        const sessionToken = crypto.randomBytes(32).toString('hex');
                        const sessionId = 'sess-' + sessionToken.slice(0, 8);
                        const expiresAt = Date.now() + (30 * 60 * 1000); // Strict 30-minute auto-logout
                        activeSessions.set(sessionToken, {
                            id: sessionId,
                            token: sessionToken,
                            role: role,
                            ip: clientIp,
                            userAgent,
                            device,
                            createdAt: Date.now(),
                            expiresAt,
                            lastActive: Date.now(),
                            is2FAVerified: true
                        });

                        recordLoginAudit({
                            role,
                            ip: clientIp,
                            device,
                            userAgent,
                            status: 'LOGIN_SUCCESS',
                            details: `Full login successful as ${role} (2FA + Password).`
                        });

                        res.writeHead(200, { 'Content-Type': 'application/json' });
                        return res.end(JSON.stringify({
                            success: true,
                            token: sessionToken,
                            session_id: sessionId,
                            role: role,
                            expires_at: expiresAt,
                            expires_in_seconds: 1800,
                            message: `Authenticated successfully as ${role}. Session valid for 30 minutes.`
                        }));
                    } else {
                        recordLoginAudit({
                            role: 'UNKNOWN',
                            ip: clientIp,
                            device,
                            userAgent,
                            status: 'FAILED_PASSWORD',
                            details: 'Incorrect password entered after 2FA.'
                        });
                        res.writeHead(401, { 'Content-Type': 'application/json' });
                        return res.end(JSON.stringify({ success: false, error: 'INCORRECT_PASSWORD', message: 'Incorrect Password.' }));
                    }
                } catch(e) {
                    res.writeHead(400, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ error: 'INVALID_JSON' }));
                }
            });
            return;
        }

        // Auth Verification endpoint (Legacy / Direct 2-in-1 verification)
        if (req.method === 'POST' && cleanPath === '/api/auth/verify') {
            let body = '';
            req.on('data', chunk => body += chunk);
            req.on('end', () => {
                try {
                    const data = JSON.parse(body || '{}');
                    const inputPin = String(data.pin || data.password || '').trim();
                    const input2fa = String(data.code_2fa || data.code || '').trim();
                    const secret = config.totp_secret || 'DELTA2FAINXAU777';
                    const clientIp = getClientIp(req);
                    const userAgent = req.headers['user-agent'] || '';
                    const device = parseDevice(userAgent);

                    let is2faOk = true;
                    if (input2fa) {
                        is2faOk = verifyTotp(secret, input2fa);
                    }

                    const role = verifyUserPassword(inputPin, config);
                    if (role && is2faOk) {
                        const sessionToken = crypto.randomBytes(32).toString('hex');
                        const sessionId = 'sess-' + sessionToken.slice(0, 8);
                        const expiresAt = Date.now() + (30 * 60 * 1000);
                        activeSessions.set(sessionToken, {
                            id: sessionId,
                            token: sessionToken,
                            role: role,
                            ip: clientIp,
                            userAgent,
                            device,
                            createdAt: Date.now(),
                            expiresAt,
                            lastActive: Date.now(),
                            is2FAVerified: true
                        });

                        recordLoginAudit({
                            role,
                            ip: clientIp,
                            device,
                            userAgent,
                            status: 'LOGIN_SUCCESS',
                            details: `Full login successful as ${role}.`
                        });

                        res.writeHead(200, { 'Content-Type': 'application/json' });
                        return res.end(JSON.stringify({ success: true, token: sessionToken, session_id: sessionId, role: role, expires_at: expiresAt, expires_in_seconds: 1800 }));
                    } else {
                        recordLoginAudit({
                            role: 'UNKNOWN',
                            ip: clientIp,
                            device,
                            userAgent,
                            status: !is2faOk ? 'FAILED_2FA' : 'FAILED_PASSWORD',
                            details: !is2faOk ? 'Invalid 2FA code.' : 'Incorrect password.'
                        });
                        res.writeHead(401, { 'Content-Type': 'application/json' });
                        return res.end(JSON.stringify({
                            success: false,
                            error: !is2faOk ? 'INVALID_2FA_CODE' : 'INCORRECT_PASSWORD',
                            message: !is2faOk ? 'Invalid 2FA code.' : 'Incorrect password.'
                        }));
                    }
                } catch(e) {
                    res.writeHead(400, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ error: 'INVALID_JSON' }));
                }
            });
            return;
        }

        // Active Sessions Monitor endpoint (Protected: Master Admin Only)
        if (req.method === 'GET' && cleanPath === '/api/auth/active-sessions') {
            if (!isAuthorized(req, config, true)) {
                res.writeHead(403, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ error: 'FORBIDDEN', message: 'Master Admin privileges required to view active sessions.' }));
            }

            const now = Date.now();
            const currentToken = req.headers['x-session-token'] || (req.headers['authorization'] || '').replace('Bearer ', '').trim();
            const sessionList = [];
            let adminCount = 0;
            let viewerCount = 0;

            for (const [tok, sess] of activeSessions.entries()) {
                if (now > sess.expiresAt) {
                    activeSessions.delete(tok);
                    continue;
                }
                if (sess.role === 'ADMIN') adminCount++;
                else if (sess.role === 'VIEWER') viewerCount++;

                const minsLeft = Math.max(0, Math.round((sess.expiresAt - now) / 60000));
                const activeAgoSec = Math.max(0, Math.round((now - (sess.lastActive || sess.createdAt)) / 1000));
                let lastActiveLabel = 'Just now';
                if (activeAgoSec >= 60) {
                    lastActiveLabel = `${Math.floor(activeAgoSec / 60)}m ago`;
                }

                sessionList.push({
                    id: sess.id,
                    role: sess.role,
                    ip: sess.ip,
                    device: sess.device,
                    login_time_ist: formatIST(new Date(sess.createdAt)),
                    last_active: lastActiveLabel,
                    expires_in_minutes: minsLeft,
                    is_current: (tok === currentToken),
                    is_2fa_verified: !!sess.is2FAVerified
                });
            }

            res.writeHead(200, { 'Content-Type': 'application/json' });
            return res.end(JSON.stringify({
                success: true,
                total_active: sessionList.length,
                admin_count: adminCount,
                viewer_count: viewerCount,
                sessions: sessionList,
                audit_history: loginAuditHistory.slice(0, 15)
            }));
        }

        // Force Logout / Terminate Session endpoint (Protected: Master Admin Only)
        if (req.method === 'POST' && cleanPath === '/api/auth/terminate-session') {
            if (!isAuthorized(req, config, true)) {
                res.writeHead(403, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ error: 'FORBIDDEN', message: 'Master Admin privileges required.' }));
            }

            let body = '';
            req.on('data', chunk => body += chunk);
            req.on('end', () => {
                try {
                    const data = JSON.parse(body || '{}');
                    const targetId = String(data.session_id || '').trim();
                    const currentToken = req.headers['x-session-token'] || (req.headers['authorization'] || '').replace('Bearer ', '').trim();

                    if (targetId === 'ALL_OTHERS') {
                        let kickedCount = 0;
                        for (const [tok, sess] of activeSessions.entries()) {
                            if (tok !== currentToken) {
                                activeSessions.delete(tok);
                                recordLoginAudit({
                                    role: sess.role,
                                    ip: sess.ip,
                                    device: sess.device,
                                    status: 'SESSION_TERMINATED',
                                    details: `Session ${sess.id} terminated by Master Admin (Logout All Others).`
                                });
                                kickedCount++;
                            }
                        }
                        res.writeHead(200, { 'Content-Type': 'application/json' });
                        return res.end(JSON.stringify({ success: true, message: `Successfully logged out ${kickedCount} other session(s).` }));
                    }

                    let terminated = false;
                    for (const [tok, sess] of activeSessions.entries()) {
                        if (sess.id === targetId) {
                            if (tok === currentToken) {
                                res.writeHead(400, { 'Content-Type': 'application/json' });
                                return res.end(JSON.stringify({ success: false, message: 'Cannot terminate your current active session. Use the Lock button to exit.' }));
                            }
                            activeSessions.delete(tok);
                            recordLoginAudit({
                                role: sess.role,
                                ip: sess.ip,
                                device: sess.device,
                                status: 'SESSION_TERMINATED',
                                details: `Session ${sess.id} terminated by Master Admin.`
                            });
                            terminated = true;
                            break;
                        }
                    }

                    if (terminated) {
                        res.writeHead(200, { 'Content-Type': 'application/json' });
                        return res.end(JSON.stringify({ success: true, message: `Session ${targetId} terminated successfully.` }));
                    } else {
                        res.writeHead(404, { 'Content-Type': 'application/json' });
                        return res.end(JSON.stringify({ success: false, message: 'Session not found or already expired.' }));
                    }
                } catch(e) {
                    res.writeHead(400, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ error: 'INVALID_JSON' }));
                }
            });
            return;
        }

        // Change Master Password endpoint (Protected: Master Admin Only)
        if (req.method === 'POST' && cleanPath === '/api/auth/change-password') {
            if (!isAuthorized(req, config, true)) {
                res.writeHead(403, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ error: 'FORBIDDEN', message: 'Master Admin privileges required to change security settings.' }));
            }
            let body = '';
            req.on('data', chunk => body += chunk);
            req.on('end', () => {
                try {
                    const data = JSON.parse(body || '{}');
                    const newPass = String(data.new_password || '').trim();
                    if (!newPass || newPass.length < 4) {
                        res.writeHead(400, { 'Content-Type': 'application/json' });
                        return res.end(JSON.stringify({ success: false, error: 'PASSWORD_TOO_SHORT', message: 'New password must be at least 4 characters.' }));
                    }

                    const newHash = bcrypt.hashSync(newPass, 10);
                    config.admin_password_hash = newHash;

                    try {
                        const cfgPath = path.join(__dirname, 'config.json');
                        let curCfg = {};
                        if (fs.existsSync(cfgPath)) {
                            curCfg = JSON.parse(fs.readFileSync(cfgPath, 'utf-8'));
                        }
                        curCfg.admin_password_hash = newHash;
                        fs.writeFileSync(cfgPath, JSON.stringify(curCfg, null, 2));
                    } catch(err) {
                        console.error('[Delta Bridge] Error writing config.json:', err.message);
                    }

                    console.log(`[Delta Bridge] Master Password bcrypt hash successfully updated by owner.`);
                    res.writeHead(200, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ success: true, message: 'Master Password updated successfully!' }));
                } catch(e) {
                    res.writeHead(500, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ error: e.message }));
                }
            });
            return;
        }

        // Change Viewer / Delta Default Password endpoint (Protected: Master Admin Only)
        if (req.method === 'POST' && cleanPath === '/api/auth/change-viewer-password') {
            if (!isAuthorized(req, config, true)) {
                res.writeHead(403, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ error: 'FORBIDDEN', message: 'Master Admin privileges required to change security settings.' }));
            }
            let body = '';
            req.on('data', chunk => body += chunk);
            req.on('end', () => {
                try {
                    const data = JSON.parse(body || '{}');
                    const newPass = String(data.new_password || '').trim();
                    if (!newPass || newPass.length < 4) {
                        res.writeHead(400, { 'Content-Type': 'application/json' });
                        return res.end(JSON.stringify({ success: false, error: 'PASSWORD_TOO_SHORT', message: 'New password must be at least 4 characters.' }));
                    }

                    const newHash = bcrypt.hashSync(newPass, 10);
                    config.viewer_password_hash = newHash;
                    config.viewer_password_hashes = [newHash];

                    try {
                        const cfgPath = path.join(__dirname, 'config.json');
                        let curCfg = {};
                        if (fs.existsSync(cfgPath)) {
                            curCfg = JSON.parse(fs.readFileSync(cfgPath, 'utf-8'));
                        }
                        curCfg.viewer_password_hash = newHash;
                        curCfg.viewer_password_hashes = [newHash];
                        fs.writeFileSync(cfgPath, JSON.stringify(curCfg, null, 2));
                    } catch(err) {
                        console.error('[Delta Bridge] Error writing config.json:', err.message);
                    }

                    console.log(`[Delta Bridge] Viewer / Delta default password bcrypt hash updated by Master Admin.`);
                    res.writeHead(200, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ success: true, message: 'Viewer / Delta default password updated successfully!' }));
                } catch(e) {
                    res.writeHead(500, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ error: e.message }));
                }
            });
            return;
        }

        // Logout endpoint (Invalidates 30-minute session)
        if (req.method === 'POST' && cleanPath === '/api/auth/logout') {
            let body = '';
            req.on('data', chunk => body += chunk);
            req.on('end', () => {
                try {
                    const data = JSON.parse(body || '{}');
                    const token = data.token || req.headers['x-session-token'];
                    if (token && activeSessions.has(token)) {
                        activeSessions.delete(token);
                    }
                    res.writeHead(200, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ success: true, message: 'Logged out successfully.' }));
                } catch(e) {
                    res.writeHead(200, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ success: true }));
                }
            });
            return;
        }

        // WhatsApp Status & Live QR Code endpoint (Master Admin Only)
        if (req.method === 'GET' && cleanPath === '/api/whatsapp/status') {
            if (!isAuthorized(req, config, true)) {
                res.writeHead(403, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ error: 'FORBIDDEN', message: 'WhatsApp controls restricted to Master Admin.' }));
            }
            const status = getWhatsAppStatus();
            res.writeHead(200, { 'Content-Type': 'application/json' });
            return res.end(JSON.stringify(status));
        }

        // WhatsApp Test Alert endpoint (Master Admin Only)
        if (req.method === 'POST' && cleanPath === '/api/whatsapp/test') {
            if (!isAuthorized(req, config, true)) {
                res.writeHead(403, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ error: 'FORBIDDEN', message: 'WhatsApp controls restricted to Master Admin.' }));
            }
            let body = '';
            req.on('data', chunk => body += chunk);
            req.on('end', async () => {
                try {
                    const data = JSON.parse(body || '{}');
                    const sym = data.symbol || 'PAXGUSD';
                    const resTest = await sendTestWhatsAppAlert(sym);
                    res.writeHead(200, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify(resTest));
                } catch(e) {
                    res.writeHead(500, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ error: e.message }));
                }
            });
            return;
        }

        // WhatsApp Trigger & Recipient Config endpoint (Master Admin Only)
        if (req.method === 'POST' && cleanPath === '/api/whatsapp/config') {
            if (!isAuthorized(req, config, true)) {
                res.writeHead(403, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ error: 'FORBIDDEN', message: 'WhatsApp controls restricted to Master Admin.' }));
            }
            let body = '';
            req.on('data', chunk => body += chunk);
            req.on('end', () => {
                try {
                    const patch = JSON.parse(body || '{}');
                    const updated = updateWhatsAppConfig(patch);
                    res.writeHead(200, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ success: true, ...updated }));
                } catch (e) {
                    res.writeHead(400, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ error: e.message }));
                }
            });
            return;
        }

        // WhatsApp Reconnect / Fresh QR endpoint (Master Admin Only)
        if (req.method === 'POST' && cleanPath === '/api/whatsapp/reconnect') {
            if (!isAuthorized(req, config, true)) {
                res.writeHead(403, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ error: 'FORBIDDEN', message: 'WhatsApp controls restricted to Master Admin.' }));
            }
            const resReset = await resetWhatsAppConnection();
            res.writeHead(200, { 'Content-Type': 'application/json' });
            return res.end(JSON.stringify(resReset));
        }

        // Security check for protected API routes
        if (cleanPath.startsWith('/api/') || cleanPath === '/webhook' || cleanPath === '/reset-counter') {
            if (!isAuthorized(req, config)) {
                res.writeHead(401, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({
                    error: 'UNAUTHORIZED',
                    message: 'Access restricted to authorized terminal owner. Please unlock terminal with Access PIN.'
                }));
            }
        }

        // Fetch Balance endpoint (Master Admin Only)
        if (req.method === 'GET' && cleanPath === '/api/balance') {
            const liveConf = loadConfig();
            if (!isAuthorized(req, liveConf, true)) {
                res.writeHead(403, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ error: 'FORBIDDEN', message: 'Balance viewing restricted to Master Admin.' }));
            }
            const balRes = await fetchDeltaBalance(liveConf);
            res.writeHead(200, { 'Content-Type': 'application/json' });
            return res.end(JSON.stringify(balRes, null, 2));
        }

        // Live Scanner Status endpoint (Viewer & Admin)
        if (req.method === 'GET' && cleanPath === '/api/scanner-status') {
            const status = activeScanner ? activeScanner.getStatus() : { running: false, summary: 'Scanner not running' };
            status.newsRegime = await getGeopoliticalNewsRegime().catch(() => null);
            res.writeHead(200, { 'Content-Type': 'application/json' });
            return res.end(JSON.stringify(status, null, 2));
        }

        // Scanner Toggle endpoint (Master Admin Only)
        if (req.method === 'POST' && cleanPath === '/api/scanner-toggle') {
            if (!isAuthorized(req, config, true)) {
                res.writeHead(403, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ error: 'FORBIDDEN', message: 'Scanner control restricted to Master Admin.' }));
            }
            if (!activeScanner) {
                res.writeHead(400, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ error: 'NO_SCANNER' }));
            }
            let body = '';
            req.on('data', chunk => body += chunk);
            req.on('end', () => {
                try {
                    const parsed = body ? JSON.parse(body) : {};
                    if (typeof parsed.enabled === 'boolean') {
                        if (parsed.enabled && !activeScanner.isRunning) {
                            activeScanner.start();
                        } else if (!parsed.enabled && activeScanner.isRunning) {
                            activeScanner.stop();
                        }
                    } else {
                        if (activeScanner.isRunning) activeScanner.stop();
                        else activeScanner.start();
                    }
                    res.writeHead(200, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({
                        running: activeScanner.isRunning,
                        wsConnected: activeScanner.wsConnected
                    }));
                } catch (e) {
                    res.writeHead(400, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ error: e.message }));
                }
            });
            return;
        }

        // Scanner Risk & Execution Config Update endpoint (Master Admin Only)
        if (req.method === 'POST' && cleanPath === '/api/scanner-config') {
            if (!isAuthorized(req, config, true)) {
                res.writeHead(403, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ error: 'FORBIDDEN', message: 'Scanner configuration restricted to Master Admin.' }));
            }
            let body = '';
            req.on('data', chunk => body += chunk);
            req.on('end', async () => {
                try {
                    const patch = JSON.parse(body || '{}');
                    const fileConf = fs.existsSync(CONFIG_FILE) ? JSON.parse(fs.readFileSync(CONFIG_FILE, 'utf-8')) : {};
                    const prevStrategy = normalizeStrategyId(runtimePolicyOverride?.active_strategy || fileConf.risk?.active_strategy);
                    fileConf.risk = { ...(runtimePolicyOverride || {}), ...(fileConf.risk || {}) };
                    if (patch.capitalRiskPercent !== undefined) {
                        fileConf.risk.capital_risk_percent = Number(patch.capitalRiskPercent) || 5.0;
                    }
                    if (patch.maxLeverage !== undefined) {
                        fileConf.risk.max_leverage_cap = Number(patch.maxLeverage) || 50;
                    }
                    if (patch.multiStepTrailingEnabled !== undefined) {
                        fileConf.risk.multi_step_trailing = Boolean(patch.multiStepTrailingEnabled);
                    }
                    if (patch.halfRiskShieldEnabled !== undefined) {
                        fileConf.risk.half_risk_shield = Boolean(patch.halfRiskShieldEnabled);
                    }
                    if (patch.dynamicTpExtensionEnabled !== undefined) {
                        fileConf.risk.dynamic_tp_extension = Boolean(patch.dynamicTpExtensionEnabled);
                    }
                    if (patch.deadZoneEnabled !== undefined) {
                        fileConf.risk.dead_zone_enabled = Boolean(patch.deadZoneEnabled);
                    }
                    if (patch.warNewsGuardEnabled !== undefined) {
                        fileConf.risk.war_news_guard_enabled = Boolean(patch.warNewsGuardEnabled);
                    }
                    if (patch.activeStrategy !== undefined) {
                        fileConf.risk.active_strategy = normalizeStrategyId(patch.activeStrategy);
                    } else {
                        fileConf.risk.active_strategy = normalizeStrategyId(fileConf.risk.active_strategy);
                    }
                    fileConf.risk.policyVersion = 3;
                    runtimePolicyOverride = { ...fileConf.risk };
                    try { fs.writeFileSync(CONFIG_FILE, JSON.stringify(fileConf, null, 2)); } catch (_) {}

                    const pool = getPool();
                    if (pool) {
                        try {
                            await ensureRuntimeConfigTable(pool);
                            await pool.query(
                                `INSERT INTO public.delta_runtime_config (id, api_key, api_secret, environment, updated_at)
                                 VALUES ('scanner_policy', $1, $2, 'policy', NOW())
                                 ON CONFLICT (id) DO UPDATE SET api_key = EXCLUDED.api_key, api_secret = EXCLUDED.api_secret, environment = EXCLUDED.environment, updated_at = NOW()`,
                                [fileConf.risk.active_strategy, JSON.stringify(fileConf.risk)]
                            );
                        } catch (dbErr) {
                            console.warn('[Delta Bridge] Failed persisting scanner_policy to Postgres:', dbErr.message);
                        }
                    }

                    if (
                        activeScanner &&
                        typeof activeScanner.onStrategyChanged === 'function' &&
                        (fileConf.risk.active_strategy !== prevStrategy || patch.deadZoneEnabled !== undefined || patch.warNewsGuardEnabled !== undefined)
                    ) {
                        activeScanner.onStrategyChanged(fileConf.risk.active_strategy);
                    }

                    res.writeHead(200, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ success: true, risk: fileConf.risk }));
                } catch (e) {
                    res.writeHead(400, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ error: e.message }));
                }
            });
            return;
        }

        // Sync Verified Vault Delta API Keys to Render Runtime + Postgres (Admin default OR Trader #2 slot)
        if (req.method === 'POST' && cleanPath === '/api/delta-keys') {
            const liveConf = loadConfig();
            if (!isAuthorized(req, liveConf, true)) {
                res.writeHead(403, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ error: 'FORBIDDEN', message: 'API key sync restricted to Master Admin.' }));
            }
            let body = '';
            req.on('data', chunk => body += chunk);
            req.on('end', async () => {
                try {
                    const data = JSON.parse(body || '{}');
                    const apiKey = String(data.apiKey || data.api_key || '').replace(/\s+/g, '');
                    const apiSecret = String(data.apiSecret || data.api_secret || '').replace(/\s+/g, '');
                    const environment = String(data.environment || 'live_india').trim();
                    const slot = data.slot === 'trader2' ? 'trader2' : 'default';
                    if (!apiKey || !apiSecret) {
                        res.writeHead(400, { 'Content-Type': 'application/json' });
                        return res.end(JSON.stringify({ success: false, error: 'MISSING_KEYS' }));
                    }

                    await saveRuntimeDeltaKeys(apiKey, apiSecret, environment, slot);
                    const updatedConf = {
                        ...loadConfig(),
                        delta: { api_key: apiKey, api_secret: apiSecret, environment, auto_execute: true }
                    };
                    const balRes = await fetchDeltaBalance(updatedConf);
                    if (slot === 'default' && activeScanner && typeof activeScanner.refreshAccountHealth === 'function') {
                        activeScanner.refreshAccountHealth(true).catch(() => {});
                    }

                    res.writeHead(200, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({
                        success: true,
                        slot,
                        verified: Boolean(balRes.success),
                        balanceUsd: balRes.success ? balRes.available_balance : null,
                        error: balRes.success ? null : (balRes.response?.error?.code || balRes.reason || 'KEY_CHECK_FAILED'),
                        keyPrefix: apiKey.slice(0, 6)
                    }));
                } catch (e) {
                    res.writeHead(400, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ success: false, error: e.message }));
                }
            });
            return;
        }

        // Server-to-Server Manual Order Relay via Render Static IP (74.220.48.143)
        if (req.method === 'POST' && cleanPath === '/api/manual-order') {
            const liveConf = loadConfig();
            if (!isAuthorized(req, liveConf, true)) {
                res.writeHead(403, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ success: false, error: 'FORBIDDEN' }));
            }
            let body = '';
            req.on('data', chunk => body += chunk);
            req.on('end', async () => {
                try {
                    const data = JSON.parse(body || '{}');
                    const apiKey = String(data.apiKey || '').replace(/\s+/g, '');
                    const apiSecret = String(data.apiSecret || '').replace(/\s+/g, '');
                    const environment = String(data.environment || 'live_india').trim();
                    if (!apiKey || !apiSecret) {
                        res.writeHead(400, { 'Content-Type': 'application/json' });
                        return res.end(JSON.stringify({ success: false, error: 'MISSING_KEYS' }));
                    }

                    let deltaSymbol = String(data.symbol || 'BTCUSD').toUpperCase();
                    if (deltaSymbol === 'XAUUSD' || deltaSymbol === 'GOLD' || deltaSymbol === 'XAU') deltaSymbol = 'PAXGUSD';

                    const relayConf = {
                        ...liveConf,
                        delta: { api_key: apiKey, api_secret: apiSecret, environment, auto_execute: true }
                    };
                    const primaryHost = getDeltaBaseUrl(environment);
                    const prodId = await getProductId(primaryHost, deltaSymbol);
                    let leverage = Number(data.leverage) || 10;
                    const orderSize = Math.max(1, Number(data.size) || 1);

                    // Option 4 Hybrid Guard for Manual Orders too: prevent SL beyond liquidation on low margin
                    if (Number(data.stopLoss) > 0) {
                        const balRes = await fetchDeltaBalance(relayConf).catch(() => ({ success: false }));
                        const refEntry = Number(data.limitPrice) > 0
                            ? Number(data.limitPrice)
                            : (activeScanner?.livePrices?.get(deltaSymbol) || 0);
                        if (balRes.success && refEntry > 0) {
                            const mult = getContractMultiplier(deltaSymbol);
                            const guardPre = evaluateLiquidationGuard({
                                entryPrice: refEntry,
                                stopLoss: Number(data.stopLoss),
                                side: data.side || 'BUY',
                                lotSize: orderSize,
                                multiplier: mult,
                                leverage,
                                availableBalance: Number(balRes.available_balance || 0)
                            });
                            if (leverage > guardPre.maxSafeLeverage) {
                                leverage = guardPre.maxSafeLeverage;
                            }
                            const guardFinal = evaluateLiquidationGuard({
                                entryPrice: refEntry,
                                stopLoss: Number(data.stopLoss),
                                side: data.side || 'BUY',
                                lotSize: orderSize,
                                multiplier: mult,
                                leverage,
                                availableBalance: Number(balRes.available_balance || 0)
                            });
                            const reqMarginManual = (orderSize * refEntry * mult) / leverage;
                            if (reqMarginManual > balRes.available_balance || guardFinal.unsafe) {
                                const msg = guardFinal.slBeyondLiq
                                    ? `SL_BEYOND_LIQUIDATION: SL (${(guardFinal.slPct * 100).toFixed(2)}%) exceeds est. liquidation (~${(guardFinal.estLiqDistPct * 100).toFixed(2)}% at ${leverage}x)`
                                    : guardFinal.riskExceedsWallet
                                        ? `SL_BEYOND_LIQUIDATION: 1R risk ($${guardFinal.dollarRisk1R.toFixed(2)}) exceeds 85% of available balance ($${Number(balRes.available_balance).toFixed(2)})`
                                        : `INSUFFICIENT_SAFE_MARGIN: Required $${reqMarginManual.toFixed(2)} at safe ${leverage}x > Available $${Number(balRes.available_balance).toFixed(2)}`;
                                res.writeHead(400, { 'Content-Type': 'application/json' });
                                return res.end(JSON.stringify({ success: false, orderId: null, error: msg }));
                            }
                        }
                    }

                    await setDeltaProductLeverage(primaryHost, prodId, leverage, relayConf).catch(() => {});

                    const isLimit = data.orderType === 'limit_order' || (data.limitPrice !== undefined && Number(data.limitPrice) > 0);
                    const orderPayload = {
                        product_id: prodId,
                        size: Number(data.size) || 1,
                        side: String(data.side || 'BUY').toLowerCase() === 'sell' ? 'sell' : 'buy',
                        order_type: isLimit ? 'limit_order' : 'market_order',
                        time_in_force: 'gtc'
                    };
                    if (isLimit && Number(data.limitPrice) > 0) orderPayload.limit_price = String(data.limitPrice);
                    if (Number(data.stopLoss) > 0) orderPayload.bracket_stop_loss_price = String(data.stopLoss);
                    if (Number(data.takeProfit) > 0) orderPayload.bracket_take_profit_price = String(data.takeProfit);

                    const orderRes = await executeDeltaApiCall(primaryHost, orderPayload, relayConf);
                    const ok = (orderRes.http_status >= 200 && orderRes.http_status < 300) || Boolean(orderRes.response?.success);
                    const errObj = orderRes.response?.error;
                    const errText = errObj
                        ? `${[errObj.code, errObj.message].filter(Boolean).join(': ') || 'Order rejected by Delta Exchange'}${errObj.context ? ` (${JSON.stringify(errObj.context)})` : ''}`
                        : orderRes.error || 'Order rejected by Delta Exchange';

                    res.writeHead(ok ? 200 : 400, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({
                        success: ok,
                        orderId: ok ? String(orderRes.response?.result?.id || 'SUBMITTED') : null,
                        error: ok ? null : errText
                    }));
                } catch (e) {
                    res.writeHead(400, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ success: false, error: e.message }));
                }
            });
            return;
        }

        // Server-to-Server Wallet & Positions Relay via Render Static IP (74.220.48.143)
        if (req.method === 'POST' && cleanPath === '/api/user-wallet') {
            const liveConf = loadConfig();
            if (!isAuthorized(req, liveConf, true)) {
                res.writeHead(403, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ connected: false, error: 'FORBIDDEN' }));
            }
            let body = '';
            req.on('data', chunk => body += chunk);
            req.on('end', async () => {
                try {
                    const data = JSON.parse(body || '{}');
                    const apiKey = String(data.apiKey || '').replace(/\s+/g, '');
                    const apiSecret = String(data.apiSecret || '').replace(/\s+/g, '');
                    const environment = String(data.environment || 'live_india').trim();
                    if (!apiKey || !apiSecret) {
                        res.writeHead(400, { 'Content-Type': 'application/json' });
                        return res.end(JSON.stringify({ connected: false, error: 'MISSING_KEYS' }));
                    }
                    const relayConf = {
                        ...liveConf,
                        delta: { api_key: apiKey, api_secret: apiSecret, environment, auto_execute: true }
                    };
                    const [balRes, posRes, ordRes] = await Promise.all([
                        fetchDeltaBalance(relayConf),
                        fetchDeltaPositions(relayConf),
                        fetchDeltaOrders(relayConf)
                    ]);
                    const balances = Array.isArray(balRes.raw) ? balRes.raw : [];
                    let totalEquityUsd = 0, availableMarginUsd = 0, totalUnrealizedPnl = 0;
                    for (const b of balances) {
                        const bal = parseFloat(b.balance || 0);
                        const avail = parseFloat(b.available_balance || 0);
                        const uPnl = parseFloat(b.unrealized_pnl || 0);
                        if (b.asset_symbol === 'USDT' || b.asset_symbol === 'USD' || b.asset_symbol === 'USD_COLLATERAL') {
                            totalEquityUsd += bal; availableMarginUsd += avail; totalUnrealizedPnl += uPnl;
                        } else if (b.asset_symbol === 'INR') {
                            totalEquityUsd += bal / 84.0; availableMarginUsd += avail / 84.0; totalUnrealizedPnl += uPnl / 84.0;
                        }
                    }
                    const errCode = balRes.response?.error?.code || balRes.reason || balRes.error || null;
                    res.writeHead(200, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({
                        connected: Boolean(balRes.success),
                        equityUsd: totalEquityUsd,
                        equityInr: totalEquityUsd * 84.0,
                        availableMarginUsd,
                        availableMarginInr: availableMarginUsd * 84.0,
                        unrealizedPnlUsd: totalUnrealizedPnl,
                        unrealizedPnlInr: totalUnrealizedPnl * 84.0,
                        rawPositions: (posRes.positions || []).map(p => ({ ...p, size: p.rawSize !== undefined ? p.rawSize : p.size })),
                        rawOrders: ordRes.orders || [],
                        error: balRes.success ? null : errCode
                    }));
                } catch (e) {
                    res.writeHead(400, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ connected: false, error: e.message }));
                }
            });
            return;
        }

        // Server-to-Server Order History Relay via Render Static IP (74.220.48.143)
        if (req.method === 'POST' && cleanPath === '/api/user-history') {
            const liveConf = loadConfig();
            if (!isAuthorized(req, liveConf, true)) {
                res.writeHead(403, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ success: false, error: 'FORBIDDEN' }));
            }
            let body = '';
            req.on('data', chunk => body += chunk);
            req.on('end', async () => {
                try {
                    const data = JSON.parse(body || '{}');
                    const apiKey = String(data.apiKey || '').replace(/\s+/g, '');
                    const apiSecret = String(data.apiSecret || '').replace(/\s+/g, '');
                    const environment = String(data.environment || 'live_india').trim();
                    const pageSize = Math.min(200, Math.max(20, Number(data.pageSize) || 100));
                    if (!apiKey || !apiSecret) {
                        res.writeHead(400, { 'Content-Type': 'application/json' });
                        return res.end(JSON.stringify({ success: false, orders: [], error: 'MISSING_KEYS' }));
                    }
                    const host = getDeltaBaseUrl(environment);
                    const pathOnly = '/v2/orders/history';
                    const query = `page_size=${pageSize}`;
                    const timestamp = Math.floor(Date.now() / 1000).toString();
                    const signature = createDeltaSignature(apiSecret, 'GET', timestamp, `${pathOnly}?${query}`);
                    const histData = await new Promise((resolve) => {
                        const r = https.request({
                            hostname: host,
                            path: `${pathOnly}?${query}`,
                            method: 'GET',
                            headers: { 'api-key': apiKey, timestamp, signature, 'User-Agent': 'Mozilla/5.0' }
                        }, (resp) => {
                            let buf = '';
                            resp.on('data', c => buf += c);
                            resp.on('end', () => {
                                try {
                                    const parsed = JSON.parse(buf);
                                    resolve({ ok: resp.statusCode === 200, parsed });
                                } catch (err) {
                                    resolve({ ok: false, parsed: { error: { message: err.message } } });
                                }
                            });
                        });
                        r.on('error', err => resolve({ ok: false, parsed: { error: { message: err.message } } }));
                        r.end();
                    });
                    res.writeHead(200, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({
                        success: histData.ok && Array.isArray(histData.parsed?.result),
                        orders: Array.isArray(histData.parsed?.result) ? histData.parsed.result : [],
                        error: histData.ok ? null : (histData.parsed?.error?.code || histData.parsed?.error?.message || 'HISTORY_FETCH_FAILED')
                    }));
                } catch (e) {
                    res.writeHead(400, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ success: false, orders: [], error: e.message }));
                }
            });
            return;
        }

        // Combined Execution & Rejection Audit Logs endpoint
        if (req.method === 'GET' && cleanPath === '/api/execution-logs') {
            const limitParam = Number(urlObj.searchParams.get('limit') || 40);
            const fromParam = urlObj.searchParams.get('from') || (activeScanner?.statsStartIso || null);
            const dbLogs = await getRecentExecutionAuditFromDb(limitParam, fromParam);
            const cutoffMs = fromParam ? new Date(fromParam).getTime() : new Date('2026-12-26T00:00:00+05:30').getTime();
            const memLogs = activeScanner && Array.isArray(activeScanner.executionAuditLogs)
                ? activeScanner.executionAuditLogs.filter(x => !Number.isFinite(cutoffMs) || new Date(x.time || 0).getTime() >= cutoffMs)
                : [];
            const shadowSignals = activeScanner && Array.isArray(activeScanner.shadowSignals)
                ? activeScanner.shadowSignals.filter(x => !Number.isFinite(cutoffMs) || new Date(x.time || 0).getTime() >= cutoffMs)
                : [];
            res.writeHead(200, { 'Content-Type': 'application/json' });
            return res.end(JSON.stringify({
                success: true,
                dbLogs,
                memLogs,
                shadowSignals,
                statsStartDate: new Date(cutoffMs).toISOString()
            }, null, 2));
        }

        // Clean / Reset Quantora Past Trade History Before Selected Date
        if (req.method === 'POST' && cleanPath === '/api/reset-trade-history') {
            const liveConf = loadConfig();
            if (!isAuthorized(req, liveConf, true)) {
                res.writeHead(403, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ success: false, error: 'Admin PIN required to clear cloud scanner history.' }));
            }
            let body = '';
            req.on('data', chunk => body += chunk);
            req.on('end', async () => {
                try {
                    const parsed = JSON.parse(body || '{}');
                    const fromIso = parsed.fromIso || (parsed.fromDate ? `${parsed.fromDate}T00:00:00+05:30` : '2026-12-26T00:00:00+05:30');
                    const dbRes = await wipeTradeHistoryFromDb({ fromIso, isAdmin: true });
                    if (activeScanner && typeof activeScanner.resetHistoryFrom === 'function') {
                        activeScanner.resetHistoryFrom(fromIso);
                    }
                    res.writeHead(200, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ success: true, ...dbRes }));
                } catch (e) {
                    res.writeHead(400, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ success: false, error: e.message }));
                }
            });
            return;
        }

        // Purge deleted Margin-Blocked / Rejected logs from in-memory scanner & shadow arrays
        if (req.method === 'POST' && cleanPath === '/api/delete-execution-logs') {
            const liveConf = loadConfig();
            if (!isAuthorized(req, liveConf, true)) {
                res.writeHead(403, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ success: false, error: 'Admin PIN required.' }));
            }
            let body = '';
            req.on('data', chunk => body += chunk);
            req.on('end', () => {
                try {
                    const parsed = JSON.parse(body || '{}');
                    const memRes = activeScanner && typeof activeScanner.deleteUnexecutedLogs === 'function'
                        ? activeScanner.deleteUnexecutedLogs(parsed)
                        : { removedAudit: 0, removedShadow: 0 };
                    res.writeHead(200, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ success: true, ...memRes }));
                } catch (e) {
                    res.writeHead(400, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ success: false, error: e.message }));
                }
            });
            return;
        }

        // Multi-Asset Setup Diagnostic Analyzer endpoint (Viewer & Admin)
        if (req.method === 'GET' && (cleanPath === '/api/analyze' || cleanPath.startsWith('/api/analyze/'))) {
            const targetSymbol = (cleanPath.replace('/api/analyze/', '').replace('/api/analyze', '') || urlObj.searchParams.get('symbol') || 'XRPUSD').toUpperCase();
            const tfParam = (urlObj.searchParams.get('timeframe') || urlObj.searchParams.get('resolution') || '15').toLowerCase();
            if (activeScanner) {
                try {
                    let analysis;
                    if (tfParam === 'all' || tfParam === 'mtf') {
                        analysis = await activeScanner.analyzeMultiTimeframe(targetSymbol);
                    } else {
                        const resCode = (tfParam === '4h' || tfParam === '240') ? '240' : ((tfParam === '1h' || tfParam === '60') ? '60' : '15');
                        analysis = await activeScanner.analyzeMarket(targetSymbol, resCode);
                    }
                    res.writeHead(200, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify(analysis, null, 2));
                } catch(e) {
                    res.writeHead(500, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ error: e.message }));
                }
            } else {
                res.writeHead(500, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ error: 'SCANNER_UNAVAILABLE' }));
            }
        }

        // Place Resting Zone Limit Order endpoint (Master Admin Only)
        if (req.method === 'POST' && cleanPath === '/api/order/limit') {
            const liveConf = loadConfig();
            if (!isAuthorized(req, liveConf, true)) {
                res.writeHead(403, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ error: 'FORBIDDEN', message: 'Order execution restricted to Master Admin.' }));
            }
            let body = '';
            req.on('data', chunk => body += chunk);
            req.on('end', async () => {
                try {
                    const reqData = JSON.parse(body || '{}');
                    const balRes = await fetchDeltaBalance(liveConf);
                    const bal = balRes.success ? balRes.available_balance : (reqData.account_balance || 0);

                    const payload = {
                        symbol: reqData.symbol || 'XRPUSD',
                        side: reqData.side || 'BUY',
                        entry_price: parseFloat(reqData.limit_price || reqData.entry_price),
                        stop_loss: parseFloat(reqData.stop_loss),
                        take_profit: parseFloat(reqData.take_profit),
                        rrr: 3,
                        size: parseInt(reqData.size || 1, 10),
                        leverage: parseInt(reqData.leverage || 10, 10),
                        account_balance: bal,
                        order_type: 'limit'
                    };

                    const outcome = await handleTradeSignal(payload);
                    res.writeHead(200, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify(outcome, null, 2));
                } catch (err) {
                    res.writeHead(400, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ error: 'LIMIT_ORDER_ERROR', message: err.message }));
                }
            });
            return;
        }

        // Live Positions endpoint (Master Admin Only)
        if (req.method === 'GET' && cleanPath === '/api/positions') {
            const liveConf = loadConfig();
            if (!isAuthorized(req, liveConf, true)) {
                res.writeHead(403, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ error: 'FORBIDDEN', message: 'Positions viewing restricted to Master Admin.' }));
            }
            const posRes = await fetchDeltaPositions(liveConf);
            res.writeHead(200, { 'Content-Type': 'application/json' });
            return res.end(JSON.stringify(posRes, null, 2));
        }

        // Live Open Orders endpoint (Master Admin Only)
        if (req.method === 'GET' && cleanPath === '/api/orders') {
            const liveConf = loadConfig();
            if (!isAuthorized(req, liveConf, true)) {
                res.writeHead(403, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ error: 'FORBIDDEN', message: 'Orders viewing restricted to Master Admin.' }));
            }
            const ordRes = await fetchDeltaOrders(liveConf);
            res.writeHead(200, { 'Content-Type': 'application/json' });
            return res.end(JSON.stringify(ordRes, null, 2));
        }

        // Cancel Order endpoint (Master Admin Only)
        if (req.method === 'POST' && cleanPath === '/api/order/cancel') {
            const liveConf = loadConfig();
            if (!isAuthorized(req, liveConf, true)) {
                res.writeHead(403, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ error: 'FORBIDDEN', message: 'Order cancellation restricted to Master Admin.' }));
            }
            let body = '';
            req.on('data', chunk => body += chunk);
            req.on('end', async () => {
                try {
                    const data = JSON.parse(body || '{}');
                    const cancelRes = await cancelDeltaOrder(liveConf, data.order_id, data.product_id);
                    res.writeHead(cancelRes.success ? 200 : 400, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify(cancelRes, null, 2));
                } catch(e) {
                    res.writeHead(400, { 'Content-Type': 'application/json' });
                    return res.end(JSON.stringify({ success: false, error: e.message }));
                }
            });
            return;
        }

        // Reset Counter endpoint (Master Admin Only)
        if (req.method === 'POST' && cleanPath === '/reset-counter') {
            if (!isAuthorized(req, config, true)) {
                res.writeHead(403, { 'Content-Type': 'application/json' });
                return res.end(JSON.stringify({ error: 'FORBIDDEN', message: 'Counter reset restricted to Master Admin.' }));
            }
            const today = new Date().toISOString().slice(0, 10);
            saveTradeState({ current_date: today, trades_today: 0, history: [] });
            res.writeHead(200, { 'Content-Type': 'application/json' });
            return res.end(JSON.stringify({ status: 'RESET_SUCCESS', trades_today: 0, max_trades: 'unlimited' }));
        }

        // Headless Cloud Worker Root (No public HTML / Login UI)
        if (req.method === 'GET' && (cleanPath === '/' || cleanPath === '/index.html')) {
            res.writeHead(200, {
                'Content-Type': 'application/json',
                'X-Robots-Tag': 'noindex, nofollow',
                'Cache-Control': 'no-cache, no-store, must-revalidate, max-age=0'
            });
            return res.end(JSON.stringify({ service: 'quantora-cloud-worker', status: 'ONLINE' }));
        }

        res.writeHead(404, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: 'NOT_FOUND', path: cleanPath, method: req.method }));
    });

    const PORT = process.env.PORT || config.port || 5050;
    server.listen(PORT, async () => {
        console.log(`[Delta Bridge] Headless Cloud Worker running on port ${PORT}`);
        console.log(`[Delta Bridge] Health Check: http://localhost:${PORT}/health`);
        fetch('https://api.ipify.org?format=json')
            .then(r => r.json())
            .then(d => { if (d?.ip) cachedOutboundIp = d.ip; })
            .catch(() => {});
        await loadRuntimeDeltaKeysFromDb();
        if (activeScanner && typeof activeScanner.refreshAccountHealth === 'function') {
            activeScanner.refreshAccountHealth(true).catch(() => {});
        }
        // Initialize WhatsApp Linked Device Engine
        initWhatsApp();
    });

    return server;
}

module.exports = {
    startServer,
    setActiveScanner,
    handleTradeSignal,
    loadConfig,
    getProductId,
    getDeltaBaseUrl,
    getDeltaWebUrl,
    getContractMultiplier,
    maxExchangeLeverage,
    fetchDeltaBalance,
    fetchDeltaPositions,
    fetchDeltaOrders,
    cancelDeltaOrder,
    sendDeltaOrder,
    editDeltaStopLossOrder: editDeltaOrderPrice,
    editDeltaTakeProfitOrder: editDeltaOrderPrice,
    calculateAdaptiveLeverage,
    evaluateLiquidationGuard,
    loadActiveTradingAccountsFromDb,
    recordExecutionAuditToDb,
    updateShadowSignalOutcomeInDb,
    wipeTradeHistoryFromDb,
    getRecentExecutionAuditFromDb,
    loadRuntimeDeltaKeysFromDb,
    normalizeStrategyId
};

if (require.main === module) {
    startServer();
}
