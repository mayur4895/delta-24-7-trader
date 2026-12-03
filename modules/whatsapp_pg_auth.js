/**
 * PostgreSQL-backed Baileys Auth State for 24/7 Cloud Persistence
 * Stores WhatsApp Linked Device credentials in Supabase PostgreSQL so
 * Render container restarts, deploys, and sleeps never lose WhatsApp login.
 */

const { Pool } = require('pg');
const { initAuthCreds, BufferJSON, proto } = require('@whiskeysockets/baileys');

let sharedPool = null;

function getDbConnectionString() {
    return (process.env.DIRECT_URL || process.env.DATABASE_URL || '').trim();
}

function getPool() {
    const connStr = getDbConnectionString();
    if (!connStr) return null;
    if (sharedPool) return sharedPool;

    const isLocal = connStr.includes('localhost') || connStr.includes('127.0.0.1');
    sharedPool = new Pool({
        connectionString: connStr,
        max: 4,
        idleTimeoutMillis: 30000,
        connectionTimeoutMillis: 15000,
        ...(isLocal ? {} : { ssl: { rejectUnauthorized: false } }),
    });

    sharedPool.on('error', (err) => {
        console.warn('[WhatsApp PG Auth] Pool background error:', err.message);
    });

    return sharedPool;
}

async function ensureAuthTable(pool) {
    await pool.query(`
        CREATE TABLE IF NOT EXISTS public.whatsapp_auth_state (
            id TEXT PRIMARY KEY,
            data TEXT NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
    `);
}

async function usePostgresAuthState(sessionId = 'default') {
    const pool = getPool();
    if (!pool) {
        throw new Error('DATABASE_URL or DIRECT_URL is not configured');
    }

    await ensureAuthTable(pool);

    const prefix = `${sessionId}:`;
    const cache = new Map();
    const keyLocks = new Map();

    // Warm up cache in one query so Signal key lookups are instantaneous
    const initialRows = await pool.query(
        'SELECT id, data FROM public.whatsapp_auth_state WHERE id LIKE $1',
        [`${prefix}%`]
    );
    for (const row of initialRows.rows) {
        try {
            cache.set(row.id, JSON.parse(row.data, BufferJSON.reviver));
        } catch (err) {
            console.warn(`[WhatsApp PG Auth] Corrupt JSON ignored for ${row.id}:`, err.message);
        }
    }

    const withLock = (key, fn) => {
        const prev = keyLocks.get(key) || Promise.resolve();
        const next = prev.then(fn, fn).finally(() => {
            if (keyLocks.get(key) === next) {
                keyLocks.delete(key);
            }
        });
        keyLocks.set(key, next);
        return next;
    };

    const fullId = (file) => `${prefix}${file}`;

    const writeData = (data, file) => {
        const id = fullId(file);
        cache.set(id, data);
        const serialized = JSON.stringify(data, BufferJSON.replacer);
        return withLock(id, async () => {
            await pool.query(
                `INSERT INTO public.whatsapp_auth_state (id, data, updated_at)
                 VALUES ($1, $2, NOW())
                 ON CONFLICT (id) DO UPDATE SET data = EXCLUDED.data, updated_at = NOW()`,
                [id, serialized]
            );
        });
    };

    const readData = async (file) => {
        const id = fullId(file);
        if (cache.has(id)) {
            return cache.get(id);
        }
        try {
            const res = await pool.query(
                'SELECT data FROM public.whatsapp_auth_state WHERE id = $1',
                [id]
            );
            if (!res.rows.length) return null;
            const parsed = JSON.parse(res.rows[0].data, BufferJSON.reviver);
            cache.set(id, parsed);
            return parsed;
        } catch (err) {
            console.warn(`[WhatsApp PG Auth] Read warning for ${id}:`, err.message);
            return null;
        }
    };

    const removeData = (file) => {
        const id = fullId(file);
        cache.delete(id);
        return withLock(id, async () => {
            await pool.query('DELETE FROM public.whatsapp_auth_state WHERE id = $1', [id]);
        });
    };

    const clearAll = async () => {
        cache.clear();
        await pool.query('DELETE FROM public.whatsapp_auth_state WHERE id LIKE $1', [`${prefix}%`]);
    };

    const creds = (await readData('creds.json')) || initAuthCreds();

    return {
        state: {
            creds,
            keys: {
                get: async (type, ids) => {
                    const data = {};
                    await Promise.all(
                        ids.map(async (id) => {
                            let value = await readData(`${type}-${id}.json`);
                            if (type === 'app-state-sync-key' && value) {
                                value = proto.Message.AppStateSyncKeyData.fromObject(value);
                            }
                            data[id] = value;
                        })
                    );
                    return data;
                },
                set: async (data) => {
                    const tasks = [];
                    for (const category in data) {
                        for (const id in data[category]) {
                            const value = data[category][id];
                            const file = `${category}-${id}.json`;
                            tasks.push(value ? writeData(value, file) : removeData(file));
                        }
                    }
                    await Promise.all(tasks);
                },
            },
        },
        saveCreds: async () => {
            return writeData(creds, 'creds.json');
        },
        clearAll,
    };
}

module.exports = {
    usePostgresAuthState,
    getPool,
    hasPostgresAuthConfig: () => Boolean(getDbConnectionString()),
};
