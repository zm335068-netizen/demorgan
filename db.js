const mysql = require('mysql2/promise');

let pool = null;
let isConnecting = false;
let connectionPromise = null;

const DB_CONFIG = {
    host: '127.0.0.1',
    user: 'root',
    password: 'garasasat56AS',
    database: 'ragemp_rp',
    waitForConnections: true,
    connectionLimit: 10,
    connectTimeout: 10000,
    queueLimit: 0,
    enableKeepAlive: true,
    keepAliveInitialDelay: 30000,
};

/**
 * Создаёт пул соединений с обработкой ошибок
 */
function createPool() {
    const p = mysql.createPool(DB_CONFIG);

    p.on('error', (err) => {
        console.error('[DB] Pool error:', err.code, err.message);
        if (err.code === 'PROTOCOL_CONNECTION_LOST' ||
            err.code === 'ECONNRESET' ||
            err.code === 'ETIMEDOUT' ||
            err.code === 'PROTOCOL_ENQUEUE_AFTER_FATAL_ERROR') {
            console.log('[DB] Connection lost, will reconnect on next query...');
            pool = null;
        }
    });

    return p;
}

/**
 * Получает пул, создаёт при необходимости с retry логикой
 */
async function getPool() {
    if (pool) return pool;

    if (isConnecting && connectionPromise) {
        return connectionPromise;
    }

    isConnecting = true;
    connectionPromise = (async () => {
        let attempts = 0;
        const maxAttempts = 5;
        const baseDelay = 2000;

        while (attempts < maxAttempts) {
            try {
                attempts++;
                console.log(`[DB] Подключение к MySQL (попытка ${attempts}/${maxAttempts})...`);

                const p = createPool();

                // Проверяем соединение
                const conn = await p.getConnection();
                console.log('[DB] База данных MySQL успешно подключена!');
                conn.release();

                pool = p;
                return pool;
            } catch (err) {
                console.error(`[DB] Ошибка подключения (попытка ${attempts}):`, err.message);

                if (attempts >= maxAttempts) {
                    console.error('[DB] Превышено максимальное количество попыток подключения');
                    throw err;
                }

                const delay = baseDelay * Math.pow(1.5, attempts - 1); // экспоненциальная задержка
                console.log(`[DB] Повторная попытка через ${delay}мс...`);
                await new Promise(r => setTimeout(r, delay));
            }
        }
    })();

    try {
        return await connectionPromise;
    } finally {
        isConnecting = false;
        connectionPromise = null;
    }
}

/**
 * Обёртка для выполнения запросов с авто-переподключением
 */
async function query(sql, params) {
    const p = await getPool();

    let attempts = 0;
    const maxAttempts = 3;

    while (attempts < maxAttempts) {
        try {
            return await p.query(sql, params);
        } catch (err) {
            attempts++;

            // Если ошибка соединения - сбрасываем пул и пробуем снова
            if (err.code === 'PROTOCOL_CONNECTION_LOST' ||
                err.code === 'ECONNRESET' ||
                err.code === 'ETIMEDOUT' ||
                err.code === 'PROTOCOL_ENQUEUE_AFTER_FATAL_ERROR' ||
                err.code === 'ER_SERVER_GONE_ERROR' ||
                err.code === 'ER_SERVER_SHUTDOWN') {

                console.warn(`[DB] Query failed (attempt ${attempts}): ${err.code}, reconnecting...`);
                pool = null;

                if (attempts < maxAttempts) {
                    await new Promise(r => setTimeout(r, 1000 * attempts));
                    continue;
                }
            }

            throw err;
        }
    }
}

/**
 * Получение соединения для транзакций
 */
async function getConnection() {
    const p = await getPool();
    return p.getConnection();
}

/**
 * Выполнение транзакции
 */
async function transaction(callback) {
    const conn = await getConnection();
    try {
        await conn.beginTransaction();
        const result = await callback(conn);
        await conn.commit();
        return result;
    } catch (err) {
        await conn.rollback();
        throw err;
    } finally {
        conn.release();
    }
}

// Инициализация при загрузке модуля
getPool().catch(err => {
    console.error('[DB] Initial connection failed:', err.message);
});

module.exports = {
    query,
    getConnection,
    transaction,
    getPool
};