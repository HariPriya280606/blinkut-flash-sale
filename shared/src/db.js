const { Pool } = require('pg');
const { envString, envInt, envBool } = require('./config');

function shouldUseSsl(connectionString = '') {
  if (process.env.PG_SSL !== undefined && process.env.PG_SSL !== '') {
    return envBool('PG_SSL', false);
  }
  const lower = String(connectionString).toLowerCase();
  return lower.includes('sslmode=require') || lower.includes('neon.tech');
}

function createPool(options = {}) {
  const connectionString = envString('DATABASE_URL');
  const poolConfig = connectionString
    ? { connectionString }
    : {
        host: envString('PGHOST', 'localhost'),
        port: envInt('PGPORT', 5432),
        user: envString('PGUSER', 'blinkut'),
        password: envString('PGPASSWORD', 'blinkut_pass'),
        database: envString('PGDATABASE', 'blinkut'),
      };

  const ssl = shouldUseSsl(connectionString)
    ? { rejectUnauthorized: false }
    : undefined;

  const pool = new Pool({
    ...poolConfig,
    ...(ssl ? { ssl } : {}),
    max: options.max || envInt('PG_POOL_MAX', 20),
    idleTimeoutMillis: 30000,
    connectionTimeoutMillis: envInt('PG_CONNECTION_TIMEOUT_MS', 10000),
    ...options,
  });

  return pool;
}

async function withTransaction(pool, fn, { isolationLevel } = {}) {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    if (isolationLevel) {
      await client.query(`SET TRANSACTION ISOLATION LEVEL ${isolationLevel}`);
    }
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    try {
      await client.query('ROLLBACK');
    } catch {
      // ignore rollback error when connection already dropped
    }
    throw err;
  } finally {
    client.release();
  }
}

async function checkDatabase(pool) {
  await pool.query('SELECT 1');
  return true;
}

module.exports = {
  createPool,
  withTransaction,
  checkDatabase,
  shouldUseSsl,
};
