import 'dotenv/config';
import { Pool } from 'pg';

const DEFAULT_DATABASE_URL =
  'postgres://sheetadmin:sheetpass@localhost:5433/spreadsheet_db';

/**
 * Shared PostgreSQL 16 connection pool.
 * Tuned for local 16 GB MacBook Pro (max=20 leaves headroom for worker pools within max_connections=100).
 */
export const pgPool = new Pool({
  connectionString: process.env.DATABASE_URL ?? DEFAULT_DATABASE_URL,
  max: 20,
  idleTimeoutMillis: 30_000,
  connectionTimeoutMillis: 5_000,
});
