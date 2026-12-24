import 'dotenv/config';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { Pool } from 'pg';

const DATABASE_URL =
  process.env.DATABASE_URL ??
  'postgres://sheetadmin:sheetpass@localhost:5433/spreadsheet_db';

async function main() {
  const pool = new Pool({ connectionString: DATABASE_URL });
  const sqlPath = resolve('infra/postgres/migrations/001_init_schema.sql');
  const sql = readFileSync(sqlPath, 'utf-8');

  console.log(`Running migration: ${sqlPath}`);
  const start = performance.now();
  await pool.query(sql);
  const elapsedMs = Math.round(performance.now() - start);

  // Verify 16 hash partitions were created
  const { rows } = await pool.query(`
    SELECT count(*)::int AS partition_count
    FROM pg_inherits
    WHERE inhparent = 'sheet_rows'::regclass
  `);

  console.log(
    `Migration complete in ${elapsedMs} ms. sheet_rows partitions: ${rows[0].partition_count}`
  );
  await pool.end();
}

main().catch((err) => {
  console.error('Migration failed:', err);
  process.exit(1);
});
