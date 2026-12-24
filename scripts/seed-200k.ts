import 'dotenv/config';
import { randomUUID } from 'node:crypto';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { Pool } from 'pg';
import { from as copyFrom } from 'pg-copy-streams';
import { initialRank } from '../packages/shared/src/lexorank.js';

const DATABASE_URL =
  process.env.DATABASE_URL ??
  'postgres://sheetadmin:sheetpass@localhost:5433/spreadsheet_db';

const TOTAL_ROWS = Number(process.env.SEED_ROWS ?? 200_000);
// ~25,000 unique B2B companies across 200,000 contacts (~8 contacts/company -> sets up Edge Case #4 Redis dedup!)
const UNIQUE_COMPANIES = 25_000;
const BUCKET_SIZE = 1_000; // 200 buckets (0..199)

const INDUSTRIES = [
  'Cloud Software',
  'FinTech',
  'Cybersecurity',
  'Data Infrastructure',
  'Healthcare Tech',
  'Biotechnology',
  'Supply Chain',
  'Retail Tech',
  'Clean Energy',
  'Sales Intelligence',
  'Robotics',
  'DevTools',
];

const COUNTRIES = [
  'United States',
  'United Kingdom',
  'Germany',
  'Canada',
  'India',
  'Ireland',
  'France',
  'Sweden',
  'Japan',
  'Australia',
];

const FIRST_NAMES = [
  'Sarah', 'Marcus', 'Priya', 'David', 'Elena', 'Lukas', 'Freja', 'Carlos',
  'Hannah', 'Kevin', 'Rachel', 'Oliver', 'Amara', 'Noah', 'Stefan', 'Clara',
  'Liam', 'Maya', 'Jordan', 'Kenji', 'Yuki', 'Aisha', 'Daniel', 'Sofia', 'Arjun',
];

const LAST_NAMES = [
  'Jenkins', 'Vance', 'Nair', 'Chen', 'Rostova', 'Lindqvist', 'Holm', 'Mendez',
  'Brooks', 'Park', 'Kim', 'Grant', 'Okafor', 'Patel', 'Weber', 'Fischer',
  'OConnor', 'Lin', 'Taylor', 'Sato', 'Tanaka', 'AlMansoor', 'Foster', 'Rossi', 'Mehta',
];

const TITLES = [
  'VP of Engineering',
  'CTO',
  'Director of DevOps',
  'Chief Revenue Officer',
  'Head of Data Platform',
  'CISO',
  'VP of Product',
  'Staff Data Engineer',
  'VP of Sales',
  'Principal Architect',
  'VP of Finance',
  'VP of Growth',
];

const COMPANY_PREFIXES = [
  'Acme', 'StripeFlow', 'Nordic', 'Vertex', 'Helios', 'Quantum', 'Alpen',
  'Cobalt', 'Pacific', 'Meridian', 'Vanguard', 'Atlas', 'Nimbus', 'Apex',
  'Stratos', 'Pulse', 'Vector', 'Kinetix', 'Aether', 'Orion',
];

const COMPANY_SUFFIXES = [
  'Cloud', 'Systems', 'Labs', 'AI', 'Cyber', 'Data', 'Payments',
  'Robotics', 'Tech', 'Analytics', 'Grid', 'Networks', 'Platforms', 'Ops',
];

/**
 * Generates deterministic ZoomInfo-like B2B rows as Postgres COPY text lines.
 * WHY COPY FROM STDIN instead of batched INSERTs?
 * COPY bypasses per-statement SQL parsing & planning and streams straight into heap pages,
 * ingesting 200,000 JSONB rows in ~3-6 seconds on a local M1 Pro.
 */
function* generateCopyLines(sheetId: string, totalRows: number): Generator<string> {
  const emptyStates = '{}';

  for (let i = 0; i < totalRows; i++) {
    const companyIdx = i % UNIQUE_COMPANIES;
    const ziCompanyId = `ZI-${String(100001 + companyIdx)}`;

    const prefix = COMPANY_PREFIXES[companyIdx % COMPANY_PREFIXES.length];
    const suffix =
      COMPANY_SUFFIXES[Math.floor(companyIdx / COMPANY_PREFIXES.length) % COMPANY_SUFFIXES.length];
    const companyName = `${prefix} ${suffix} ${Math.floor(companyIdx / 280) + 1}`;
    const domain = `${prefix.toLowerCase()}${suffix.toLowerCase()}${companyIdx}.io`;

    const first = FIRST_NAMES[i % FIRST_NAMES.length];
    const last = LAST_NAMES[Math.floor(i / FIRST_NAMES.length) % LAST_NAMES.length];
    const contactName = `${first} ${last}`;
    const jobTitle = TITLES[i % TITLES.length];
    const email = `${first.toLowerCase()}.${last.toLowerCase()}.${i}@${domain}`;
    const industry = INDUSTRIES[companyIdx % INDUSTRIES.length];
    const country = COUNTRIES[companyIdx % COUNTRIES.length];

    // ~2% of contacts are DNC / GDPR opt-out (Edge Case #9: RESTRICTED, 0 credits)
    const dncFlag = i % 50 === 0;
    const bucketId = Math.floor(i / BUCKET_SIZE);
    const rowId = randomUUID();

    // Immutable column keys c1..c9 match sheet_columns definitions below
    const cells = JSON.stringify({
      c1: ziCompanyId,
      c2: companyName,
      c3: domain,
      c4: contactName,
      c5: jobTitle,
      c6: email,
      c7: industry,
      c8: country,
      c9: dncFlag,
    });

    // Tab-separated Postgres COPY TEXT format
    yield `${sheetId}\t${rowId}\t${i}\t${bucketId}\t${cells}\t${emptyStates}\t${dncFlag ? 't' : 'f'}\t1\n`;
  }
}

async function main() {
  const pool = new Pool({ connectionString: DATABASE_URL });
  const client = await pool.connect();

  try {
    console.log(`Seeding ${TOTAL_ROWS.toLocaleString()} ZoomInfo B2B rows (${UNIQUE_COMPANIES.toLocaleString()} unique companies)...`);
    const totalStart = performance.now();

    // Create a fresh B2B sheet
    const sheetRes = await client.query(
      `INSERT INTO sheets (tenant_id, name, row_count, next_col_seq, version)
       VALUES ($1, $2, $3, 10, 1)
       RETURNING sheet_id`,
      ['tenant-acme', `B2B Enterprise Prospects (${TOTAL_ROWS.toLocaleString()} rows)`, TOTAL_ROWS]
    );
    const sheetId: string = sheetRes.rows[0].sheet_id;

    // Seed base columns c1..c9 with LexoRank positions and pre-assigned ES typed slots (used in Step 3)
    const baseColumns = [
      { id: 'c1', name: 'ZI Company ID', type: 'string', slot: 's_01' },
      { id: 'c2', name: 'Company Name', type: 'string', slot: 's_02' },
      { id: 'c3', name: 'Domain', type: 'string', slot: 's_03' },
      { id: 'c4', name: 'Contact Name', type: 'string', slot: 's_04' },
      { id: 'c5', name: 'Job Title', type: 'string', slot: 's_05' },
      { id: 'c6', name: 'Work Email', type: 'string', slot: 's_06' },
      { id: 'c7', name: 'Industry', type: 'string', slot: 's_07' },
      { id: 'c8', name: 'Country', type: 'string', slot: 's_08' },
      { id: 'c9', name: 'DNC / GDPR Opt-Out', type: 'boolean', slot: 'b_01' },
    ];

    for (let idx = 0; idx < baseColumns.length; idx++) {
      const col = baseColumns[idx];
      await client.query(
        `INSERT INTO sheet_columns (sheet_id, column_id, display_name, data_type, position, es_slot)
         VALUES ($1, $2, $3, $4, $5, $6)`,
        [sheetId, col.id, col.name, col.type, initialRank(idx), col.slot]
      );
    }

    // Stream 200,000 rows directly into partitioned sheet_rows via PostgreSQL COPY
    const copyStart = performance.now();
    const copyStream = client.query(
      copyFrom(
        `COPY sheet_rows (sheet_id, row_id, row_index, bucket_id, cells, cell_states, dnc_flag, version) FROM STDIN`
      )
    );
    const sourceStream = Readable.from(generateCopyLines(sheetId, TOTAL_ROWS));
    await pipeline(sourceStream, copyStream);

    const copySec = (performance.now() - copyStart) / 1000;
    const totalSec = (performance.now() - totalStart) / 1000;
    const rowsPerSec = Math.round(TOTAL_ROWS / copySec);

    // Quick verification query: viewport slice at row 110,000 (simulating Step 8 scroll jump!)
    const vpStart = performance.now();
    const vpRes = await client.query(
      `SELECT row_index, bucket_id, cells->>'c1' AS zi_id, cells->>'c2' AS company, dnc_flag
       FROM sheet_rows
       WHERE sheet_id = $1 AND row_index BETWEEN 110000 AND 110199
       ORDER BY row_index ASC`,
      [sheetId]
    );
    const vpMs = (performance.now() - vpStart).toFixed(2);

    console.log('');
    console.log('=== Step 2 Seed Benchmark Results ===');
    console.log(`Sheet ID:           ${sheetId}`);
    console.log(`Rows Inserted:      ${TOTAL_ROWS.toLocaleString()}`);
    console.log(`Unique Companies:   ${UNIQUE_COMPANIES.toLocaleString()} (~${TOTAL_ROWS / UNIQUE_COMPANIES}x dedup ratio)`);
    console.log(`COPY Duration:      ${copySec.toFixed(2)} s (${rowsPerSec.toLocaleString()} rows/sec)`);
    console.log(`Total Duration:     ${totalSec.toFixed(2)} s`);
    console.log(`Viewport 110k-110.2k (${vpRes.rows.length} rows): ${vpMs} ms`);
    console.log('Sample row #110000:', vpRes.rows[0]);
  } finally {
    client.release();
    await pool.end();
  }
}

main().catch((err) => {
  console.error('Seed failed:', err);
  process.exit(1);
});
