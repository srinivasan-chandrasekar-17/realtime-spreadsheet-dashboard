import 'dotenv/config';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { ES_INDEX_NAME, EsHttpClient } from '../apps/api/src/search/es-client.js';

async function main() {
  const es = new EsHttpClient();
  const mappingPath = resolve('infra/elasticsearch/sheet-rows-mapping.json');
  const mapping = JSON.parse(readFileSync(mappingPath, 'utf-8'));

  const exists = await es.indexExists(ES_INDEX_NAME);
  if (exists) {
    console.log(`Index "${ES_INDEX_NAME}" already exists — skipping creation.`);
    return;
  }

  console.log(`Creating Elasticsearch index "${ES_INDEX_NAME}" with Typed Slot Pooling (dynamic: false)...`);
  await es.request(`/${ES_INDEX_NAME}`, {
    method: 'PUT',
    body: mapping,
  });

  const info = await es.request<Record<string, unknown>>(`/${ES_INDEX_NAME}/_mapping`);
  const propCount = Object.keys(
    ((info[ES_INDEX_NAME] as { mappings: { properties: Record<string, unknown> } })
      .mappings.properties)
  ).length;
  console.log(`Created "${ES_INDEX_NAME}" with ${propCount} fixed typed fields (dynamic: false).`);
}

main().catch((err) => {
  console.error('Failed to init ES index:', err);
  process.exit(1);
});
