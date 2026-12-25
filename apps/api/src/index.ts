import 'dotenv/config';
import cors from '@fastify/cors';
import websocket from '@fastify/websocket';
import Fastify from 'fastify';
import { Redis } from 'ioredis';
import { DashboardService } from './analytics/dashboard.service.js';
import { pgPool } from './db/pool.js';
import { ApiEnrichProducer } from './kafka/api-enrich-producer.js';
import { SheetReadRepo } from './repositories/sheet-read.repo.js';
import { SheetWriteRepo } from './repositories/sheet-write.repo.js';
import { registerRoutes } from './routes/sheets.routes.js';
import { EsHttpClient } from './search/es-client.js';
import { WsGateway } from './ws/ws-gateway.js';

const DEFAULT_REDIS_URL = 'redis://localhost:6379';
const API_PORT = Number(process.env.API_PORT ?? 3001);

export async function buildApiServer() {
  const app = Fastify({ logger: false });
  await app.register(cors, { origin: true });
  await app.register(websocket);

  const redisUrl = process.env.REDIS_URL ?? DEFAULT_REDIS_URL;
  const redis = new Redis(redisUrl);
  // Dedicated subscriber connection (Redis disallows normal commands once in PSUBSCRIBE mode)
  const redisSub = new Redis(redisUrl);

  const readRepo = new SheetReadRepo(pgPool);
  const writeRepo = new SheetWriteRepo(pgPool);
  const es = new EsHttpClient();
  const dashboard = new DashboardService(redis, es, readRepo);
  const enrichProducer = new ApiEnrichProducer();
  const wsGateway = new WsGateway(redisSub, enrichProducer);

  await wsGateway.start();
  await registerRoutes(app, {
    readRepo,
    writeRepo,
    es,
    redis,
    dashboard,
    enrichProducer,
    wsGateway,
  });

  const cleanup = async () => {
    await wsGateway.stop();
    await enrichProducer.disconnect();
    await redis.quit();
    await redisSub.quit();
  };

  return { app, wsGateway, cleanup };
}

// Start server only when executed directly
const isDirectRun =
  process.argv[1] &&
  (process.argv[1].endsWith('apps/api/src/index.ts') ||
    process.argv[1].endsWith('apps/api/dist/index.js'));

if (isDirectRun) {
  buildApiServer()
    .then(async ({ app, cleanup }) => {
      await app.listen({ port: API_PORT, host: '0.0.0.0' });
      console.log(
        `API + WebSocket Gateway listening on http://localhost:${API_PORT} (WS: ws://localhost:${API_PORT}/ws)`
      );

      const shutdown = async () => {
        console.log('\nShutting down API + WebSocket Gateway...');
        await app.close();
        await cleanup();
        await pgPool.end();
        process.exit(0);
      };
      process.on('SIGINT', shutdown);
      process.on('SIGTERM', shutdown);
    })
    .catch((err) => {
      console.error('API startup failed:', err);
      process.exit(1);
    });
}
