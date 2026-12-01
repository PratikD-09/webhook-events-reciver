import Fastify from 'fastify';
import { fileURLToPath } from 'node:url';
import { loadConfig, type Config } from './config.js';
import { handleWebhook } from './handler.js';
import { FileEventStore } from './store.js';

export async function buildServer(cfg: Config) {
  const app = Fastify({
    logger: true,
    bodyLimit: cfg.maxBodyBytes,
    // Behind a load balancer you'll likely want: trustProxy: true
  });

  const store = new FileEventStore({ dataDir: cfg.dataDir, fsync: cfg.fsync });
  await store.init();

  if (!cfg.secret) {
    app.log.warn('WEBHOOK_SECRET is empty: signature verification is DISABLED');
  }

  // Signatures are computed over the exact bytes sent, so keep the body as a raw Buffer
  // for every content type instead of letting Fastify parse (and re-serialize) JSON.
  app.removeAllContentTypeParsers();
  app.addContentTypeParser('*', { parseAs: 'buffer' }, (_req, body, done) => done(null, body));

  app.get('/healthz', async () => ({ status: 'ok' }));

  app.post('/webhook', async (req, reply) => {
    const rawBody = Buffer.isBuffer(req.body) ? req.body : Buffer.alloc(0);
    const result = await handleWebhook({ rawBody, headers: req.headers }, cfg, store);
    return reply.code(result.status).send(result.body);
  });

  return app;
}

async function main() {
  const cfg = loadConfig();
  const app = await buildServer(cfg);

  const shutdown = async (signal: string) => {
    app.log.info(`${signal} received, shutting down`);
    await app.close(); // stops accepting, lets in-flight requests finish
    process.exit(0);
  };
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
  process.on('SIGINT', () => void shutdown('SIGINT'));

  await app.listen({ port: cfg.port, host: cfg.host });
}

// Run only when executed directly, not when imported (e.g. by tests).
if (process.argv[1] === fileURLToPath(import.meta.url)) {
  main().catch((err) => {
    console.error(err);
    process.exit(1);
  });
}
