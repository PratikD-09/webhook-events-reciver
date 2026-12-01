import Fastify from 'fastify';
import { createRequire } from 'node:module';
import os from 'node:os';
import { fileURLToPath } from 'node:url';
import { loadConfig, type Config } from './config.js';
import { handleWebhook } from './handler.js';
import { Pipeline } from './pipeline.js';
import { createUploader, type Uploader } from './uploader.js';

export async function buildServer(cfg: Config, opts: { uploader?: Uploader; pipeline?: Pipeline } = {}) {
  let pretty = cfg.logPretty;
  if (pretty) {
    try {
      createRequire(import.meta.url).resolve('pino-pretty');
    } catch {
      console.warn('LOG_PRETTY=true but pino-pretty is not installed (npm i -D pino-pretty); using JSON logs');
      pretty = false;
    }
  }
  const app = Fastify({
    logger: {
      level: cfg.logLevel,
      ...(pretty ? { transport: { target: 'pino-pretty', options: { translateTime: 'HH:MM:ss.l', ignore: 'pid,hostname' } } } : {}),
    },
    bodyLimit: cfg.maxBodyBytes,
    keepAliveTimeout: cfg.keepAliveTimeoutMs, // keep above the load balancer's idle timeout
    // Behind a load balancer you'll likely want: trustProxy: true
  });

  const pipeline =
    opts.pipeline ??
    new Pipeline({
      ...cfg,
      uploader: opts.uploader ?? createUploader(cfg),
      log: (m, level = 'info') => app.log[level](m),
    });
  await pipeline.init();

  if (!cfg.secret) app.log.warn('WEBHOOK_SECRET is empty: signature verification is DISABLED');

  // Signatures cover the exact bytes sent: keep the body as a raw Buffer for every content type.
  app.removeAllContentTypeParsers();
  app.addContentTypeParser('*', { parseAs: 'buffer' }, (_req, body, done) => done(null, body));

  app.get('/healthz', async () => ({ status: 'ok' }));
  app.get('/metrics', async () => pipeline.stats());

  // logLevel 'warn' silences Fastify's own incoming/completed lines on this route (our one-line `webhook` log replaces them)
  app.post('/webhook', { logLevel: 'warn' }, async (req, reply) => {
    const rawBody = Buffer.isBuffer(req.body) ? req.body : Buffer.alloc(0);
    const t0 = performance.now();
    const r = await handleWebhook({ rawBody, headers: req.headers }, cfg, pipeline);
    if (cfg.logRequests || r.status >= 400) {
      const line = { status: r.status, result: r.body.status, id: r.body.id, bytes: rawBody.length, ms: +(performance.now() - t0).toFixed(1) };
      (r.status >= 500 ? app.log.error : r.status >= 400 ? app.log.warn : app.log.info).call(app.log, line, 'webhook');
    }
    if (r.retryAfter) reply.header('retry-after', String(r.retryAfter));
    return reply.code(r.status).send(r.body);
  });

  // Periodic one-line summary so you can watch it work without enabling per-request logs.
  let statsTimer: NodeJS.Timeout | undefined;
  if (cfg.statsIntervalSeconds > 0) {
    let last = pipeline.stats();
    statsTimer = setInterval(() => {
      const s = pipeline.stats();
      const d = (k: 'accepted' | 'duplicates' | 'overloaded' | 'fsyncs' | 'segmentsUploaded') => s[k] - last[k];
      if (d('accepted') || d('duplicates') || d('overloaded') || d('segmentsUploaded') || s.backlogBytes) {
        const sec = cfg.statsIntervalSeconds;
        app.log.info(
          `stats: ${(d('accepted') / sec).toFixed(0)} ev/s accepted, ${d('duplicates')} dup, ${d('overloaded')} 503, ` +
            `${d('fsyncs')} fsyncs, ${d('segmentsUploaded')} uploads, backlog ${(s.backlogBytes / 1048576).toFixed(1)} MB, ` +
            `queue ${s.uploadQueue}, dedupe keys ${s.dedupeKeys}`,
        );
      }
      last = s;
    }, cfg.statsIntervalSeconds * 1000);
    statsTimer.unref();
  }

  app.addHook('onClose', async () => {
    if (statsTimer) clearInterval(statsTimer);
    app.log.info('shutting down: flushing, sealing and uploading remaining data');
    await pipeline.close();
    app.log.info('shutdown complete');
  });
  return Object.assign(app, { pipeline });
}

async function main() {
  const cfg = loadConfig();
  const app = await buildServer(cfg);

  const shutdown = async (signal: string) => {
    app.log.info(`${signal} received, shutting down`);
    await app.close(); // stop accepting, finish in-flight, flush + seal + upload
    process.exit(0);
  };
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
  process.on('SIGINT', () => void shutdown('SIGINT'));

  await app.listen({ port: cfg.port, host: cfg.host });
  app.log.info(
    `webhook receiver ready: POST /webhook | storage=${cfg.storage}${cfg.storage === 's3' ? ` bucket=${cfg.s3Bucket}` : ` dir=${cfg.dataDir}/objects`} ` +
      `| fsync=${cfg.fsync} flush=${cfg.flushMs}ms/${cfg.flushBytes}B segment=${cfg.segmentMaxBytes}B/${cfg.segmentMaxSeconds}s ` +
      `| dedupe window=${cfg.dedupeWindowSeconds / 3600}h | signature check ${cfg.secret ? 'ON' : 'OFF'} | node=${cfg.nodeId} host=${os.hostname()}`,
  );
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  main().catch((err) => {
    console.error(err);
    process.exit(1);
  });
}
