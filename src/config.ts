export interface Config {
  port: number;
  host: string;
  maxBodyBytes: number;
  logLevel: string;
  logPretty: boolean;
  logRequests: boolean;
  statsIntervalSeconds: number;
  keepAliveTimeoutMs: number;
  // security / idempotency
  secret: string;
  signatureHeader: string;
  signatureAlgo: string;
  signatureEncoding: 'hex' | 'base64';
  signaturePrefix: string;
  eventIdHeader: string;
  eventIdField: string;
  eventIdFallback: 'reject' | 'hash';
  dedupeWindowSeconds: number;
  retryAfterSeconds: number;
  // sink
  dataDir: string;
  nodeId: string;
  fsync: boolean;
  flushMs: number;
  flushBytes: number;
  segmentMaxBytes: number;
  segmentMaxSeconds: number;
  gzipLevel: number;
  maxPendingBytes: number;
  maxBacklogBytes: number;
  uploadConcurrency: number;
  // storage
  storage: 'local' | 's3';
  keyPrefix: string;
  s3Bucket: string;
  s3Region: string;
  s3Endpoint: string;
  s3Sse: string;
  s3KmsKeyId: string;
}

function bool(v: string | undefined, def: boolean): boolean {
  if (v === undefined || v === '') return def;
  return !['false', '0', 'no', 'off'].includes(v.toLowerCase());
}

function num(v: string | undefined, def: number, name: string): number {
  if (v === undefined || v === '') return def;
  const n = Number(v);
  if (!Number.isFinite(n) || n < 0) throw new Error(`${name} must be a non-negative number`);
  return n;
}

function oneOf<T extends string>(v: string | undefined, allowed: readonly T[], def: T, name: string): T {
  const x = (v ?? def).toLowerCase() as T;
  if (!allowed.includes(x)) throw new Error(`${name} must be one of: ${allowed.join(', ')}`);
  return x;
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env): Config {
  const cfg: Config = {
    port: num(env.PORT, 3000, 'PORT'),
    host: env.HOST ?? '0.0.0.0',
    maxBodyBytes: num(env.MAX_BODY_BYTES, 1_048_576, 'MAX_BODY_BYTES'),
    logLevel: env.LOG_LEVEL ?? 'info',
    logPretty: bool(env.LOG_PRETTY, false),
    logRequests: bool(env.LOG_REQUESTS, false),
    statsIntervalSeconds: num(env.STATS_INTERVAL_SECONDS, 10, 'STATS_INTERVAL_SECONDS'),
    keepAliveTimeoutMs: num(env.KEEP_ALIVE_TIMEOUT_MS, 65_000, 'KEEP_ALIVE_TIMEOUT_MS'),

    secret: env.WEBHOOK_SECRET ?? '',
    signatureHeader: (env.SIGNATURE_HEADER ?? 'x-signature').toLowerCase(),
    signatureAlgo: env.SIGNATURE_ALGO ?? 'sha256',
    signatureEncoding: oneOf(env.SIGNATURE_ENCODING, ['hex', 'base64'] as const, 'hex', 'SIGNATURE_ENCODING'),
    signaturePrefix: env.SIGNATURE_PREFIX ?? '',
    eventIdHeader: (env.EVENT_ID_HEADER ?? 'x-event-id').toLowerCase(),
    eventIdField: env.EVENT_ID_FIELD ?? 'id',
    eventIdFallback: oneOf(env.EVENT_ID_FALLBACK, ['reject', 'hash'] as const, 'reject', 'EVENT_ID_FALLBACK'),
    dedupeWindowSeconds: Math.round(num(env.DEDUPE_WINDOW_HOURS, 96, 'DEDUPE_WINDOW_HOURS') * 3600),
    retryAfterSeconds: num(env.RETRY_AFTER_SECONDS, 5, 'RETRY_AFTER_SECONDS'),

    dataDir: env.DATA_DIR ?? './data',
    nodeId: env.NODE_ID ?? 'node1',
    fsync: bool(env.FSYNC, true),
    flushMs: num(env.FLUSH_MS, 5, 'FLUSH_MS'),
    flushBytes: num(env.FLUSH_BYTES, 1_048_576, 'FLUSH_BYTES'),
    segmentMaxBytes: num(env.SEGMENT_MAX_BYTES, 134_217_728, 'SEGMENT_MAX_BYTES'),
    segmentMaxSeconds: num(env.SEGMENT_MAX_SECONDS, 60, 'SEGMENT_MAX_SECONDS'),
    gzipLevel: num(env.GZIP_LEVEL, 1, 'GZIP_LEVEL'),
    maxPendingBytes: num(env.MAX_PENDING_BYTES, 67_108_864, 'MAX_PENDING_BYTES'),
    maxBacklogBytes: num(env.MAX_BACKLOG_BYTES, 10_737_418_240, 'MAX_BACKLOG_BYTES'),
    uploadConcurrency: Math.max(1, num(env.UPLOAD_CONCURRENCY, 2, 'UPLOAD_CONCURRENCY')),

    storage: oneOf(env.STORAGE, ['local', 's3'] as const, 'local', 'STORAGE'),
    keyPrefix: env.KEY_PREFIX ?? 'webhooks/',
    s3Bucket: env.S3_BUCKET ?? '',
    s3Region: env.S3_REGION ?? env.AWS_REGION ?? '',
    s3Endpoint: env.S3_ENDPOINT ?? '',
    s3Sse: env.S3_SSE ?? 'AES256',
    s3KmsKeyId: env.S3_KMS_KEY_ID ?? '',
  };
  if (cfg.storage === 's3' && !cfg.s3Bucket) throw new Error('S3_BUCKET is required when STORAGE=s3');
  return cfg;
}
