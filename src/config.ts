export interface Config {
  port: number;
  host: string;
  maxBodyBytes: number;
  dataDir: string;
  fsync: boolean;
  secret: string;
  signatureHeader: string;
  signatureAlgo: string;
  signatureEncoding: 'hex' | 'base64';
  signaturePrefix: string;
  eventIdHeader: string;
  eventIdField: string;
}

function bool(v: string | undefined, def: boolean): boolean {
  if (v === undefined || v === '') return def;
  return !['false', '0', 'no', 'off'].includes(v.toLowerCase());
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env): Config {
  const encoding = (env.SIGNATURE_ENCODING ?? 'hex').toLowerCase();
  if (encoding !== 'hex' && encoding !== 'base64') {
    throw new Error('SIGNATURE_ENCODING must be "hex" or "base64"');
  }
  return {
    port: Number(env.PORT ?? 3000),
    host: env.HOST ?? '0.0.0.0',
    maxBodyBytes: Number(env.MAX_BODY_BYTES ?? 1_048_576),
    dataDir: env.DATA_DIR ?? './data',
    fsync: bool(env.FSYNC, true),
    secret: env.WEBHOOK_SECRET ?? '',
    signatureHeader: (env.SIGNATURE_HEADER ?? 'x-signature').toLowerCase(),
    signatureAlgo: env.SIGNATURE_ALGO ?? 'sha256',
    signatureEncoding: encoding,
    signaturePrefix: env.SIGNATURE_PREFIX ?? '',
    eventIdHeader: (env.EVENT_ID_HEADER ?? 'x-event-id').toLowerCase(),
    eventIdField: env.EVENT_ID_FIELD ?? 'id',
  };
}
