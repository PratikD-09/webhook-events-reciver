import type { Config } from './config.js';
import { verifySignature } from './signature.js';
import type { FileEventStore, StoredEvent } from './store.js';

export type Headers = Record<string, string | string[] | undefined>;

export interface HandlerInput {
  rawBody: Buffer;
  headers: Headers;
}

export interface HandlerResult {
  status: number;
  body: { status: string; id?: string; error?: string };
}

// Never persist credentials-ish headers.
const REDACTED_HEADERS = new Set(['authorization', 'cookie', 'set-cookie', 'proxy-authorization']);

function header(headers: Headers, name: string): string | undefined {
  const v = headers[name];
  return Array.isArray(v) ? v[0] : v;
}

function getByPath(obj: unknown, dotPath: string): unknown {
  return dotPath.split('.').reduce<unknown>((cur, key) => {
    if (cur && typeof cur === 'object') return (cur as Record<string, unknown>)[key];
    return undefined;
  }, obj);
}

/** Header first, then Idempotency-Key, then a field in the JSON body. */
export function extractEventId(
  rawBody: Buffer,
  headers: Headers,
  cfg: Pick<Config, 'eventIdHeader' | 'eventIdField'>,
): string | null {
  const fromHeader = header(headers, cfg.eventIdHeader) ?? header(headers, 'idempotency-key');
  if (fromHeader && fromHeader.trim()) return fromHeader.trim();

  if (cfg.eventIdField) {
    try {
      const value = getByPath(JSON.parse(rawBody.toString('utf8')), cfg.eventIdField);
      if (typeof value === 'string' && value.trim()) return value.trim();
      if (typeof value === 'number' && Number.isFinite(value)) return String(value);
    } catch {
      /* body isn't JSON; fall through */
    }
  }
  return null;
}

function toStoredEvent(id: string, input: HandlerInput): StoredEvent {
  const headers: Record<string, string> = {};
  for (const [k, v] of Object.entries(input.headers)) {
    if (v === undefined || REDACTED_HEADERS.has(k)) continue;
    headers[k] = Array.isArray(v) ? v.join(', ') : v;
  }
  const asText = input.rawBody.toString('utf8');
  const isUtf8 = Buffer.from(asText, 'utf8').equals(input.rawBody);
  return {
    id,
    receivedAt: new Date().toISOString(),
    contentType: header(input.headers, 'content-type') ?? null,
    headers,
    bodyEncoding: isUtf8 ? 'utf8' : 'base64',
    body: isUtf8 ? asText : input.rawBody.toString('base64'),
  };
}

/**
 * Framework-independent webhook logic: verify -> extract ID -> save once.
 * The HTTP layer only has to pass in the raw body and headers.
 */
export async function handleWebhook(
  input: HandlerInput,
  cfg: Config,
  store: FileEventStore,
): Promise<HandlerResult> {
  if (cfg.secret) {
    const ok = verifySignature(input.rawBody, header(input.headers, cfg.signatureHeader), {
      secret: cfg.secret,
      algo: cfg.signatureAlgo,
      encoding: cfg.signatureEncoding,
      prefix: cfg.signaturePrefix,
    });
    if (!ok) return { status: 401, body: { status: 'error', error: 'invalid signature' } };
  }

  const id = extractEventId(input.rawBody, input.headers, cfg);
  if (!id) {
    return { status: 400, body: { status: 'error', error: 'missing event id' } };
  }

  const result = await store.save(toStoredEvent(id, input));
  // Duplicates are a success from the sender's point of view: 2xx stops their retries.
  return { status: 200, body: { status: result === 'created' ? 'accepted' : 'duplicate', id } };
}
