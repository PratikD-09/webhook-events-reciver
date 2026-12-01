import { createHash } from 'node:crypto';
import type { Config } from './config.js';
import type { EventMeta } from './frame.js';
import { Overloaded, type Pipeline } from './pipeline.js';
import { verifySignature } from './signature.js';

export type Headers = Record<string, string | string[] | undefined>;

export interface HandlerInput {
  rawBody: Buffer;
  headers: Headers;
}

export interface HandlerResult {
  status: number;
  body: { status: string; id?: string; error?: string };
  retryAfter?: number;
}

// Never persist credential-like headers.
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

/**
 * Header first (no body parse), then Idempotency-Key, then a JSON body field.
 * With EVENT_ID_FALLBACK=hash, a sender with no ID gets sha256(rawBody): two different events
 * with identical bytes would collapse into one, so enable it only for senders you trust.
 */
export function extractEventId(
  rawBody: Buffer,
  headers: Headers,
  cfg: Pick<Config, 'eventIdHeader' | 'eventIdField' | 'eventIdFallback'>,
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
  if (cfg.eventIdFallback === 'hash') return 'sha256:' + createHash('sha256').update(rawBody).digest('hex');
  return null;
}

function toMeta(id: string, headers: Headers): EventMeta {
  const kept: Record<string, string> = {};
  for (const [k, v] of Object.entries(headers)) {
    if (v === undefined || REDACTED_HEADERS.has(k)) continue;
    kept[k] = Array.isArray(v) ? v.join(', ') : v;
  }
  return { id, receivedAt: new Date().toISOString(), contentType: header(headers, 'content-type') ?? null, headers: kept };
}

/** Framework-independent logic: verify -> extract ID -> store once. */
export async function handleWebhook(input: HandlerInput, cfg: Config, pipeline: Pipeline): Promise<HandlerResult> {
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
  if (!id) return { status: 400, body: { status: 'error', error: 'missing event id' } };

  try {
    const result = await pipeline.submit(toMeta(id, input.headers), input.rawBody);
    // Duplicates are a success to the sender: 2xx stops their retries.
    return { status: 200, body: { status: result === 'created' ? 'accepted' : 'duplicate', id } };
  } catch (err) {
    // Not stored => not acknowledged. 503 + Retry-After makes the sender retry later.
    const msg = err instanceof Overloaded ? err.message : 'storage unavailable';
    return { status: 503, body: { status: 'error', error: msg }, retryAfter: cfg.retryAfterSeconds };
  }
}
