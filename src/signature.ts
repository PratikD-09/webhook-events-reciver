import { createHmac, timingSafeEqual } from 'node:crypto';

export interface SignatureOptions {
  secret: string;
  algo: string;
  encoding: 'hex' | 'base64';
  prefix: string;
}

/** Compute the signature for a raw body, in the configured encoding. */
export function sign(rawBody: Buffer, opts: SignatureOptions): string {
  return createHmac(opts.algo, opts.secret).update(rawBody).digest(opts.encoding);
}

/**
 * Verify an HMAC signature over the exact raw request bytes.
 * Uses a constant-time comparison. Returns false for any malformed input.
 */
export function verifySignature(
  rawBody: Buffer,
  headerValue: string | undefined,
  opts: SignatureOptions,
): boolean {
  if (!headerValue) return false;

  let provided = headerValue.trim();
  if (opts.prefix) {
    if (!provided.startsWith(opts.prefix)) return false;
    provided = provided.slice(opts.prefix.length);
  }

  const expected = sign(rawBody, opts);
  const a = Buffer.from(provided);
  const b = Buffer.from(expected);
  // timingSafeEqual throws on length mismatch, so check first.
  if (a.length !== b.length) return false;
  return timingSafeEqual(a, b);
}
