import { createHash } from 'node:crypto';
import zlib from 'node:zlib';

/**
 * Segment file = a sequence of frames. Frame layout (big-endian):
 *   u32 payloadLen | u32 crc32(payload) | payload
 * payload = key[12] | u32 metaLen | meta (JSON) | body (raw bytes, never re-encoded)
 *
 * The CRC lets recovery find the last complete frame after a torn write.
 * The 12-byte key (truncated sha256 of the event ID) lets recovery rebuild the
 * dedupe index without parsing any JSON.
 */
export const KEY_LEN = 12;
const MAX_PAYLOAD = 64 * 1024 * 1024;

export interface EventMeta {
  id: string;
  receivedAt: string;
  contentType: string | null;
  headers: Record<string, string>;
}

export interface DecodedRecord {
  key: Buffer;
  meta: EventMeta;
  body: Buffer;
}

let table: Uint32Array | undefined;
function crcFallback(buf: Uint8Array): number {
  if (!table) {
    table = new Uint32Array(256);
    for (let n = 0; n < 256; n++) {
      let c = n;
      for (let k = 0; k < 8; k++) c = c & 1 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
      table[n] = c >>> 0;
    }
  }
  let c = 0xffffffff;
  for (let i = 0; i < buf.length; i++) c = table[(c ^ buf[i]) & 0xff] ^ (c >>> 8);
  return (c ^ 0xffffffff) >>> 0;
}
const nativeCrc = (zlib as unknown as { crc32?: (b: Uint8Array) => number }).crc32;
export const crc32 = (buf: Uint8Array): number => (nativeCrc ? nativeCrc(buf) : crcFallback(buf));

export function dedupeKey(id: string): Buffer {
  return createHash('sha256').update(id).digest().subarray(0, KEY_LEN);
}

export function encodeFrame(key: Buffer, meta: EventMeta, body: Buffer): Buffer {
  const m = Buffer.from(JSON.stringify(meta));
  const payloadLen = KEY_LEN + 4 + m.length + body.length;
  const out = Buffer.allocUnsafe(8 + payloadLen);
  out.writeUInt32BE(payloadLen, 0);
  key.copy(out, 8);
  out.writeUInt32BE(m.length, 8 + KEY_LEN);
  m.copy(out, 12 + KEY_LEN);
  body.copy(out, 12 + KEY_LEN + m.length);
  out.writeUInt32BE(crc32(out.subarray(8)), 4);
  return out;
}

/** Walk frames from the start; stop at the first incomplete or corrupt one. */
export function scanFrames(buf: Buffer): { keys: Buffer[]; validBytes: number } {
  const keys: Buffer[] = [];
  let pos = 0;
  while (pos + 8 <= buf.length) {
    const len = buf.readUInt32BE(pos);
    if (len < KEY_LEN + 4 || len > MAX_PAYLOAD || pos + 8 + len > buf.length) break;
    const payload = buf.subarray(pos + 8, pos + 8 + len);
    if (crc32(payload) !== buf.readUInt32BE(pos + 4)) break;
    keys.push(Buffer.from(payload.subarray(0, KEY_LEN)));
    pos += 8 + len;
  }
  return { keys, validBytes: pos };
}

/** Decode every valid record of a raw (already gunzipped) segment. */
export function* decodeSegment(buf: Buffer): Generator<DecodedRecord> {
  let pos = 0;
  while (pos + 8 <= buf.length) {
    const len = buf.readUInt32BE(pos);
    if (len < KEY_LEN + 4 || len > MAX_PAYLOAD || pos + 8 + len > buf.length) return;
    const p = buf.subarray(pos + 8, pos + 8 + len);
    if (crc32(p) !== buf.readUInt32BE(pos + 4)) return;
    const metaLen = p.readUInt32BE(KEY_LEN);
    const metaEnd = KEY_LEN + 4 + metaLen;
    yield {
      key: Buffer.from(p.subarray(0, KEY_LEN)),
      meta: JSON.parse(p.subarray(KEY_LEN + 4, metaEnd).toString('utf8')) as EventMeta,
      body: Buffer.from(p.subarray(metaEnd)),
    };
    pos += 8 + len;
  }
}
