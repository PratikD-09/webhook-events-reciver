import assert from 'node:assert/strict';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { afterEach, beforeEach, describe, it } from 'node:test';
import { gunzipSync } from 'node:zlib';
import { loadConfig, type Config } from '../src/config.js';
import { decodeSegment } from '../src/frame.js';
import { handleWebhook } from '../src/handler.js';
import { Pipeline } from '../src/pipeline.js';
import { sign, verifySignature } from '../src/signature.js';
import { buildServer } from '../src/server.js';
import { LocalUploader, type Uploader } from '../src/uploader.js';

let dir: string;
let cfg: Config;
let pipes: Pipeline[] = [];

const sigOpts = (c: Config) => ({ secret: c.secret, algo: c.signatureAlgo, encoding: c.signatureEncoding, prefix: c.signaturePrefix });

function mkPipe(over: Record<string, unknown> = {}, uploader?: Uploader): Pipeline {
  const p = new Pipeline({
    ...cfg,
    flushMs: 2,
    retryBaseMs: 5,
    drainTimeoutMs: 5000,
    uploader: uploader ?? new LocalUploader(path.join(dir, 'objects')),
    ...over,
  });
  pipes.push(p);
  return p;
}

beforeEach(async () => {
  dir = await fs.mkdtemp(path.join(os.tmpdir(), 'wh-'));
  cfg = loadConfig({ DATA_DIR: dir, WEBHOOK_SECRET: 's3cret', LOG_LEVEL: 'silent', STATS_INTERVAL_SECONDS: '0' });
  pipes = [];
});
afterEach(async () => {
  await fs.rm(dir, { recursive: true, force: true });
});

function req(body: object | string | Buffer, extra: Record<string, string> = {}, signed = true) {
  const rawBody = Buffer.isBuffer(body) ? body : Buffer.from(typeof body === 'string' ? body : JSON.stringify(body));
  const headers: Record<string, string> = { 'content-type': 'application/json', ...extra };
  if (signed) headers[cfg.signatureHeader] = sign(rawBody, sigOpts(cfg));
  return { rawBody, headers };
}

async function files(sub: string, ext?: string): Promise<string[]> {
  const out: string[] = [];
  const walk = async (d: string) => {
    let ents;
    try { ents = await fs.readdir(d, { withFileTypes: true }); } catch { return; }
    for (const e of ents) {
      const p = path.join(d, e.name);
      if (e.isDirectory()) await walk(p);
      else if (!ext || p.endsWith(ext)) out.push(p);
    }
  };
  await walk(path.join(dir, sub));
  return out.sort();
}

/** Every event ID stored in object storage. */
async function storedIds(): Promise<string[]> {
  const ids: string[] = [];
  for (const f of await files('objects', '.seg.gz'))
    for (const r of decodeSegment(gunzipSync(await fs.readFile(f)))) ids.push(r.meta.id);
  return ids;
}

describe('signature', () => {
  it('accepts valid, rejects tampered / wrong secret / garbage', () => {
    const body = Buffer.from('{"id":"1"}');
    const good = sign(body, sigOpts(cfg));
    assert.equal(verifySignature(body, good, sigOpts(cfg)), true);
    assert.equal(verifySignature(Buffer.from('{"id":"2"}'), good, sigOpts(cfg)), false);
    assert.equal(verifySignature(body, good, { ...sigOpts(cfg), secret: 'other' }), false);
    assert.equal(verifySignature(body, 'nope', sigOpts(cfg)), false);
    assert.equal(verifySignature(body, undefined, sigOpts(cfg)), false);
  });
  it('supports prefix and base64', () => {
    const body = Buffer.from('hello');
    const gh = { secret: 'k', algo: 'sha256', encoding: 'hex' as const, prefix: 'sha256=' };
    assert.equal(verifySignature(body, 'sha256=' + sign(body, gh), gh), true);
    assert.equal(verifySignature(body, sign(body, gh), gh), false);
    const b64 = { secret: 'k', algo: 'sha256', encoding: 'base64' as const, prefix: '' };
    assert.equal(verifySignature(body, sign(body, b64), b64), true);
  });
});

describe('handler: validation', () => {
  it('401 on bad/missing signature and stores nothing', async () => {
    const p = mkPipe(); await p.init();
    assert.equal((await handleWebhook(req({ id: 'x' }, { [cfg.signatureHeader]: 'dead' }, false), cfg, p)).status, 401);
    assert.equal((await handleWebhook(req({ id: 'x' }, {}, false), cfg, p)).status, 401);
    await p.close();
    assert.deepEqual(await storedIds(), []);
  });

  it('400 without an event id; hash fallback when enabled', async () => {
    const p = mkPipe(); await p.init();
    assert.equal((await handleWebhook(req({ nope: 1 }), cfg, p)).status, 400);
    assert.equal((await handleWebhook(req('not json'), cfg, p)).status, 400);
    const hashing = { ...cfg, eventIdFallback: 'hash' as const };
    const a = await handleWebhook(req({ nope: 1 }), hashing, p);
    const b = await handleWebhook(req({ nope: 1 }), hashing, p);
    assert.deepEqual([a.body.status, b.body.status], ['accepted', 'duplicate']);
    await p.close();
  });

  it('finds the id from header, Idempotency-Key, or nested field', async () => {
    const p = mkPipe(); await p.init();
    const a = await handleWebhook(req({ x: 1 }, { 'x-event-id': 'from-header' }), cfg, p);
    const b = await handleWebhook(req({ x: 1 }, { 'idempotency-key': 'from-idem' }), cfg, p);
    const c = await handleWebhook(req({ data: { object: { id: 'deep' } } }), { ...cfg, eventIdField: 'data.object.id' }, p);
    assert.deepEqual([a.body.id, b.body.id, c.body.id], ['from-header', 'from-idem', 'deep']);
    await p.close();
  });

  it('path-traversal-looking ids are harmless (ids are never used as paths)', async () => {
    const p = mkPipe(); await p.init();
    const evil = '../../../../etc/passwd';
    assert.equal((await handleWebhook(req({ id: evil }), cfg, p)).status, 200);
    await p.close();
    assert.deepEqual(await storedIds(), [evil]);
  });

  it('redacts credential headers; stores non-UTF-8 bodies byte-exact', async () => {
    const p = mkPipe(); await p.init();
    await handleWebhook(req({ id: 'h' }, { authorization: 'Bearer s', cookie: 'a=b', 'x-custom': 'ok' }), cfg, p);
    const bin = Buffer.from([0xff, 0xfe, 0x00, 0x80]);
    await handleWebhook({ rawBody: bin, headers: { 'x-event-id': 'bin', [cfg.signatureHeader]: sign(bin, sigOpts(cfg)) } }, cfg, p);
    await p.close();
    const recs = new Map<string, any>();
    for (const f of await files('objects', '.seg.gz'))
      for (const r of decodeSegment(gunzipSync(await fs.readFile(f)))) recs.set(r.meta.id, r);
    assert.equal(recs.get('h').meta.headers.authorization, undefined);
    assert.equal(recs.get('h').meta.headers.cookie, undefined);
    assert.equal(recs.get('h').meta.headers['x-custom'], 'ok');
    assert.deepEqual(recs.get('bin').body, bin);
  });

  it('works with signature checking disabled', async () => {
    const p = mkPipe(); await p.init();
    assert.equal((await handleWebhook(req({ id: 'open' }, {}, false), { ...cfg, secret: '' }, p)).status, 200);
    await p.close();
  });
});

describe('idempotency', () => {
  it('first delivery accepted, later ones duplicate; original payload kept', async () => {
    const p = mkPipe(); await p.init();
    const r1 = await handleWebhook(req({ id: 'e1', v: 'first' }), cfg, p);
    const r2 = await handleWebhook(req({ id: 'e1', v: 'second' }), cfg, p);
    assert.deepEqual([r1.body.status, r2.body.status], ['accepted', 'duplicate']);
    await p.close();
    assert.deepEqual(await storedIds(), ['e1']);
  });

  it('50 simultaneous deliveries -> exactly one stored', async () => {
    const p = mkPipe(); await p.init();
    const rs = await Promise.all(Array.from({ length: 50 }, () => handleWebhook(req({ id: 'race' }), cfg, p)));
    assert.equal(rs.filter((r) => r.body.status === 'accepted').length, 1);
    assert.equal(rs.filter((r) => r.body.status === 'duplicate').length, 49);
    await p.close();
    assert.deepEqual(await storedIds(), ['race']);
  });

  it('dedupe survives graceful restart (index persisted after upload)', async () => {
    const p1 = mkPipe(); await p1.init();
    await handleWebhook(req({ id: 'persist' }), cfg, p1);
    await p1.close();
    const p2 = mkPipe(); await p2.init();
    assert.equal((await handleWebhook(req({ id: 'persist' }), cfg, p2)).body.status, 'duplicate');
    await p2.close();
    assert.deepEqual(await storedIds(), ['persist']);
  });
});

describe('group commit and segments', () => {
  it('200 concurrent events share few fsyncs and all persist', async () => {
    const p = mkPipe(); await p.init();
    await Promise.all(Array.from({ length: 200 }, (_, i) => handleWebhook(req({ id: `e${i}` }), cfg, p)));
    const { fsyncs } = p.stats();
    assert.ok(fsyncs < 50, `expected far fewer fsyncs than events, got ${fsyncs}`);
    await p.close();
    assert.equal(new Set(await storedIds()).size, 200);
  });

  it('seals by size into several segments, none lost, local WAL emptied after upload', async () => {
    const p = mkPipe({ segmentMaxBytes: 2000 }); await p.init();
    for (let i = 0; i < 30; i++) await handleWebhook(req({ id: `s${i}`, pad: 'x'.repeat(200) }), cfg, p);
    await p.close();
    assert.ok((await files('objects', '.seg.gz')).length > 1);
    assert.equal(new Set(await storedIds()).size, 30);
    assert.deepEqual(await files('wal'), []);
  });
});

describe('crash recovery (kill -9 simulation)', () => {
  it('every acked event is recovered; torn tail ignored; dedupe still holds', async () => {
    const p1 = mkPipe(); await p1.init();
    for (let i = 0; i < 20; i++) assert.equal((await handleWebhook(req({ id: `c${i}` }), cfg, p1)).status, 200);
    await p1.abandon(); // crash: nothing sealed, nothing uploaded
    const [open] = await files('wal', '.open');
    assert.ok(open);
    await fs.appendFile(open, Buffer.from([0, 0, 1, 0, 9, 9])); // torn, unacked write

    const p2 = mkPipe(); await p2.init();
    assert.equal((await handleWebhook(req({ id: 'c3' }), cfg, p2)).body.status, 'duplicate');
    await p2.close();
    assert.deepEqual((await storedIds()).sort(), Array.from({ length: 20 }, (_, i) => `c${i}`).sort());
  });

  it('replaying the same segment yields the same object key and bytes', async () => {
    const p1 = mkPipe(); await p1.init();
    for (let i = 0; i < 5; i++) await handleWebhook(req({ id: `r${i}` }), cfg, p1);
    await p1.abandon();
    const [open] = await files('wal', '.open');
    const copy = await fs.readFile(open);
    // run recovery twice, in two fresh data dirs, from identical segment bytes
    const out: Array<[string, Buffer]> = [];
    for (const n of ['a', 'b']) {
      const d = path.join(dir, n);
      await fs.mkdir(path.join(d, 'wal'), { recursive: true });
      await fs.writeFile(path.join(d, 'wal', path.basename(open)), copy);
      const p = mkPipe({ dataDir: d, uploader: new LocalUploader(path.join(d, 'objects')) });
      await p.init(); await p.close();
      const [f] = await (async () => { const o: string[] = []; const w = async (x: string) => { for (const e of await fs.readdir(x, { withFileTypes: true })) e.isDirectory() ? await w(path.join(x, e.name)) : o.push(path.join(x, e.name)); }; await w(path.join(d, 'objects')); return o; })();
      out.push([path.relative(path.join(d, 'objects'), f), await fs.readFile(f)]);
    }
    assert.equal(out[0][0], out[1][0]);
    assert.ok(out[0][1].equals(out[1][1]));
  });
});

describe('storage outage and backpressure', () => {
  it('events survive an upload outage and are uploaded once it ends', async () => {
    const real = new LocalUploader(path.join(dir, 'objects'));
    let failures = 8;
    const flaky: Uploader = { put: async (k, d, s) => { if (failures-- > 0) throw new Error('S3 down'); return real.put(k, d, s); } };
    const p = mkPipe({}, flaky); await p.init();
    for (let i = 0; i < 10; i++) assert.equal((await handleWebhook(req({ id: `o${i}` }), cfg, p)).status, 200);
    await p.close();
    assert.ok(p.stats().uploadFailures >= 8);
    assert.equal(new Set(await storedIds()).size, 10);
  });

  it('close() under a permanent outage leaves segments on disk, and the next start uploads them', async () => {
    const down: Uploader = { put: async () => { throw new Error('down'); } };
    const p1 = mkPipe({ drainTimeoutMs: 100 }, down); await p1.init();
    await handleWebhook(req({ id: 'late' }), cfg, p1);
    await p1.close();
    assert.equal((await files('wal', '.sealed')).length, 1);
    const p2 = mkPipe(); await p2.init(); await p2.close();
    assert.deepEqual(await storedIds(), ['late']);
  });

  it('503 + Retry-After when buffers are full, and the id is accepted on retry', async () => {
    const p = mkPipe({ maxPendingBytes: 1 }); await p.init();
    const r = await handleWebhook(req({ id: 'busy' }), cfg, p);
    assert.equal(r.status, 503);
    assert.equal(r.retryAfter, cfg.retryAfterSeconds);
    await p.close();
    const p2 = mkPipe(); await p2.init();
    assert.equal((await handleWebhook(req({ id: 'busy' }), cfg, p2)).body.status, 'accepted');
    await p2.close();
  });
});

describe('http server', () => {
  it('POST /webhook end to end, duplicate, and /metrics', async () => {
    const app = await buildServer(cfg);
    const body = JSON.stringify({ id: 'http1' });
    const headers = { 'content-type': 'application/json', [cfg.signatureHeader]: sign(Buffer.from(body), sigOpts(cfg)) };
    const a = await app.inject({ method: 'POST', url: '/webhook', payload: body, headers });
    const b = await app.inject({ method: 'POST', url: '/webhook', payload: body, headers });
    assert.deepEqual([a.json().status, b.json().status], ['accepted', 'duplicate']);
    assert.equal((await app.inject({ url: '/metrics' })).json().accepted, 1);
    await app.close();
    assert.deepEqual(await storedIds(), ['http1']);
  });
});
