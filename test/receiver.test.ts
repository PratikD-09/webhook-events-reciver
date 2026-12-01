import assert from 'node:assert/strict';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { afterEach, beforeEach, describe, it } from 'node:test';
import { loadConfig, type Config } from '../src/config.js';
import { handleWebhook } from '../src/handler.js';
import { sign, verifySignature } from '../src/signature.js';
import { FileEventStore, type StoredEvent } from '../src/store.js';

let dir: string;
let cfg: Config;
let store: FileEventStore;

const sigOpts = (c: Config) => ({
  secret: c.secret,
  algo: c.signatureAlgo,
  encoding: c.signatureEncoding,
  prefix: c.signaturePrefix,
});

beforeEach(async () => {
  dir = await fs.mkdtemp(path.join(os.tmpdir(), 'wh-'));
  cfg = loadConfig({ DATA_DIR: dir, WEBHOOK_SECRET: 's3cret', FSYNC: 'true' });
  store = new FileEventStore({ dataDir: dir, fsync: true });
  await store.init();
});

afterEach(async () => {
  await fs.rm(dir, { recursive: true, force: true });
});

function req(body: object | string, extra: Record<string, string> = {}, signed = true) {
  const rawBody = Buffer.from(typeof body === 'string' ? body : JSON.stringify(body));
  const headers: Record<string, string> = { 'content-type': 'application/json', ...extra };
  if (signed) headers[cfg.signatureHeader] = sign(rawBody, sigOpts(cfg));
  return { rawBody, headers };
}

async function countEventFiles(): Promise<number> {
  let n = 0;
  for (const shard of await fs.readdir(path.join(dir, 'events'))) {
    n += (await fs.readdir(path.join(dir, 'events', shard))).length;
  }
  return n;
}

describe('signature', () => {
  it('accepts a valid signature and rejects tampered body / wrong secret / garbage', () => {
    const body = Buffer.from('{"id":"1"}');
    const good = sign(body, sigOpts(cfg));
    assert.equal(verifySignature(body, good, sigOpts(cfg)), true);
    assert.equal(verifySignature(Buffer.from('{"id":"2"}'), good, sigOpts(cfg)), false);
    assert.equal(verifySignature(body, good, { ...sigOpts(cfg), secret: 'other' }), false);
    assert.equal(verifySignature(body, 'nope', sigOpts(cfg)), false);
    assert.equal(verifySignature(body, undefined, sigOpts(cfg)), false);
    assert.equal(verifySignature(body, '', sigOpts(cfg)), false);
  });

  it('supports prefix (GitHub style) and base64 encoding', () => {
    const body = Buffer.from('hello');
    const gh = { secret: 'k', algo: 'sha256', encoding: 'hex' as const, prefix: 'sha256=' };
    assert.equal(verifySignature(body, 'sha256=' + sign(body, gh), gh), true);
    assert.equal(verifySignature(body, sign(body, gh), gh), false); // prefix missing
    const b64 = { secret: 'k', algo: 'sha256', encoding: 'base64' as const, prefix: '' };
    assert.equal(verifySignature(body, sign(body, b64), b64), true);
  });
});

describe('handler: idempotency', () => {
  it('stores the first delivery and reports later ones as duplicates', async () => {
    const r1 = await handleWebhook(req({ id: 'evt_1', amount: 5 }), cfg, store);
    const r2 = await handleWebhook(req({ id: 'evt_1', amount: 5 }), cfg, store);
    assert.deepEqual([r1.status, r1.body.status], [200, 'accepted']);
    assert.deepEqual([r2.status, r2.body.status], [200, 'duplicate']);
    assert.equal(await countEventFiles(), 1);
  });

  it('keeps the ORIGINAL payload when a duplicate id arrives with different content', async () => {
    await handleWebhook(req({ id: 'evt_2', v: 'first' }), cfg, store);
    await handleWebhook(req({ id: 'evt_2', v: 'second' }), cfg, store);
    const saved = await store.get('evt_2');
    assert.match(saved!.body, /first/);
  });

  it('50 simultaneous deliveries of one event produce exactly one write', async () => {
    const results = await Promise.all(
      Array.from({ length: 50 }, () => handleWebhook(req({ id: 'evt_race' }), cfg, store)),
    );
    assert.equal(results.filter((r) => r.body.status === 'accepted').length, 1);
    assert.equal(results.filter((r) => r.body.status === 'duplicate').length, 49);
    assert.equal(await countEventFiles(), 1);
  });

  it('200 distinct events all persist, with no leftover temp files', async () => {
    await Promise.all(
      Array.from({ length: 200 }, (_, i) => handleWebhook(req({ id: `evt_${i}` }), cfg, store)),
    );
    assert.equal(await countEventFiles(), 200);
    assert.deepEqual(await fs.readdir(path.join(dir, 'tmp')), []);
  });
});

describe('handler: validation', () => {
  it('rejects bad or missing signatures with 401 and stores nothing', async () => {
    const bad = req({ id: 'evt_x' }, { [cfg.signatureHeader]: 'deadbeef' }, false);
    assert.equal((await handleWebhook(bad, cfg, store)).status, 401);
    assert.equal((await handleWebhook(req({ id: 'evt_x' }, {}, false), cfg, store)).status, 401);
    assert.equal(await countEventFiles(), 0);
  });

  it('returns 400 when no event id can be found', async () => {
    assert.equal((await handleWebhook(req({ nope: 1 }), cfg, store)).status, 400);
    assert.equal((await handleWebhook(req('not json at all'), cfg, store)).status, 400);
  });

  it('finds the id from header, Idempotency-Key, or a nested field', async () => {
    const a = await handleWebhook(req({ x: 1 }, { 'x-event-id': 'from-header' }), cfg, store);
    const b = await handleWebhook(req({ x: 1 }, { 'idempotency-key': 'from-idem' }), cfg, store);
    const nested = { ...cfg, eventIdField: 'data.object.id' };
    const c = await handleWebhook(req({ data: { object: { id: 'deep' } } }), nested, store);
    assert.deepEqual([a.body.id, b.body.id, c.body.id], ['from-header', 'from-idem', 'deep']);
  });

  it('does not allow path traversal through the event id', async () => {
    const evil = '../../../../etc/passwd';
    const r = await handleWebhook(req({ id: evil }), cfg, store);
    assert.equal(r.status, 200);
    assert.equal((await store.get(evil))!.id, evil);
    assert.equal(await countEventFiles(), 1); // landed inside events/, nowhere else
  });

  it('redacts authorization and cookie headers from stored events', async () => {
    await handleWebhook(
      req({ id: 'evt_h' }, { authorization: 'Bearer secret', cookie: 'a=b', 'x-custom': 'ok' }),
      cfg,
      store,
    );
    const saved = (await store.get('evt_h')) as StoredEvent;
    assert.equal(saved.headers['authorization'], undefined);
    assert.equal(saved.headers['cookie'], undefined);
    assert.equal(saved.headers['x-custom'], 'ok');
  });

  it('works with signature checking disabled (empty secret)', async () => {
    const open = { ...cfg, secret: '' };
    const r = await handleWebhook(req({ id: 'evt_open' }, {}, false), open, store);
    assert.equal(r.status, 200);
  });
});

describe('store: crash safety', () => {
  it('discards half-written temp files on startup and never exposes them as events', async () => {
    await fs.writeFile(path.join(dir, 'tmp', 'orphan.tmp'), '{"id":"partial'); // simulated crash
    assert.equal(await countEventFiles(), 0);
    const fresh = new FileEventStore({ dataDir: dir, fsync: true });
    await fresh.init();
    assert.deepEqual(await fs.readdir(path.join(dir, 'tmp')), []);
  });

  it('survives restart: a new store instance still dedupes old events', async () => {
    await handleWebhook(req({ id: 'evt_persist' }), cfg, store);
    const reopened = new FileEventStore({ dataDir: dir, fsync: true });
    await reopened.init();
    const r = await handleWebhook(req({ id: 'evt_persist' }), cfg, reopened);
    assert.equal(r.body.status, 'duplicate');
  });

  it('stores non-UTF-8 bodies losslessly as base64', async () => {
    const bin = Buffer.from([0xff, 0xfe, 0x00, 0x80]);
    const r = await handleWebhook(
      { rawBody: bin, headers: { 'x-event-id': 'bin1', [cfg.signatureHeader]: sign(bin, sigOpts(cfg)) } },
      cfg,
      store,
    );
    assert.equal(r.status, 200);
    const saved = (await store.get('bin1')) as StoredEvent;
    assert.equal(saved.bodyEncoding, 'base64');
    assert.deepEqual(Buffer.from(saved.body, 'base64'), bin);
  });
});
