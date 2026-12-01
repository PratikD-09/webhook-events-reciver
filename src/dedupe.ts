import { promises as fs } from 'node:fs';
import path from 'node:path';
import { KEY_LEN } from './frame.js';

const REC = KEY_LEN + 4; // key + u32 seconds

/**
 * Time-windowed set of seen event keys.
 *
 * In memory it is a Map (insertion order == time order, so expiry only looks at the front).
 * On disk, `seen.log` holds keys of events whose segment is already in object storage;
 * keys of events still in local segments are rebuilt from those segments at startup.
 * Together they cover every acknowledged event inside the window.
 *
 * Memory is ~100 bytes/key. That is fine for a single node at 10 KB+ events; at 1 KB events
 * (4 billion keys per 4 days) swap this class for an on-disk store in the Phase 3 consumer.
 */
export class DedupeIndex {
  private seen = new Map<string, number>();
  private fh?: fs.FileHandle;
  private readonly file: string;

  constructor(dir: string, private readonly windowSec: number) {
    this.file = path.join(dir, 'seen.log');
  }

  async init(nowSec = Math.floor(Date.now() / 1000)): Promise<void> {
    await fs.mkdir(path.dirname(this.file), { recursive: true });
    let raw = Buffer.alloc(0);
    try {
      raw = await fs.readFile(this.file);
    } catch (e) {
      if ((e as NodeJS.ErrnoException).code !== 'ENOENT') throw e;
    }
    const keep: Buffer[] = [];
    for (let p = 0; p + REC <= raw.length; p += REC) {
      const t = raw.readUInt32BE(p + KEY_LEN);
      if (nowSec - t > this.windowSec) continue;
      this.seen.set(raw.subarray(p, p + KEY_LEN).toString('base64'), t);
      keep.push(raw.subarray(p, p + REC));
    }
    // Compact: drop expired entries and any torn tail, atomically.
    const tmp = this.file + '.tmp';
    await fs.writeFile(tmp, Buffer.concat(keep));
    await fs.rename(tmp, this.file);
    this.fh = await fs.open(this.file, 'a');
  }

  has(key: Buffer): boolean {
    return this.seen.has(key.toString('base64'));
  }
  mark(key: Buffer, sec: number): void {
    this.seen.set(key.toString('base64'), sec);
  }
  unmark(key: Buffer): void {
    this.seen.delete(key.toString('base64'));
  }
  get size(): number {
    return this.seen.size;
  }

  /** Durably record keys whose events are now safe in object storage. */
  async persist(keys: Buffer[], sec: number): Promise<void> {
    if (!keys.length || !this.fh) return;
    const out = Buffer.allocUnsafe(keys.length * REC);
    keys.forEach((k, i) => {
      k.copy(out, i * REC);
      out.writeUInt32BE(sec >>> 0, i * REC + KEY_LEN);
    });
    await this.fh.writeFile(out);
    await this.fh.sync();
  }

  prune(nowSec = Math.floor(Date.now() / 1000)): number {
    let n = 0;
    for (const [k, t] of this.seen) {
      if (nowSec - t <= this.windowSec) break;
      this.seen.delete(k);
      n++;
    }
    return n;
  }

  async close(): Promise<void> {
    await this.fh?.close();
    this.fh = undefined;
  }
}
