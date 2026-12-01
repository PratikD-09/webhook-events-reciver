import { randomBytes } from 'node:crypto';
import { promises as fs } from 'node:fs';
import path from 'node:path';
import { syncDir } from './fsutil.js';

export interface SealedSegment {
  path: string;
  size: number;
  keys: Buffer[];
}

export interface WriterOptions {
  dir: string;
  fsync: boolean;
  flushMs: number;
  flushBytes: number;
  segmentBytes: number;
  segmentSeconds: number;
  onSealed: (s: SealedSegment) => void;
  onFatal: (err: Error) => void;
}

interface Waiter {
  resolve: () => void;
  reject: (e: Error) => void;
}

/**
 * Append-only segment writer with group commit.
 *
 * Frames are buffered and written with ONE write + ONE fsync when flushMs elapsed or flushBytes
 * is buffered, whichever comes first. Callers' promises resolve only after the fsync, so an
 * acknowledged event is on disk. A segment is sealed (renamed *.open -> *.sealed) at
 * segmentBytes or segmentSeconds. An fsync/write error is fatal: after a failed fsync the
 * kernel may have dropped dirty pages, so we stop acking and let a supervisor restart us.
 */
export class SegmentWriter {
  fsyncCount = 0;
  pendingBytes = 0; // buffered or mid-flush, not yet durable
  segBytes = 0; // bytes in the currently open segment

  private fh?: fs.FileHandle;
  private openPath = '';
  private openedAt = 0;
  private segKeys: Buffer[] = [];
  private buf: Buffer[] = [];
  private bufBytes = 0;
  private bufKeys: Buffer[] = [];
  private waiters: Waiter[] = [];
  private timer?: NodeJS.Timeout;
  private ageTimer?: NodeJS.Timeout;
  private chain: Promise<void> = Promise.resolve();
  private failure?: Error;

  constructor(private readonly o: WriterOptions) {}

  start(): void {
    this.ageTimer = setInterval(() => {
      this.chain = this.chain.then(() => this.rotateIfOld());
    }, 1000);
    this.ageTimer.unref();
  }

  append(frame: Buffer, key: Buffer): Promise<void> {
    if (this.failure) return Promise.reject(this.failure);
    this.buf.push(frame);
    this.bufKeys.push(key);
    this.bufBytes += frame.length;
    this.pendingBytes += frame.length;
    const p = new Promise<void>((resolve, reject) => this.waiters.push({ resolve, reject }));
    if (this.bufBytes >= this.o.flushBytes) {
      this.queueFlush();
    } else if (!this.timer) {
      this.timer = setTimeout(() => this.queueFlush(), this.o.flushMs);
    }
    return p;
  }

  private queueFlush(): void {
    if (this.timer) clearTimeout(this.timer);
    this.timer = undefined;
    this.chain = this.chain.then(() => this.flush());
  }

  private async flush(): Promise<void> {
    if (!this.buf.length) return;
    const bufs = this.buf, waiters = this.waiters, keys = this.bufKeys, bytes = this.bufBytes;
    this.buf = []; this.waiters = []; this.bufKeys = []; this.bufBytes = 0;
    try {
      if (this.failure) throw this.failure;
      if (!this.fh) await this.openSegment();
      await this.fh!.writeFile(bufs.length === 1 ? bufs[0] : Buffer.concat(bufs));
      if (this.o.fsync) {
        await this.fh!.sync();
        this.fsyncCount++;
      }
    } catch (e) {
      this.fail(e as Error);
      this.pendingBytes -= bytes;
      for (const w of waiters) w.reject(this.failure!);
      return;
    }
    this.pendingBytes -= bytes;
    this.segBytes += bytes;
    for (const k of keys) this.segKeys.push(k);
    for (const w of waiters) w.resolve();
    if (this.segBytes >= this.o.segmentBytes) await this.rotate();
  }

  private async openSegment(): Promise<void> {
    const name = `seg-${Date.now()}-${randomBytes(3).toString('hex')}`;
    this.openPath = path.join(this.o.dir, `${name}.open`);
    this.fh = await fs.open(this.openPath, 'ax');
    await syncDir(this.o.dir); // make the new directory entry durable too
    this.openedAt = Date.now();
    this.segBytes = 0;
    this.segKeys = [];
  }

  private async rotateIfOld(): Promise<void> {
    if (this.fh && !this.failure && Date.now() - this.openedAt >= this.o.segmentSeconds * 1000) await this.rotate();
  }

  private async rotate(): Promise<void> {
    if (!this.fh) return;
    try {
      await this.fh.close();
      const sealed = this.openPath.replace(/\.open$/, '.sealed');
      await fs.rename(this.openPath, sealed);
      await syncDir(this.o.dir);
      const seg = { path: sealed, size: this.segBytes, keys: this.segKeys };
      this.fh = undefined; this.segBytes = 0; this.segKeys = [];
      this.o.onSealed(seg);
    } catch (e) {
      this.fail(e as Error);
    }
  }

  private fail(e: Error): void {
    if (this.failure) return;
    this.failure = e;
    this.o.onFatal(e);
  }

  /** Flush everything and seal the open segment (graceful shutdown). */
  async close(): Promise<void> {
    if (this.ageTimer) clearInterval(this.ageTimer);
    this.queueFlush();
    this.chain = this.chain.then(() => this.rotate());
    await this.chain;
  }

  /** Test hook that simulates kill -9: stop timers and drop the fd without flushing or sealing. */
  async abandon(): Promise<void> {
    if (this.ageTimer) clearInterval(this.ageTimer);
    if (this.timer) clearTimeout(this.timer);
    this.timer = undefined;
    await this.chain;
    await this.fh?.close();
    this.fh = undefined;
  }
}
