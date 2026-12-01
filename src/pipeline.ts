import { createHash } from 'node:crypto';
import { promises as fs } from 'node:fs';
import path from 'node:path';
import { promisify } from 'node:util';
import zlib from 'node:zlib';
import { DedupeIndex } from './dedupe.js';
import { dedupeKey, encodeFrame, scanFrames, type EventMeta } from './frame.js';
import { sleep, syncDir } from './fsutil.js';
import { SegmentWriter, type SealedSegment } from './segment-writer.js';
import type { Uploader } from './uploader.js';

const gzip = promisify(zlib.gzip);

export class Overloaded extends Error {
  constructor(msg: string) {
    super(msg);
    this.name = 'Overloaded';
  }
}

export interface PipelineOptions {
  dataDir: string;
  nodeId: string;
  keyPrefix: string;
  uploader: Uploader;
  fsync: boolean;
  flushMs: number;
  flushBytes: number;
  segmentMaxBytes: number;
  segmentMaxSeconds: number;
  gzipLevel: number;
  dedupeWindowSeconds: number;
  maxPendingBytes: number;
  maxBacklogBytes: number;
  uploadConcurrency: number;
  retryBaseMs?: number;
  drainTimeoutMs?: number;
  onFatal?: (err: Error) => void;
  log?: (msg: string, level?: 'info' | 'warn' | 'error') => void;
}

interface UploadTask {
  path: string;
  size: number;
  keys: Buffer[] | null; // null => rebuild from file (recovery)
}

export type SubmitResult = 'created' | 'duplicate';

/**
 * ingest -> dedupe -> group-commit WAL segment -> (seal) -> gzip -> object storage.
 *
 * Guarantees (single process):
 *  - submit() resolves only after the event is fsynced in a local segment.
 *  - Each event ID is stored once per dedupe window; concurrent duplicates wait for the
 *    first copy's fsync, so a duplicate is never acknowledged before the original is durable.
 *  - A crash is recovered from disk: torn tails are cut, sealed segments are re-uploaded under
 *    the same object key (same bytes), so replays are idempotent.
 *  - A host/disk loss can still lose events not yet uploaded (up to ~segmentMaxSeconds).
 *    That gap is closed in Phase 2 by replying only after a replicated stream confirms.
 */
export class Pipeline {
  readonly counters = { accepted: 0, duplicates: 0, overloaded: 0, segmentsUploaded: 0, uploadFailures: 0, bytesUploaded: 0 };

  private readonly walDir: string;
  private readonly dedupe: DedupeIndex;
  private readonly writer: SegmentWriter;
  private readonly inflight = new Map<string, Promise<void>>();
  private queue: UploadTask[] = [];
  private active = 0;
  private sealedBytes = 0;
  private stopping = false;
  private pruneTimer?: NodeJS.Timeout;
  private idleWaiters: Array<() => void> = [];

  constructor(private readonly o: PipelineOptions) {
    this.walDir = path.join(o.dataDir, 'wal');
    this.dedupe = new DedupeIndex(path.join(o.dataDir, 'index'), o.dedupeWindowSeconds);
    this.writer = new SegmentWriter({
      dir: this.walDir,
      fsync: o.fsync,
      flushMs: o.flushMs,
      flushBytes: o.flushBytes,
      segmentBytes: o.segmentMaxBytes,
      segmentSeconds: o.segmentMaxSeconds,
      onSealed: (s) => this.enqueue({ path: s.path, size: s.size, keys: s.keys }),
      onFatal: (e) => (o.onFatal ?? defaultFatal)(e),
    });
  }

  async init(): Promise<void> {
    await fs.mkdir(this.walDir, { recursive: true });
    await this.dedupe.init();
    await this.recover();
    this.writer.start();
    this.pruneTimer = setInterval(() => this.dedupe.prune(), 60_000);
    this.pruneTimer.unref();
  }

  /** Cut torn tails off *.open files, seal them, and queue every sealed segment for upload. */
  private async recover(): Promise<void> {
    for (const name of (await fs.readdir(this.walDir)).sort()) {
      const p = path.join(this.walDir, name);
      if (name.endsWith('.open')) {
        const { validBytes } = scanFrames(await fs.readFile(p));
        if (validBytes === 0) {
          await fs.rm(p);
          continue;
        }
        await fs.truncate(p, validBytes);
        const sealed = p.replace(/\.open$/, '.sealed');
        await fs.rename(p, sealed);
      }
    }
    await syncDir(this.walDir);
    const now = Math.floor(Date.now() / 1000);
    for (const name of (await fs.readdir(this.walDir)).sort()) {
      if (!name.endsWith('.sealed')) continue;
      const p = path.join(this.walDir, name);
      const raw = await fs.readFile(p);
      const { keys } = scanFrames(raw);
      for (const k of keys) this.dedupe.mark(k, now); // acked but not yet uploaded: still dedupe
      this.o.log?.(`recovered segment ${name}: ${keys.length} events, queued for upload`, 'warn');
      this.enqueue({ path: p, size: raw.length, keys });
    }
  }

  async submit(meta: EventMeta, body: Buffer): Promise<SubmitResult> {
    const key = dedupeKey(meta.id);
    const k = key.toString('base64');

    const pending = this.inflight.get(k);
    if (pending) {
      await pending; // original not durable yet: don't ack the duplicate before it is
      this.counters.duplicates++;
      return 'duplicate';
    }
    if (this.dedupe.has(key)) {
      this.counters.duplicates++;
      return 'duplicate';
    }

    if (this.writer.pendingBytes + body.length > this.o.maxPendingBytes) {
      this.counters.overloaded++;
      throw new Overloaded('write buffer full');
    }
    if (this.sealedBytes + this.writer.segBytes > this.o.maxBacklogBytes) {
      this.counters.overloaded++;
      throw new Overloaded('upload backlog full');
    }

    const frame = encodeFrame(key, meta, body);
    this.dedupe.mark(key, Math.floor(Date.now() / 1000));
    const p = this.writer.append(frame, key);
    this.inflight.set(k, p);
    try {
      await p;
      this.counters.accepted++;
      return 'created';
    } catch (e) {
      this.dedupe.unmark(key); // not stored, so a retry must be accepted
      throw e;
    } finally {
      this.inflight.delete(k);
    }
  }

  // ---- uploads -------------------------------------------------------------------------

  private enqueue(t: UploadTask): void {
    this.o.log?.(`segment sealed: ${path.basename(t.path)} (${(t.size / 1024).toFixed(0)} KB)`);
    this.sealedBytes += t.size;
    this.queue.push(t);
    this.pump();
  }

  private pump(): void {
    while (this.active < this.o.uploadConcurrency && this.queue.length) {
      const t = this.queue.shift()!;
      this.active++;
      this.upload(t).finally(() => {
        this.active--;
        this.pump();
        if (!this.active && !this.queue.length) this.idleWaiters.splice(0).forEach((f) => f());
      });
    }
  }

  private async upload(t: UploadTask): Promise<void> {
    for (let attempt = 0; ; attempt++) {
      try {
        await this.uploadOnce(t);
        return;
      } catch (e) {
        this.counters.uploadFailures++;
        this.o.log?.(`upload failed (attempt ${attempt + 1}), will retry: ${(e as Error).message}`, 'warn');
        if (this.stopping) return; // stays on disk; recovered on next start
        await sleep(Math.min(30_000, (this.o.retryBaseMs ?? 250) * 2 ** Math.min(attempt, 7)));
      }
    }
  }

  private objectKey(file: string): string {
    const name = path.basename(file).replace(/\.sealed$/, '');
    const ms = Number(/^seg-(\d+)-/.exec(name)?.[1] ?? 0);
    const day = new Date(ms).toISOString().slice(0, 10);
    return `${this.o.keyPrefix}node=${this.o.nodeId}/dt=${day}/${name}.seg.gz`;
  }

  private async uploadOnce(t: UploadTask): Promise<void> {
    const t0 = Date.now();
    const raw = await fs.readFile(t.path);
    const keys = t.keys ?? scanFrames(raw).keys;
    const gz = await gzip(raw, { level: this.o.gzipLevel }); // async: runs on the thread pool
    const sha = createHash('sha256').update(gz).digest('hex');
    const objKey = this.objectKey(t.path);
    await this.o.uploader.put(objKey, gz, sha);
    // Only after the object is safe: persist keys, then drop the local copy.
    await this.dedupe.persist(keys, Math.floor(Date.now() / 1000));
    await fs.rm(t.path);
    await syncDir(this.walDir);
    this.sealedBytes -= t.size;
    this.counters.segmentsUploaded++;
    this.counters.bytesUploaded += gz.length;
    this.o.log?.(`uploaded ${objKey}: ${keys.length} events, ${(raw.length / 1024).toFixed(0)} KB -> ${(gz.length / 1024).toFixed(0)} KB gz, ${Date.now() - t0} ms`);
  }

  // ---- lifecycle / introspection -------------------------------------------------------

  stats() {
    return {
      ...this.counters,
      fsyncs: this.writer.fsyncCount,
      pendingBytes: this.writer.pendingBytes,
      backlogBytes: this.sealedBytes + this.writer.segBytes,
      uploadQueue: this.queue.length + this.active,
      dedupeKeys: this.dedupe.size,
    };
  }

  /** Graceful stop: flush, seal, then try to drain uploads for drainTimeoutMs. */
  async close(): Promise<void> {
    if (this.pruneTimer) clearInterval(this.pruneTimer);
    await this.writer.close();
    if (this.active || this.queue.length) {
      await Promise.race([new Promise<void>((r) => this.idleWaiters.push(r)), sleep(this.o.drainTimeoutMs ?? 30_000)]);
    }
    this.stopping = true;
    await this.dedupe.close();
  }

  /** Test hook: behave like kill -9 (nothing flushed or sealed beyond what is already on disk). */
  async abandon(): Promise<void> {
    this.stopping = true;
    this.queue = [];
    if (this.pruneTimer) clearInterval(this.pruneTimer);
    await this.writer.abandon();
    await this.dedupe.close();
  }
}

function defaultFatal(e: Error): void {
  console.error('FATAL: durable write failed, exiting so recovery can run:', e);
  process.exit(1);
}

export type { SealedSegment };
