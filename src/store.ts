import { createHash, randomUUID } from 'node:crypto';
import { promises as fs } from 'node:fs';
import path from 'node:path';

export interface StoredEvent {
  id: string;
  receivedAt: string;
  contentType: string | null;
  headers: Record<string, string>;
  bodyEncoding: 'utf8' | 'base64';
  body: string;
}

export type SaveResult = 'created' | 'duplicate';

export interface StoreOptions {
  dataDir: string;
  /** fsync file (and directory) before reporting success. */
  fsync: boolean;
}

/**
 * Idempotent on-disk event store.
 *
 * Layout:  <dataDir>/events/<aa>/<sha256(id)>.json   (aa = first 2 hex chars, to keep directories small)
 *          <dataDir>/tmp/                            (scratch space; wiped on startup)
 *
 * Why this is safe:
 *  - The event ID is hashed, so IDs containing "../", slashes or odd characters can't escape the directory.
 *  - Each event is written to a temp file and fsynced first, then published with link(2).
 *    link() fails atomically with EEXIST if the target exists, so exactly one of any number of
 *    concurrent duplicates wins, and a reader/crash can never see a half-written event file.
 */
export class FileEventStore {
  private readonly eventsDir: string;
  private readonly tmpDir: string;

  constructor(private readonly opts: StoreOptions) {
    this.eventsDir = path.join(opts.dataDir, 'events');
    this.tmpDir = path.join(opts.dataDir, 'tmp');
  }

  async init(): Promise<void> {
    await fs.mkdir(this.eventsDir, { recursive: true });
    // Anything left in tmp is from a crash mid-write and was never published. Safe to discard.
    await fs.rm(this.tmpDir, { recursive: true, force: true });
    await fs.mkdir(this.tmpDir, { recursive: true });
  }

  pathFor(id: string): string {
    const hash = createHash('sha256').update(id).digest('hex');
    return path.join(this.eventsDir, hash.slice(0, 2), `${hash}.json`);
  }

  async has(id: string): Promise<boolean> {
    try {
      await fs.access(this.pathFor(id));
      return true;
    } catch {
      return false;
    }
  }

  async get(id: string): Promise<StoredEvent | null> {
    try {
      return JSON.parse(await fs.readFile(this.pathFor(id), 'utf8')) as StoredEvent;
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return null;
      throw err;
    }
  }

  /** Save an event if its ID hasn't been seen. Never overwrites. */
  async save(event: StoredEvent): Promise<SaveResult> {
    const finalPath = this.pathFor(event.id);

    // Cheap fast path for the common retry case; link() below is what guarantees correctness.
    if (await this.has(event.id)) return 'duplicate';

    const tmpPath = path.join(this.tmpDir, `${randomUUID()}.tmp`);
    const handle = await fs.open(tmpPath, 'wx');
    try {
      await handle.writeFile(JSON.stringify(event));
      if (this.opts.fsync) await handle.sync();
    } finally {
      await handle.close();
    }

    try {
      await fs.mkdir(path.dirname(finalPath), { recursive: true });
      try {
        await fs.link(tmpPath, finalPath);
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code === 'EEXIST') return 'duplicate';
        throw err;
      }
      if (this.opts.fsync) await this.syncDir(path.dirname(finalPath));
      return 'created';
    } finally {
      await fs.rm(tmpPath, { force: true });
    }
  }

  /**
   * fsync the directory so the new directory entry survives a power loss (Linux/macOS).
   * Windows doesn't allow fsync on directories (EPERM), and NTFS journals metadata anyway,
   * so there it's skipped. Elsewhere, "unsupported" errors are ignored rather than failing the request.
   */
  private async syncDir(dir: string): Promise<void> {
    if (process.platform === 'win32') return;
    let handle;
    try {
      handle = await fs.open(dir, 'r');
      await handle.sync();
    } catch (err) {
      const code = (err as NodeJS.ErrnoException).code;
      if (!['EPERM', 'EINVAL', 'EISDIR', 'ENOTSUP', 'EACCES'].includes(code ?? '')) throw err;
    } finally {
      await handle?.close();
    }
  }
}
