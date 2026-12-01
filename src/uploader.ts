import { createHash } from 'node:crypto';
import { promises as fs } from 'node:fs';
import path from 'node:path';
import type { Config } from './config.js';

/** Where sealed segments go. `put` must be idempotent: same key + same bytes may be sent twice. */
export interface Uploader {
  put(key: string, data: Buffer, sha256Hex: string): Promise<void>;
}

/** Writes objects under a local directory (dev, tests, or a mounted bucket). */
export class LocalUploader implements Uploader {
  constructor(private readonly root: string) {}
  async put(key: string, data: Buffer, sha256Hex: string): Promise<void> {
    if (createHash('sha256').update(data).digest('hex') !== sha256Hex) throw new Error('checksum mismatch');
    const dest = path.join(this.root, ...key.split('/'));
    await fs.mkdir(path.dirname(dest), { recursive: true });
    const tmp = `${dest}.${process.pid}.tmp`;
    await fs.writeFile(tmp, data);
    await fs.rename(tmp, dest); // overwrite-in-place makes replays idempotent
  }
}

/** One PutObject per segment (no multipart). Needs: npm i @aws-sdk/client-s3 */
export class S3Uploader implements Uploader {
  private client: any;
  private PutObjectCommand: any;
  constructor(private readonly o: { bucket: string; region: string; endpoint: string; sse: string; kmsKeyId: string }) {}

  private async load() {
    if (this.client) return;
    const mod: any = await import('@aws-sdk/client-s3' as string);
    this.PutObjectCommand = mod.PutObjectCommand;
    this.client = new mod.S3Client({
      ...(this.o.region ? { region: this.o.region } : {}),
      ...(this.o.endpoint ? { endpoint: this.o.endpoint, forcePathStyle: true } : {}),
    });
  }

  async put(key: string, data: Buffer, sha256Hex: string): Promise<void> {
    await this.load();
    await this.client.send(
      new this.PutObjectCommand({
        Bucket: this.o.bucket,
        Key: key,
        Body: data,
        ContentType: 'application/gzip',
        ChecksumSHA256: Buffer.from(sha256Hex, 'hex').toString('base64'), // S3 verifies on receipt
        ...(this.o.sse ? { ServerSideEncryption: this.o.sse } : {}),
        ...(this.o.sse === 'aws:kms' && this.o.kmsKeyId ? { SSEKMSKeyId: this.o.kmsKeyId } : {}),
      }),
    );
  }
}

export function createUploader(cfg: Config): Uploader {
  if (cfg.storage === 's3') {
    return new S3Uploader({
      bucket: cfg.s3Bucket,
      region: cfg.s3Region,
      endpoint: cfg.s3Endpoint,
      sse: cfg.s3Sse,
      kmsKeyId: cfg.s3KmsKeyId,
    });
  }
  return new LocalUploader(path.join(cfg.dataDir, 'objects'));
}
