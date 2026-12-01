import { promises as fs } from 'node:fs';

/**
 * fsync a directory so created/renamed/deleted entries survive power loss (Linux/macOS).
 * Windows forbids it (EPERM) and NTFS journals metadata, so it is skipped there.
 */
export async function syncDir(dir: string): Promise<void> {
  if (process.platform === 'win32') return;
  let h;
  try {
    h = await fs.open(dir, 'r');
    await h.sync();
  } catch (err) {
    const code = (err as NodeJS.ErrnoException).code ?? '';
    if (!['EPERM', 'EINVAL', 'EISDIR', 'ENOTSUP', 'EACCES'].includes(code)) throw err;
  } finally {
    await h?.close();
  }
}

export const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
