// Usage: npx tsx scripts/read-segment.ts <file.seg.gz>   -> prints one JSON line per event
import { readFileSync } from 'node:fs';
import { gunzipSync } from 'node:zlib';
import { decodeSegment } from '../src/frame.js';

const file = process.argv[2];
if (!file) throw new Error('usage: read-segment <file.seg.gz>');
for (const r of decodeSegment(gunzipSync(readFileSync(file)))) {
  const utf8 = Buffer.from(r.body.toString('utf8'), 'utf8').equals(r.body);
  console.log(JSON.stringify({ ...r.meta, bodyEncoding: utf8 ? 'utf8' : 'base64', body: r.body.toString(utf8 ? 'utf8' : 'base64') }));
}
