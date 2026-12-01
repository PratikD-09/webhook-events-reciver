// Phase 0 baseline. Usage: npx tsx scripts/loadtest.ts [url] [connections] [seconds] [bodyBytes] [dupPercent]
import { createHmac, randomUUID } from 'node:crypto';
import http from 'node:http';

const [url = 'http://localhost:3000/webhook', conns = '64', secs = '30', size = '1024', dup = '0'] = process.argv.slice(2);
const secret = process.env.WEBHOOK_SECRET ?? 'change-me';
const agent = new http.Agent({ keepAlive: true, maxSockets: Number(conns) });
const lat: number[] = [];
const codes: Record<string, number> = {};
const end = Date.now() + Number(secs) * 1000;
let recent: string[] = [];

function one(): Promise<void> {
  const id = recent.length && Math.random() * 100 < Number(dup) ? recent[Math.floor(Math.random() * recent.length)] : randomUUID();
  if (recent.length < 1000) recent.push(id);
  const body = JSON.stringify({ id, pad: 'x'.repeat(Math.max(0, Number(size) - 60)) });
  const sig = createHmac('sha256', secret).update(body).digest('hex');
  const t0 = performance.now();
  return new Promise((resolve) => {
    const req = http.request(url, { method: 'POST', agent, headers: { 'content-type': 'application/json', 'x-signature': sig } }, (res) => {
      res.resume();
      res.on('end', () => {
        lat.push(performance.now() - t0);
        codes[res.statusCode!] = (codes[res.statusCode!] ?? 0) + 1;
        resolve();
      });
    });
    req.on('error', () => { codes.error = (codes.error ?? 0) + 1; resolve(); });
    req.end(body);
  });
}

async function worker() { while (Date.now() < end) await one(); }
await Promise.all(Array.from({ length: Number(conns) }, worker));
lat.sort((a, b) => a - b);
const q = (p: number) => lat[Math.min(lat.length - 1, Math.floor(lat.length * p))]?.toFixed(1);
console.log({ requests: lat.length, perSec: Math.round(lat.length / Number(secs)), p50ms: q(0.5), p99ms: q(0.99), codes });
