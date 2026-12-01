# Webhook Receiver (v2)

Idempotent webhook receiver for high volume (target ~1 TB/day). Node.js 20+, Fastify, TypeScript.

v1 wrote one fsynced file per event. That cannot reach this volume (about 11,600 fsyncs/s at 1 KB events, billions of tiny S3 requests per day). v2 implements **Phase 1 ("Sink")** of the *Webhook Receiver: Solution Analysis and Optimisation Plan*, plus the groundwork for Phases 2 and 3.

## What changed from v1

| Area | v1 | v2 |
|---|---|---|
| Write path | 1 temp file + fsync + `link()` per event | Append to a segment log, **group commit** (one fsync per batch) |
| Storage | Local files, one per event | Segments sealed at 128 MB / 60 s, **gzip**, **one PUT** each to S3 |
| Dedupe | Existence of the event file | In-memory key set + durable index, 96 h window (config) |
| Body encoding | JSON string, UTF-8 check, base64 fallback | Raw bytes in a length-prefixed, CRC-checked frame |
| Failure behaviour | Request errors | `503` + `Retry-After` on overload or storage failure; never acks unstored data |
| Crash recovery | Wipe `tmp/` | Cut torn tail, seal, re-upload under the same key, rebuild dedupe |
| Ops | none | `/metrics`, quiet logging, load-test and segment-reader scripts |

## Quick start

```bash
npm install
cp .env.example .env          # set WEBHOOK_SECRET
npm test                      # 19 tests (pino-pretty is a dev dependency for readable logs)
npm run dev                   # or: npm run build && npm start
```

```bash
BODY='{"id":"evt_123","type":"payment.succeeded"}'
SIG=$(printf '%s' "$BODY" | openssl dgst -sha256 -hmac "change-me" -hex | sed 's/^.* //')
curl -i -X POST localhost:3000/webhook -H "content-type: application/json" -H "x-signature: $SIG" -d "$BODY"
# 1st -> 200 {"status":"accepted","id":"evt_123"}   2nd -> 200 {"status":"duplicate",...}
curl localhost:3000/metrics
```

With `STORAGE=local` (default) objects appear under `data/objects/`. Segments seal after 60 s (or on graceful shutdown), so you will not see one immediately.

## How it works

```
POST /webhook
  -> raw body kept as bytes
  -> HMAC check (constant time)                       401 on failure
  -> event ID: header -> Idempotency-Key -> body field -> (optional hash)   400 if none
  -> dedupe check                                     duplicate => 200
  -> encode frame, append to write buffer
  -> GROUP COMMIT: one write + one fsync per 5 ms / 1 MB batch
  -> reply 200                                        only after the fsync
  -> segment sealed at 128 MB or 60 s (*.open -> *.sealed)
  -> gzip (async), SHA-256, ONE PUT to object storage
  -> persist keys to dedupe index, delete local segment
```

**Group commit.** Concurrent requests share an fsync, so fsyncs/s is bounded by about 1000/`FLUSH_MS` (200/s at defaults) instead of one per event. Replies go out after the fsync.

**Frame format** (`src/frame.ts`): `u32 len | u32 crc32 | key[12] | u32 metaLen | meta JSON | raw body`. The CRC finds the last complete frame after a torn write; the key lets recovery rebuild the dedupe index without parsing JSON. Uploaded objects are the gzip of these frames. Read them with:

```bash
npm run read-segment -- path/to/node=node1/dt=2026-12-01/seg-...seg.gz   # one JSON line per event
```
or `decodeSegment(gunzipSync(buf))` from code. Bodies are base64 in this output only if they are not valid UTF-8.

**Dedupe.** A concurrent duplicate waits for the first copy's fsync before being acked, so a duplicate is never acknowledged ahead of a durable original. Keys are 96-bit truncated SHA-256 of the ID. They are persisted to `data/index/seen.log` only after the segment is in object storage; keys still in local segments are rebuilt from those segments at startup, so the two together cover every acked event in the window. Expired keys are dropped from memory every minute and from disk at startup.

**Crash safety.** On startup, `*.open` files are cut back to their last valid frame (anything after was never acked), sealed, and every `*.sealed` file is re-uploaded. The object key derives from the segment file name and gzip output is deterministic, so a replay overwrites the same object with the same bytes. Order is: upload, persist keys, delete local file; a crash at any point only causes a harmless repeat. An fsync or write error is treated as fatal (the process exits so a supervisor restarts it), because after a failed fsync the kernel may have dropped the data.

**Backpressure.** `MAX_PENDING_BYTES` (unflushed) and `MAX_BACKLOG_BYTES` (not yet uploaded) cap local growth; beyond them requests get `503` + `Retry-After`, which well-behaved senders retry. During a storage outage uploads retry with backoff (250 ms up to 30 s) while events keep landing on local disk.

**Object keys:** `<KEY_PREFIX>node=<NODE_ID>/dt=<YYYY-MM-DD>/seg-<ms>-<rand>.seg.gz`. One PUT per segment, no multipart.

## Configuration

All settings are in `.env.example`, with comments. Main ones: `STORAGE` (`local`/`s3`), `S3_*`, `DEDUPE_WINDOW_HOURS`, `FSYNC`, `FLUSH_MS`, `SEGMENT_MAX_*`, `MAX_*_BYTES`, `EVENT_ID_FALLBACK`.

For S3: `npm i @aws-sdk/client-s3`, set `STORAGE=s3`, `S3_BUCKET`, `S3_REGION`; credentials come from the normal AWS chain (IAM role recommended). Uploads send a SHA-256 checksum that S3 verifies, and server-side encryption (`AES256` or `aws:kms`).

Per-provider settings:

| Provider | SIGNATURE_HEADER | SIGNATURE_PREFIX | SIGNATURE_ENCODING | Event ID |
|---|---|---|---|---|
| GitHub | `x-hub-signature-256` | `sha256=` | hex | header `x-github-delivery` |
| Razorpay | `x-razorpay-signature` | (none) | hex | header `x-razorpay-event-id` |
| Generic | `x-signature` | (none) | hex | body field `id` |

Stripe signs `timestamp.body` in a `t=...,v1=...` header, so it needs a small custom verifier. Confirm header names in each provider's docs.

## Guarantees (read this)

| Failure | Result |
|---|---|
| Process crash / `kill -9` / power loss (`FSYNC=true`) | No acked event lost (tested, including a real `kill -9` under load) |
| Storage outage | No loss; backlog on local disk, `503` beyond the cap |
| Duplicate within window, same process | Stored once |
| **Host or disk loss** | **Can lose events not yet uploaded, up to ~`SEGMENT_MAX_SECONDS`** |
| **More than one instance** | **Dedupe is per process. Do not run several instances against the same stream of events yet** |

The last two rows are the deliberate limits of Phase 1. Close them with Phases 2 and 3 below. If losing about a minute on host failure is acceptable and you run **one** instance, this version is the plan's relaxed option A and you can stop here.

Memory: the dedupe set costs about 100 bytes per ID in the window. That is fine up to roughly tens of millions of IDs (10 KB+ events). At 1 KB events (about 4 billion IDs per 4 days) use the Phase 3 on-disk store.

## Logs

After `npm run dev` you will see (with `LOG_PRETTY=true`, `LOG_REQUESTS=true` from `.env.example`):

```
12:00:00.100 INFO: webhook receiver ready: POST /webhook | storage=local dir=./data/objects | fsync=true ...
12:00:05.210 INFO: webhook  status=200 result="accepted" id="evt_123" bytes=48 ms=6.2
12:00:06.004 INFO: webhook  status=200 result="duplicate" id="evt_123" bytes=48 ms=0.2
12:00:10.000 INFO: stats: 1 ev/s accepted, 1 dup, 0 503, 1 fsyncs, 0 uploads, backlog 0.0 MB, queue 0, dedupe keys 1
12:01:05.300 INFO: segment sealed: seg-...sealed (1 KB)
12:01:05.340 INFO: uploaded webhooks/node=node1/dt=2026-12-01/seg-....seg.gz: 1 events, 1 KB -> 0 KB gz, 12 ms
```

Rejections (`401`, `400`) log at `warn`, `503` and server errors at `error`, upload failures and recovery at `warn`. For production set `LOG_PRETTY=false` (JSON) and `LOG_REQUESTS=false`; the stats line stays and is cheap. Settings: `LOG_LEVEL`, `LOG_PRETTY`, `LOG_REQUESTS`, `STATS_INTERVAL_SECONDS`.

Note: a segment is sealed and uploaded after 60 s (`SEGMENT_MAX_SECONDS`). For a quicker demo set `SEGMENT_MAX_SECONDS=5`. Data is already safe on disk before that.

## Operations

- `GET /healthz`, `GET /metrics` (accepted, duplicates, overloaded, fsyncs, segmentsUploaded, uploadFailures, bytesUploaded, backlogBytes, uploadQueue, dedupeKeys). Alert on `uploadFailures` rising, `backlogBytes` approaching `MAX_BACKLOG_BYTES`, and any `overloaded`.
- Run under a supervisor (systemd, Kubernetes) with a **persistent disk** for `DATA_DIR`; restart on exit. Use `SIGTERM` to stop: it flushes, seals and drains uploads for up to 30 s.
- Use encrypted volumes: raw payloads often hold secrets. Credential headers (`authorization`, `cookie`, ...) are never stored.
- Raise the file-descriptor limit and put the app behind a keep-alive load balancer; set `trustProxy` in `src/server.ts` if you need client IPs.
- Event-ID fallback `hash` merges two different events with identical bytes. Enable it only per trusted sender.

## Load testing (Phase 0)

```bash
npm run build && npm start &
npm run loadtest -- http://localhost:3000/webhook 64 60 1024 20   # conns, seconds, body bytes, % duplicates
```
Run it from a separate machine for real numbers, at 1, 10 and 100 KB, and record events/s, p99 and `fsyncs` from `/metrics`. In the development sandbox (load generator and server sharing one small CPU) it sustained about 5,000 events/s at 1 KB, p99 about 58 ms, with ~940 fsyncs for 40,000 requests (~43 events per fsync). This is a smoke check, not a capacity figure.

## Code map

```
src/config.ts          env parsing and validation
src/signature.ts       HMAC verification (unchanged)
src/handler.ts         verify -> event ID -> pipeline.submit; maps failures to 503
src/pipeline.ts        dedupe + writer + upload queue + recovery + backpressure
src/segment-writer.ts  group-commit append, rotation, fatal-on-fsync-error
src/frame.ts           frame encode/decode, CRC, dedupe key
src/dedupe.ts          windowed key set + durable seen.log
src/uploader.ts        LocalUploader, S3Uploader (swap point for other storage)
src/server.ts          Fastify wiring, /metrics, graceful shutdown
scripts/               loadtest.ts, read-segment.ts
test/receiver.test.ts  19 tests (see below)
```

Tests cover signatures, validation, ID extraction, header redaction, binary bodies, 50-way concurrent duplicates, restart dedupe, group commit, size sealing, crash recovery with a torn tail, deterministic replay, upload outages, `close()` during a permanent outage, backpressure and the HTTP layer.

## Roadmap (from the analysis document)

| Phase | Status | Remaining work |
|---|---|---|
| 0 Baseline | Tooling ready | Run `loadtest` on target hardware; settle payload size, retention, budget, sender retry windows |
| 1 Sink | **Done** | Host-loss limit remains by design |
| 2 Stream in front | Not started | Add a `StreamSink` (Kinesis or Kafka-compatible) that `submit()` writes to, replying after confirmation; today's `Pipeline` becomes the consumer. Needs the Phase 2 spike to pick the stream |
| 3 Owner dedupe | Not started | Partition by hash of event ID; replace `DedupeIndex` with an on-disk store committed atomically with the stream offset; rebuild from S3 segments (their frames already carry event keys); key objects by partition and offset range |
| 4 Scale and harden | Partly | Several ingest processes (needs Phases 2-3), metrics export, alerts, runbook, soak and burst tests |

Not verified in this repo: the S3 uploader (needs real credentials; the interface is exercised via `LocalUploader` and failure-injecting fakes), behaviour at 1 TB/day, and fsync speed on your hardware.
