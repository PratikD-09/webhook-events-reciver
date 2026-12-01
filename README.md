# Webhook Receiver

Generic, idempotent webhook receiver. Node.js + Fastify + TypeScript. Events are stored on disk.

## Run

```bash
npm install
cp .env.example .env      # edit WEBHOOK_SECRET etc.; npm run dev and npm start load it automatically
npm test
npm run dev               # or: npm run build && npm start
```

## Try it

```bash
BODY='{"id":"evt_123","type":"payment.succeeded"}'
SIG=$(printf '%s' "$BODY" | openssl dgst -sha256 -hmac "change-me" -hex | sed 's/^.* //')

curl -i -X POST localhost:3000/webhook \
  -H "content-type: application/json" -H "x-signature: $SIG" -d "$BODY"
# first call  -> 200 {"status":"accepted","id":"evt_123"}
# second call -> 200 {"status":"duplicate","id":"evt_123"}
```

## Request flow

1. Raw body is kept as bytes (no JSON re-serialization) so the HMAC matches what the sender signed.
2. Signature checked in constant time -> `401` if wrong.
3. Event ID taken from `EVENT_ID_HEADER`, then `Idempotency-Key`, then `EVENT_ID_FIELD` in the JSON body -> `400` if none.
4. Saved once. Duplicates return `200` so the sender stops retrying.

## Storage

`data/events/<aa>/<sha256(id)>.json`. Written to `data/tmp`, fsynced, then published with `link()`, which fails atomically if the file exists. Concurrent duplicates can't both win, and a crash can't leave a half-written event.

## Per-provider settings

| Provider | SIGNATURE_HEADER | SIGNATURE_PREFIX | SIGNATURE_ENCODING | EVENT_ID |
|---|---|---|---|---|
| GitHub | `x-hub-signature-256` | `sha256=` | hex | header `x-github-delivery` |
| Razorpay | `x-razorpay-signature` | (none) | hex | header `x-razorpay-event-id` |
| Generic | `x-signature` | (none) | hex | body field `id` |

Stripe signs `timestamp.body` in a `t=...,v1=...` header, so it needs a small custom verifier. Check each provider's docs for the exact header names before relying on this table.

## Limits of this version (single node)

- Dedupe is per machine. Multiple instances need a shared store (Redis `SET NX`, DB unique key) or shared storage.
- One fsync per event caps throughput. For very high volume, put a queue in front and write batched, compressed files to object storage.
