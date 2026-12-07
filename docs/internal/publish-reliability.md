# Publish identity and receipt reconciliation

This document describes the end-to-end publish reliability protocol added for the
submit → persist → live delivery → client acknowledgement path.

## Stable publish identity

A publisher may supply a caller-generated stable identity with:

* HTTP header `X-Publish-Id` (also accepted as `publish-id` query parameter or the
  standard `Idempotency-Key` header),
* the Go client option `client.WithPublishID(id)` / `client.WithIdempotencyKey(id)`,
* or the CLI flag `--publish-id` / `NTFY_PUBLISH_ID`.

The identity must be 8–128 characters from `[A-Za-z0-9._:-]`. It is independent of the
12-character server message ID and of `X-Sequence-ID`, which is used for notification
updates.

The server stores a `publish_receipts` row in the message cache database (schema version
18, SQLite and PostgreSQL). Receipt states are:

| State | Meaning |
|---|---|
| `received` | The stable identity was accepted and the attempt is being processed. |
| `persisted` | The message row was committed before live fan-out. |
| `delivered` | Local fan-out was handed to topic subscribers; `delivery_count` counts queued subscriber sends on this node. |
| `failed` | Synchronous message persistence was rejected. No live fan-out occurred for that attempt; the receipt retains the error. |

For a keyed immediate publish with caching enabled, the server now persists the message with
`Cache.AddMessages` before calling `dispatch`. Therefore a persistence rejection returns
HTTP 500 and cannot leave subscribers with a message that history cannot explain. The
receipt is marked `failed`.

## Query and idempotent retry

Query the durable result with:

```
GET /<topic>/publish-receipt/<publish-id>
```

The response is the receipt JSON, including the embedded message when the message row
exists. The route requires the same topic read authorization as `/<topic>/json`.

Retry the exact same request with the same `X-Publish-Id`:

* If the first attempt reached `persisted`/`delivered`, the server returns the original
  message and sets `X-Publish-Replay: true`; it does not insert another row or fan out
  again.
* If the first attempt was `failed` or interrupted before completion, the retry reuses the
  original server message ID and updates the receipt attempt. After persistence succeeds,
  delivery proceeds once.
* A key reused with a different normalized content fingerprint returns `409 Conflict`.

This makes a lost or truncated success acknowledgement recoverable: the client can query
the stable identity instead of blindly publishing a second copy.

## Client receipt decoding

`client.Client.PublishReader` no longer reads the success response through a fixed 4096-byte
limit. It decodes the complete JSON receipt with `json.Decoder` into `json.RawMessage` and
then into `client.Message`. Legal bodies containing many quotes and backslashes expand during
JSON escaping; a short body under the server's 4 KiB message limit can still produce a receipt
larger than 4096 bytes. Subscribe NDJSON scanner buffers were also raised to support large
lines.

`client.Config.HTTPClient` allows an alternate HTTP client/transport for in-process tests and
special deployments; normal callers continue to use `http.DefaultClient`.

## Verification

The automated scenario is `TestServer_PublishReliability_EndToEnd` in
`server/publish_reliability_e2e_test.go`. It uses the real `client.Client` and
`Server.handle` HTTP stack over `net.Pipe` (so the sandboxed verification environment does
not need TCP bind permission), and:

1. Publishes a body containing `"` and `\`, plus a 2802-byte escape-heavy body whose JSON
   receipt is 5758 bytes (larger than the old 4096 limit).
2. Installs a one-shot `Cache.SetAddMessageFault` rejection.
3. Asserts the failed receipt, zero live copies and zero history copies for the blocked
   attempt.
4. Restores writes and injects a truncated success acknowledgement for the retry.
5. Queries the receipt, retries with the same key, and asserts exactly one live/history copy.
6. Reopens a second `Server` against the same SQLite file and verifies the identity, message
   ID, delivery count and one history copy.
7. Publishes a normal short Chinese/ASCII text and verifies live delivery and receipt count.
8. Publishes a 5760-byte UTF-8 body without a filename, verifies automatic attachment
   conversion, downloads the attachment over the client HTTP stack and compares all bytes.

Run it with:

```bash
./scripts/verify-publish-reliability.sh
```

The machine-readable result is written to
`artifacts/publish-reliability-verification.json` and the verbose test log to
`artifacts/publish-reliability-verification.log`.
