# Device token access lifecycle

This document describes the verifiable lifecycle for a device credential used with ntfy subscriptions.

## Identity and live connections

A bearer token authenticates an HTTP request through `user.Manager.AuthenticateToken`. The returned
`user.User` carries the raw token in `User.Token`. When a JSON/SSE/WebSocket subscription is
registered, `server.topic.topicSubscriber` records that credential in addition to the account ID.

Token revocation is therefore scoped to one credential:

- Deleting a token removes the `user_token` row, so new authentication requests fail with 401.
- The management handler calls `Server.cancelTokenSubscribers(token)`, which cancels only topic
  subscribers whose recorded credential equals that token.
- Other tokens for the same user (for example a second device) keep their subscriptions.
- A one-second server reaper reconciles long-lived streams with the database. It closes streams
  whose token was deleted out-of-band (CLI/another node) or whose `expires` timestamp has passed.
  Shortening an expiry to a future time is enforced when the deadline is reached; moving it to the
  past cancels immediately.

## Usage records

Successful token authentication enqueues a coalesced `TokenUpdate{LastAccess, LastOrigin}`. The
background writer batches these updates into one SQLite/PostgreSQL transaction.

If a batch write fails, the snapshot is merged back into the in-memory queue instead of being
discarded. The newest observation for each token wins, and the next writer tick retries the batch.
Graceful `Manager.Close` waits for the writer loop and attempts a final drain before closing the
database.

`LastAccess` and `LastOrigin` are updated only for successful token authentication, using the
request IP extracted according to `behind-proxy` configuration. Failed authentication with a revoked
or expired credential does not create usage evidence.

Authentication observations are coalesced before they reach the database. If a token is revoked
before the next writer tick, the pending observation is incorporated into the revocation basis, so
the displayed last access/source still reflects the real use rather than an older committed row.

## Revocation basis and restart safety

`user_token_revocation` is written in the same transaction as `user_token` deletion. It stores:

- SHA-256 hash of the raw token;
- a short non-secret prefix for display and reconciliation;
- label, reason, actor user/management-token hashes;
- expiry and last observed access/source at revocation time;
- revocation timestamp.

The management account response includes active `tokens` (with last access/origin/expiry) and
`token_revocations` (the checkable revocation basis). The web account page renders both tables.

A late token-access batch is an `UPDATE user_token ... WHERE token = ?`; after deletion it affects
zero rows and never inserts or revives the credential. Restart reloads only `user_token` for
authentication; the tombstone remains in `user_token_revocation`. The account token list reads
revocations from the primary database, so a freshly revoked token is visible immediately even when
a PostgreSQL read replica is configured.

## Reproducible drill

Run:

```bash
./scripts/verify-device-access-lifecycle.sh
```

The drill is implemented in:

- `user/token_lifecycle_test.go`: failed-batch retention/retry, revocation tombstone, late update
  no-resurrection, and close-time drain;
- `server/device_token_lifecycle_test.go`: two real device subscriptions, management revocation of
  one token, comparison of a new 401 request with closure of the original stream, continued delivery
  to the other device, a SQLite trigger that interrupts one usage batch, recovery and list reopen,
  server restart plus late audit, and a shortened-expiry connection stop.

The script writes the full `go test -v` evidence to `artifacts/device-access-lifecycle.log`.
