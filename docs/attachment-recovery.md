# Attachment transfer, replacement and expiry semantics

This document describes the recoverable upload (transfer) and replacement protocol
used by the attachment store (`attachment/`), how storage space is accounted for,
and how expiry is enforced consistently across downloads (`GET`/`HEAD`), message
history and background cleanup.

## 1. Physical resources vs. logical file IDs

Two different identities must not be conflated:

* **File ID (logical identity):** the 12-character message ID embedded in the
  `/file/<id>` URL. Replacing an attachment reuses the same file ID; the old and
  new payloads are two different physical resources that happen to share a name.
* **Resource key (physical identity):** the concrete bytes in the backend. They
  are named by a content-derived key (`sha256-<hexdigest>`). Two file IDs whose
  contents are byte-identical reference the same resource and occupy the space
  once; replacing a file ID only frees space when its old resource is no longer
  referenced by any file ID.

A persisted **index** (`index.json`) holds the mapping
`file ID -> resource key` plus the byte size of every resource.

Consequences:

* Re-writing the same file ID never double-counts space: the store recomputes the
  total from physical resources (one entry per unique resource key), not from the
  number of writes.
* Removing (or replacing) a file ID deletes its old resource only if no other
  file ID references it. A new version can therefore never be deleted by an
  operation against the old version.
* Quota is recomputed from the index/backend on every sync and on startup, so an
  interrupted process always reconciles the in-memory counters with the bytes
  actually present in the backend.

## 2. Recoverable transfer plan

Every write is described by a transfer plan that is observable and restartable.
Plans are persisted in the backend (`plans/` prefix / `.ntfy-plans` directory)
as JSON documents and exposed through `Store.Plans()` / `Store.Plan(id)`.

### Plan states

| State       | Meaning                                                        |
|-------------|----------------------------------------------------------------|
| `uploading` | Bytes are being streamed into a staging object                 |
| `committing`| Staging upload finished; the index switch is in progress       |
| `completed` | The file ID now points at the new resource; plan kept briefly  |
| `failed`    | The upload hit an error (limit, truncated body, I/O error)     |

### Protocol for `Write(id, ...)` (also covers replacement)

1. Create a plan with a unique staging key (`staging/<plan-uuid>`) and persist
   it in state `uploading`.
2. Stream the body through the existing limiters into the staging object while
   a hashing wrapper computes the content hash and counts bytes.
3. On any error (limiter, short body, backend failure) mark the plan `failed`,
   delete the staging object and return the error. The previous committed
   resource for `id` is never touched, so a failed/interrupted replacement keeps
   the original artifact fully readable.
4. Persist the plan as `committing` with the computed resource key and size,
   then:
   * if the key already exists, the staging copy is deleted (dedup: no extra
     space is used);
   * otherwise the staging object is promoted to `resources/<key>`;
   * the index atomically switches `id` to the new key; if `id` previously
     pointed at another resource whose reference count drops to zero, that
     resource is deleted.
5. Mark the plan `completed`.

### Restart / interruption recovery

On startup (and on every periodic sync) the store loads the index and all plans:

* `uploading` plans are marked `failed` and their staging objects are deleted;
* `committing` plans are resumed: the staging object is promoted and the index
  switch is applied idempotently;
* `failed` plans and their staging objects are garbage collected;
* `completed` plans are removed after they have served their audit purpose.

Because staging objects and plan documents use random keys, concurrent writes
for the same file ID never overwrite each other's uploads; the last writer to
reach the commit step wins the index entry, and the loser's resource is either
shared (identical content) or garbage collected.

## 3. Expiry semantics

Expiry is driven solely by the message database, the single source of truth
shared by all cluster nodes:

* A row is *active* while `attachment_expires > now AND attachment_deleted = 0`.
* The manager marks expired rows `attachment_deleted = 1`
  (`MarkExpiredAttachmentsDeleted`); no file is deleted at that moment.
* The store's sync deletes physical resources that no active file ID references,
  honoring the orphan grace period for objects modified recently.

The same active set is enforced in every place an attachment is observable:

* **GET/HEAD download:** `handleFile` resolves the message first and returns
  `404` when the attachment is expired or marked deleted, before any bytes or
  `Content-Length` are sent. An expired file therefore cannot be downloaded or
  size-probed while it waits for background cleanup.
* **Message history:** `readMessage` reads `attachment_deleted`; once an
  attachment is expired/deleted the message is returned without attachment
  metadata. External attachments (`Expires == 0`) are never expired.
* **Background cleanup / quota:** `AttachmentsWithSizes` only returns active
  attachments, so hydration and sync never count expired bytes, regardless of
  whether the resource has been physically removed yet.

## 4. End-to-end scenario covered by tests

1. Publish an attachment, then replace it under the same file ID.
   `Store.Plans()` shows a `completed` plan with staging key, resource key and
   byte counts; interrupting an upload leaves a `failed` plan, no quota change
   and the original bytes intact.
2. Let the attachment expire without running cleanup: GET and HEAD return 404
   and message history no longer carries attachment metadata, while the
   underlying file is still present and excluded from quota.
3. Restart the store/server: pending plans are recovered, the expired resource
   is reaped by sync, the new version remains downloadable, and the reported
   total size equals the bytes physically present in the backend.
