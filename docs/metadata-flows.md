# Metadata Layer — Schema & Concurrency Flows

This document details the PostgreSQL metadata schema (`migrations/00001_init.sql`) and the transactional concurrency, zero-copy assembly, and pagination flows implemented in `internal/metadata/postgres/`.

---

## 1. Entity Relationship Diagram (6 Tables)

<p align="center">
  <img src="assets/schema-erd.svg" alt="Go-S3-Engine PostgreSQL 6-Table ERD" width="100%" />
</p>

Key schema invariants:
- **`objects.key COLLATE "C"` + `PRIMARY KEY (bucket_id, key)`:** Maintains a B-tree ordered key index sorted strictly by UTF-8 byte order (matching AWS S3 `ListObjectsV2`).
- **Fresh `object_id` UUID on every overwrite:** Cleanly separates superseded `object_segments` rows from the new version inside the overwrite transaction.
- **`ON DELETE CASCADE` on `multipart_upload_sessions.bucket_id`:** Ensures `DeleteBucket` never fails on historical `completed`/`aborted` rows after verifying zero `objects` and zero `active` uploads.
- **Partial Indexes (`WHERE status = 'active'`):** Keeps active-upload checks for `DeleteBucket` and stale-upload scans for the Multipart Janitor compact and fast even with millions of closed historical rows.
- **`blob_id` Indexes on `object_segments` and `multipart_parts`:** Prevents sequential scans during Orphan Scanner verification.

---

## 2. Core Transactional & Query Flows

<p align="center">
  <img src="assets/metadata-flows.svg" alt="Go-S3-Engine PostgreSQL Metadata and Concurrency Flows" width="100%" />
</p>

### Flow 1 — Bucket Lifecycle (`store.go`)
- **`CreateBucket`:** Inserts into `buckets`; catches PostgreSQL `23505` (unique violation) and checks `owner_key` to distinguish `BucketAlreadyOwnedByYou` from `BucketAlreadyExists`.
- **`DeleteBucket`:** Runs inside a transaction:
  1. Locks the bucket row with `SELECT id, owner_key FROM buckets WHERE name = $1 FOR UPDATE`.
  2. Verifies ownership (`owner_key == caller`).
  3. Verifies zero `objects` and zero `active` `multipart_upload_sessions` (via partial index).
  4. Executes `DELETE FROM buckets` (`ON DELETE CASCADE` cleans historical `completed`/`aborted` rows).

### Flow 2 — `PutObject` Concurrent Overwrite (`objects.go`)
Runs inside a `READ COMMITTED` transaction (shared with `CompleteMultipartUpload` via `upsertObjectTx`):
1. `SELECT object_id FROM objects WHERE bucket_id = $1 AND key = $2 FOR UPDATE`.
2. **If a row exists:**
   - If `If-None-Match: *` is set → return `ErrPreconditionFailed` (`412`); the service layer enqueues the newly written blob to `gc_queue`.
   - Otherwise, execute `DELETE FROM object_segments WHERE object_id = $old RETURNING blob_id`, enqueue all superseded blobs into `gc_queue` (`not_before = now() + 15m`), `UPDATE objects` to the new `object_id`, and `INSERT` the new segment(s) in the **same transaction**.
3. **If no row exists:**
   - Execute `INSERT INTO objects ... ON CONFLICT (bucket_id, key) DO NOTHING`.
   - If `RowsAffected == 1` → insert segment(s) and commit.
   - If `RowsAffected == 0` (lost a concurrent insert race) → return `ErrPreconditionFailed` when `If-None-Match: *` is set, or loop back to step 1 (`SELECT ... FOR UPDATE`) to cleanly overwrite the winner.

### Flow 3 — `GetObject` & `DeleteObject` (`objects.go`)
- **`GetObject`:** Reads `objects` and ordered `object_segments ORDER BY seq ASC` so `blob.StreamSegments` can lazily open one file at a time and perform `O(1)` `file.Seek` for byte-range requests.
- **`DeleteObject`:** Locks the row with `FOR UPDATE`. Returns `nil` if absent (idempotent `204 No Content`). If present, deletes `object_segments RETURNING blob_id`, enqueues blobs to `gc_queue`, and deletes the `objects` row.

### Flow 4 — `ListObjectsV2` Seek-Jump & Stateless `ContinuationToken` (`objects.go`, `token.go`)
S3 has no directory table — keys are flat strings ordered by UTF-8 bytes in the `(bucket_id, key COLLATE "C")` B-tree index.
1. **Range bounds:** Computes `upper = PrefixUpperBound(prefix)` (incrementing the trailing UTF-8 rune, e.g. `"logs/"` → `"logs0"`) and scans `WHERE bucket_id = $1 AND key >= / > $cursor AND key < $upper ORDER BY key ASC`.
2. **`O(log M)` Seek-Jump:** When `delimiter` is set (single ASCII byte `0x01..0x7E`, typically `/`) and a key contains `delimiter` after `prefix`, the query records the `CommonPrefix` (e.g. `"logs/"`), increments its trailing byte (`0x2F` `'/'` → `0x30` `'0'` → `"logs0"`), and jumps directly to `key >= 'logs0'` — skipping millions of nested keys in a single B-tree lookup.
3. **Stateless HMAC `ContinuationToken`:** Encodes `{"k": cursor, "g": useGTE}` as `base64url(JSON) + "." + base64url(HMAC-SHA256)`.
   - `g = false` (`omitempty`): page ended on a normal `Object` → next page queries `key > cursor`.
   - `g = true`: page ended on a `CommonPrefix` jump → next page queries `key >= cursor` so exact-match keys like `"logs0"` are never skipped and pagination never loops infinitely.

### Flow 5 — Multipart Locking & Zero-Copy Assembly (`multipart.go`)
Blobs are always streamed and `fsync`ed to disk **before** starting a DB transaction.
- **`UpsertMultipartPart` (`FOR SHARE`):** Locks the `multipart_upload_sessions` row with `FOR SHARE`, allowing multiple parts to upload concurrently while blocking `Complete` or `Abort` from racing mid-insert. Replacing an existing `part_number` enqueues its previous `blob_id` to `gc_queue`.
- **`CompleteMultipartUpload` (`FOR UPDATE`):** Acquires an exclusive row lock:
  - If already `completed`, immediately returns the persisted `result_etag` (idempotent retry).
  - Validates ascending part order, ETag match, minimum part size (`5 MiB` except last part), and maximum object size.
  - Computes the S3 multipart ETag (`hex(md5(concat(raw_part_md5s))) + "-" + N`).
  - Reuses part `blob_id`s directly inside `object_segments` (**zero-copy**), enqueues unselected parts and any overwritten object blobs into `gc_queue`, deletes `multipart_parts`, and marks the upload `completed`.
- **`AbortMultipartUpload` (`FOR UPDATE`):** Marks the upload `aborted`, deletes `multipart_parts RETURNING blob_id`, and enqueues all part blobs into `gc_queue`.

### Flow 6 — Background Worker Queries (`workers.go`)
- **GC Worker:** `ClaimExpiredGC` fetches up to 500 due entries via `FOR UPDATE SKIP LOCKED`, skips leased blobs, unlinks files, and deletes rows via `DeleteGCEntries`.
- **Orphan Scanner:** `FilterReferencedBlobs` checks batches of disk `blob_id`s (`mtime > 2h`) against both `idx_object_segments_blob_id` and `idx_multipart_parts_blob_id` via `UNION`.
- **Multipart Janitor:** `AbortStaleMultipartUploads` aborts `active` uploads older than 7 days (`FOR UPDATE SKIP LOCKED`, moving part blobs to `gc_queue`), and `PruneClosedMultipartUploads` removes expired `completed`/`aborted` history rows to prevent table bloat.
