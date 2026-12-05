# Project Memory — Mini Object Storage (S3-Compatible) in Go

> Living memory log for `/Users/ngntu10/vscode/Go-S3-Engine` (`module github.com/ngntu10/Go-S3-Engine`).
> Keep this file updated continuously after every milestone, design decision, schema change, bug/pitfall discovery, or benchmark run.

---

## 1. Current Status & Working Preferences

- **Working Style (IMPORTANT):** Always go **step-by-step** — brainstorm & explain the design/concepts of each module first (using concrete examples/diagrams), wait for user understanding & confirmation, and **only then** write code for that single module. Keep tests minimal (only smoke/core main-flow tests, no exhaustive/detailed edge-case test suites unless asked).
- **Local Dev Environment:** macOS `darwin/arm64` (APFS), Go `1.27.4` at `/opt/homebrew/bin/go`. (Use Linux VM / VPS for XFS/ext4 `warp` + `fio` benchmarks and `LazyFS`/`dm-flakey` tests.)
- **README & Visuals Convention:** Public `README.md` is 100% English and describes the complete unified architecture (no "Mốc" labels), with spacious icon-first animated SVGs on pure white background (`docs/assets/architecture.svg`, `docs/assets/datapaths-techstack.svg`, `docs/assets/schema-erd.svg`).
- **Active Milestone:** Mốc 1 — Single-Node Mini Object Storage (Go + PostgreSQL + Local FS)
- **Progress Checklist:**
  - [x] **Docs & Visuals:** Full English `README.md` + animated `architecture.svg`, `datapaths-techstack.svg`, and draw.io-style `schema-erd.svg`.
  - [x] **Step 0 — Code Architecture & Scaffolding:** `go.mod`, `Makefile`, `docker-compose.yml`, `.env.example`, `.gitignore`, `deploy/prometheus/prometheus.yml`, plus `internal/blob/store.go` & `internal/metadata/store.go` interfaces.
  - [x] **Step 1 — Metadata Schema (6 Tables):** `migrations/00001_init.sql` (goose) reviewed & verified against all mandatory indexes & `ON DELETE CASCADE`.
  - [x] **Step 2 — LocalFS BlobStore:** `internal/blob/uuidv7.go`, `internal/blob/lease.go`, `internal/blob/reader.go`, `internal/blob/localfs/store.go` + unit tests (`go test -race ./internal/blob/...` passing, including bit-rot hold-last-chunk test).
  - [x] **Step 3 — Auth (`internal/auth`):** Implemented `credentials.go` (AES-256-GCM), `redact.go`, `sigv4.go` (Authorization header + Presigned URL, `content-length` fallback, constant-time `hmac.Equal`, 15m clock skew) + main-flow test verified against real `aws-sdk-go-v2/aws/signer/v4` (`go test -race ./...` passing).
  - [ ] **Step 4 (NEXT) — Metadata Store (`internal/metadata/postgres`):** Brainstorm first, then implement `pgx/v5` store (`FOR UPDATE`/`FOR SHARE`, `ListObjectsV2` range seek & HMAC continuation token, zero-copy multipart, GC/janitor queries).
  - [ ] **Step 5 — Service & Protocol (`internal/service`, `internal/protocol`):** Brainstorm first, then implement `ObjectService`, custom `http.Handler`, `aws-chunked`, S3 XML, Range, `Expect: 100-continue`, Slowloris per-chunk deadlines.
  - [ ] **Step 6 — Workers, Entrypoint & Verification:** `internal/workers` (GC, Orphan Scanner, Multipart Janitor, Startup Cleanup), `cmd/s3server`, `cmd/crash-harness`, integration/chaos tests, and Linux benchmarks (`warp` + `fio`).

---

## 2. Mốc 1 Completion Criteria (Exit Gate to Mốc 2)

- [ ] `aws s3 cp`, `ls --recursive`, `rm`, `sync`, `presign` pass against `--endpoint-url`.
- [ ] Integration test suite using `aws-sdk-go-v2` (and optionally AWS SDK for Java v2) passes completely.
- [ ] Upload 5 GiB file via multipart within `GOMEMLIMIT=512MiB` (bounded memory verified).
- [ ] Crash test (`cmd/crash-harness`): 1,000 random `kill -9` kills during concurrent writes — zero corrupted objects, zero metadata pointing to missing blobs, all `200 OK` writes verified readable with valid checksum.
- [ ] README publishes throughput & `p50`/`p95`/`p99` for PUT and GET at `4 KiB`, `1 MiB`, `64 MiB` (plus `1 GiB` and `fio` disk baseline, full hardware/OS/Go specs).
- [ ] All architectural decisions documented as ADRs.

---

## 3. Supported S3 API Surface (Path-Style `http://host:9000/<bucket>/<key>`)

| Operation | Rules / Notes |
|---|---|
| `ListBuckets`, `CreateBucket`, `HeadBucket` | S3 bucket naming rules: 3–63 chars, lowercase letters, digits, `.`, `-`. |
| `DeleteBucket` | Only when bucket has 0 objects and 0 `active` multipart uploads. Lock bucket `FOR UPDATE`. |
| `PutObject` | Max `5 GiB`. Verify `Content-MD5` if provided. Verify `x-amz-content-sha256` if hex. Support `If-None-Match: *` (create-only). Support `aws-chunked`. |
| `GetObject` | Single byte range (`bytes=a-b`, `bytes=a-`, `bytes=-n`) → `206`. Conditional headers: `If-Match` (412), `If-None-Match` (304), `If-Modified-Since`. Full GET verifies CRC32C holding last chunk. |
| `HeadObject` | Same headers & conditional logic as `GetObject`, no body. |
| `DeleteObject` | Idempotent: returns `204 No Content` even if key does not exist. |
| `ListObjectsV2` | `prefix`, `delimiter` (1 ASCII char `0x01..0x7E`), `max-keys` (max 1,000), `continuation-token`, `start-after`, `encoding-type=url`. |
| `CreateMultipartUpload` | Inserts `active` upload row, returns `UploadId`. |
| `UploadPart` | Part size `5 MiB`–`5 GiB` (last part may be smaller), part number `1..10000`. Lock upload `FOR SHARE`. |
| `CompleteMultipartUpload` | Lock upload `FOR UPDATE`. Idempotent retry via `result_etag`. Zero-copy segment assembly. Total object size `<= max_object_size` (default `50 GiB`). |
| `AbortMultipartUpload` | Lock upload `FOR UPDATE`, mark `aborted`, move all part blobs to `gc_queue`. |
| `ListParts` | Lists uploaded parts for an active upload. |
| `DeleteObjects` *(stretch)* | Batch delete up to 1,000 keys in one request. |

### Key & ETag Conventions
- **Key limit:** Max `1,024` UTF-8 bytes.
- **PutObject ETag:** Hex-encoded MD5 of object content (quoted in HTTP header).
- **Multipart ETag:** Hex-encoded MD5 of the concatenated raw binary MD5 bytes of each part, suffixed with `-N` where `N` is the number of parts.

### S3 XML Error Codes
Every error response returns S3 XML including `RequestId`, and sets response header `x-amz-request-id`.

| Code | HTTP | Condition |
|---|---|---|
| `NoSuchBucket`, `NoSuchKey`, `NoSuchUpload` | 404 | Resource not found |
| `BucketNotEmpty` | 409 | Deleting bucket with objects or active multipart uploads |
| `BucketAlreadyOwnedByYou` | 409 | Creating a bucket already owned by caller |
| `PreconditionFailed` | 412 | `If-Match` or `If-None-Match: *` failed |
| `InvalidRange` | 416 | Range outside object size (include `Content-Range: bytes */<size>`) |
| `BadDigest` | 400 | MD5 mismatch against `Content-MD5` (or bad checksum) |
| `IncompleteBody` | 400 | Received byte count != `Content-Length` |
| `EntityTooSmall`, `InvalidPart`, `InvalidPartOrder` | 400 | Invalid part list on `CompleteMultipartUpload` |
| `SignatureDoesNotMatch`, `RequestTimeTooSkewed`, `AccessDenied` | 403 | Auth / clock skew (>15m) / bucket ownership violation |
| `SlowDown` | 503 | Disk watermark breached, PG overloaded/pool timeout, or concurrent upload limit exceeded |

---

## 4. Reference PostgreSQL Schema (6 Tables, with Mandatory Fixes)

```sql
CREATE TABLE buckets (
    id         bigserial PRIMARY KEY,
    name       text NOT NULL UNIQUE,
    owner_key  text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE objects (
    bucket_id     bigint NOT NULL REFERENCES buckets(id),
    key           text COLLATE "C" NOT NULL,
    object_id     uuid NOT NULL UNIQUE, -- newly generated on every overwrite
    size          bigint NOT NULL,
    etag          text NOT NULL,
    content_type  text,
    user_meta     jsonb NOT NULL DEFAULT '{}',
    last_modified timestamptz NOT NULL,
    PRIMARY KEY (bucket_id, key)
);

CREATE TABLE object_segments (
    object_id uuid NOT NULL,
    seq       int NOT NULL,             -- 0 for PutObject, 0..N-1 for multipart
    blob_id   uuid NOT NULL,
    length    bigint NOT NULL,
    crc32c    int NOT NULL,
    PRIMARY KEY (object_id, seq)
);
CREATE INDEX idx_object_segments_blob_id ON object_segments (blob_id);

CREATE TABLE multipart_uploads (
    upload_id    uuid PRIMARY KEY,
    bucket_id    bigint NOT NULL REFERENCES buckets(id) ON DELETE CASCADE,
    key          text COLLATE "C" NOT NULL,
    status       text NOT NULL CHECK (status IN ('active', 'completed', 'aborted')),
    result_etag  text,                  -- ensures idempotent Complete retries
    initiated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX idx_multipart_uploads_active_bucket ON multipart_uploads (bucket_id) WHERE status = 'active';
CREATE INDEX idx_multipart_uploads_active_init   ON multipart_uploads (initiated_at) WHERE status = 'active';

CREATE TABLE multipart_parts (
    upload_id   uuid NOT NULL REFERENCES multipart_uploads(upload_id) ON DELETE CASCADE,
    part_number int NOT NULL CHECK (part_number BETWEEN 1 AND 10000),
    blob_id     uuid NOT NULL,
    size        bigint NOT NULL,
    etag        text NOT NULL,
    crc32c      int NOT NULL,
    PRIMARY KEY (upload_id, part_number)
);
CREATE INDEX idx_multipart_parts_blob_id ON multipart_parts (blob_id);

CREATE TABLE gc_queue (
    blob_id    uuid PRIMARY KEY,
    not_before timestamptz NOT NULL
);
CREATE INDEX idx_gc_queue_not_before ON gc_queue (not_before);
```

---

## 5. Background Workers

| Worker | Interval | Action | Safety Mechanism |
|---|---|---|---|
| **GC worker** | 10s | Fetch up to 500 expired rows (`not_before <= now()`) with `FOR UPDATE SKIP LOCKED`, skip blobs with active-reader lease, delete file, delete row. | `ENOENT` treated as success (idempotent/concurrency-safe). Rate-limited I/O to avoid starving request path. 15-min grace + active-reader lease protects ongoing reads. |
| **Orphan scanner** | 1h | Walk `/data/blobs/`. Delete files with `mtime > 2h` that are not referenced in `object_segments(blob_id)` or `multipart_parts(blob_id)` (and not in active lease). | `mtime` is write completion time (ms before DB commit), so 2h threshold never touches in-flight commits. Cleans crash-after-rename-before-commit orphans. |
| **Multipart janitor** | 1h | Abort `active` uploads older than 7 days (configurable), moving part blobs to `gc_queue`. Also prune old `completed`/`aborted` upload records past retention window. | Matches S3 `AbortIncompleteMultipartUpload`; prevents table bloat. |
| **Startup cleanup** | On boot | Wipe all files in `/data/tmp/`. | No file in `tmp/` has ever been committed to metadata. |

---

## 6. Failure Scenarios & Verification Matrix

| Scenario | Expected Behavior | Verification Method |
|---|---|---|
| `kill -9` while streaming body | Client gets connection error; tmp file deleted on startup; old object intact. | `crash-harness` |
| Crash after `rename`, before DB commit | New object absent; old object readable; Orphan scanner cleans orphan blob. | `crash-harness` with fault hook |
| Crash after DB commit, before HTTP 200 | Object durable; client retry overwrites cleanly, old blob queued to GC. | `crash-harness` |
| Power loss with un-fsynced data | Zero loss of any `200 OK` object. | LazyFS / `dm-flakey` |
| Client disconnects mid-upload | `IncompleteBody` (400), tmp file deleted, metadata untouched. | Integration test dropping TCP |
| Slowloris client | 30s per-chunk read deadline closes conn; concurrent upload limit returns `503 SlowDown`. | Slow client load test |
| Disk full | Rejected early via watermark (`503 SlowDown`); mid-stream `ENOSPC` deletes tmp file & returns `503`. | Small loop-device filesystem |
| PostgreSQL down | Fast `503` without goroutine pileup; uncommitted blob cleaned later as orphan. | Toxiproxy cut to PG |
| PostgreSQL slow | Bounded `pgxpool` + acquire timeout → `503 SlowDown` instead of unbounded queueing. | Toxiproxy +500ms latency |
| Bit-rot on blob | Full GET detects CRC32C mismatch, holds last chunk, logs + increments metric, `panic(http.ErrAbortHandler)`. | Flip 1 bit in blob file & GET |
| Concurrent Complete & Abort | Row lock (`FOR UPDATE`) picks one winner; never creates object pointing to GC'd parts. | High-concurrency stress test |
| GC runs during slow GET | 15-min grace + active-reader lease + open FD guarantee read finishes cleanly. | Slow reader + overwrite + forced GC |

---

## 7. Observability & Benchmark Plan

### Prometheus Metrics
- `s3_requests_seconds{op,status}` (histogram) — RED & p50/p95/p99 per operation
- `s3_bytes_total{direction}` — ingress/egress throughput
- `s3_inflight_requests{op}` — saturation detection
- `blob_fsync_seconds` (histogram) — tail latency attribution for small PUTs
- `metadata_query_seconds{query}` + `pgxpool` acquired/idle/waiting gauges
- `disk_free_bytes`, `tmp_bytes` — capacity & tmp-file leak detection
- `gc_queue_depth`, `gc_oldest_age_seconds` — GC backlog
- `orphans_deleted_total` — spikes indicate crashes or write-order bugs
- `checksum_mismatch_total` — any > 0 requires investigation
- `auth_failures_total{reason}` — bad signature vs clock skew vs unknown key

### Logging & Tracing
- Structured JSON logs (`log/slog`) with `request_id` (`x-amz-request-id`), `access_key_id`, `op`, `bucket`, `size`, `duration_ms`, `error_code`. Never log secrets/signatures/full presigned URLs.
- OpenTelemetry spans: `auth`, `stream-to-disk`, `fsync`, `rename`, `metadata-commit`.

### Benchmark Matrix (`warp` + `fio` baseline on Linux)
- **Object sizes:** `4 KiB`, `1 MiB`, `64 MiB`, `1 GiB`
- **Concurrency:** `1`, `16`, `64`, `256`
- **Workloads:** 100% PUT, 100% GET, 80% GET / 20% PUT
- **Published metrics:** `ops/s`, `MB/s`, `p50`/`p95`/`p99`, CPU, heap/RSS, Go GC pause, plus raw `fio` disk baseline & hardware/OS/Go specs.

---

## 8. Architecture Decision Records (ADRs)

| # | Decision | Choice | Rationale | Trade-off |
|---|---|---|---|---|
| 1 | Runtime & Language | Go (`GOMEMLIMIT=512MiB`) | Direct low-level OS/storage control (`unix.Statfs`, `sync.Pool`, explicit streaming), low memory footprint, goroutines for I/O concurrency, great resume signal for distributed storage. | Must explicitly avoid `io.Copy`→`sendfile` bypass and manage timeouts via `ResponseController`. |
| 2 | HTTP Layer | Custom root `http.Handler` (`net/http`) | Full control over raw URL paths (no `ServeMux` path cleaning), `100-continue` gating, per-chunk deadlines, zero framework overhead. | Manual S3 routing & XML marshaling. |
| 3 | Metadata Store | PostgreSQL + `pgx/v5` + `goose` | Partial indexes, `COLLATE "C"` on 1 KiB UTF-8 keys, `FOR UPDATE`/`FOR SHARE`, `ON CONFLICT`, no InnoDB gap-lock deadlocks, explicit SQL control. | Extra process + ~1ms per query; swapped for Raft in Mốc 3 behind `MetadataStore`. |
| 4 | Blob Identity | UUIDv7, immutable blobs, sharded by last 4 hex chars | Simple GC (1 blob → 1 object, no refcounting); no file locks on read/write; last 4 chars prevent timestamp hot-spotting. | No content deduplication. |
| 5 | Multipart Storage | Object = ordered `object_segments` referencing part blobs | Zero-copy `CompleteMultipartUpload` finishes in milliseconds even for 5 GiB+ objects. | Reading multipart objects opens multiple segment files (mitigated via lazy open + active-reader lease). |
| 6 | Durability | `fsync` file + atomic `rename` + `fsync` dir per blob before DB commit | Upholds strict durability invariant ("200 OK never lost"). | Small-object PUT throughput bound by `fsync` latency (future: group commit or append-only log/pack files). |
| 7 | Concurrency / Overwrite | Last-writer-wins (DB tx commit order) | Matches S3 semantics; simple row locking guarantees no leaked blobs. | No default optimistic concurrency beyond `If-None-Match: *`. |
| 8 | Addressing | Path-style URL only | No wildcard DNS or wildcard TLS certs required. | Clients must set `UsePathStyle = true` / `--endpoint-url`. |
| 9 | Small Objects (`< 4 KiB`) | Store as normal blobs (NOT inline in PG) | Keeps `BlobStore`/`MetadataStore` boundary clean for Mốc 2 replication. | Small objects incur 1 inode + 1 `fsync` each in Mốc 1. |
| 10 | Max Object Size | Configurable, default `50 GiB` (single PUT `5 GiB`) | Practical for local/CI testing while exercising full multipart architecture. | Below S3's 5 TiB cap unless reconfigured. |
| 11 | `aws-chunked` | Decode natively in Mốc 1 | Modern AWS CLI & SDKs send chunked checksum trailers by default; zero client workarounds needed. | Extra streaming parser complexity in `internal/protocol`. |
| 12 | TLS | Terminated at reverse proxy (Caddy/nginx) | Keeps storage server focused on storage engine; simplifies local dev & benchmarking. | Production deployments require proxy in front (especially for presigned URLs). |
| 13 | Encryption at Rest (SSE) | Out of scope for Mốc 1 | Keeps Mốc 1 scope tight (2–3 weeks) focused on durability & low-level storage. | Plaintext blobs on local disk in Mốc 1. |

---

## 9. Multi-Milestone Roadmap

1. **Mốc 1 (Single-node, 2–3 weeks):** S3 subset, immutable local blobs, PostgreSQL metadata, GC, SigV4, `aws-chunked`. *Gate: 1,000x crash test clean, AWS CLI/SDK pass, benchmarks published.*
2. **Mốc 2 (Replication):** Swap `BlobStore` for 3 gRPC storage nodes, quorum `N=3, W=2`, read fallback, repair. *Gate: kill 1 storage node during write, zero loss of 200 OK objects.*
3. **Mốc 3 (HA Metadata):** Swap `MetadataStore` for Raft (etcd/custom Raft), LIST retains strong consistency. *Gate: kill metadata leader, writes & LIST stay consistent after failover.*
4. **Mốc 4 (Bit-rot Scrubber & Self-Healing):** Periodic CRC32C scrubber, replica repair with bandwidth throttling. *Gate: flip bit or delete blob on 1 node, auto-detected & repaired.*
5. **Mốc 5 (Advanced S3):** Versioning, lifecycle rules, Object Lock, erasure coding per segment.

---

## 10. Session Log

- **2026-12-04:** Ingested full Project Context Handoff + 17-page Mốc 1 Design Doc PDF. Reconciled Java Design Doc → finalized Go stack, 5 resolved open decisions, and all 7 mandatory technical pitfalls. Created persistent workspace rules (`AGENTS.md`) and living memory (`MEMORY.md`) with continuous-update protocol.
- **2026-12-04:** Authored complete-architecture `README.md` with two pure-CSS/SMIL animated vector diagrams (`docs/assets/architecture.svg` and `docs/assets/datapaths-techstack.svg`) on white background.
- **2026-12-05:** Completed project scaffolding (`go.mod`, `Makefile`, `docker-compose.yml`, `migrations/00001_init.sql`, `docs/assets/schema-erd.svg`), `blob.Store` + `metadata.Store` interfaces, `LeaseRegistry`, UUIDv7 (`github.com/google/uuid`), `internal/blob/localfs` (`golang.org/x/sys/unix` Statfs, 5-step atomic write, `sync.Pool`, `CleanupTmp`, `WalkBlobs`), and `blob.StreamSegments` (lazy FD, Range seek, hold-last-chunk CRC32C bit-rot detection). All tests pass with `go test -race ./internal/blob/...`.
- **2026-12-05:** Completed Step 3 (`internal/auth`): AES-256-GCM encrypted credential store, log redaction, full SigV4 Header + Presigned URL verifier (`content-length` fallback from `r.ContentLength` caught via real AWS SDK test). Verified against real `aws-sdk-go-v2/aws/signer/v4` with `go test -race ./...`.
