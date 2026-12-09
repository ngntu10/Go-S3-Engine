# Go-S3-Engine

**High-Concurrency, S3-Compatible Distributed Object Storage Engine written in Go.**

[![Go](https://img.shields.io/badge/Go-1.23+-00ADD8?logo=go&logoColor=white)](#technology-stack--engineering-rationale)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-Metadata-4169E1?logo=postgresql&logoColor=white)](#metadata-schema--background-workers)
[![gRPC](https://img.shields.io/badge/gRPC-Quorum_Replication-244C5A?logo=grpc&logoColor=white)](#system-architecture)
[![S3 Compatible](https://img.shields.io/badge/API-AWS_S3_Compatible-FF9900?logo=amazons3&logoColor=white)](#supported-s3-api)
[![License](https://img.shields.io/badge/License-Apache_2.0-10B981)](LICENSE)

---

## Overview

**Go-S3-Engine** is a systems-engineered object storage server that speaks the standard **Amazon S3 HTTP API** (path-style `http://host:9000/<bucket>/<key>`). Existing tools such as the `aws` CLI and `aws-sdk-go-v2` work out of the box by simply pointing `--endpoint-url` to the server — no client-side SDK patches required.

```bash
# Works directly with standard AWS CLI
aws --endpoint-url http://localhost:9000 s3 mb s3://media
aws --endpoint-url http://localhost:9000 s3 cp ./video.mp4 s3://media/video.mp4
aws --endpoint-url http://localhost:9000 s3 ls s3://media/ --recursive
aws --endpoint-url http://localhost:9000 s3 presign s3://media/video.mp4 --expires-in 3600
```

Rather than wrapping a web framework around naive file writes, Go-S3-Engine is built from the ground up around **three non-negotiable engineering invariants**:

| Invariant | Guarantee |
|---|---|
| **Strict Durability** | Once the server returns `200 OK`, data is never lost or corrupted and metadata never points to a missing blob — even across `kill -9`, sudden power loss, or storage node failure. |
| **Strong Read-After-Write Consistency** | Immediately after any write or delete commits, subsequent `GET`, `HEAD`, and `LIST` operations observe the latest state. |
| **Bounded Memory (`512 MiB`)** | Multi-gigabyte objects (`5 GiB+`, configurable up to `50 GiB` via multipart) stream end-to-end through pooled `64 KiB` buffers (`sync.Pool`) under `GOMEMLIMIT=512MiB` — request and response bodies are never buffered on the heap. |

---

## System Architecture

<p align="center">
  <img src="docs/assets/architecture.svg" alt="Go-S3-Engine System Architecture" width="100%" />
</p>

### 4-Layer Separation & Pluggable Boundaries

The codebase is divided into four strict layers anchored by two storage interfaces — **`BlobStore`** and **`MetadataStore`** — decoupling S3 protocol semantics and business orchestration from physical disk, replication, and consensus internals:

```text
cmd/
  s3server/          # Server entrypoint, configuration, DI wiring, graceful shutdown
  crash-harness/     # Automated durability harness (1,000x random kill -9 under load)
internal/
  protocol/          # Custom http.Handler, S3 XML serialization, Range parsing, aws-chunked
  auth/              # AWS Signature Version 4 (Authorization header + Presigned URLs)
  service/           # ObjectService: orchestrates operations & enforces strict write ordering
  metadata/          # MetadataStore interface (PostgreSQL + Raft HA)
  blob/              # BlobStore interface (LocalFS + 3-node gRPC Quorum N=3, W=2)
  workers/           # Off-request-path maintenance: GC, Orphan Scanner, Scrubber, Janitor
migrations/          # Versioned SQL schema migrations (pressly/goose)
```

1. **Edge & Protocol Layer (`internal/protocol`, `internal/auth`):**
   - TLS terminates at a reverse proxy (`Caddy` / `nginx`), keeping the Go engine focused on low-level I/O.
   - Uses a **custom root `http.Handler`** (no `http.ServeMux`, no Gin/Echo/Fiber) so raw S3 object keys containing `//`, `..`, or URL-encoded characters are never silently mutated by path cleaning.
   - Implements full **SigV4** verification (constant-time `hmac.Equal`, rejecting clock skew `> 15 min`), **Presigned URLs** (`X-Amz-Expires <= 604800`), streaming SHA-256 verification, and native **`aws-chunked`** decoding (including trailer checksums).
2. **Service Layer (`internal/service`):**
   - Enforces the **Write Order Rule**: blobs are always written, `fsync`ed, and replicated to quorum **first (1)**, followed by metadata commit **second (2)**. A crash at any point can only leave cleanable orphan blobs, never dangling metadata.
   - Coordinates bucket/object/multipart operations, active-reader leases, disk watermark admission control, versioning, lifecycle policies, and Object Lock.
3. **Distributed Blob Storage (`internal/blob`):**
   - Stores **immutable blobs** identified by **UUIDv7** on local XFS/ext4 filesystems.
   - Two-level directory sharding (`/data/blobs/<xx>/<yy>/<uuidv7>`) uses the **last 4 random hex characters** of the UUIDv7 rather than the timestamp prefix to avoid directory hot-spotting.
   - In-progress uploads land in `/data/tmp/<req-id>.tmp` on the **same filesystem mount** as `/data/blobs/` so `os.Rename` is guaranteed atomic.
   - Replicates blobs across 3 storage nodes via **gRPC Quorum (`N=3, W=2`)** with automatic read fallback, per-segment erasure coding, and self-healing repair.
4. **High-Availability Metadata Storage (`internal/metadata`):**
   - Stores bucket, object, segment, multipart, and GC state in **PostgreSQL** (`pgx/v5`) backed by **Raft HA** consensus so `GET`, `HEAD`, and `LIST` remain strongly consistent across leader failovers.
   - **Dependency Rule:** Only `internal/service` and `internal/workers` may call `BlobStore` and `MetadataStore`. Background workers never execute on the client request path.

---

## Data Paths & Technology Stack

<p align="center">
  <img src="docs/assets/datapaths-techstack.svg" alt="Go-S3-Engine Data Paths and Tech Stack" width="100%" />
</p>

### 1. Five-Step Atomic Write Path (`PutObject` / `UploadPart`)

Every write follows a strict durability pipeline designed to survive crashes and reject invalid or oversized traffic early:

1. **Auth & Admission Guard (Pre-Body):** SigV4 authentication, request validation, and Disk Watermark checks (`< 5%` free space or `< 2 × Content-Length` → `503 SlowDown`) run **before calling `r.Body.Read()`**, allowing `Expect: 100-continue` clients to fail fast without transferring payload bytes.
2. **Bounded `64 KiB` Streaming:** Request bytes stream through a `sync.Pool` of `64 KiB` buffers into `/data/tmp/<req-id>.tmp`, simultaneously computing **MD5 + SHA-256 + CRC32C** in a single pass. A 30-second per-chunk read deadline is refreshed on each chunk via `http.ResponseController` (defending against Slowloris without breaking multi-hour uploads with global timeouts).
3. **`fsync` File + Atomic `rename` + `fsync` Dir:** Calls `file.Sync()` to flush data and inode metadata, atomically moves the blob with `os.Rename(tmpPath, dstPath)`, and calls `dir.Sync()` on the parent directory so the rename survives power loss.
4. **Quorum Replication (`N=3, W=2`):** Replicates the immutable blob over gRPC to storage peers and waits for `W=2` durable acknowledgments.
5. **Transactional Metadata Commit:** Acquires row-level locks (`FOR UPDATE` / `FOR SHARE`), upserts `objects` and `object_segments`, deletes superseded segment rows, and enqueues replaced blobs into `gc_queue` (`not_before = now() + 15m`) inside one atomic transaction before returning `200 OK`.

### 2. Five-Step Safe Streaming Read Path (`GetObject`)

1. **Metadata Lookup:** Resolves object metadata and its ordered list of `object_segments` (`seq = 0..N-1`).
2. **Active-Reader Lease:** Registers an in-memory lease for the object's segment `blob_id`s, preventing the GC worker from removing unopened segments during long-running downloads (complementing the 15-minute GC grace window).
3. **Lazy File Descriptor Open:** Opens segment files **one at a time** as streaming progresses — preventing `EMFILE` descriptor exhaustion on 10,000-part multipart objects — with automatic fallback to healthy replicas if a node fails mid-read.
4. **Userspace `64 KiB` CRC32C Streaming:** Copies bytes using pooled `64 KiB` buffers instead of raw `io.Copy(w, file)` (which Go optimizes into `sendfile(2)`, bypassing userspace checksum verification).
5. **Bit-Rot Detection & Mid-Stream Abort:** For full-object `GET`, the server holds back the final chunk until the streaming CRC32C matches the stored digest. On mismatch, it logs the corruption, increments `checksum_mismatch_total`, and calls `panic(http.ErrAbortHandler)` to abruptly terminate the TCP connection so clients detect an incomplete response (`received bytes < Content-Length`).

---

## Key Systems Design Details

- **Zero-Copy Multipart Assembly:** Objects are modeled as ordered sequences of immutable `object_segments`. `CompleteMultipartUpload` validates part ETags and stitches part `blob_id`s into `object_segments` in milliseconds without copying a single byte on disk, even for `50 GiB` objects.
- **Row-Level Concurrency Control:**
  - `PutObject` locks existing rows `FOR UPDATE` (or uses `INSERT ... ON CONFLICT DO NOTHING` for `If-None-Match: *` create-only semantics).
  - `UploadPart` streams and `fsync`s the blob **before** opening a DB transaction, then locks `multipart_upload_sessions` with **`FOR SHARE`** — allowing parallel part uploads while serializing cleanly against `Complete` and `Abort`.
  - `CompleteMultipartUpload` & `AbortMultipartUpload` lock with **`FOR UPDATE`**; `Complete` persists `result_etag` so network retries are strictly idempotent.
- **Fast `ListObjectsV2` Seek-Jump Pagination:** Keys use PostgreSQL `COLLATE "C"` B-tree range predicates (`key >= lower AND key < upper`) instead of `LIKE`. When encountering a `CommonPrefix` `P` (single ASCII delimiter `0x01..0x7E`), the cursor jumps directly past the prefix by incrementing its final byte and resuming with **`>=`** via stateless HMAC-signed continuation tokens.
- **HTTP Hardening:** No global `http.Server.ReadTimeout` or `WriteTimeout` (which breaks large transfers); enforces `ReadHeaderTimeout: 10s`, per-chunk idle deadlines, and concurrency caps returning S3-standard `503 SlowDown`.

---

## Supported S3 API

| Category | Operations | Highlights |
|---|---|---|
| **Buckets** | `ListBuckets`, `CreateBucket`, `HeadBucket`, `DeleteBucket` | S3 naming validation (3–63 chars), per-access-key bucket ownership (`403 AccessDenied`), `DeleteBucket` requires 0 objects and 0 active multipart uploads. |
| **Objects** | `PutObject`, `GetObject`, `HeadObject`, `DeleteObject`, `DeleteObjects` | Single `PutObject` up to `5 GiB`, `Content-MD5` & `x-amz-content-sha256` verification, `If-None-Match: *`, single byte ranges (`206`), conditional headers (`If-Match`, `If-None-Match`, `If-Modified-Since`), idempotent `204` deletes. |
| **Listing** | `ListObjectsV2` | `prefix`, `delimiter`, `max-keys` (up to 1,000), `continuation-token`, `start-after`, `encoding-type=url`. |
| **Multipart** | `CreateMultipartUpload`, `UploadPart`, `CompleteMultipartUpload`, `AbortMultipartUpload`, `ListParts` | Up to 10,000 parts (`5 MiB`–`5 GiB` per part, last part exempt), total object size up to configurable `50 GiB`, S3-compliant `<md5>-N` ETags. |
| **Auth & Streaming** | SigV4 Header, Presigned URLs, `aws-chunked` | Native streaming chunk decoder with trailer checksums and standard S3 XML error responses with `x-amz-request-id`. |

---

## Metadata Schema & Background Workers

> For a deep dive into the 6-table PostgreSQL ERD, row-locking flows (`FOR UPDATE` / `FOR SHARE`), zero-copy multipart assembly, and `ListObjectsV2` Seek-Jump pagination with animated diagrams, see [docs/metadata-flows.md](docs/metadata-flows.md).

### 6 Core Metadata Tables

| Table | Purpose & Indexing Strategy |
|---|---|
| `buckets` | Bucket registry and `owner_key` access control. |
| `objects` | PK `(bucket_id, key COLLATE "C")`, newly generated `object_id` UUID per overwrite, `size`, `etag`, `content_type`, `user_meta` (`jsonb`). |
| `object_segments` | Ordered `(object_id, seq)` → `blob_id`, `length`, `crc32c`. Indexed on `(blob_id)` for fast orphan verification. |
| `multipart_upload_sessions` | Upload lifecycle (`active`, `completed`, `aborted`), `result_etag` for idempotent completion, `ON DELETE CASCADE` from `buckets`, partial indexes on `WHERE status = 'active'`. |
| `multipart_parts` | Uploaded parts `1..10000` with `blob_id`, `size`, `etag`, `crc32c`. Indexed on `(blob_id)` with `ON DELETE CASCADE`. |
| `gc_queue` | Delayed blob deletion queue indexed by `not_before` (default 15-minute grace period). |

### Background Workers (Off Request Path)

| Worker | Cadence | Behavior & Safety Guarantees |
|---|---|---|
| **GC Worker** | Every `10s` | Claims up to 500 expired rows (`not_before <= now()`) with `FOR UPDATE SKIP LOCKED`, skips blobs holding an active-reader lease, deletes files with rate-limited I/O (`ENOENT` treated as idempotent success), and removes queue rows. |
| **Orphan Scanner** | Every `1h` | Walks `/data/blobs/` and reclaims blobs with `mtime > 2h` unreferenced by `object_segments` or `multipart_parts` — safely cleaning crashes that occurred between `rename` and DB commit. |
| **Bit-Rot Scrubber** | Periodic | Continuously verifies replica CRC32C checksums and triggers bandwidth-throttled self-healing repair on bit flips or missing replicas. |
| **Janitor & Startup Cleanup** | Every `1h` / On boot | Aborts `active` multipart uploads older than 7 days (moving parts to `gc_queue`), prunes historical `completed`/`aborted` rows, and wipes `/data/tmp/` on startup. |

---

## Technology Stack & Engineering Rationale

| Layer | Technology | Why It Was Chosen |
|---|---|---|
| **Language & Runtime** | **Go** (`GOMEMLIMIT=512MiB`) | Direct OS/syscall control, predictable low memory footprint, lightweight goroutines for high-concurrency I/O, and zero GC bloat with pooled buffers. |
| **HTTP & RPC** | **Standard `net/http`**, **gRPC**, **Caddy / nginx** | Custom `http.Handler` avoids router path-cleaning bugs and gives direct `100-continue` + `ResponseController` control; gRPC handles low-latency node-to-node replication; reverse proxy handles TLS cleanly. |
| **Metadata & Consensus** | **PostgreSQL**, `jackc/pgx/v5` (`pgxpool`), `pressly/goose`, **Raft** | Partial indexes, `COLLATE "C"` range scans on 1 KiB UTF-8 keys, `FOR UPDATE`/`FOR SHARE`, `ON CONFLICT`, native `uuid`/`jsonb`, and Raft consensus for strongly consistent HA failover. |
| **Storage & OS** | **XFS / ext4**, `google/uuid` (UUIDv7), `golang.org/x/sys/unix`, `crc32.Castagnoli`, `crypto/md5`, `crypto/sha256` | Immutable blob files eliminate read/write file locking; `unix.Statfs` enforces disk watermarks; hardware-accelerated Castagnoli CRC32C detects silent data corruption. |
| **Testing & Fault Injection** | `testcontainers-go`, `pgregory.net/rapid`, `aws-sdk-go-v2`, `awscli`, `ceph/s3-tests`, **Toxiproxy**, **LazyFS / `dm-flakey`**, `crash-harness` | Combines S3 conformance testing, property/model-based testing (`rapid`), DB latency/outage injection (Toxiproxy), un-fsynced power-loss testing (LazyFS), and 1,000x `kill -9` verification. |
| **Observability & Benchmarking** | `log/slog` (JSON), `prometheus/client_golang`, **OpenTelemetry**, **warp** + **fio** | Structured JSON logs with `x-amz-request-id` (zero secret leakage), RED + storage/GC/bit-rot Prometheus metrics, per-stage spans (`auth` → `stream` → `fsync` → `rename` → `commit`), and Linux benchmarks anchored by raw `fio` disk baselines. |

---

## Reliability & Verification Matrix

| Failure Scenario | Expected System Behavior | Verification Method |
|---|---|---|
| `kill -9` mid-upload | Client sees error; temp file wiped on boot; previous object version intact. | `cmd/crash-harness` (1,000x kills) |
| Crash after `rename`, before DB commit | New object invisible; old object intact; Orphan Scanner reclaims blob after 2h. | `crash-harness` fault hook |
| Crash after DB commit, before `200 OK` | Object durable; client retry overwrites cleanly and enqueues old blob to GC. | `crash-harness` |
| Sudden power loss | Zero loss of any acknowledged `200 OK` object. | LazyFS / `dm-flakey` |
| Silent disk bit-rot | Full `GET` catches CRC32C mismatch, holds last chunk, aborts TCP; Scrubber repairs replica. | Flip 1 bit in blob file + `GET` |
| Slowloris / stalled upload | 30s per-chunk deadline terminates connection; concurrency cap returns `503 SlowDown`. | Slow-client load test |
| Disk full / DB overload | Early `503 SlowDown` via disk watermark or bounded `pgxpool` acquire timeout. | Loop-device disk limit & Toxiproxy |
| GC runs during slow download | 15-min grace period + active-reader lease + open FD guarantee clean completion. | Slow reader + overwrite + forced GC |

---

## Observability & Benchmarking

- **Prometheus Metrics:** `s3_requests_seconds{op,status}`, `s3_bytes_total{direction}`, `s3_inflight_requests{op}`, `blob_fsync_seconds`, `metadata_query_seconds{query}`, `pgxpool` gauges, `disk_free_bytes`, `tmp_bytes`, `gc_queue_depth`, `gc_oldest_age_seconds`, `orphans_deleted_total`, `checksum_mismatch_total`, and `auth_failures_total{reason}`.
- **Benchmarking Matrix (`warp` + `fio` on Linux):** Evaluates `ops/s`, `MB/s`, `p50`/`p95`/`p99` latency, CPU, heap/RSS, and GC pauses across object sizes (`4 KiB`, `1 MiB`, `64 MiB`, `1 GiB`), concurrency levels (`1`, `16`, `64`, `256`), and workloads (`100% PUT`, `100% GET`, `80% GET / 20% PUT`) alongside raw `fio` disk baselines.

---

## License

Licensed under the [Apache License 2.0](LICENSE).
