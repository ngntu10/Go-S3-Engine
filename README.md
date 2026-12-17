# Go-S3-Engine

**High-Concurrency, S3-Compatible Distributed Object Storage Engine written in Go.**

[![Go](https://img.shields.io/badge/Go-1.27+-00ADD8?logo=go&logoColor=white)](#technology-stack--engineering-rationale)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-Metadata-4169E1?logo=postgresql&logoColor=white)](#metadata-schema--background-workers)
[![gRPC](https://img.shields.io/badge/gRPC-Quorum_N=3_W=2_R=1-244C5A?logo=grpc&logoColor=white)](#distributed-replication-n3-w2-r1)
[![S3 Compatible](https://img.shields.io/badge/API-AWS_S3_Compatible-FF9900?logo=amazons3&logoColor=white)](#supported-s3-api)
[![License](https://img.shields.io/badge/License-Apache_2.0-10B981)](LICENSE)

---

## Overview

**Go-S3-Engine** is a systems-engineered object storage server implementing the standard **Amazon S3 HTTP API** (path-style `http://host:9000/<bucket>/<key>`). Standard clients such as the `aws` CLI and `aws-sdk-go-v2` work out of the box via `--endpoint-url` with no client modifications.

```bash
# Works directly with standard AWS CLI (default dev creds: minioadmin / minioadmin)
aws --endpoint-url http://localhost:9000 s3 mb s3://media
aws --endpoint-url http://localhost:9000 s3 cp ./video.mp4 s3://media/video.mp4
aws --endpoint-url http://localhost:9000 s3 ls s3://media/ --recursive
aws --endpoint-url http://localhost:9000 s3 presign s3://media/video.mp4 --expires-in 3600
```

Go-S3-Engine is built around **three core engineering invariants**:

| Invariant | Guarantee |
|---|---|
| **Strict Durability** | Once the server returns `200 OK`, data is `fsync`ed (file + atomic rename + parent directory) across a write quorum (`W=2` in replicated mode) before metadata commits — never lost across `kill -9` or single storage-node failure, and metadata never points to a missing blob. |
| **Strong Read-After-Write Consistency** | Immediately after any write or delete commits in PostgreSQL, subsequent `GET`, `HEAD`, and `LIST` operations observe the latest version — even with `R=1` blob reads because blobs are immutable UUIDv7 objects. |
| **Bounded Memory (`512 MiB`)** | Multi-gigabyte objects (`5 GiB` single PUT, configurable up to `50 GiB` via multipart) stream end-to-end through pooled `64 KiB` buffers (`sync.Pool`) and bounded per-node fan-out channels under `GOMEMLIMIT=512MiB`. |

---

## System Architecture

<p align="center">
  <img src="docs/assets/architecture.svg" alt="Go-S3-Engine System Architecture" width="100%" />
</p>

### 4-Layer Separation & Pluggable Storage Boundaries

The codebase enforces four strict layers anchored by two interfaces — **`blob.Store`** (`localfs` or 3-node gRPC `replicated`) and **`metadata.Store`** (`postgres`) — so protocol, auth, and orchestration logic remain completely decoupled from storage internals:

```text
cmd/
  s3server/              # S3 HTTP gateway entrypoint, config, DI wiring, ordered shutdown
  storagenode/           # Standalone gRPC StorageNode daemon backed by localfs.Store
  crash-harness/         # Automated SIGKILL durability verification tool under concurrent load
proto/
  storage/v1/            # storage.proto gRPC contract (PutBlob, GetBlob, DeleteBlob, ListBlobs...)
internal/
  protocol/              # Custom root http.Handler, S3 XML, Range, error mapping, aws-chunked
  auth/                  # AWS Signature Version 4 (Authorization header + Presigned URLs, AES-GCM secrets)
  service/               # ObjectService: enforces BlobStore write (1) -> MetadataStore commit (2)
  metadata/              # metadata.Store interface, HMAC continuation tokens, postgres/ (6 tables)
  blob/                  # blob.Store + RangeOpener, LeaseRegistry, StreamSegments, localfs/, grpcnode/, replicated/, storagepb/
  workers/               # Off-request-path maintenance: GC, Orphan Scanner, Multipart Janitor, Startup Cleanup
  observability/         # Prometheus registry, RED/storage/GC/pgxpool collectors, /metrics & /healthz
migrations/              # Versioned PostgreSQL SQL migrations (pressly/goose)
deploy/                  # Prometheus scrape config & auto-provisioned Grafana dashboards
```

1. **Edge & Protocol Layer (`internal/protocol`, `internal/auth`):**
   - Uses a **custom root `http.Handler`** (no `http.ServeMux`, no third-party routers) so raw S3 object keys containing `//`, `..`, or URL-encoded characters are never silently rewritten.
   - Implements **SigV4** verification (constant-time `hmac.Equal`, rejecting clock skew `> 15 min`), **Presigned URLs** (`X-Amz-Expires <= 604800`), AES-256-GCM encrypted in-memory secret keys, streaming SHA-256 verification, and native **`aws-chunked`** decoding with trailer checksums.
   - TLS is designed to terminate at a reverse proxy (`Caddy` / `nginx`) in front of `s3server`.
2. **Service Layer (`internal/service`):**
   - Enforces the **Write Order Rule**: blobs are always persisted and `fsync`ed **first (1)**, followed by metadata commit in PostgreSQL **second (2)**. Any crash before commit can only leave cleanable orphan blobs, never dangling metadata.
   - Coordinates bucket ownership, upload concurrency caps (`503 SlowDown`), disk watermark admission checks, and active-reader leases.
3. **Blob Storage (`internal/blob`):**
   - Stores **immutable blobs** identified by **UUIDv7**, sharded two levels deep (`/data/blobs/<xx>/<yy>/<uuidv7>`) by the **last 4 random hex characters** (avoiding timestamp hot-spotting).
   - In-progress uploads write to `/data/tmp/<req-id>.tmp` on the **same filesystem mount** as `/data/blobs/` so `os.Rename` is atomic.
   - Runs in either **`local` mode** (`localfs.Store`) or **`replicated` mode** (`replicated.Store` over 3 gRPC `storagenode` peers with `N=3, W=2, R=1`).
4. **Metadata Storage (`internal/metadata/postgres`):**
   - Stores buckets, objects, ordered segments, multipart sessions/parts, and GC entries in **PostgreSQL** (`jackc/pgx/v5` + `pgxpool`).
   - **Dependency Rule:** Only `internal/service` and `internal/workers` call `blob.Store` and `metadata.Store`. Background workers never run on the request path.

---

## Data Paths & Technology Stack

<p align="center">
  <img src="docs/assets/datapaths-techstack.svg" alt="Go-S3-Engine Data Paths and Tech Stack" width="100%" />
</p>

### 1. Five-Step Atomic Write Path (`PutObject` / `UploadPart`)

1. **Auth & Admission Guard (Pre-Body):** SigV4 authentication, request validation, upload semaphore check, and Disk Watermark checks (`< 5%` free space or `< 2 × Content-Length` → `503 SlowDown`) execute **before calling `r.Body.Read()`**, allowing `Expect: 100-continue` clients to fail early without transferring payload bytes.
2. **Bounded `64 KiB` Streaming:** Payload bytes stream through pooled `64 KiB` buffers into `/data/tmp/<req-id>.tmp`, computing **MD5 + SHA-256 + CRC32C** in a single pass. A 30-second per-chunk read deadline is refreshed via `http.ResponseController` (defending against Slowloris without breaking large uploads with global timeouts).
3. **`fsync` File + Atomic `rename` + `fsync` Dir:** Calls `file.Sync()`, atomically moves the blob via `os.Rename(tmpPath, dstPath)`, and calls `dir.Sync()` on the parent directory so the rename itself survives power loss.
4. **Quorum Replication (`N=3, W=2` in replicated mode):** Fans out `64 KiB` chunks over bounded per-node channels (`8 × 64 KiB` = `512 KiB` max in-flight per node) to all 3 gRPC `storagenode` peers and returns as soon as `W=2` durable acknowledgments arrive (Fast Quorum). Any failing or slow 3rd replica is repaired asynchronously via **Hinted Handoff**.
5. **Transactional Metadata Commit:** Acquires row-level locks (`FOR UPDATE` / `FOR SHARE`), upserts `objects` and `object_segments`, deletes superseded segment rows, and enqueues replaced blobs into `gc_queue` (`not_before = now() + 15m`) inside one atomic PostgreSQL transaction before returning `200 OK`.

### 2. Five-Step Safe Streaming Read Path (`GetObject`)

1. **Metadata Lookup:** Resolves object metadata and its ordered list of `object_segments` (`seq = 0..N-1`) from PostgreSQL.
2. **Active-Reader Lease:** Registers an in-memory lease for the object's segment `blob_id`s so the GC worker skips unopened segments during long downloads (complementing the 15-minute GC grace window).
3. **Lazy Open & `R=1` Fallback (`OpenRange`):** Opens segment files **one at a time** (preventing `EMFILE` on 10,000-part objects) with server-side byte-range seeking (`OpenRange`). In replicated mode, reads from **1 node (`R=1`)** round-robin, pre-fetching the first gRPC chunk so `NotFound`/`Unavailable` falls back seamlessly to a healthy replica and triggers asynchronous **Read-Repair**.
4. **Userspace `64 KiB` CRC32C Streaming:** Streams via pooled `64 KiB` buffers instead of raw `io.Copy(w, file)` (which Go optimizes into `sendfile(2)`, bypassing userspace checksum verification).
5. **Bit-Rot Detection & Mid-Stream Abort:** For full-object `GET`, holds back the final chunk until the streaming CRC32C matches the stored segment digest. On mismatch, logs the corruption, increments `checksum_mismatch_total`, and calls `panic(http.ErrAbortHandler)` to abort the TCP stream so clients detect `received bytes < Content-Length`.

---

## Distributed Replication (`N=3, W=2, R=1`)

In `S3_BLOB_MODE=replicated`, `s3server` swaps `localfs.Store` for `replicated.Store` communicating over gRPC (`proto/storage/v1/storage.proto`) with 3 independent `storagenode` instances:

- **Why `W=2` for `N=3`:** Tolerates 1 node failure during writes while guaranteeing every `200 OK` blob is durably `fsync`ed on at least 2 independent disks. If 2 of 3 nodes are down, writes fail fast with `503 SlowDown` (`blob.ErrUnavailable`).
- **Why `R=1` preserves Strong Consistency:** Unlike mutable in-place KV stores that require `W + R > N` (`R=2`) to avoid stale reads, Go-S3-Engine resolves the authoritative version in PostgreSQL (`key → blob_id`) and stores **immutable** blobs addressed by UUIDv7. A storage node either holds the exact bytes for `blob_id` (verified by CRC32C) or returns `NotFound` (triggering immediate fallback to another replica) — never a stale version.
- **Self-Healing Repair (`internal/blob/replicated/repair.go`):**
  - **Hinted Handoff:** Triggered on `Put` when `W=2` succeeds but the 3rd node fails or times out.
  - **Read-Repair:** Triggered on `Open`/`OpenRange` when a healthy node reports `NotFound` and a subsequent replica serves the blob.
  - Runs in a bounded in-memory deduplicated queue with exponential backoff, piping `64 KiB` chunks directly from a healthy source node to the missing target node.
- **Distributed Maintenance:** `Delete` fans out across all 3 nodes (passing at `≥ W`, with any temporarily unreachable replica reclaimed by Orphan Scanner on recovery); `WalkBlobs` streams `ListBlobs` from reachable nodes and deduplicates by `blob_id` keeping the newest `ModTime`.

---

## Quick Start

### Prerequisites
- Go `1.27+`
- Docker & Docker Compose (for PostgreSQL, Prometheus, Grafana, and the 3-node cluster)
- `goose` (`go install github.com/pressly/goose/v3/cmd/goose@latest`) for applying SQL migrations

### Option A: 3-Node Replicated Cluster (Docker Compose)

Starts PostgreSQL, Prometheus, Grafana, 3 independent gRPC storage nodes (`s3engine-node1..3`), and the `s3server` gateway (`S3_BLOB_MODE=replicated`, `W=2`):

```bash
# 1. Start infrastructure and apply schema migrations
make up
make migrate-up

# 2. Build & start the full 3-node replicated cluster + S3 gateway (:9000, metrics :9091)
make cluster-up

# 3. Exercise fault tolerance live
docker kill -s KILL s3engine-node3   # 2/3 alive -> PUT still 200 OK (W=2), GET falls back (R=1)
docker start s3engine-node3          # Read-Repair / Hinted Handoff restores missing blobs to node3

# 4. Tear down cluster
make cluster-down
```

### Option B: Single-Node Local Mode

```bash
make up
make migrate-up
make run   # Runs s3server with GOMEMLIMIT=512MiB, S3_BLOB_MODE=local, S3_DATA_DIR=./data
```

### Key Configuration Environment Variables

| Variable | Default | Description |
|---|---|---|
| `S3_LISTEN_ADDR` | `:9000` | S3 HTTP API listen address |
| `S3_METRICS_ADDR` | `:9091` | Prometheus `/metrics` & `/healthz` listen address |
| `S3_BLOB_MODE` | `local` | Blob backend: `local` (`localfs`) or `replicated` (gRPC Quorum) |
| `S3_DATA_DIR` | `./data` | Local blob directory (`local` mode) |
| `S3_STORAGE_NODES` | *(empty)* | Comma-separated gRPC node addresses (required when `S3_BLOB_MODE=replicated`) |
| `S3_WRITE_QUORUM` | `len/2 + 1` | Write quorum `W` (defaults to `2` for 3 storage nodes) |
| `DATABASE_URL` | `postgres://s3engine:s3engine@localhost:5432/s3engine?sslmode=disable` | PostgreSQL connection URL |
| `S3_ROOT_ACCESS_KEY` / `S3_ROOT_SECRET_KEY` | `minioadmin` / `minioadmin` | Root SigV4 credentials (additional users via `S3_USERS=k1:s1,k2:s2`) |
| `S3_MAX_OBJECT_SIZE` | `53687091200` (`50 GiB`) | Maximum assembled object size |
| `S3_DISK_MIN_FREE_PERCENT` | `5.0` | Free-space admission watermark (`503 SlowDown`) |

---

## Supported S3 API

| Category | Operations | Highlights |
|---|---|---|
| **Buckets** | `ListBuckets`, `CreateBucket`, `HeadBucket`, `DeleteBucket` | S3 naming validation (3–63 chars), per-access-key ownership (`403 AccessDenied`), `DeleteBucket` requires 0 objects and 0 active multipart uploads. |
| **Objects** | `PutObject`, `GetObject`, `HeadObject`, `DeleteObject`, `DeleteObjects` | Single `PutObject` up to `5 GiB`, `Content-MD5` & `x-amz-content-sha256` verification, `If-None-Match: *`, single byte ranges (`206`), conditional headers (`If-Match`, `If-None-Match`, `If-Modified-Since`), idempotent `204` deletes, batch `DeleteObjects`. |
| **Listing** | `ListObjectsV2` | `prefix`, `delimiter` (ASCII `0x01..0x7E`), `max-keys` (up to 1,000), stateless HMAC `continuation-token`, `start-after`, `encoding-type=url`. |
| **Multipart** | `CreateMultipartUpload`, `UploadPart`, `CompleteMultipartUpload`, `AbortMultipartUpload`, `ListParts` | Up to 10,000 parts (`5 MiB`–`5 GiB` per part, last part exempt), zero-copy segment assembly, S3-compliant `<md5>-N` ETags, idempotent `Complete` retries via persisted `result_etag`. |
| **Auth & Streaming** | SigV4 Header, Presigned URLs, `aws-chunked` | Native streaming chunk decoder with trailer checksums and standard S3 XML error responses with `x-amz-request-id`. |

---

## Metadata Schema & Background Workers

> For a deep dive into the 6-table PostgreSQL ERD, row-locking flows (`FOR UPDATE` / `FOR SHARE`), zero-copy multipart assembly, and `ListObjectsV2` Seek-Jump pagination with animated diagrams, see [docs/metadata-flows.md](docs/metadata-flows.md).

### 6 Core Metadata Tables

| Table | Purpose & Indexing Strategy |
|---|---|
| `buckets` | Bucket registry and `owner_key` access control. |
| `objects` | PK `(bucket_id, key COLLATE "C")`, fresh `object_id` UUID per overwrite, `size`, `etag`, `content_type`, `user_meta` (`jsonb`). |
| `object_segments` | Ordered `(object_id, seq)` → `blob_id`, `length`, `crc32c`. Indexed on `(blob_id)` for fast orphan verification. |
| `multipart_upload_sessions` | Upload lifecycle (`active`, `completed`, `aborted`), `result_etag` for idempotent completion, `ON DELETE CASCADE` from `buckets`, partial indexes on `WHERE status = 'active'`. |
| `multipart_parts` | Uploaded parts `1..10000` with `blob_id`, `size`, `etag`, `crc32c`. Indexed on `(blob_id)` with `ON DELETE CASCADE`. |
| `gc_queue` | Delayed blob deletion queue indexed by `not_before` (default 15-minute grace period). |

### Background Workers (Off Request Path)

| Worker | Cadence | Behavior & Safety Guarantees |
|---|---|---|
| **GC Worker** | Every `10s` | Claims up to 500 due rows (`not_before <= now()`) with `FOR UPDATE SKIP LOCKED`, skips blobs holding an active-reader lease, deletes across storage (`ENOENT` treated as idempotent success), and removes queue rows. |
| **Orphan Scanner** | Every `1h` | Walks committed blobs (`WalkBlobs`) and reclaims blobs with `mtime > 2h` unreferenced by `object_segments` or `multipart_parts` — safely cleaning crashes between `rename` and DB commit. |
| **Async Repair** | Event-driven | Copies missing replicas (`Hinted Handoff` + `Read-Repair`) via bounded deduplicated queue and `64 KiB` node-to-node gRPC streaming with exponential backoff. |
| **Multipart Janitor & Startup Cleanup** | Every `1h` / On boot | Aborts `active` multipart uploads older than 7 days (moving parts to `gc_queue`), prunes historical `completed`/`aborted` rows past retention, and wipes `/data/tmp/` on startup. |

---

## Technology Stack & Engineering Rationale

| Layer | Technology | Why It Was Chosen |
|---|---|---|
| **Language & Runtime** | **Go `1.27+`** (`GOMEMLIMIT=512MiB`) | Direct OS/syscall control, predictable low memory footprint, lightweight goroutines for concurrent I/O, and bounded memory via `sync.Pool`. |
| **HTTP & RPC** | **Standard `net/http`**, **gRPC / Protobuf** | Custom `http.Handler` avoids router path-cleaning corruption and gives direct `100-continue` + `ResponseController` control; streaming gRPC powers low-latency `N=3, W=2, R=1` replication. |
| **Metadata DB** | **PostgreSQL 17**, `jackc/pgx/v5` (`pgxpool`), `pressly/goose` | Partial indexes, `COLLATE "C"` range scans on 1 KiB UTF-8 keys, `FOR UPDATE`/`FOR SHARE`, `ON CONFLICT`, native `uuid`/`jsonb`, zero gap-lock deadlocks. |
| **Storage & OS** | **LocalFS (XFS/ext4/APFS)**, `google/uuid` (UUIDv7), `golang.org/x/sys/unix`, `crc32.Castagnoli`, `crypto/md5`, `crypto/sha256` | Immutable blob files eliminate read/write file locking; `unix.Statfs` enforces disk watermarks; hardware-accelerated Castagnoli CRC32C detects on-disk bit-rot. |
| **Testing & Fault Injection** | `go test -race`, `aws-sdk-go-v2`, `grpc/test/bufconn`, `cmd/crash-harness`, **Docker Compose** | Race-checked unit/cluster tests (`bufconn` 3-node kill/restart), automated `SIGKILL` crash verification under concurrent writes, and live multi-container kill-node tests. |
| **Observability** | `log/slog` (JSON), `prometheus/client_golang`, **Grafana** | Structured JSON logs with `x-amz-request-id` (redacted presigned URLs, zero secret logging), dedicated Prometheus registry on `:9091/metrics`, and auto-provisioned Grafana dashboards (`:3000`). |

---

## Verification & Observability

### Running Tests & Crash Harness

```bash
# Run all unit & in-memory 3-node replicated tests with the race detector
make test-race

# Build s3server, storagenode, and crash-harness binaries into bin/
make build

# Run SIGKILL crash durability harness against local s3server
./bin/crash-harness -kills 25 -writers 8
```

### Verified Scenarios

| Scenario | Verified Outcome |
|---|---|
| `crash-harness` (`25x SIGKILL`, 8 concurrent writers) | All 437 acknowledged `200 OK` objects verified SHA-256; 0 data loss, 0 dangling metadata, `/data/tmp/` clean on restart. |
| Live 3-node Docker kill 1 node (`docker kill -s KILL s3engine-node3`) | `PUT` succeeds (`200 OK`, `W=2`); `GET` falls back seamlessly (`200 OK`, `R=1`, exact SHA-256). |
| Live 3-node Docker kill 2 nodes (`node2` + `node3` killed, `1/3` alive) | `PUT` fails fast with `503 SlowDown` (`< W=2`); existing objects remain readable (`200 OK`, `R=1`) from `node1`. |
| Restart killed storage nodes (`docker start s3engine-node2 s3engine-node3`) | Read-Repair restores missing blobs onto `node3` with byte-for-byte identical SHA-256. |
| Bit-rot & conditional/range/multipart/SigV4 flows | Covered by `go test -race ./...` across `auth`, `blob`, `grpcnode`, `replicated`, `metadata`, `protocol`, `service`, and `workers`. |

### Exported Prometheus Metrics (`:9091/metrics`)

- `s3_requests_seconds{op,status}` — request latency histogram by operation and HTTP status
- `s3_bytes_total{direction}` — ingress/egress payload bytes transferred
- `auth_failures_total{reason}` — SigV4 authentication failure counts
- `checksum_mismatch_total` — CRC32C bit-rot detections during streaming `GET`
- `orphans_deleted_total` — unreferenced blobs reclaimed by Orphan Scanner
- `disk_free_bytes`, `tmp_bytes` — available storage headroom and temporary upload footprint
- `gc_queue_depth`, `gc_oldest_age_seconds` — GC backlog depth and age
- `pgxpool_acquired_conns`, `pgxpool_idle_conns`, `pgxpool_total_conns` — PostgreSQL connection pool state

---

## License

Licensed under the [Apache License 2.0](LICENSE).
