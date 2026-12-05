# Mini Object Storage (S3-Compatible) in Go — Project Rules & Context

> **Always-on workspace instructions.** Read `MEMORY.md` at the start of work to check current progress, ADRs, and open items.
> **Continuous Memory Protocol (MANDATORY):** Whenever an architectural decision is made or revised, a schema/API contract changes, a new technical pitfall is discovered, a milestone/task is completed, or benchmark/test results are recorded, you **MUST** update `MEMORY.md` (and this `AGENTS.md` if core invariants, architecture, or coding rules change) before finishing your turn.
>
> **Working Style Preferences (ALWAYS FOLLOW):**
> - **Step-by-step brainstorming first:** Before coding any new module, brainstorm and explain the design/concepts clearly (with concrete examples or diagrams) and wait for user confirmation before writing code.
> - **Minimal main-flow tests:** Keep unit tests concise and focused on the main happy-path / core flow; do not write exhaustive edge-case test suites unless explicitly requested.
> - **Prefer standard libraries from the tech stack:** Always use the chosen libraries (`google/uuid`, `golang.org/x/sys/unix`, `jackc/pgx/v5`, etc.) rather than hand-rolling replacements.
> - **Public README & diagrams:** Write `README.md` in English describing the complete unified architecture (no milestone/"Mốc" labels), with spacious icon-first animated SVGs on a pure white background.

---

## 1. Project Goal & Strategy

- **Goal:** Build a Mini Object Storage compatible with the S3 API (path-style `http://host:9000/<bucket>/<key>`) so `aws` CLI and `aws-sdk-go-v2` work directly via `--endpoint-url` without code changes.
- **Strategy:** Deep-dive low-level storage engineering in **Mốc 1 (Single-node)** (Page Cache, `fsync` file & dir, atomic `rename`, FD/inode limits, bounded-memory streaming, CRC32C bit-rot detection), then advance directly to **Mốc 2 (Distributed Replication)** as a flagship distributed-systems project.
- **Core Invariants (NEVER VIOLATE):**
  1. **Strict Durability:** Once the server returns `200 OK`, data is never lost or corrupted, and no metadata points to a missing blob — even across `kill -9` or power loss.
  2. **Strong Read-After-Write Consistency:** Guaranteed for `GET`, `HEAD`, and `LIST`.
  3. **Bounded Memory:** Upload/download 5 GiB+ objects within `GOMEMLIMIT=512MiB`. Never buffer request/response bodies in heap.

---

## 2. Finalized Tech Stack (Go — supersedes original Java Design Doc)

| Layer | Choice | Notes |
|---|---|---|
| Language & HTTP | Go `net/http` | **Custom root `http.Handler` ONLY.** NO `http.ServeMux`, NO Gin/Echo/Fiber. |
| Metadata DB | PostgreSQL (`jackc/pgx/v5` + `pgxpool`) | Migrations via `pressly/goose`. Chosen for Partial Indexes, `COLLATE "C"` on 1,024-byte UTF-8 keys, `RETURNING` / `ON CONFLICT`, native `uuid`/`jsonb`, avoiding InnoDB Gap Lock deadlocks. |
| Blob Storage & OS | Local disk XFS/ext4 (immutable blobs) | `google/uuid` (UUIDv7), `golang.org/x/sys/unix` (`Statfs`, dir `Sync`), hardware-accelerated `crc32.Castagnoli`, `crypto/md5`, `crypto/sha256`. |
| Testing | `testcontainers-go`, `pgregory.net/rapid` | Model-based testing (`rapid`), `aws-sdk-go-v2`, `awscli`, `ceph/s3-tests` subset, Toxiproxy, LazyFS/`dm-flakey`, custom `crash-harness`. |
| Observability & Bench | `log/slog` (JSON), `prometheus/client_golang`, OpenTelemetry | Benchmark on Linux with `warp` + `fio` baseline. |

### 5 Resolved Open Decisions (Mốc 1)
1. **No inline small objects (`< 4 KiB`) in PostgreSQL** — keep strict separation between `BlobStore` and `MetadataStore`.
2. **Max object size is configurable, default `50 GiB`** (single `PutObject` max `5 GiB`; multipart max 10,000 parts, each `5 MiB`–`5 GiB` except last part).
3. **Decode `aws-chunked` in Mốc 1** (including trailer checksums / chunked streaming).
4. **TLS terminates at reverse proxy** (Caddy/nginx), not inside the Go app.
5. **No encryption at rest (SSE)** in Mốc 1.

---

## 3. Architecture & Directory Boundaries

Hard 4-layer separation around two core interfaces (`BlobStore`, `MetadataStore`) so **Mốc 2** swaps `BlobStore` for a gRPC 3-node Quorum (`N=3, W=2`, read fallback, repair) and **Mốc 3** swaps `MetadataStore` for Raft without touching S3 protocol/service logic.

```text
cmd/
  s3server/          # entrypoint, config, DI wiring, graceful shutdown
  crash-harness/     # 1,000x kill -9 durability verification tool
internal/
  protocol/          # custom http.Handler, S3 XML, Range, error codes, aws-chunked
  auth/              # SigV4 (Authorization header + Presigned URL)
  service/           # ObjectService: ALWAYS BlobStore write (1) -> MetadataStore commit (2)
  metadata/          # MetadataStore interface + postgres/ (6 tables)
  blob/              # BlobStore interface + localfs/ (tmp/ + blobs/xx/yy/<uuidv7>)
  workers/           # GC worker, Orphan scanner, Multipart janitor, Startup cleanup
migrations/          # goose SQL migration files
```

- **Dependency Rule:** Only `service` and `workers` may call `MetadataStore` and `BlobStore`. Background workers NEVER run on the request path.
- **Write Order Rule:** Always write & `fsync` blob on disk **first (1)**, then commit metadata in PostgreSQL **second (2)**. Crash at any point can only leave cleanable orphan blobs, never dangling metadata.

### On-Disk Layout & Atomic Write
- `/data/tmp/<req-id>.tmp`: in-progress writes; wiped completely on boot (`Startup cleanup`).
- `/data/blobs/<xx>/<yy>/<uuidv7>`: immutable blobs sharded 2 levels deep by the **LAST 4 hex chars** of UUIDv7 (random bits, avoiding timestamp hot-spotting).
- **Same-mount requirement:** `tmp/` and `blobs/` MUST be on the same filesystem/mount so `os.Rename` is atomic.
- **5-Step Atomic Write:**
  1. Stream body using pooled `64 KiB` buffer (`sync.Pool`), simultaneously computing **MD5 + SHA-256 + CRC32C**.
  2. `file.Sync()` (`fsync` file data & metadata).
  3. `os.Rename(tmpPath, dstPath)`.
  4. `dir.Sync()` (`fsync` parent directory so the rename itself survives power loss).
  5. Commit metadata in PostgreSQL.

---

## 4. Mandatory Technical Pitfalls & Implementation Rules

Every item below is a known trap identified during design review and **MUST** be enforced in code:

1. **`DeleteBucket` FK & Janitor:**
   - `multipart_uploads.bucket_id` MUST use `REFERENCES buckets(id) ON DELETE CASCADE`.
   - `DeleteBucket` MUST lock the bucket row (`FOR UPDATE`), verify zero `objects` and zero `active` `multipart_uploads`, then delete the bucket (cascade cleans historical `completed`/`aborted` rows).
   - Multipart janitor must also prune old `completed`/`aborted` rows periodically.

2. **Cleaning `object_segments` & Orphan Scanner Indexes:**
   - On every overwrite or delete, MUST `DELETE FROM object_segments WHERE object_id = $old_object_id` inside the **same transaction** that enqueues old blobs into `gc_queue` (`not_before = now() + 15 minutes`).
   - MUST create indexes on `object_segments(blob_id)` and `multipart_parts(blob_id)` so Orphan Scanner lookups do not seq-scan.

3. **PostgreSQL Locking Patterns:**
   - **`PutObject`:** `SELECT object_id ... FOR UPDATE` → if found, `UPDATE` (plus delete old segments & enqueue old blobs to `gc_queue`); if absent, `INSERT ... ON CONFLICT DO NOTHING` and retry on conflict. For `If-None-Match: *`, only `INSERT ... ON CONFLICT DO NOTHING`; on conflict return `412 PreconditionFailed` and enqueue newly written blob to `gc_queue`.
   - **`UploadPart`:** Stream & `fsync` blob to disk **before** starting the DB transaction. Inside tx, lock `multipart_uploads` with **`FOR SHARE`** (permits concurrent part uploads while serializing against Complete/Abort). Upsert `multipart_parts`; if replacing a part, enqueue old blob to `gc_queue`. If upload is not `active`, enqueue new blob to `gc_queue` and return `NoSuchUpload`.
   - **`CompleteMultipartUpload` & `AbortMultipartUpload`:** Lock `multipart_uploads` with **`FOR UPDATE`**. On Complete, if already `completed`, return stored `result_etag` (idempotent retry). Reuse part `blob_id`s directly in `object_segments` (zero-copy), move unreferenced parts + overwritten object blobs to `gc_queue`, delete `multipart_parts` rows.

4. **SigV4 + Streaming SHA-256:**
   - Support `Authorization` header and Presigned URL (`X-Amz-Expires <= 604800`, payload `UNSIGNED-PAYLOAD`).
   - Canonical request: do NOT double-encode path segments; sort query parameters; lowercase & trim headers.
   - Constant-time signature compare (`hmac.Equal`). Reject clock skew `> 15 min` with `403 RequestTimeTooSkewed`.
   - Encrypt stored secret keys; NEVER log secrets, signatures, or full presigned URLs.
   - Compute SHA-256 while streaming body and verify against `x-amz-content-sha256` whenever it is a hex digest (not `UNSIGNED-PAYLOAD`).
   - Ownership auth: access key owns buckets it creates; requests to another key's bucket return `403 AccessDenied`.

5. **`GetObject` (Lazy FD, Active-Reader Lease & Bit-Rot):**
   - Open segment files **lazily** (one at a time), NEVER all upfront — avoids `EMFILE` on 10,000-part objects.
   - Protect against GC deleting unopened segments during long reads via an **in-memory active-reader lease** (complementing the 15-min GC grace period).
   - Stream using a pooled **64 KiB buffer** — NEVER raw `io.Copy(w, file)` (Go optimizes that into `sendfile(2)`, bypassing userspace CRC32C checks).
   - For full-object GET, verify CRC32C while streaming and **hold back the last chunk** until checksum matches. On mismatch: log, increment `checksum_mismatch_total`, and call **`panic(http.ErrAbortHandler)`** to abort the TCP connection mid-stream so client sees byte count < `Content-Length`.

6. **`ListObjectsV2` (ASCII Delimiter, Seek Jump & Range Query):**
   - Restrict `delimiter` to single ASCII char `0x01..0x7E` (incrementing last byte stays valid UTF-8).
   - Use B-tree range predicates (`key >= lower AND key < upper`) on `(bucket_id, key)` (`COLLATE "C"`), NOT `LIKE`.
   - When hitting a CommonPrefix `P`, advance cursor to `P` with last byte `+ 1` (e.g., `logs/2026/` → `logs/20260`) and seek with **`>=`** (NOT `>`).
   - Stateless continuation token: base64 + HMAC. When resuming after a CommonPrefix, MUST resume with **`>=`** on the incremented prefix (prevents infinite pagination loops).

7. **Go `net/http` Hardening:**
   - Custom root `http.Handler` (no `http.ServeMux` path-cleaning corruption).
   - Do **NOT** set global `http.Server.ReadTimeout` or `WriteTimeout` (breaks large uploads/downloads).
   - Set `ReadHeaderTimeout: 10 * time.Second`.
   - Enforce per-chunk idle timeout via `http.NewResponseController(w).SetReadDeadline(time.Now().Add(30 * time.Second))` refreshed on each read chunk (Slowloris defense) + concurrency cap returning `503 SlowDown`.
   - Run **Auth (SigV4)**, request validation, and **Disk Watermark** checks (`< 5%` free OR `< 2 * Content-Length` → `503 SlowDown`) **BEFORE** calling `r.Body.Read()` so `Expect: 100-continue` rejects early without transferring payload.

---

## 5. Out of Scope (Mốc 1)

- Replication / quorum (`Mốc 2`), Raft metadata (`Mốc 3`), periodic scrubber & auto-repair (`Mốc 4`), versioning / Object Lock / lifecycle / erasure coding (`Mốc 5`).
- Bucket policies, IAM, ACL, storage classes, event notifications, static website hosting.
- SSE (encryption at rest), virtual-hosted-style URLs, `CopyObject`.
