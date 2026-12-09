-- +goose Up
-- +goose StatementBegin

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

CREATE TABLE multipart_upload_sessions (
    upload_id    uuid PRIMARY KEY,
    bucket_id    bigint NOT NULL REFERENCES buckets(id) ON DELETE CASCADE,
    key          text COLLATE "C" NOT NULL,
    status       text NOT NULL CHECK (status IN ('active', 'completed', 'aborted')),
    result_etag  text,                  -- ensures idempotent Complete retries
    initiated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX idx_multipart_upload_sessions_active_bucket ON multipart_upload_sessions (bucket_id) WHERE status = 'active';
CREATE INDEX idx_multipart_upload_sessions_active_init   ON multipart_upload_sessions (initiated_at) WHERE status = 'active';

CREATE TABLE multipart_parts (
    upload_id   uuid NOT NULL REFERENCES multipart_upload_sessions(upload_id) ON DELETE CASCADE,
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

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

DROP TABLE IF EXISTS gc_queue;
DROP TABLE IF EXISTS multipart_parts;
DROP TABLE IF EXISTS multipart_upload_sessions;
DROP TABLE IF EXISTS object_segments;
DROP TABLE IF EXISTS objects;
DROP TABLE IF EXISTS buckets;

-- +goose StatementEnd
