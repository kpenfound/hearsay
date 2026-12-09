-- +goose Up
CREATE TABLE records (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source      text        NOT NULL,
    artifact    text        NOT NULL,
    kind        text        NOT NULL,
    project     text        NOT NULL,
    workstream  text        NOT NULL DEFAULT '',
    poster      text        NOT NULL,
    body        jsonb       NOT NULL,
    digest      text        NOT NULL,
    deleted     boolean     NOT NULL DEFAULT false,
    redacted    boolean     NOT NULL DEFAULT false,
    current     boolean     NOT NULL DEFAULT true,
    occurred_at timestamptz NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX records_current_idx ON records (source, artifact) WHERE current;
CREATE INDEX records_artifact_idx ON records (source, artifact, id);

CREATE TABLE entities (
    id          text PRIMARY KEY,
    source      text        NOT NULL,
    kind        text        NOT NULL,
    parent      text        NOT NULL DEFAULT '',
    name        text        NOT NULL,
    description text        NOT NULL DEFAULT '',
    state       text        NOT NULL DEFAULT '',
    status      text        NOT NULL DEFAULT '',
    url         text        NOT NULL DEFAULT '',
    record_id   bigint      NOT NULL REFERENCES records (id),
    updated_at  timestamptz NOT NULL
);
CREATE INDEX entities_source_idx ON entities (source, id);

CREATE TABLE documents (
    id                text PRIMARY KEY,
    source            text        NOT NULL,
    artifact          text        NOT NULL,
    record_id         bigint      NOT NULL REFERENCES records (id),
    kind              text        NOT NULL,
    entity            text        NOT NULL,
    title             text        NOT NULL,
    summary           text        NOT NULL DEFAULT '',
    outcome           text        NOT NULL DEFAULT '',
    open_questions    jsonb       NOT NULL DEFAULT '[]',
    raw_text          text        NOT NULL DEFAULT '',
    url               text        NOT NULL DEFAULT '',
    author            text        NOT NULL DEFAULT '',
    created_at        timestamptz NOT NULL,
    updated_at        timestamptz NOT NULL,
    needs_model       boolean     NOT NULL DEFAULT false,
    distilled_record  bigint,
    distilled_at      timestamptz,
    model             text        NOT NULL DEFAULT '',
    endpoint          text        NOT NULL DEFAULT '',
    prompt_version    text        NOT NULL DEFAULT '',
    context_tokens    integer     NOT NULL DEFAULT 0,
    input_chars       integer     NOT NULL DEFAULT 0,
    truncated_chars   integer     NOT NULL DEFAULT 0,
    attempts          integer     NOT NULL DEFAULT 0,
    prompt_tokens     integer     NOT NULL DEFAULT 0,
    completion_tokens integer     NOT NULL DEFAULT 0,
    duration_ms       bigint      NOT NULL DEFAULT 0,
    fts               tsvector GENERATED ALWAYS AS (
        to_tsvector('english', title || ' ' || summary || ' ' || outcome || ' ' || left(raw_text, 200000))
    ) STORED
);
CREATE UNIQUE INDEX documents_artifact_idx ON documents (source, artifact);
CREATE INDEX documents_entity_idx ON documents (source, entity, updated_at DESC);
CREATE INDEX documents_fts_idx ON documents USING gin (fts);

CREATE TABLE decisions (
    source           text        NOT NULL,
    project          text        NOT NULL,
    id               text        NOT NULL,
    artifact         text        NOT NULL,
    entity           text        NOT NULL,
    document_id      text        NOT NULL REFERENCES documents (id) ON DELETE CASCADE,
    record_id        bigint      NOT NULL REFERENCES records (id),
    context          text        NOT NULL DEFAULT '',
    outcome          text        NOT NULL,
    rationale        text        NOT NULL DEFAULT '',
    rejected_options jsonb       NOT NULL DEFAULT '[]',
    decider          text        NOT NULL,
    poster           text        NOT NULL,
    author           text        NOT NULL DEFAULT '',
    supersedes       text        NOT NULL DEFAULT '',
    question         text        NOT NULL DEFAULT '',
    pull_request     text        NOT NULL DEFAULT '',
    spec_document    text        NOT NULL DEFAULT '',
    decided_at       timestamptz NOT NULL,
    updated_at       timestamptz NOT NULL,
    PRIMARY KEY (source, project, id)
);
CREATE INDEX decisions_entity_idx ON decisions (source, entity, decided_at DESC);
CREATE INDEX decisions_supersedes_idx ON decisions (source, project, supersedes) WHERE supersedes <> '';

CREATE TABLE jobs (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source        text        NOT NULL,
    document_id   text        NOT NULL UNIQUE REFERENCES documents (id) ON DELETE CASCADE,
    state         text        NOT NULL DEFAULT 'pending',
    attempts      integer     NOT NULL DEFAULT 0,
    last_error    text        NOT NULL DEFAULT '',
    enqueued_at   timestamptz NOT NULL DEFAULT now(),
    due_at        timestamptz NOT NULL,
    locked_until  timestamptz
);
CREATE INDEX jobs_due_idx ON jobs (source, due_at) WHERE state = 'pending';

-- +goose Down
DROP TABLE jobs;
DROP TABLE decisions;
DROP TABLE documents;
DROP TABLE entities;
DROP TABLE records;
