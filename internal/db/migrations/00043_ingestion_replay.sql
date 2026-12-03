-- +goose Up
CREATE TABLE ingestion_replay (
    receipt text PRIMARY KEY,
    payload_hash bytea NOT NULL,
    outcome jsonb NOT NULL,
    committed_at timestamptz NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE ingestion_replay;
