-- +goose Up
-- The sweeps that take erased people out of the kept raw answers (D-098):
-- where each is (after_key), and the erasure requests it is for, each with
-- the answers it was found in. One runs at a time.
SET LOCAL search_path TO ig;
CREATE TABLE raw_sweeps (
    started_at  timestamptz PRIMARY KEY DEFAULT now(),
    finished_at timestamptz,
    after_key   text NOT NULL DEFAULT '',
    requests    jsonb NOT NULL,
    objects     bigint NOT NULL DEFAULT 0,
    rewritten   bigint NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX raw_sweeps_open ON raw_sweeps ((finished_at IS NULL)) WHERE finished_at IS NULL;

-- +goose Down
SET LOCAL search_path TO ig;
DROP TABLE raw_sweeps;
