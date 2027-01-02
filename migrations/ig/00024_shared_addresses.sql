-- +goose Up
-- The shared addresses (ig.shared, the owner, 2 January 2027, D-233).
-- shared_stops holds each stop by their rules: of one address, by its number
-- in the file, or of the whole group (0). No address is named. A stop holds
-- until its end, or until it is lifted (igsctl shared on); without an end it
-- holds until then. The counts are those it was decided on.
SET LOCAL search_path TO ig;
CREATE TABLE shared_stops (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    exit          int NOT NULL,                       -- 1..n; 0: the whole group
    reason        text NOT NULL,                      -- refusals | no_connection | resting | addresses | manual
    started_at    timestamptz NOT NULL DEFAULT now(),
    until         timestamptz,
    answers       bigint NOT NULL DEFAULT 0,
    refused       bigint NOT NULL DEFAULT 0,
    no_connection bigint NOT NULL DEFAULT 0,
    rest_seconds  bigint NOT NULL DEFAULT 0,
    lifted_at     timestamptz
);
CREATE INDEX shared_stops_started_idx ON shared_stops (started_at);

-- A name check the shared addresses were refused twice: not before this.
ALTER TABLE discovery_candidates ADD COLUMN vet_after timestamptz;

-- +goose Down
SET LOCAL search_path TO ig;
ALTER TABLE discovery_candidates DROP COLUMN vet_after;
DROP TABLE shared_stops;
