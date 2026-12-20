-- +goose Up
-- The account score (owner's D-027): reach, relevance and activity, kept on
-- the schedule by the tierer so the planner starts the best accounts first.
SET LOCAL search_path TO ig;
ALTER TABLE profile_schedule ADD COLUMN score double precision;

-- +goose Down
SET LOCAL search_path TO ig;
ALTER TABLE profile_schedule DROP COLUMN score;
