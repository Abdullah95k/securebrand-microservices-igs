-- +goose Up
-- The order of the names still to be checked (ig.discovery.order: evidence,
-- 2 January 2027). arabic_name: Instagram shows a display name in Arabic or
-- Kurdish letters beside the username. Only that fact is kept, not the name.
SET LOCAL search_path TO ig;
ALTER TABLE discovery_candidates ADD COLUMN arabic_name boolean NOT NULL DEFAULT false;

-- Names that did more than comment: some thousands of more than a million.
-- The condition is the vetter's (discovery.led), word for word.
CREATE INDEX discovery_candidates_led_idx ON discovery_candidates (username)
    WHERE status = 'new' AND (coauthors + tags + mentions + iraq_context > 0 OR origins <> '{network}'::text[]);

-- +goose Down
SET LOCAL search_path TO ig;
DROP INDEX discovery_candidates_led_idx;
ALTER TABLE discovery_candidates DROP COLUMN arabic_name;
