-- +goose Up
-- D-094: analysis's discovered keywords (analysis.discovered_keywords.v1)
-- join the keyword list as source 'discovered'. keyword_id is a term's
-- contracts.KeywordID (stored for analysis's terms and variants; the list's
-- and the seed's are derived), score analysis's score for a discovered term,
-- expires_at when it stops being matched or searched (NULL: pinned or
-- never).
SET LOCAL search_path TO ig;
ALTER TABLE discovery_keywords ADD COLUMN keyword_id text;
ALTER TABLE discovery_keywords ADD COLUMN score real;
ALTER TABLE discovery_keywords ADD COLUMN expires_at timestamptz;
CREATE INDEX discovery_keywords_keyword_id_idx ON discovery_keywords (keyword_id) WHERE keyword_id IS NOT NULL;

-- +goose Down
SET LOCAL search_path TO ig;
DROP INDEX discovery_keywords_keyword_id_idx;
ALTER TABLE discovery_keywords DROP COLUMN expires_at;
ALTER TABLE discovery_keywords DROP COLUMN score;
ALTER TABLE discovery_keywords DROP COLUMN keyword_id;
