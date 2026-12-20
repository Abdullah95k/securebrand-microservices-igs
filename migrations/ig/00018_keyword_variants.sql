-- +goose Up
-- D-027: the keyword list's sources and analysis's variants and scores.
-- source: seed (igs's embedded list), list (the owner's keyword file), api
-- (added by hand) or analysis (a variant analysis produced). variant_of is
-- the source keyword's contracts.KeywordID for a variant; kind its variant
-- kind (dialect, arabizi, nickname, misspelling, kurdish, hashtag).
-- analysis_score is analysis's relevance score for a candidate: vets are
-- ordered by it; nothing is dropped.
SET LOCAL search_path TO ig;
ALTER TABLE discovery_keywords ADD COLUMN source text NOT NULL DEFAULT 'api';
ALTER TABLE discovery_keywords ADD COLUMN variant_of text;
ALTER TABLE discovery_keywords ADD COLUMN kind text;
-- An ambiguous variant matches only together with other evidence.
ALTER TABLE discovery_keywords ADD COLUMN ambiguous boolean NOT NULL DEFAULT false;
CREATE INDEX discovery_keywords_variant_idx ON discovery_keywords (variant_of) WHERE variant_of IS NOT NULL;
ALTER TABLE discovery_candidates ADD COLUMN analysis_score double precision;

-- +goose Down
SET LOCAL search_path TO ig;
ALTER TABLE discovery_candidates DROP COLUMN analysis_score;
DROP INDEX discovery_keywords_variant_idx;
ALTER TABLE discovery_keywords DROP COLUMN ambiguous;
ALTER TABLE discovery_keywords DROP COLUMN kind;
ALTER TABLE discovery_keywords DROP COLUMN variant_of;
ALTER TABLE discovery_keywords DROP COLUMN source;
