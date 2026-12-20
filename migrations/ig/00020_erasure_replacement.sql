-- +goose Up
-- D-098: an erased person's content stays, under a replacement id
-- ("ig:account:erased:<random>", the same in every service). The
-- suppression entry (their keyed author hash) maps to it, and stand_pk is
-- igs's numeric stand-in for it in the tables that key accounts by pk.
SET LOCAL search_path TO ig;
ALTER TABLE suppression ADD COLUMN replacement_id text;
ALTER TABLE suppression ADD COLUMN stand_pk bigint;
ALTER TABLE erasure_requests ADD COLUMN replacement_id text;

-- +goose Down
SET LOCAL search_path TO ig;
ALTER TABLE erasure_requests DROP COLUMN replacement_id;
ALTER TABLE suppression DROP COLUMN stand_pk;
ALTER TABLE suppression DROP COLUMN replacement_id;
