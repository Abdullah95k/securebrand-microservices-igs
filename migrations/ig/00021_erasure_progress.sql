-- +goose Up
-- An erasure is carried out in steps (contracts v1.15.0): its rows change
-- (status applied), what changed is sent, a second pass catches what was in
-- flight, and only then is it answered and done. progress keeps what is
-- still to send, so a failed send is tried again (at retry_at) and not lost.
-- status also takes applied and refused.
SET LOCAL search_path TO ig;
ALTER TABLE erasure_requests ADD COLUMN progress jsonb;
ALTER TABLE erasure_requests ADD COLUMN retry_at timestamptz;

-- +goose Down
SET LOCAL search_path TO ig;
ALTER TABLE erasure_requests DROP COLUMN retry_at;
ALTER TABLE erasure_requests DROP COLUMN progress;
