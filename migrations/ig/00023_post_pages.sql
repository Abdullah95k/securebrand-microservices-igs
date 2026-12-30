-- +goose Up
-- List first (the owner, 30 December 2026): a post of an account on
-- "list first" is stored from its account's list alone, and its own page is
-- read once later. post_pages holds what is owed: a row is open until the
-- post's page was stored (page_at, set by the persister in the transaction
-- that stores it) and its comments were read to their end (comments_at), or
-- until its page said that it is gone or private. Nothing else closes a row:
-- not its age, nor a job's end, nor a restart. The rows stay, so what was
-- read when can be counted.
SET LOCAL search_path TO ig;
CREATE TABLE post_pages (
    media_pk     bigint PRIMARY KEY,
    user_pk      bigint NOT NULL,                     -- the account whose list showed it
    owner_pk     bigint NOT NULL,
    shortcode    text NOT NULL,
    media_type   smallint NOT NULL DEFAULT 0,
    product_type text,
    from_reels   boolean NOT NULL DEFAULT false,      -- only the reels tab showed it
    taken_at     timestamptz NOT NULL,                -- by its pk: at most a day early
    owed_since   timestamptz NOT NULL DEFAULT now(),
    next_try_at  timestamptz NOT NULL,
    tries        int NOT NULL DEFAULT 0,              -- how often its page was handed out
    handed_at    timestamptz,
    job_id       uuid,                                -- the job it was last handed out with
    walls        int NOT NULL DEFAULT 0,              -- how often its page or its comments were behind the login wall
    page_at      timestamptz,
    comments_at  timestamptz,
    settled_at   timestamptz,
    outcome      text                                 -- read | not_found | private | erased
);
CREATE INDEX post_pages_open_idx ON post_pages (next_try_at) WHERE settled_at IS NULL;
CREATE INDEX post_pages_settled_idx ON post_pages (settled_at) WHERE settled_at IS NOT NULL;
CREATE INDEX post_pages_user_idx ON post_pages (user_pk);
CREATE INDEX post_pages_owner_idx ON post_pages (owner_pk);

-- +goose Down
SET LOCAL search_path TO ig;
DROP TABLE post_pages;
