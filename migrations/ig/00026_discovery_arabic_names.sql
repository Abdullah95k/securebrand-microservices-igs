-- +goose Up
-- The names met before 00025: what the stored posts show of them. Apart from
-- 00025, whose locks are gone by now.
SET LOCAL search_path TO ig;
UPDATE discovery_candidates c SET arabic_name = true
  FROM (SELECT DISTINCT lower(e->>'username') AS username
          FROM posts p, LATERAL (SELECT jsonb_array_elements(p.usertags) AS e WHERE jsonb_typeof(p.usertags) = 'array'
                       UNION ALL SELECT jsonb_array_elements(p.coauthors) WHERE jsonb_typeof(p.coauthors) = 'array') x
         WHERE e->>'full_name' ~ '[\u0620-\u064A\u066E-\u06D3\u06D5]') n
 WHERE c.username = n.username AND c.status = 'new';

-- +goose Down
SELECT 1;
