package discovery

import (
	"context"
	"unicode"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/abdullah95k/securebrand-microservices-igs/internal/config"
)

// The order in which new names are checked (ig.discovery.order). By
// sightings, the names met most come first, and those are people who comment
// a lot. By evidence, the names that did more than comment come first, by
// what igs knows of them without a question to Instagram; the others wait.

// led tells the names that did more than comment: they wrote a post together
// with a followed account, were tagged or named in one, stood on a post at an
// Iraqi place, or came from a page, a list or another collector. The index
// discovery_candidates_led_idx has the same words.
const led = `(coauthors + tags + mentions + iraq_context > 0 OR origins <> '{network}'::text[])`

// iraqiWord finds Iraq, its places and the Kurds in a username, which has no
// spaces to tell words by.
const iraqiWord = `(iraq|baghdad|bagdad|basra|mosul|mousl|nineveh|ninawa|erbil|hawler|arbil|duhok|dohuk|sulaym|slemani|kirkuk|karkuk|karbala|kerbala|najaf|babil|` +
	`hilla([^r]|$)|diyala|anbar|ramadi|fallu?j|samarra|tikrit|salahaddin|maysan|amarah|dhiqar|thiqar|nasiriy|nasirya|diwaniy|qadisiy|muthanna|samawa|wasit|kurdi|[._]iq$|^iq[._])`

// pickNew is the query for the next $2 names at $1 (ig.discovery.min_priority)
// or above, with its further arguments.
func pickNew(d config.IGDiscovery) (string, []any) {
	const from = `SELECT username, coalesce(user_pk, 0), false FROM discovery_candidates
		WHERE status = 'new' AND priority >= $1 AND (vet_after IS NULL OR vet_after <= now())`
	if d.Order != config.OrderEvidence {
		return from + ` ORDER BY analysis_score DESC NULLS LAST, priority DESC LIMIT $2`, nil
	}
	e := d.Evidence
	return from + ` AND ` + led + ` ORDER BY analysis_score DESC NULLS LAST, ` + weigh("$3", "$4", "$5", "$6", "$7", "$8") + ` DESC, priority DESC, username LIMIT $2`,
		[]any{e.Coauthor, e.Account, e.Place, e.Word, e.Script, iraqiWord}
}

// weigh is the sum of a name's weights, as SQL: its co-authorship, the
// followed accounts that tagged or named it (at most five count), an Iraqi
// place, an Iraqi word in it and a display name in Arabic letters.
func weigh(coauthor, account, place, word, script, re string) string {
	return `(CASE WHEN coauthors > 0 THEN ` + coauthor + `::float8 ELSE 0 END
		+ ` + account + `::float8 * least(sources, coauthors + tags + mentions, 5)
		+ CASE WHEN iraq_context > 0 THEN ` + place + `::float8 ELSE 0 END
		+ CASE WHEN username ~ ` + re + ` THEN ` + word + `::float8 ELSE 0 END
		+ CASE WHEN arabic_name THEN ` + script + `::float8 ELSE 0 END)`
}

// arabicName reports whether a display name has a letter of the Arabic
// script, as Arabic and Sorani names do.
func arabicName(name string) bool {
	for _, r := range name {
		if unicode.IsLetter(r) && unicode.Is(unicode.Arabic, r) {
			return true
		}
	}
	return false
}

// Evidence counts the new names with one kind of evidence: those that wait,
// and what the checks of the others found.
type Evidence struct {
	What          string `json:"what"`
	Waiting       int64  `json:"waiting"`
	Checked       int64  `json:"checked"`
	Taken         int64  `json:"taken"`           // registered, or waiting for the day's cap
	NotIraqi      int64  `json:"not_iraqi"`       // below ig.discovery.threshold
	TooSmall      int64  `json:"too_small"`       // below ig.discovery.min_followers
	PrivateOrGone int64  `json:"private_or_gone"` //
}

// CountEvidence counts them by what ig.discovery.evidence weighs, for setting
// the weights: a name with two kinds counts in both. It only reads, and names
// nobody.
func CountEvidence(ctx context.Context, db *pgxpool.Pool) ([]Evidence, error) {
	rows, err := db.Query(ctx, `WITH n AS (
			SELECT status, vetted_at IS NOT NULL AND status NOT IN ('new', 'vetting', 'recheck') AS checked, `+led+` AS led,
				coauthors > 0 AS together, CASE WHEN coauthors + tags + mentions > 0 THEN least(sources, coauthors + tags + mentions, 5) ELSE 0 END AS named,
				iraq_context > 0 AS place, username ~ $1 AS word, arabic_name
			FROM discovery_candidates WHERE status <> 'rejected' AND (`+led+` OR status <> 'new'))
		SELECT what, count(*) FILTER (WHERE status = 'new'), count(*) FILTER (WHERE checked), count(*) FILTER (WHERE checked AND status IN ('registered', 'capped')),
			count(*) FILTER (WHERE checked AND status = 'below'), count(*) FILTER (WHERE checked AND status = 'small'),
			count(*) FILTER (WHERE checked AND status IN ('private', 'gone'))
		FROM n CROSS JOIN LATERAL (VALUES (1, 'all that did more than comment', led), (2, 'coauthor', together), (3, 'account: named by 1', named = 1),
			(4, 'account: named by 2 to 4', named BETWEEN 2 AND 4), (5, 'account: named by 5 or more', named = 5), (6, 'place', place),
			(7, 'word', led AND word), (8, 'script', led AND arabic_name), (9, 'only commented', NOT led)) v(i, what, yes)
		WHERE yes GROUP BY i, what ORDER BY i`, iraqiWord)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Evidence, error) {
		var e Evidence
		return e, r.Scan(&e.What, &e.Waiting, &e.Checked, &e.Taken, &e.NotIraqi, &e.TooSmall, &e.PrivateOrGone)
	})
}
