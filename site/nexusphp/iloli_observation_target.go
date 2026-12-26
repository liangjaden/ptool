package nexusphp

import (
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode"

	"github.com/PuerkitoBio/goquery"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
)

// GetIloliRetentionObservationTarget locates an existing task using its local
// title, then verifies the exact numeric ID and the explicit featured badge.
// Iloli's authenticated search form was checked on 2026-10-25: search_area=0
// means title and search_mode=2 means exact. It has no torrent-ID search mode.
// The title is only a locator, never identity evidence or part of an error.
// There is one bounded listing request, no metadata download or client mutation.
func (npclient *Site) GetIloliRetentionObservationTarget(id, title string) (*site.Torrent, error) {
	n, err := strconv.ParseInt(id, 10, 64)
	if err != nil || n <= 0 || strconv.FormatInt(n, 10) != id || !npclient.supportsIloliRetention() {
		return nil, iloliCandidateFailure("target_request", -1, "invalid_target", "Iloli observation target is invalid")
	}
	title = strings.TrimSpace(title)
	if title == "" || len(title) > 2048 || strings.IndexFunc(title, unicode.IsControl) >= 0 {
		return nil, iloliCandidateFailure("target_request", -1, "invalid_locator", "Iloli observation locator is unavailable")
	}
	query := url.Values{
		"cat405": {"1"}, "tag_id": {"25"}, "spstate": {"0"}, "incldead": {"0"},
		"search_area": {"0"}, "search_mode": {"2"}, "search": {title}, "page": {"0"},
	}
	doc, err := npclient.getIloliRetentionPage("torrents.php?" + query.Encode())
	if err != nil {
		return nil, err
	}
	if npclient.torrentsParserOption == nil {
		return nil, iloliCandidateFailure("target_parse", 0, "parser_unavailable", "Iloli torrent parser is unavailable")
	}
	rows, err := npclient.parseTorrentsFromDoc(doc, util.Now())
	if err != nil {
		return nil, iloliCandidateFailure("target_parse", 0, "listing_parse", "Iloli target listing could not be parsed")
	}
	if !applyIloliObservationActivity(doc, rows) {
		return nil, iloliCandidateFailure("target_deduplicate", 0, "candidate_snapshot_changed", "Iloli target activity changed across duplicate rows")
	}
	verified := iloliVerifiedFeaturedRows(doc)
	if !verified[id] {
		return nil, nil // Missing or non-featured target is a coverage gap.
	}
	neutral, consistent := iloliNeutralRows(doc)
	if !consistent {
		return nil, iloliCandidateFailure("target_deduplicate", 0, "candidate_snapshot_changed", "Iloli target evidence changed across duplicate rows")
	}
	var result *site.Torrent
	var latestDeadline int64
	for _, row := range rows {
		if row == nil || strings.TrimPrefix(row.Id, npclient.Name+".") != id {
			continue
		}
		if neutral[id] {
			row.Neutral = true
		}
		if result != nil {
			if !iloliSameCandidate(result, row) || !iloliSameDeadline(latestDeadline, row.DiscountEndTime) {
				return nil, iloliCandidateFailure("target_deduplicate", 0, "candidate_snapshot_changed", "Iloli target evidence changed across duplicate rows")
			}
			latestDeadline = max(latestDeadline, row.DiscountEndTime)
			result.DiscountEndTime = min(result.DiscountEndTime, row.DiscountEndTime)
			continue
		}
		result = row
		latestDeadline = row.DiscountEndTime
	}
	if result != nil {
		result.Tags = append(result.Tags, "精选", "iloli-category:405")
	}
	return result, nil
}

var iloliActivityBadge = regexp.MustCompile(`^(seeding|leeching|downloading|uploading|inactivity)(?::\s*[0-9]+(?:\.[0-9]+)?%?)?$`)

// A resource title beginning with "seeding" is not account activity evidence.
// Only standalone site badges outside detail/download links qualify; duplicate
// target rows must retain a consistent explicit state.
func applyIloliObservationActivity(doc *goquery.Document, rows []*site.Torrent) bool {
	states, seen := map[string]string{}, map[string]bool{}
	consistent := true
	doc.Find("table.torrents > tbody > tr").Each(func(_ int, outer *goquery.Selection) {
		ids := map[string]bool{}
		outer.Find(`a[href*="details.php?"]`).Each(func(_ int, link *goquery.Selection) {
			if id := parseTorrentIdFromUrl(link.AttrOr("href", ""), nil); id != "" {
				ids[id] = true
			}
		})
		if len(ids) != 1 {
			return
		}
		activity := map[string]bool{}
		outer.Find("span[title],img[title]").Each(func(_ int, badge *goquery.Selection) {
			if badge.ParentsFiltered(`a[href*="details.php?"],a[href*="download.php?"]`).Length() > 0 {
				return
			}
			match := iloliActivityBadge.FindStringSubmatch(strings.TrimSpace(badge.AttrOr("title", "")))
			if len(match) > 1 {
				activity[match[1]] = true
			}
		})
		state := ""
		if len(activity) == 1 {
			for value := range activity {
				state = value
			}
		}
		for id := range ids {
			if seen[id] && states[id] != state {
				consistent = false
			}
			states[id], seen[id] = state, true
		}
	})
	for _, row := range rows {
		if row == nil {
			continue
		}
		id := row.Id
		if index := strings.LastIndex(id, "."); index >= 0 {
			id = id[index+1:]
		}
		row.ActivityState = states[id]
		row.IsActive = row.ActivityState != ""
		row.IsCurrentActive = row.ActivityState != "" && row.ActivityState != "inactivity"
	}
	return consistent
}
