package retention

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/site/nexusphp"
)

func updateWatchCurrentModel(w *watchTask, row *site.Torrent, observedAt int64) {
	if !w.SiteSeeding || row == nil {
		return
	}
	seeders := row.Seeders
	w.SiteSeedersCurrent = &seeders
	if row.Time <= 0 || row.Time > observedAt {
		return
	}
	age := float64(observedAt-row.Time) / (7 * 86400)
	w.SiteAgeWeeksCurrent = &age
	g, errG := nexusphp.IloliSeedAgeFactor(age)
	f, errF := nexusphp.IloliSeedSizeFactor(float64(w.Size) / float64(gib))
	// The current site's N already includes this explicitly seeding client.
	h, errH := nexusphp.IloliSeederFactor(seeders)
	if errG != nil || errF != nil || errH != nil || row.Neutral {
		return
	}
	a := g * f * h
	if math.IsNaN(a) || math.IsInf(a, 0) || a <= 0 {
		return
	}
	w.FormulaAContributionCurrent, w.SiteModelObservedAt = &a, observedAt
}

func validateWatchObservationIDs(ids []string) error {
	if len(ids) > 4 {
		return fmt.Errorf("observation target limit is four IDs")
	}
	seen := map[string]bool{}
	for _, id := range ids {
		n, err := strconv.ParseInt(id, 10, 64)
		if err != nil || n <= 0 || strconv.FormatInt(n, 10) != id || seen[id] {
			return fmt.Errorf("observation IDs must be unique canonical positive numeric IDs")
		}
		seen[id] = true
	}
	return nil
}

func reconcileWatchTargetFailures(ids []string, s *watchState, rows map[string]*site.Torrent) {
	registered := map[string]bool{}
	for _, id := range ids {
		registered[id] = true
	}
	for source := range s.Failures {
		if !strings.HasPrefix(source, "target_observation:") {
			continue
		}
		id := strings.TrimPrefix(source, "target_observation:")
		if !registered[id] {
			delete(s.Failures, source)
			delete(s.ErrorDetails, source)
		} else if rows[id] != nil {
			// A successful validated list observation also resolves target
			// coverage; a historical failed search must not block it forever.
			s.Failures[source] = 0
			// Keep any current authentication/parse error report. observeWatch
			// clears old error details at the start of every independent call.
		}
	}
}

func supplementWatchObservationTargets(ctx context.Context, p iloliProvider, ids []string,
	live map[string]*client.Torrent, s *watchState, rows map[string]*site.Torrent,
	rowTimes map[string]int64, clock func() time.Time) error {
	if err := validateWatchObservationIDs(ids); err != nil {
		return err
	}
	reconcileWatchTargetFailures(ids, s, rows)
	observer, supported := p.(interface {
		GetIloliRetentionObservationTarget(string, string) (*site.Torrent, error)
	})
	for _, id := range ids {
		w, t := s.Tasks[id], live[id]
		if w == nil || t == nil || !w.Complete || !w.ProtectionOK || !protectedWatchTask(t, w) || rows[id] != nil {
			continue
		}
		source := "target_observation:" + id
		if !supported {
			s.Failures[source]++
			s.Issues = append(s.Issues, source+":adapter_unavailable")
			continue
		}
		if ctx.Err() != nil {
			s.Issues = append(s.Issues, source+":budget_exhausted")
			break
		}
		// qBittorrent already parses this suffix, but normalize once more so
		// raw adapters cannot send private ptool metadata in a site search.
		title, _ := client.ParseMetaFromName(t.Name)
		row, err := observer.GetIloliRetentionObservationTarget(id, title)
		if err != nil {
			s.Failures[source]++
			s.Issues = append(s.Issues, source+":read_failed")
			s.ErrorDetails[source] = nexusphp.IloliRetentionSafeError(err)
			continue
		}
		s.Failures[source] = 0
		if row == nil {
			continue // A successful empty lookup remains a coverage gap.
		}
		if safeID(row) != id || !row.HasTag("精选") || !row.HasTag("iloli-category:405") ||
			(row.InfoHash != "" && !strings.EqualFold(row.InfoHash, w.Hash)) ||
			(row.IsSizeAccurate && row.Size != w.Size) {
			s.Failures[source]++
			s.Issues = append(s.Issues, source+":identity_or_featured_unverified")
			continue
		}
		rows[id], rowTimes[id] = row, clock().Unix()
	}
	return nil
}
