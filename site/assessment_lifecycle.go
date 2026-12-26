package site

import (
	"fmt"
	"math"
)

const AssessmentReviewDelaySeconds int64 = 24 * 3600

// AssessmentObservation separates authenticated absence from a failed fetch or
// a broken parser. Site adapters supply facts; the lifecycle rules are shared.
type AssessmentObservation struct {
	Current      *Assessment
	BannerAbsent bool
	ObservedAt   int64
}

type AssessmentRecord struct {
	Version        int
	Last           *Assessment
	RecordedAt     int64
	ReviewAfter    int64
	Phase          string
	TaskState      string
	NoticePassedAt int64
	VerifiedAt     int64
	Source         string
}

func assessmentReviewAfter(end int64) int64 {
	if end > math.MaxInt64-AssessmentReviewDelaySeconds {
		return math.MaxInt64
	}
	return end + AssessmentReviewDelaySeconds
}

// ReviewAssessment keeps the latest task status and exam dates. Only a fresh,
// authenticated disappearance or a pass notice can finish the delayed review.
// lookup returns an official pass notice time; it is not required for absence.
func ReviewAssessment(observation AssessmentObservation, previous *AssessmentRecord,
	lookup func() (int64, error)) (*Assessment, *AssessmentRecord, error) {
	now := observation.ObservedAt
	if now <= 0 || (observation.Current == nil) != observation.BannerAbsent {
		return nil, nil, fmt.Errorf("assessment observation is incomplete")
	}
	r := AssessmentRecord{Version: 1}
	if previous != nil {
		if !validAssessmentRecord(previous) || now < previous.RecordedAt {
			return nil, nil, fmt.Errorf("assessment lifecycle record is invalid or newer than this observation")
		}
		r = *previous
	}
	if current := observation.Current; current != nil {
		if !current.Valid() || current.FinalizedAt != 0 {
			return nil, nil, fmt.Errorf("current assessment must contain the site's task status and dates")
		}
		// A new cycle or changed deadline invalidates the old completion receipt.
		r.Last = cloneAssessment(current)
		r.Last.ReviewAfter, r.Last.CompletionSource, r.Last.HistoricalSnapshot = 0, "", false
		r.ReviewAfter = assessmentReviewAfter(current.EndsAt)
		r.NoticePassedAt, r.VerifiedAt, r.Source = 0, 0, ""
		r.TaskState = "unmet"
		if current.Complete() {
			r.TaskState = "met"
		}
	}
	r.RecordedAt, r.Phase = now, "waiting-review"
	if r.Last != nil && now < r.Last.EndsAt {
		r.Phase = "assessment"
	}
	finish := func(source string) (*Assessment, *AssessmentRecord, error) {
		r.Phase, r.VerifiedAt, r.Source = "upgrade", now, source
		passed := true
		return &Assessment{Name: "completed", FinalizedAt: now, UpdatedAt: now,
			ReportedPassed: &passed, ReviewAfter: r.ReviewAfter, CompletionSource: source}, &r, nil
	}
	if r.Last != nil && now >= r.ReviewAfter && observation.BannerAbsent {
		return finish("banner-removed-after-24h")
	}
	if r.Last == nil || now >= r.ReviewAfter {
		// Do not let an explicit current negative result be overwritten by mail.
		denied := observation.Current != nil && observation.Current.ReportedPassed != nil && !*observation.Current.ReportedPassed
		if lookup != nil && !denied && (r.Last != nil || r.NoticePassedAt == 0) {
			at, err := lookup()
			if err == nil && at > 0 && at <= now && (r.Last == nil || at >= r.Last.EndsAt) {
				r.NoticePassedAt = at
				// With no tracked cycle, use the notice's time conservatively;
				// never invent the missing assessment start/end or counters.
				if r.Last == nil {
					r.ReviewAfter = assessmentReviewAfter(at)
				}
			}
		}
		if r.NoticePassedAt > 0 && now >= r.ReviewAfter && !denied {
			return finish("pass-notification-after-24h")
		}
	}
	if r.Last != nil {
		a := cloneAssessment(r.Last)
		a.ReviewAfter = r.ReviewAfter
		a.HistoricalSnapshot = observation.BannerAbsent
		return a, &r, nil
	}
	if r.NoticePassedAt > 0 {
		passed := true
		return &Assessment{Name: "completed", FinalizedAt: r.NoticePassedAt, UpdatedAt: now,
			ReportedPassed: &passed, ReviewAfter: r.ReviewAfter}, &r, nil
	}
	return nil, nil, fmt.Errorf("assessment banner absent without a recorded cycle or verified pass notification")
}

func cloneAssessment(a *Assessment) *Assessment {
	copy := *a
	if a.Requirements != nil {
		copy.Requirements = append([]AssessmentRequirement{}, a.Requirements...)
	}
	if a.ReportedPassed != nil {
		passed := *a.ReportedPassed
		copy.ReportedPassed = &passed
	}
	return &copy
}

func validAssessmentRecord(r *AssessmentRecord) bool {
	if r.Version != 1 || r.RecordedAt <= 0 {
		return false
	}
	if r.Last != nil {
		return r.Last.Valid() && r.Last.FinalizedAt == 0 && r.ReviewAfter == assessmentReviewAfter(r.Last.EndsAt)
	}
	return r.NoticePassedAt > 0 && r.ReviewAfter == assessmentReviewAfter(r.NoticePassedAt)
}
