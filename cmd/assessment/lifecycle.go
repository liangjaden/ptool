package assessment

import (
	"context"
	"fmt"
	"io"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/site"
)

type upgradeCycle func(context.Context, client.Client, site.Site, bool) error

func validateAfterAssessment(mode string) error {
	if mode != "brush" && mode != "hold" {
		return fmt.Errorf("after-assessment must be brush or hold")
	}
	return nil
}

// Each invocation combines the saved task/deadline record with a fresh
// observation. Fetch failures or a new assessment cannot reuse a prior pass.
func assessmentStage(s Snapshot) string {
	if !s.Assessment.Valid() {
		return "unknown"
	}
	if s.Assessment.ReadyForBrush(s.Now) {
		if s.HnR != nil && s.HnR.Unreached != 0 {
			return "upgrade-blocked-hr"
		}
		return "upgrade"
	}
	if s.Assessment.ReviewAfter > s.Now && (s.Assessment.FinalizedAt > 0 || s.Now >= s.Assessment.EndsAt) {
		return "assessment-waiting-for-recheck"
	}
	if s.Assessment.Complete() && s.Now < s.Assessment.EndsAt {
		return "assessment-waiting-for-deadline"
	}
	if s.Now >= s.Assessment.EndsAt {
		return "assessment-result-on-hold"
	}
	return "assessment"
}

func continueAfterAssessment(ctx context.Context, w io.Writer, ci client.Client, si site.Site,
	s Snapshot, mode string, preview bool, upgrade upgradeCycle) (bool, error) {
	return continueAfterAssessmentWithPolicy(ctx, w, ci, si, s, Options{}, mode, preview, upgrade)
}

// continueAfterAssessmentWithPolicy keeps a site-defined official seeding
// commitment ahead of the ordinary post-assessment handoff. Audiences must
// reach its protected official pool floor before the scheduler may stop at the
// completion hold or transition to ordinary brushing.
func continueAfterAssessmentWithPolicy(ctx context.Context, w io.Writer, ci client.Client, si site.Site,
	s Snapshot, o Options, mode string, preview bool, upgrade upgradeCycle) (bool, error) {
	if err := validateAfterAssessment(mode); err != nil {
		return false, err
	}
	if officialPoolNeedsRefill(s, o) {
		return false, nil
	}
	if assessmentStage(s) != "upgrade" {
		return false, nil
	}
	if mode == "hold" {
		fmt.Fprintln(w, "Hold: assessment completion recheck passed; automatic upgrade disabled by --after-assessment hold")
		return true, nil
	}
	if err := ctx.Err(); err != nil {
		return true, err
	}
	if upgrade == nil {
		return true, fmt.Errorf("assessment upgrade runner unavailable")
	}
	if preview {
		fmt.Fprintln(w, "Would transition to brush upgrade: preview only; retain all assessment and H&R protections")
	} else {
		fmt.Fprintln(w, "Transition to brush upgrade: one cycle under the existing client lock; retain all assessment and H&R protections")
	}
	return true, upgrade(ctx, ci, si, preview)
}
