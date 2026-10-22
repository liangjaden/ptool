package brush

import (
	"errors"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
)

// brushAssessmentReady never queries ordinary accounts. Opted-in accounts must
// obtain fresh site proof before planning and again at each mutation boundary;
// --force only bypasses the client's NoAdd flag and cannot bypass this gate.
func brushAssessmentReady(si site.Site) (bool, string) {
	if si == nil || si.GetSiteConfig() == nil {
		return false, "assessment configuration unavailable"
	}
	if !si.GetSiteConfig().UsesAssessment() {
		return true, ""
	}
	requiresHnR := false
	if provider, ok := si.(site.AssessmentPolicyProvider); ok {
		policy, err := provider.GetAssessmentPolicy()
		if err != nil || policy.Validate() != nil {
			return false, "assessment policy unavailable; normal brushing remains on hold"
		}
		requiresHnR = policy.RequiresHnR
	}
	var assessment *site.Assessment
	var hnr *site.AssessmentHnR
	var err error
	if provider, ok := si.(site.AssessmentStateProvider); ok && requiresHnR {
		assessment, hnr, err = provider.GetAssessmentState()
	} else {
		provider, ok := si.(site.AssessmentProvider)
		if !ok {
			return false, "assessment status unsupported; normal brushing remains on hold"
		}
		assessment, err = provider.GetAssessment()
		if err == nil && requiresHnR {
			provider, ok := si.(site.AssessmentHnRProvider)
			if !ok {
				return false, "assessment H&R status unsupported; normal brushing remains on hold"
			}
			hnr, err = provider.GetAssessmentHnR()
		}
	}
	if err != nil {
		// Do not retain a source error that may contain authenticated URLs,
		// response text or account details.
		return false, "assessment status unavailable; normal brushing remains on hold"
	}
	if requiresHnR && (hnr == nil || hnr.Limit <= 0 || hnr.Inspecting < 0 || hnr.Unreached != 0) {
		return false, "assessment H&R status is unknown or has unmet obligations; normal brushing remains on hold"
	}
	if !assessment.ReadyForBrush(util.Now()) {
		return false, "assessment must pass every requirement and reach its deadline before normal brushing"
	}
	return true, ""
}

// executeBrushMutation keeps the final assessment fetch next to the operation.
// A false result means the lifecycle gate blocked it; true preserves the client
// operation's ordinary error handling. No successful status is cached between
// mutations, since later reads can fail or reveal a different assessment cycle.
func executeBrushMutation(si site.Site, mutate func() error) (bool, error) {
	if ready, reason := brushAssessmentReady(si); !ready {
		return false, errors.New(reason)
	}
	return true, mutate()
}

// refreshBrushMutationTargets runs inside the mutation callback, after the
// potentially slow assessment proof. Ordinary accounts retain their existing
// checks; opted-in accounts recheck live tags, categories and NoDel at the last
// client boundary before applying a plan.
func refreshBrushMutationTargets(ci client.Client, si site.Site, hashes []string, deleting bool) ([]string, error) {
	if !si.GetSiteConfig().UsesAssessment() {
		return hashes, nil
	}
	ci.PurgeCache()
	status, err := ci.GetStatus()
	if err != nil || status == nil {
		return nil, errors.New("client status unavailable after assessment verification")
	}
	if deleting && status.NoDel {
		return nil, nil
	}
	torrents, err := ci.GetTorrents("", config.BRUSH_CAT, true)
	if err != nil {
		return nil, errors.New("client protection snapshot unavailable after assessment verification")
	}
	var verified []string
	for _, hash := range hashes {
		if findManagedBrushTorrent(torrents, hash) != nil {
			verified = append(verified, hash)
		}
	}
	return verified, nil
}
