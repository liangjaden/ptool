package strategy

import (
	"slices"
	"strings"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site/tpl"
)

// IsBrushProtected also covers legacy tasks whose source requires retention,
// before an assessment run has had a chance to add explicit protection tags.
func IsBrushProtected(torrent *client.Torrent) bool {
	return isBrushProtected(torrent, config.GetSiteConfig)
}

func isBrushProtected(torrent *client.Torrent, lookup func(string) *config.SiteConfigStruct) bool {
	if torrent.IsBrushProtected() {
		return true
	}
	graduated := slices.Contains(torrent.Tags, client.AssessmentGraduatedBrushTag)
	for _, tag := range torrent.Tags {
		name, found := strings.CutPrefix(tag, "site:")
		if !found || name == "" {
			continue
		}
		if brushSourceRequiresProtection(name, nil, graduated) ||
			(lookup != nil && brushSourceRequiresProtection(name, lookup(name), graduated)) {
			return true
		}
	}
	return false
}

func brushSourceRequiresProtection(name string, source *config.SiteConfigStruct, graduated bool) bool {
	// Only newly admitted post-assessment brush tasks may bypass implicit source
	// retention. Existing tasks and explicit markers are never automatically
	// released, and graduation does not discharge any H&R obligation.
	usesAssessment, globalHR := false, false
	if template := tpl.SITES[name]; template != nil {
		usesAssessment, globalHR = template.UsesAssessment(), template.GlobalHnR
	}
	if source != nil {
		usesAssessment = usesAssessment || source.UsesAssessment()
		globalHR = globalHR || source.GlobalHnR
		if template := tpl.SITES[source.Type]; template != nil {
			usesAssessment = usesAssessment || template.UsesAssessment()
			globalHR = globalHR || template.GlobalHnR
		}
	}
	// Accounts that did not opt in retain their existing brushAllowHr policy.
	// Global H&R only prevents exemption from assessment source retention;
	// explicit per-torrent H&R markers are already handled above.
	return usesAssessment && (!graduated || globalHR)
}
