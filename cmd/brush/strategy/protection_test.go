package strategy

import (
	"testing"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
)

func TestBrushProtectionRetainsLegacySourceObligations(t *testing.T) {
	sources := map[string]*config.SiteConfigStruct{
		"nicept":     {Type: "nicept", AssessmentOnly: true},
		"renamed":    {Type: "nicept", AssessmentEnabled: true},
		"school":     {Type: "btschool"},
		"customhr":   {Type: "nexusphp", GlobalHnR: true},
		"optedinhr":  {Type: "nexusphp", GlobalHnR: true, AssessmentEnabled: true},
		"customexam": {Type: "nexusphp", AssessmentOnly: true},
		"optedexam":  {Type: "nexusphp", AssessmentEnabled: true},
		"ordinary":   {Type: "nexusphp"},
	}
	for _, test := range []struct {
		name string
		tags []string
		want bool
	}{
		{"legacy NicePT", []string{"site:nicept"}, true},
		{"renamed NicePT", []string{"site:renamed"}, true},
		{"ordinary inherited global HR", []string{"site:school"}, false},
		{"unconfigured built-in HR", []string{"site:carpt"}, false},
		{"ordinary explicit global HR", []string{"site:customhr"}, false},
		{"explicit assessment", []string{"site:customexam"}, true},
		{"enabled assessment", []string{"site:optedexam"}, true},
		{"ordinary after assessment", []string{"site:optedexam", client.AssessmentGraduatedBrushTag}, false},
		{"ordinary after legacy assessment", []string{"site:customexam", client.AssessmentGraduatedBrushTag}, false},
		{"HR after assessment", []string{"site:nicept", client.AssessmentGraduatedBrushTag}, true},
		{"configured HR after assessment", []string{"site:optedinhr", client.AssessmentGraduatedBrushTag}, true},
		{"ordinary HR explicit marker", []string{"site:customhr", config.HR_TAG}, true},
		{"retained assessment after handoff", []string{"site:optedexam", client.AssessmentGraduatedBrushTag, client.AssessmentTag}, true},
		{"retained HR after handoff", []string{"site:optedexam", client.AssessmentGraduatedBrushTag, config.HR_TAG}, true},
		{"retained nodel after handoff", []string{"site:optedexam", client.AssessmentGraduatedBrushTag, config.TORRENT_NODEL_TAG}, true},
		{"multiple source tags", []string{"site:ordinary", "site:nicept"}, true},
		{"ordinary source", []string{"site:ordinary"}, false},
		{"no source", nil, false},
		{"empty source", []string{"site:"}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			torrent := &client.Torrent{Category: config.BRUSH_CAT, Tags: test.tags}
			if got := isBrushProtected(torrent, func(name string) *config.SiteConfigStruct { return sources[name] }); got != test.want {
				t.Fatalf("protected=%t, want %t", got, test.want)
			}
		})
	}
}

func TestAssessmentGraduationNeverReleasesRetainedCategory(t *testing.T) {
	torrent := &client.Torrent{
		Category: client.AssessmentCategoryPrefix + "ordinary",
		Tags:     []string{"site:ordinary", client.AssessmentGraduatedBrushTag},
	}
	if !isBrushProtected(torrent, func(string) *config.SiteConfigStruct {
		return &config.SiteConfigStruct{AssessmentEnabled: true}
	}) {
		t.Fatal("post-assessment provenance released an existing assessment category")
	}
}
