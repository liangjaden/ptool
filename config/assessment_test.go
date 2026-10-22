package config

import "testing"

func TestUsesAssessmentRequiresExplicitOptIn(t *testing.T) {
	for _, test := range []struct {
		name string
		cfg  *SiteConfigStruct
		want bool
	}{
		{"missing", nil, false},
		{"ordinary", &SiteConfigStruct{}, false},
		{"enabled", &SiteConfigStruct{AssessmentEnabled: true}, true},
		{"legacy flag", &SiteConfigStruct{AssessmentOnly: true}, true},
		{"both flags", &SiteConfigStruct{AssessmentEnabled: true, AssessmentOnly: true}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := test.cfg.UsesAssessment(); got != test.want {
				t.Fatalf("UsesAssessment()=%t, want %t", got, test.want)
			}
		})
	}
}
