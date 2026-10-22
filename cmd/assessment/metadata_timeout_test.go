package assessment

import (
	"testing"
	"time"

	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
)

type metadataTimeoutSite struct {
	site.Site
	cfg     *config.SiteConfigStruct
	timeout time.Duration
	calls   int
}

func (s *metadataTimeoutSite) GetSiteConfig() *config.SiteConfigStruct { return s.cfg }
func (s *metadataTimeoutSite) SetAssessmentMetadataTimeout(timeout time.Duration) error {
	s.calls++
	s.timeout = timeout
	return nil
}

type unsupportedMetadataTimeoutSite struct{ site.Site }

func (*unsupportedMetadataTimeoutSite) GetSiteConfig() *config.SiteConfigStruct {
	return &config.SiteConfigStruct{AssessmentOnly: true}
}

func TestMetadataTimeoutDefaultAndScopedConfiguration(t *testing.T) {
	flag := command.Flags().Lookup("metadata-timeout")
	if flag == nil || flag.DefValue != "0s" {
		t.Fatal("metadata timeout must default to inheriting the existing request timeout")
	}
	for _, test := range []struct {
		name       string
		assessment bool
		timeout    time.Duration
		wantError  bool
		wantCalls  int
	}{
		{"default assessment", true, 0, false, 0},
		{"default ordinary", false, 0, false, 0},
		{"explicit assessment", true, 60 * time.Second, false, 1},
		{"explicit ordinary", false, 60 * time.Second, true, 0},
		{"negative", true, -time.Second, true, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			si := &metadataTimeoutSite{cfg: &config.SiteConfigStruct{AssessmentOnly: test.assessment}}
			err := configureMetadataTimeout(si, test.timeout)
			if (err != nil) != test.wantError || si.calls != test.wantCalls ||
				(si.calls > 0 && si.timeout != test.timeout) {
				t.Fatalf("wrong scoped timeout configuration: error=%v calls=%d timeout=%s", err, si.calls, si.timeout)
			}
		})
	}
	if err := configureMetadataTimeout(&unsupportedMetadataTimeoutSite{}, 60*time.Second); err == nil {
		t.Fatal("explicit metadata timeout must fail if the site cannot apply it")
	}
}
