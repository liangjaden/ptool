package assessment

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
)

type snapshotAccountErrorSite struct {
	site.Site
	config *config.SiteConfigStruct
	cause  error
	calls  []string
}

func (s *snapshotAccountErrorSite) GetAssessment() (*site.Assessment, error) {
	s.calls = append(s.calls, "assessment")
	return &site.Assessment{}, nil
}

func (s *snapshotAccountErrorSite) GetAssessmentHnR() (*site.AssessmentHnR, error) {
	s.calls = append(s.calls, "hr")
	return &site.AssessmentHnR{}, nil
}

func (s *snapshotAccountErrorSite) PurgeCache() {
	s.calls = append(s.calls, "purge")
}

func (s *snapshotAccountErrorSite) GetStatus() (*site.Status, error) {
	s.calls = append(s.calls, "status")
	return nil, s.cause
}

func (s *snapshotAccountErrorSite) GetSiteConfig() *config.SiteConfigStruct {
	return s.config
}

func TestReadSnapshotAccountPreservesOnlySanitizedAssessmentCause(t *testing.T) {
	for _, test := range []struct {
		name   string
		config *config.SiteConfigStruct
		cause  error
		wrap   bool
	}{
		{
			name: "assessment provider safe HTTP status", config: &config.SiteConfigStruct{AssessmentOnly: true},
			cause: errors.New("failed to fetch assessment page: HTTP status 502"), wrap: true,
		},
		{
			name: "ordinary provider strips request secrets", config: &config.SiteConfigStruct{AssessmentOnly: false},
			cause: errors.New("Get https://secret-user:secret-password@example.invalid/torrents.php?passkey=secret-passkey: Cookie: session=secret-cookie"),
		},
		{
			name:  "missing configuration strips request secrets",
			cause: errors.New("Get https://secret-user:secret-password@example.invalid/torrents.php?passkey=secret-passkey: Cookie: session=secret-cookie"),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			si := &snapshotAccountErrorSite{config: test.config, cause: test.cause}
			// A nil client also proves an account error returns before accessing
			// client state or allowing any client operations.
			_, err := readSnapshot(nil, si)
			if err == nil {
				t.Fatal("account failure must stop snapshot collection")
			}
			const message = "site account traffic unavailable; no additions allowed"
			if !strings.Contains(err.Error(), message) {
				t.Fatalf("account failure lost the admission stop reason: %v", err)
			}
			if test.wrap {
				if !errors.Is(err, test.cause) || !strings.Contains(err.Error(), test.cause.Error()) {
					t.Fatalf("sanitized assessment cause must remain visible and wrapped: %v", err)
				}
			} else {
				if errors.Is(err, test.cause) || err.Error() != message {
					t.Fatalf("untrusted account cause must be replaced by the generic error: %v", err)
				}
				for _, secret := range []string{"secret-", "https://", "passkey", "Cookie", "session="} {
					if strings.Contains(err.Error(), secret) {
						t.Fatalf("account failure exposed raw request details: %v", err)
					}
				}
			}
			if want := []string{"assessment", "hr", "purge", "status"}; !reflect.DeepEqual(si.calls, want) {
				t.Fatalf("snapshot did not stop at the refreshed account failure: got %v, want %v", si.calls, want)
			}
		})
	}
}
