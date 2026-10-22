package assessment

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/site"
)

type snapshotStateSite struct {
	site.Site
	assessment *site.Assessment
	hnr        *site.AssessmentHnR
	err        error
	calls      []string
}

func (s *snapshotStateSite) GetAssessmentState() (*site.Assessment, *site.AssessmentHnR, error) {
	s.calls = append(s.calls, "state")
	return s.assessment, s.hnr, s.err
}

func (s *snapshotStateSite) GetAssessment() (*site.Assessment, error) {
	s.calls = append(s.calls, "fallback assessment")
	return &site.Assessment{}, nil
}

func (s *snapshotStateSite) GetAssessmentHnR() (*site.AssessmentHnR, error) {
	s.calls = append(s.calls, "fallback H&R")
	return &site.AssessmentHnR{}, nil
}

func (s *snapshotStateSite) PurgeCache() { s.calls = append(s.calls, "purge") }

func (s *snapshotStateSite) GetStatus() (*site.Status, error) {
	s.calls = append(s.calls, "account")
	return &site.Status{UserName: "snapshot-state-test", UserUploaded: 1}, nil
}

func (s *snapshotStateSite) GetName() string { return "snapshot-state-test" }

type snapshotStateClient struct {
	client.Client
	calls []string
}

func (c *snapshotStateClient) PurgeCache() { c.calls = append(c.calls, "purge") }

func (c *snapshotStateClient) GetStatus() (*client.Status, error) {
	c.calls = append(c.calls, "status")
	return &client.Status{}, nil
}

func (c *snapshotStateClient) GetTorrents(state, category string, full bool) ([]*client.Torrent, error) {
	c.calls = append(c.calls, "torrents")
	return nil, nil
}

func TestReadSnapshotPrefersCompleteCombinedState(t *testing.T) {
	si := &snapshotStateSite{assessment: &site.Assessment{Uploaded: 17}, hnr: &site.AssessmentHnR{Inspecting: 3}}
	ci := &snapshotStateClient{}
	snapshot, err := readSnapshot(ci, si)
	if err != nil || snapshot.Assessment != si.assessment || snapshot.HnR != si.hnr ||
		snapshot.Account == nil || snapshot.Client == nil || snapshot.SiteName != si.GetName() {
		t.Fatalf("combined snapshot must feed the complete existing snapshot chain: %+v, %v", snapshot, err)
	}
	if !reflect.DeepEqual(si.calls, []string{"state", "purge", "account"}) ||
		!reflect.DeepEqual(ci.calls, []string{"purge", "status", "torrents"}) {
		t.Fatalf("combined provider must replace only the duplicate progress/H&R reads: site=%v client=%v", si.calls, ci.calls)
	}
}

func TestReadSnapshotCombinedFailureNeverFallsBackOrReadsAccount(t *testing.T) {
	cause := errors.New("failed to fetch assessment page: HTTP status 502")
	for _, test := range []struct {
		name       string
		assessment *site.Assessment
		hnr        *site.AssessmentHnR
		err        error
	}{
		{"fetch error", nil, nil, cause},
		{"error with partial state", &site.Assessment{}, nil, cause},
		{"error with both results", &site.Assessment{}, &site.AssessmentHnR{}, cause},
		{"missing both results", nil, nil, nil},
		{"missing progress", nil, &site.AssessmentHnR{}, nil},
		{"missing H&R", &site.Assessment{}, nil, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			si := &snapshotStateSite{assessment: test.assessment, hnr: test.hnr, err: test.err}
			// A nil client proves an incomplete site state cannot reach client work.
			snapshot, err := readSnapshot(nil, si)
			if err == nil || !strings.Contains(err.Error(), "no additions allowed") ||
				snapshot.Assessment != nil || snapshot.HnR != nil || !reflect.DeepEqual(si.calls, []string{"state"}) {
				t.Fatalf("combined failure must stop without fallback or partial state: snapshot=%+v calls=%v err=%v", snapshot, si.calls, err)
			}
			if test.err != nil && !errors.Is(err, cause) {
				t.Fatalf("sanitized combined failure cause must remain wrapped: %v", err)
			}
		})
	}
}
