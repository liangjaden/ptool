package nexusphp

import (
	"encoding/json"
	azuretls "github.com/Noooste/azuretls-client"
	"github.com/sagan/ptool/site"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestAudiencesLimitClassification(t *testing.T) {
	for _, tc := range []struct {
		code         int
		body, reason string
		seconds      int64
	}{
		{401, "Out Of Download Limit! 下载次数超过流控限制！", "download_limit", 14700},
		{403, "下载次数超过流控限制", "download_limit", 14700},
		{401, "login required", "authorization", 1800},
		{429, "", "download_limit", 14700},
		{200, "ok", "", 0},
	} {
		r := audiencesRate{}
		r.observe(&azuretls.Response{StatusCode: tc.code, Body: []byte(tc.body)}, 10, false)
		if r.Reason != tc.reason || tc.seconds != 0 && r.Until != 10+tc.seconds {
			t.Fatal(tc, r)
		}
	}
	r := audiencesRate{}
	r.observe(&azuretls.Response{StatusCode: 429, Header: map[string][]string{"Retry-After": {"20000"}}}, 10, false)
	if r.Until != 20010 {
		t.Fatal(r)
	}
}

func TestAudiencesRateWindow(t *testing.T) {
	var r audiencesRate
	for i := 0; i < audiencesHourlyLimit; i++ {
		if !r.reserve(5000 + int64(i)) {
			t.Fatal(i)
		}
	}
	if r.reserve(8599) || r.Total != 24 || !r.reserve(8600) || len(r.Attempts) != 24 {
		t.Fatal(r)
	}
}

func TestAudiencesCooldownSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	calls := 0
	fetch := func() (*azuretls.Response, error) {
		calls++
		return &azuretls.Response{StatusCode: 401, Body: []byte("Out Of Download Limit!")}, nil
	}
	for i := 0; i < 2; i++ {
		_, err := fetchAssessmentTorrentWithRetry(func() (*azuretls.Response, error) { return audiencesFetch(dir, fetch) }, func(time.Duration) { t.Fatal("retry") }, nil)
		if _, ok := err.(*site.AudiencesCooldown); !ok {
			t.Fatal(err)
		}
	}
	path := filepath.Join(dir, "audiences-rate.json")
	raw, err := os.ReadFile(path)
	var r audiencesRate
	if err != nil || json.Unmarshal(raw, &r) != nil || calls != 1 || r.Total != 1 || r.Limits != 1 {
		t.Fatal(err, calls, r)
	}
	r.Until = time.Now().Unix() - 1
	if err := r.save(path); err != nil {
		t.Fatal(err)
	}
	if _, err := audiencesFetch(dir, func() (*azuretls.Response, error) { return &azuretls.Response{StatusCode: 200}, nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := audiencesFetch(dir, fetch); err == nil || calls != 1 {
		t.Fatal("probe was not bounded")
	}
}
