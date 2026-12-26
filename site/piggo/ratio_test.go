package piggo

import (
	"math"
	"net/http"
	"testing"

	"github.com/sagan/ptool/site"
)

func TestTrafficBoundsDoNotSpendRoundedOrAmbiguousBytes(t *testing.T) {
	for _, tc := range []struct {
		input     string
		low, high int64
	}{
		{"0 B", 0, 0}, {"123 B", 123, 123}, {"1.00 KB", 990, 1035}, {"1.00 KiB", 1013, 1035},
		{"7.25 TB", 7240000000000, 7982454417654},
	} {
		low, high, err := trafficBounds(tc.input)
		if err != nil || low != tc.low || high != tc.high {
			t.Errorf("%q bounds=%d..%d err=%v want=%d..%d", tc.input, low, high, err, tc.low, tc.high)
		}
	}
	for _, value := range []string{"", "Inf.", "-1 GB", "NaN B", "1 IB", "999999999999999999999 PB"} {
		if _, _, err := trafficBounds(value); err == nil {
			t.Errorf("accepted invalid counter %q", value)
		}
	}
}

func TestRatioSnapshotRequiresIdentityAndHRNotificationField(t *testing.T) {
	for _, tc := range []struct {
		extra string
		ok    bool
	}{
		{`"id":9,"mail_unread":{"hr":0},`, true},
		{`"id":9,"mail_unread":{"hr":2},`, true}, // It is a count, never a clearance verdict.
		{`"id":9,`, false}, {`"mail_unread":{"hr":0},`, false},
	} {
		s := testSite(t, func(w http.ResponseWriter, r *http.Request) {
			w.Write([]byte(`{"code":0,"data":{"user":{` + tc.extra + `"username":"tester","enabled":true,"download_allowed":true,"stats":{"uploaded":"7.25 TB","downloaded":"0 B"}}}}`))
		})
		snapshot, err := s.GetRatioBrushSnapshot()
		if (err == nil) != tc.ok {
			t.Fatalf("snapshot=%+v err=%v", snapshot, err)
		}
		if err == nil && (snapshot.AccountID != "9" || snapshot.UploadedLowerBound != 7240000000000 || snapshot.DownloadedUpperBound != 0) {
			t.Fatalf("wrong account bounds: %+v", snapshot)
		}
	}
}

func TestRatioModeRequiresOptInAndExcludesAssessments(t *testing.T) {
	s := testSite(t, func(http.ResponseWriter, *http.Request) { t.Error("policy check must not request the site") })
	if _, err := s.GetRatioBrushPolicy(); err == nil {
		t.Fatal("missing opt-in accepted")
	}
	s.cfg.BrushRatioBased = true
	p, err := s.GetRatioBrushPolicy()
	if err != nil || p.MinRatio != 6.5 || p.DownloadReserve != 100*1024*1024*1024 || p.MaxAdds != 1 {
		t.Fatalf("policy=%+v err=%v", p, err)
	}
	s.cfg.AssessmentEnabled = true
	if _, err = s.GetRatioBrushPolicy(); err == nil {
		t.Fatal("assessment was silently treated as ratio brushing")
	}
	for _, ratio := range []float64{math.NaN(), math.Inf(1), -1} {
		if (&site.RatioBrushPolicy{MinRatio: ratio, MaxAdds: 1}).Validate() == nil {
			t.Fatal("invalid ratio accepted")
		}
	}
}
