package tpl

import "testing"

func TestNicePTAssessmentRequiresAccountOptIn(t *testing.T) {
	cfg := SITES["nicept"]
	if cfg == nil || cfg.UsesAssessment() {
		t.Fatal("NicePT template must not opt every account into assessment")
	}
	if !cfg.GlobalHnR || cfg.Timezone != "Asia/Shanghai" || cfg.TorrentUploadSpeedLimit != "12000000" {
		t.Fatalf("NicePT retention, timezone or safe upload limit changed: %+v", cfg)
	}
}
