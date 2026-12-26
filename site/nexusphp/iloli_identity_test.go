package nexusphp

import (
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
)

func TestIloliSnapshotIdentitySurvivesCookieRotationAndDetectsAccountChange(t *testing.T) {
	var account atomic.Value
	account.Store("first-account-uuid")
	si := iloliTestSite(t, func(w http.ResponseWriter, r *http.Request) {
		page := iloliTestBonus
		if r.URL.Path == "/userdetails.php" {
			page = iloliTestProfile
		}
		io.WriteString(w, strings.ReplaceAll(page, "own-test-uuid", account.Load().(string)))
	})
	first, err := si.GetIloliRetentionSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	si.SiteConfig.Cookie = "rotated-session-for-same-account"
	again, err := si.GetIloliRetentionSnapshot()
	if err != nil || first.AccountFingerprint != again.AccountFingerprint {
		t.Fatalf("cookie rotation changed account identity: %v", err)
	}
	account.Store("second-account-uuid")
	other, err := si.GetIloliRetentionSnapshot()
	if err != nil || first.AccountFingerprint == other.AccountFingerprint || first.JoinedAt != other.JoinedAt {
		t.Fatalf("different account with identical join time was not distinguished: %v", err)
	}
	if digest, err := hex.DecodeString(first.AccountFingerprint); err != nil || len(digest) != 32 {
		t.Fatal("account identity is not a SHA-256 digest")
	}
	encoded, err := json.Marshal(first)
	if err != nil || strings.Contains(string(encoded), "account-uuid") || strings.Contains(string(encoded), "userdetails.php") {
		t.Fatal("snapshot exposed the original account identity")
	}
}

func TestIloliAccountFingerprintNormalizesOriginAndOwnProfile(t *testing.T) {
	first, err := iloliAccountFingerprint("https://mua.example.invalid/", "userdetails.php?uuid=same-account")
	if err != nil {
		t.Fatal(err)
	}
	for _, origin := range []string{"https://MUA.EXAMPLE.INVALID:443/root/", "https://mua.example.invalid./different?ignored=1"} {
		got, err := iloliAccountFingerprint(origin, "/userdetails.php?uuid=same-account")
		if err != nil || got != first {
			t.Fatalf("equivalent origin changed identity: %v", err)
		}
	}
	for _, origin := range []string{"http://mua.example.invalid/", "https://mua.example.invalid:8443/", "https://other.example.invalid/"} {
		got, err := iloliAccountFingerprint(origin, "userdetails.php?uuid=same-account")
		if err != nil || got == first {
			t.Fatalf("different origin retained identity: %v", err)
		}
	}
	for _, path := range []string{"https://other.invalid/userdetails.php?uuid=same-account", "userdetails.php?uuid=a&uuid=b", "userdetails.php?uuid=a&token=secret"} {
		if _, err := iloliAccountFingerprint("https://mua.example.invalid/", path); err == nil {
			t.Fatal("unverified self profile accepted")
		}
	}
}
