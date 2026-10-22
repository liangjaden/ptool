package site

import (
	"testing"

	"github.com/Noooste/azuretls-client"

	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/constants"
)

func isolatedSiteSessionCache(t *testing.T) {
	t.Helper()
	mu.Lock()
	previous := siteSessions
	siteSessions = map[string]*azuretls.Session{}
	mu.Unlock()
	t.Cleanup(func() {
		mu.Lock()
		created := siteSessions
		siteSessions = previous
		mu.Unlock()
		for _, session := range created {
			if session.Transport != nil {
				session.Transport.CloseIdleConnections()
			}
			session.Close()
		}
	})
}

func cachedTestSiteSession(t *testing.T, name, address string, assessment bool, timeout int64) *azuretls.Session {
	t.Helper()
	session, _, err := CreateSiteHttpClient(&config.SiteConfigStruct{
		Name: name, Url: address, AssessmentOnly: assessment,
		Impersonate: constants.NONE, Ja3: constants.NONE, H2Fingerprint: constants.NONE,
		Proxy: constants.NONE, Timeout: timeout,
	}, &config.ConfigStruct{})
	if err != nil {
		t.Fatalf("create test site session: %v", err)
	}
	return session
}

func TestAssessmentSessionCacheSeparatesSiteIdentities(t *testing.T) {
	isolatedSiteSessionCache(t)
	ordinary := cachedTestSiteSession(t, "ordinary", "https://ordinary.invalid/", false, 37)
	assessment := cachedTestSiteSession(t, "assessment", "https://assessment.invalid/", true, 37)
	if assessment == ordinary {
		t.Fatal("assessment must not share the ordinary connection pool")
	}
	for _, test := range []struct {
		name, address string
	}{
		{"other-assessment", "https://assessment.invalid/"},
		{"assessment", "https://other.invalid/"},
		{"assessment", "https://assessment.invalid:8443/"},
	} {
		if got := cachedTestSiteSession(t, test.name, test.address, true, 37); got == assessment || got == ordinary {
			t.Fatalf("different assessment identity shared a session: %s", test.name)
		}
	}
	if assessment.TimeOut != ordinary.TimeOut || assessment.Browser != ordinary.Browser ||
		assessment.InsecureSkipVerify != ordinary.InsecureSkipVerify || assessment.MaxRedirects != ordinary.MaxRedirects {
		t.Fatal("assessment cache isolation must retain existing session settings")
	}
}

func TestAssessmentSessionCacheReusesSameNameAndAuthority(t *testing.T) {
	isolatedSiteSessionCache(t)
	first := cachedTestSiteSession(t, "assessment", "https://assessment.invalid/root/", true, 37)
	for _, address := range []string{
		"https://assessment.invalid/root/",
		"https://ASSESSMENT.invalid/other/path?query=example",
	} {
		if got := cachedTestSiteSession(t, "assessment", address, true, 37); got != first {
			t.Fatal("same assessment identity should retain its connection pool")
		}
	}
}

func TestOrdinarySessionCacheStillSharesAcrossSites(t *testing.T) {
	isolatedSiteSessionCache(t)
	first := cachedTestSiteSession(t, "first", "https://first.invalid/", false, 37)
	second := cachedTestSiteSession(t, "second", "https://second.invalid:8443/", false, 37)
	if first != second {
		t.Fatal("ordinary sites with the same connection settings should still share a session")
	}
}

func TestAssessmentEnabledUsesSameIsolationAsLegacyFlag(t *testing.T) {
	isolatedSiteSessionCache(t)
	cfg := &config.SiteConfigStruct{Name: "assessment", Url: "https://assessment.invalid/", AssessmentEnabled: true,
		Impersonate: constants.NONE, Ja3: constants.NONE, H2Fingerprint: constants.NONE, Proxy: constants.NONE, Timeout: 37}
	enabled, _, err := CreateSiteHttpClient(cfg, &config.ConfigStruct{})
	if err != nil {
		t.Fatal(err)
	}
	legacy := cachedTestSiteSession(t, "assessment", "https://assessment.invalid/", true, 37)
	ordinary := cachedTestSiteSession(t, "ordinary", "https://ordinary.invalid/", false, 37)
	if enabled != legacy || enabled == ordinary {
		t.Fatal("new opt-in flag must retain assessment isolation and legacy cache identity")
	}
}
