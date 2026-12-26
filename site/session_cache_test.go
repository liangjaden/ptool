package site

import (
	"strings"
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

func TestSiteProxyConfigurationErrorDoesNotExposeCredentials(t *testing.T) {
	isolatedSiteSessionCache(t)
	_, _, err := CreateSiteHttpClient(&config.SiteConfigStruct{
		Name: "proxy-failure", Url: "https://example.invalid/",
		Impersonate: constants.NONE, Ja3: constants.NONE, H2Fingerprint: constants.NONE,
		Proxy: "http://marker-user:marker-password@%zz", Timeout: 2,
	}, &config.ConfigStruct{})
	if err == nil || strings.Contains(err.Error(), "marker-") {
		t.Fatalf("proxy error must reject invalid settings without credentials: %v", err)
	}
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

func TestOrdinarySessionCacheSeparatesSites(t *testing.T) {
	isolatedSiteSessionCache(t)
	first := cachedTestSiteSession(t, "first", "https://first.invalid/", false, 37)
	second := cachedTestSiteSession(t, "second", "https://second.invalid:8443/", false, 37)
	if first == second {
		t.Fatal("ordinary sites must not share cookie jars or connection pools")
	}
}

func TestSiteSessionCacheIncludesCredentialsAndRedirectPolicy(t *testing.T) {
	isolatedSiteSessionCache(t)
	cfg := &config.SiteConfigStruct{Name: "account", Url: "https://site.invalid/",
		Impersonate: constants.NONE, Ja3: constants.NONE, H2Fingerprint: constants.NONE,
		Proxy: constants.NONE, Timeout: 37, Cookie: "session=old", Passkey: "old-passkey"}
	first, _, err := CreateSiteHttpClient(cfg, &config.ConfigStruct{})
	if err != nil {
		t.Fatal(err)
	}
	for _, mutate := range []func(*config.SiteConfigStruct){
		func(c *config.SiteConfigStruct) { c.Cookie = "session=new" },
		func(c *config.SiteConfigStruct) { c.Passkey = "new-passkey" },
		func(c *config.SiteConfigStruct) { c.HttpHeaders = [][]string{{"X-API-Key", "new-api-key"}} },
		func(c *config.SiteConfigStruct) { c.MaxRedirects = 7 },
	} {
		changed := *cfg
		mutate(&changed)
		got, _, err := CreateSiteHttpClient(&changed, &config.ConfigStruct{})
		if err != nil || got == first {
			t.Fatalf("changed credentials or redirect policy reused old session: %v", err)
		}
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
