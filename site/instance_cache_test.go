package site

import (
	"errors"
	"sync"
	"testing"

	"github.com/sagan/ptool/config"
)

type cachedTestSite struct {
	Site
	generation int
}

func TestSiteInstanceCacheSuccessFailureAndConfigurationChanges(t *testing.T) {
	const name = "cache-regression-test"
	previous := registryMap[name]
	defer func() {
		if previous == nil {
			delete(registryMap, name)
		} else {
			registryMap[name] = previous
		}
		sitesMu.Lock()
		delete(sites, name)
		delete(siteConfigs, name)
		sitesMu.Unlock()
	}()
	calls := 0
	fail := true
	Register(&RegInfo{Name: name, Creator: func(string, *config.SiteConfigStruct, *config.ConfigStruct) (Site, error) {
		calls++
		instance := &cachedTestSite{generation: calls}
		if fail {
			return instance, errors.New("temporary construction failure")
		}
		return instance, nil
	}})
	cfg := &config.SiteConfigStruct{Type: name, Name: name, Cookie: "old-cookie"}
	defaults := &config.ConfigStruct{SiteTimeout: 5}
	if _, err := createSiteCached(name, cfg, defaults); err == nil {
		t.Fatal("expected constructor failure")
	}
	fail = false
	first, err := createSiteCached(name, cfg, defaults)
	if err != nil || calls != 2 {
		t.Fatalf("failed instance was cached: calls=%d err=%v", calls, err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, err := createSiteCached(name, cfg, defaults)
			if err != nil || got != first {
				t.Errorf("successful instance not reused: %v", err)
			}
		}()
	}
	wg.Wait()
	if calls != 2 {
		t.Fatalf("constructed %d times for identical config", calls)
	}
	cfg.Cookie = "rotated-cookie"
	second, err := createSiteCached(name, cfg, defaults)
	if err != nil || second == first || calls != 3 {
		t.Fatalf("credential change did not invalidate: %v", err)
	}
	defaults.SiteTimeout = 7
	third, err := createSiteCached(name, cfg, defaults)
	if err != nil || third == second || calls != 4 {
		t.Fatalf("global default change did not invalidate: %v", err)
	}
	fail = true
	cfg.Cookie = "another-cookie"
	if _, err := createSiteCached(name, cfg, defaults); err == nil {
		t.Fatal("configuration change should expose new constructor failure")
	}
	fail = false
	if _, err := createSiteCached(name, cfg, defaults); err != nil || calls != 6 {
		t.Fatalf("failed replacement prevented recovery: %v", err)
	}
}
