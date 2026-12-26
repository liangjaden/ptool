package iyuu

import (
	"github.com/sagan/ptool/config"
	"strings"
	"testing"
)

func TestPiggoMappingUsesAPIDriver(t *testing.T) {
	local := []*config.SiteConfigStruct{{Name: "piggo", Type: "piggo-api", Url: "https://piggo.me/"}}
	got := GenerateIyuu2LocalSiteMap([]Site{{Sid: 69, Name: "piggo", Url: "https://api.piggo.me/"}, {Sid: 70, Name: "other", Url: "https://piggo.me/"}}, local)
	if got[69] != "piggo" || len(got) != 1 {
		t.Fatalf("unexpected mapping %v", got)
	}
}

func TestIyuuMappingRejectsAmbiguousLocalAccounts(t *testing.T) {
	_, err := ResolveIyuu2LocalSiteMap(
		[]Site{{Sid: 7, Name: "alpha", Url: "https://alpha.example/"}},
		[]*config.SiteConfigStruct{{Name: "alpha-a", Url: "https://alpha.example/"}, {Name: "alpha-b", Url: "https://alpha.example/"}},
	)
	if err == nil || !strings.Contains(err.Error(), "iyuuSid") {
		t.Fatalf("expected explicit SID requirement, got %v", err)
	}
}

func TestIyuuMappingUsesExplicitSIDForDuplicateAccounts(t *testing.T) {
	got, err := ResolveIyuu2LocalSiteMap(
		[]Site{{Sid: 7, Name: "alpha", Url: "https://alpha.example/"}, {Sid: 8, Name: "alpha", Url: "https://alpha.example/"}},
		[]*config.SiteConfigStruct{{Name: "alpha-a", Url: "https://alpha.example/", IyuuSID: 7}, {Name: "alpha-b", Url: "https://alpha.example/", IyuuSID: 8}},
	)
	if err != nil || got[7] != "alpha-a" || got[8] != "alpha-b" {
		t.Fatalf("unexpected explicit SID mapping %v, err=%v", got, err)
	}
}
