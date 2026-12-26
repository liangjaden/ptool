package site

import "testing"

func TestBuiltinRuleCatalog(t *testing.T) {
	for _, name := range []string{"hh", "zmpt", "ilolicon", "ubits", "hdhome", "qingwa"} {
		r, ok := BuiltinRule(name)
		if !ok || r.Source == "" || r.RetentionStage != 5 || r.RatioRequired <= 0 {
			t.Fatalf("invalid builtin rule for %s: %#v", name, r)
		}
	}
	if _, ok := BuiltinRule("mteam"); ok { t.Fatal("unverified M-Team rule must not be builtin") }
}
