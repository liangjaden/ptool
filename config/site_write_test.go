package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pelletier/go-toml/v2"
	"gopkg.in/yaml.v3"
)

func TestSiteWriteMergesOnlyChangedFieldsIntoLatestFile(t *testing.T) {
	for _, ext := range []string{"toml", "yaml"} {
		t.Run(ext, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "ptool."+ext)
			// Another writer changed the quota, client and unrelated site after
			// our credential check began. Only our Cookie field is pending.
			doc := map[string]any{"customGlobal": "keep", "clients": []map[string]any{{"name": "local", "url": "http://new-client"}}, "sites": []map[string]any{{"type": "alpha", "cookie": "old", "brushMaxDiskSize": "100GiB", "customRule": true}, {"type": "beta", "cookie": "untouched"}}}
			var data []byte
			var err error
			if ext == "toml" {
				data, err = toml.Marshal(doc)
			} else {
				data, err = yaml.Marshal(doc)
			}
			if err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
			before, _ := os.Stat(path)
			changes := map[string]*siteWrite{"alpha": {Before: map[string]any{"cookie": "old"}, Fields: map[string]any{"cookie": "new"}}}
			if err = writeSiteChanges(path, changes); err != nil {
				t.Fatal(err)
			}
			got, _ := os.ReadFile(path)
			for _, want := range []string{"new", "100GiB", "customRule", "customGlobal", "beta", "untouched", "new-client"} {
				if !strings.Contains(string(got), want) {
					t.Fatalf("missing preserved field %q", want)
				}
			}
			after, _ := os.Stat(path)
			if after.Mode().Perm() != 0600 || os.SameFile(before, after) {
				t.Fatal("expected private replacement inode")
			}
			leftovers, _ := filepath.Glob(filepath.Join(filepath.Dir(path), ".ptool-config-*"))
			if len(leftovers) != 0 {
				t.Fatal("temporary configuration left behind")
			}
		})
	}
}

func TestSiteWriteRejectsConflictsWithoutChangingOriginal(t *testing.T) {
	for _, test := range []struct {
		name, content string
		change        *siteWrite
	}{
		{"same field", "[[sites]]\ntype='alpha'\ncookie='external-secret'\n", &siteWrite{Before: map[string]any{"cookie": "old-secret"}, Fields: map[string]any{"cookie": "new-secret"}}},
		{"removed site", "[[sites]]\ntype='beta'\n", &siteWrite{Before: map[string]any{"cookie": "old-secret"}, Fields: map[string]any{"cookie": "new-secret"}}},
		{"concurrent import", "[[sites]]\ntype='alpha'\n", &siteWrite{New: true, Fields: map[string]any{"type": "alpha", "cookie": "new-secret"}}},
		{"parse failure", "not valid [ TOML", &siteWrite{Fields: map[string]any{"cookie": "new-secret"}}},
		{"encode failure", "[[sites]]\ntype='alpha'\n", &siteWrite{Fields: map[string]any{"bad": make(chan int)}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "ptool.toml")
			if err := os.WriteFile(path, []byte(test.content), 0600); err != nil {
				t.Fatal(err)
			}
			err := writeSiteChanges(path, map[string]*siteWrite{"alpha": test.change})
			if err == nil {
				t.Fatal("expected rejection")
			}
			if strings.Contains(err.Error(), "secret") {
				t.Fatal("error leaked field value")
			}
			got, _ := os.ReadFile(path)
			if string(got) != test.content {
				t.Fatal("rejected write changed original")
			}
		})
	}
}

func TestStageSiteWriteDoesNotPersistUnchangedStaleFields(t *testing.T) {
	old := pendingSiteWrites
	t.Cleanup(func() { pendingSiteWrites = old })
	pendingSiteWrites = map[string]*siteWrite{}
	before := map[string]any{"type": "alpha", "cookie": "old", "brushMaxDiskSize": "5GiB"}
	after := map[string]any{"type": "alpha", "cookie": "new", "brushMaxDiskSize": "5GiB"}
	stageSiteWrite("alpha", before, after, false)
	change := pendingSiteWrites["alpha"]
	if len(change.Fields) != 1 || change.Fields["cookie"] != "new" {
		t.Fatal("staged unrelated settings")
	}
	after["cookie"] = "next"
	stageSiteWrite("alpha", map[string]any{"cookie": "new"}, after, false)
	if change.Before["cookie"] != "old" || change.Fields["cookie"] != "next" {
		t.Fatal("lost initial comparison value")
	}
}

func TestSiteWriteEquivalentNumbersAndOmittedDefaults(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ptool.toml")
	os.WriteFile(path, []byte("[[sites]]\ntype='alpha'\nuid=12\n"), 0600)
	changes := map[string]*siteWrite{"alpha": {Before: map[string]any{"uid": int(12), "cookie": ""}, Fields: map[string]any{"uid": int(13), "cookie": "new"}}}
	if err := writeSiteChanges(path, changes); err != nil {
		t.Fatal(err)
	}
}
