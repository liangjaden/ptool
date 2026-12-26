package site

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// RuleSnapshot is the normalized rule contract produced by a site adapter.
// Raw FAQ text remains outside this model and is never used for scheduling.
type RuleSnapshot struct {
	Site             string
	Source           string
	Version          string
	ObservedAt       time.Time
	RetentionStage   LifecycleStage
	RetentionRank    string
	TargetRank       string
	TimeRequired     time.Duration
	DownloadRequired int64
	RatioRequired    float64
	BonusRequired    float64
}

// RuleSnapshotProvider allows a site adapter to refresh normalized rules from
// its authenticated rules/FAQ pages without coupling the assessment state
// request to an additional network call.
type RuleSnapshotProvider interface {
	GetRuleSnapshot() (RuleSnapshot, error)
}

// RuleFresh reports whether a snapshot is usable for scheduling.
func (r RuleSnapshot) RuleFresh(now time.Time, maxAge time.Duration) bool {
	return r.Site != "" && r.Source != "" && !r.ObservedAt.IsZero() &&
		maxAge > 0 && !r.ObservedAt.Add(maxAge).Before(now)
}

// SaveRuleSnapshot atomically persists one site's normalized rules.
func SaveRuleSnapshot(dir string, snapshot RuleSnapshot) error {
	if dir == "" || snapshot.Site == "" || snapshot.Source == "" {
		return fmt.Errorf("invalid rule snapshot")
	}
	if snapshot.ObservedAt.IsZero() {
		snapshot.ObservedAt = time.Now()
	}
	if err := os.MkdirAll(dir, 0o700); err != nil { return err }
	b, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil { return err }
	tmp, err := os.CreateTemp(dir, ".rules-*.tmp")
	if err != nil { return err }
	name := tmp.Name()
	defer os.Remove(name)
	if err = tmp.Chmod(0o600); err == nil { _, err = tmp.Write(b) }
	if closeErr := tmp.Close(); err == nil { err = closeErr }
	if err != nil { return err }
	return os.Rename(name, filepath.Join(dir, snapshot.Site+".json"))
}
