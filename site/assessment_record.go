package site

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/gofrs/flock"
)

// TrackAssessment scopes the journal to the authenticated account, not its
// cookies. The journal contains task progress/dates only, never credentials.
func TrackAssessment(root, accountScope string, observation AssessmentObservation,
	lookup func() (int64, error)) (*Assessment, error) {
	// Embedded adapters without a configured data directory can still be used
	// for read-only inspection; they cannot infer disappearance from history.
	if root == "" {
		a, _, err := ReviewAssessment(observation, nil, lookup)
		return a, err
	}
	if accountScope == "" {
		return nil, fmt.Errorf("assessment account identity unavailable")
	}
	digest := sha256.Sum256([]byte(accountScope))
	dir := filepath.Join(root, "assessment-lifecycle")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, fmt.Errorf("cannot create assessment lifecycle directory")
	}
	path := filepath.Join(dir, hex.EncodeToString(digest[:])+".json")
	lock := flock.New(path + ".lock")
	ok, err := lock.TryLock()
	if err != nil || !ok {
		return nil, fmt.Errorf("assessment lifecycle record is busy or unavailable")
	}
	defer lock.Unlock()
	var previous *AssessmentRecord
	if info, err := os.Lstat(path); err == nil {
		if !info.Mode().IsRegular() || info.Size() > 1024*1024 {
			return nil, fmt.Errorf("invalid assessment lifecycle record file")
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("cannot read assessment lifecycle record")
		}
		previous = &AssessmentRecord{}
		if json.Unmarshal(data, previous) != nil || !validAssessmentRecord(previous) {
			return nil, fmt.Errorf("invalid assessment lifecycle record")
		}
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("cannot inspect assessment lifecycle record")
	}
	a, record, err := ReviewAssessment(observation, previous, lookup)
	if err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(dir, ".assessment-*")
	if err != nil {
		return nil, fmt.Errorf("cannot stage assessment lifecycle record")
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if err = f.Chmod(0600); err == nil {
		err = json.NewEncoder(f).Encode(record)
	}
	if err == nil {
		err = f.Sync()
	}
	if err == nil {
		err = f.Close()
	}
	if err == nil {
		err = os.Rename(f.Name(), path)
	}
	if err != nil {
		return nil, fmt.Errorf("cannot save assessment lifecycle record")
	}
	d, err := os.Open(dir)
	if err != nil {
		return nil, fmt.Errorf("cannot sync assessment lifecycle directory")
	}
	defer d.Close()
	if err = d.Sync(); err != nil {
		return nil, fmt.Errorf("cannot sync assessment lifecycle directory")
	}
	return a, nil
}
