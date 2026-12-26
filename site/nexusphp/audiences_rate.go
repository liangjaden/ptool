package nexusphp

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	azuretls "github.com/Noooste/azuretls-client"
	"github.com/gofrs/flock"
	"github.com/sagan/ptool/config"
	"github.com/sagan/ptool/site"
)

// This counts metadata GET attempts by this installation, not account-wide
// downloads. Keep a generous local ceiling while still preventing runaway loops.
// The site's documented local safety budget is 24 metadata attempts in any
// rolling 60 minute window. This is an installation-local guard and does not
// claim to account for browser or other client traffic.
const audiencesHourlyLimit = 24

type audiencesRate struct {
	Since    int64   `json:"since"`
	Until    int64   `json:"until"`
	Reason   string  `json:"reason"`
	Attempts []int64 `json:"attempts"`
	Total    int64   `json:"total"`
	Limits   int64   `json:"limits"`
}

func (r *audiencesRate) save(path string) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".audiences-rate-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(r)
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(f.Name(), path)
}

func (r *audiencesRate) reserve(now int64) bool {
	if now < r.Until {
		return false
	}
	keep := r.Attempts[:0]
	for _, ts := range r.Attempts {
		if ts > now-3600 {
			keep = append(keep, ts)
		}
	}
	r.Attempts = keep
	if len(keep) >= audiencesHourlyLimit {
		r.Until = keep[0] + 3600
		r.Reason = "hourly_budget"
		return false
	}
	r.Total++
	r.Attempts = append(keep, now)
	r.Until = 0
	r.Reason = ""
	if len(r.Attempts) == audiencesHourlyLimit {
		r.Until = r.Attempts[0] + 3600
		r.Reason = "hourly_budget"
	}
	return true
}

func (r *audiencesRate) observe(res *azuretls.Response, now int64, probe bool) {
	if res == nil {
		return
	}
	code := res.StatusCode
	switch {
	case code == 429 || ((code == 401 || code == 403 || code == 200) && len(res.Body) < 8192 &&
		(strings.Contains(strings.ToLower(string(res.Body)), "out of download limit") || strings.Contains(string(res.Body), "下载次数超过流控限制"))):
		r.Limits++
		r.Reason = "download_limit"
		r.Until = max(r.Until, now+14700)
		retry := res.Header.Get("Retry-After")
		if n, err := strconv.ParseInt(retry, 10, 32); err == nil && n > 0 {
			r.Until = max(r.Until, now+n)
		} else if t, err := http.ParseTime(retry); err == nil {
			r.Until = max(r.Until, t.Unix())
		}
	case code == 401 || code == 403:
		r.Reason = "authorization"
		r.Until = max(r.Until, now+1800)
	case probe && code == 200:
		r.Reason = "recovery_probe"
		r.Until = max(r.Until, now+600)
	}
}

// Serialize only this site's metadata traffic, including retries and manual
// assessment invocations. Never persist headers, URLs, response bodies or IDs.
func audiencesFetch(dir string, fetch func() (*azuretls.Response, error)) (*azuretls.Response, error) {
	if dir == "" {
		return nil, errors.New("missing Audiences config directory")
	}
	path := filepath.Join(dir, "audiences-rate.json")
	lock := flock.New(path + ".lock")
	ok, err := lock.TryLock()
	if err != nil || !ok {
		return nil, errors.New("Audiences rate state busy")
	}
	defer lock.Unlock()
	now := time.Now().Unix()
	r := audiencesRate{Since: now}
	raw, err := os.ReadFile(path)
	if err == nil {
		if json.Unmarshal(raw, &r) != nil || r.Since <= 0 || r.Until < 0 || r.Total < int64(len(r.Attempts)) {
			return nil, errors.New("invalid Audiences rate state")
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	probe := r.Reason == "download_limit"
	if !r.reserve(now) {
		return nil, &site.AudiencesCooldown{Until: r.Until, Reason: r.Reason}
	}
	// Reserve the probe pause before I/O, even if the process exits or
	// the request times out before the server's response arrives.
	if probe {
		r.Reason = "recovery_probe"
		r.Until = max(r.Until, now+600)
	}
	if err := r.save(path); err != nil {
		return nil, err
	}
	res, err := fetch()
	r.observe(res, time.Now().Unix(), probe)
	if e := r.save(path); e != nil {
		return nil, e
	}
	if r.Reason == "download_limit" {
		return nil, &site.AudiencesCooldown{Until: r.Until, Reason: r.Reason}
	}
	return res, err
}

func audiencesDownload(fetch func() (*azuretls.Response, error)) (*azuretls.Response, error) {
	return audiencesFetch(config.ConfigDir, fetch)
}
