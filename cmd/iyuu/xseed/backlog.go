package xseed

import (
	"encoding/json"
	"errors"
	"fmt"
	"github.com/sagan/ptool/cmd/iyuu"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
	"gorm.io/gorm"
	"strings"
	"time"
)

// Checkpoint by target identity, since ordering and membership change between scans.
type checkpoint struct {
	Until  int64
	Level  int
	Reason string
	Later  map[string]int64
}

func checkpointKey(clientName, dest string) string { return "xseed-queue:" + clientName + ":" + dest }
func loadCheckpoint(db *gorm.DB, key string) (*checkpoint, error) {
	var m iyuu.Meta
	if err := db.Where("key = ?", key).Find(&m).Error; err != nil {
		return nil, err
	}
	c := &checkpoint{}
	if m.Value != "" {
		if err := json.Unmarshal([]byte(m.Value), c); err != nil {
			return nil, err
		}
	}
	if c.Later == nil {
		c.Later = map[string]int64{}
	}
	return c, nil
}
func (c *checkpoint) save(db *gorm.DB, key string) error {
	b, err := json.Marshal(c)
	if err != nil {
		return err
	}
	return db.Save(&iyuu.Meta{Key: key, Value: string(b)}).Error
}
func targetID(r *iyuu.Torrent) string { return fmt.Sprintf("%d:%d:%s", r.Sid, r.Tid, r.InfoHash) }
func (c *checkpoint) ready(rows []*iyuu.Torrent, now int64) []*iyuu.Torrent {
	var fresh, old []*iyuu.Torrent
	retained := map[string]int64{}
	for _, r := range rows {
		id := targetID(r)
		if due, ok := c.Later[id]; ok {
			retained[id] = due
			if due <= now {
				old = append(old, r)
			}
		} else {
			fresh = append(fresh, r)
		}
	}
	c.Later = retained
	if c.Until > now {
		return nil
	}
	return append(fresh, old...)
}
func (c *checkpoint) record(f fetched, now int64) bool {
	id := targetID(f.row)
	_, dirty := c.Later[id]
	switch f.failure {
	case "auth":
		return false
	case "gone", "permission":
		days := int64(7)
		if f.failure == "gone" {
			days = 30
		}
		c.Later[id] = now + days*86400
		c.Level = 0
		c.Until = 0
		c.Reason = ""
		return true
	case "retry", "invalid":
		c.Later[id] = now + 3600
		if f.failure == "invalid" {
			c.Later[id] = now + 86400
		}
		if f.stop {
			c.Level = min(3, c.Level+1)
			c.Until = max(f.until, now+int64(900<<(c.Level-1)))
			c.Reason = f.reason
		}
		return true
	default:
		delete(c.Later, id)
		dirty = dirty || c.Level > 0
		c.Level = 0
		c.Until = 0
		c.Reason = ""
		return dirty
	}
}
func retryDetail(err error) (string, int64, bool) {
	var hold *site.AudiencesCooldown
	if errors.As(err, &hold) {
		switch hold.Reason {
		case "hourly_budget", "download_limit", "recovery_probe":
			return hold.Reason, hold.Until, true
		}
		return "site-cooldown", hold.Until, true
	}
	var assessment *site.AssessmentFetchError
	if errors.As(err, &assessment) && assessment.RetryUntil > 0 {
		return "rate-limit", assessment.RetryUntil, true
	}
	var rate *util.RetryAfterError
	if errors.As(err, &rate) {
		return "rate-limit", rate.Until, true
	}
	msg := strings.ToLower(err.Error())
	for _, item := range []struct{ key, reason string }{
		{"status=429", "rate-limit"}, {"status 429", "rate-limit"}, {"too many requests", "rate-limit"}, {"download limit", "rate-limit"}, {"流控", "rate-limit"}, {"no such host", "dns"}, {"lookup ", "dns"}, {"timeout", "timeout"}, {"deadline exceeded", "timeout"}, {"content-type", "content-type"}, {"status=5", "http-5xx"}, {"connection", "connection"}, {"token", "token-api"}, {"tls", "tls"},
	} {
		if strings.Contains(msg, item.key) {
			return item.reason, 0, item.reason == "rate-limit"
		}
	}
	return "other", 0, false
}
func (c *checkpoint) report(dest string, remaining int) {
	now := time.Now().Unix()
	due := int64(0)
	if remaining > 0 {
		due = max(now, c.Until)
	}
	for _, v := range c.Later {
		if due == 0 || v < due {
			due = v
		}
	}
	if due != 0 {
		fmt.Printf("Backlog %s remaining=%d deferred=%d reason=%s until=%d\n", dest, remaining, len(c.Later), c.Reason, max(due, c.Until))
	}
}
