package xseed

import (
	"context"
	"errors"
	"github.com/glebarez/sqlite"
	"github.com/sagan/ptool/cmd/iyuu"
	"github.com/sagan/ptool/site"
	"github.com/sagan/ptool/util"
	"gorm.io/gorm"
	"net/http"
	"testing"
	"time"
)

func TestBacklogReopen(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err = db.AutoMigrate(&iyuu.Meta{}); err != nil {
		t.Fatal(err)
	}
	a, b := &iyuu.Torrent{InfoHash: "a"}, &iyuu.Torrent{InfoHash: "b"}
	key := checkpointKey("local", "test")
	c, err := loadCheckpoint(db, key)
	if err != nil {
		t.Fatal(err)
	}
	f := fetched{row: a, failure: "retry", reason: "timeout", stop: true}
	if !c.record(f, 100) || c.Until != 1000 {
		t.Fatal(c)
	}
	if err = c.save(db, key); err != nil {
		t.Fatal(err)
	}
	c, err = loadCheckpoint(db, key)
	if err != nil {
		t.Fatal(err)
	}
	rows := []*iyuu.Torrent{a, b}
	if len(c.ready(rows, 999)) != 0 {
		t.Fatal("cooldown ignored")
	}
	if got := c.ready(rows, 1000); len(got) != 1 || got[0] != b {
		t.Fatal("failed target blocked next")
	}
	if got := c.ready(rows, 3700); len(got) != 2 || got[0] != b || got[1] != a {
		t.Fatal("fresh targets should lead")
	}
	c.record(f, 3700)
	if c.Until != 5500 {
		t.Fatal(c)
	}
	c.record(f, 5500)
	if c.Until != 9100 {
		t.Fatal(c)
	}
	c.record(fetched{row: a}, 9100)
	if c.Until != 0 || c.Level != 0 || len(c.Later) > 0 {
		t.Fatal(c)
	}
}
func TestRateAndAuth(t *testing.T) {
	now := time.Now().Unix()
	e := util.FetchStatusError(429, http.Header{"Retry-After": {"7200"}})
	if _, until, stop := retryDetail(e); !stop || until < now+7200 {
		t.Fatal("ignored rate limit")
	}
	if _, until, stop := retryDetail(&site.AudiencesCooldown{Until: 1234}); !stop || until != 1234 {
		t.Fatal("ignored site budget")
	}
	if failureKind(errors.New("login required")) != "auth" {
		t.Fatal("authorization")
	}
	out := make(chan fetched, 2)
	fetchQueue(context.Background(), "test", []*iyuu.Torrent{{}, {}}, func(string) ([]byte, error) { return nil, e }, make(chan struct{}, 1), out)
	if len(out) != 1 || !(<-out).stop {
		t.Fatal("repeated request during cooldown")
	}
}

func TestTargetErrorsDoNotStopQueue(t *testing.T) {
	for _, tc := range []struct {
		err  error
		days int64
	}{{site.ErrTorrentGone, 30}, {site.ErrTorrentPermission, 7}} {
		rows := []*iyuu.Torrent{{InfoHash: "a"}, {InfoHash: "b"}, {InfoHash: "c"}, {InfoHash: "d"}}
		out := make(chan fetched, 4)
		fetchQueue(context.Background(), "test", rows, func(string) ([]byte, error) { return nil, tc.err }, make(chan struct{}, 1), out)
		if len(out) != 4 {
			t.Fatal("site stopped for target errors")
		}
		c := checkpoint{Later: map[string]int64{}}
		for range rows {
			f := <-out
			if f.stop || !c.record(f, 100) || c.Until != 0 || c.Later[targetID(f.row)] != 100+86400*tc.days {
				t.Fatal("bad target deferral")
			}
		}
	}
}
