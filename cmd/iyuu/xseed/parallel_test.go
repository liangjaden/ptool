package xseed

import (
	"context"
	"errors"
	"github.com/sagan/ptool/cmd/iyuu"
	"testing"
	"time"
)

func TestFetchIsolation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	slots := make(chan struct{}, 4)
	out := make(chan fetched)
	rows := []*iyuu.Torrent{{}, {}}
	started := make(chan struct{})
	go fetchQueue(ctx, "slow", rows, func(string) ([]byte, error) { close(started); <-ctx.Done(); return nil, ctx.Err() }, slots, out)
	<-started
	go fetchQueue(ctx, "fast", rows, func(string) ([]byte, error) { return nil, errors.New("status=403") }, slots, out)
	select {
	case f := <-out:
		if f.name != "fast" || f.failure != "auth" {
			t.Fatal(f.name)
		}
	case <-time.After(time.Second):
		t.Fatal("slow site blocked another site")
	}
}
func TestMissingClassification(t *testing.T) {
	for msg, want := range map[string]string{"status=404": "missing", "HTTP status 404": "missing", "status=4040": "retry", "timeout": "retry", "status=401": "auth", "cookie expired status=404": "auth", "status=429": "retry"} {
		if got := failureKind(errors.New(msg)); got != want {
			t.Errorf("%s: %s", msg, got)
		}
	}
}
