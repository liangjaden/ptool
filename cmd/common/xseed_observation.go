package common

import (
	"context"
	"errors"
	"github.com/sagan/ptool/client"
	"github.com/sagan/ptool/config"
	"net"
	"time"
)

func observationTimeout(err error) bool {
	var netErr net.Error
	return errors.Is(err, context.DeadlineExceeded) || errors.As(err, &netErr) && netErr.Timeout()
}

// Retry only read-only observations. Mutations with unknown results must
// never be replayed by this loop.
func ObserveXseed(ctx context.Context, ci client.Client, hash string, interval time.Duration) (*client.Torrent, error) {
	for i := 0; ; i++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var t *client.Torrent
		var err error
		if reader, ok := ci.(interface {
			ReadXseedObservation(string, int) (*client.Torrent, error)
		}); ok {
			t, err = reader.ReadXseedObservation(hash, i)
		} else {
			t, err = client.ReadTorrentFresh(ci, hash)
		}
		if err == nil || i >= 2 || !observationTimeout(err) {
			return t, err
		}
		if err := waitXseedPoll(ctx, interval*time.Duration(5<<i)); err != nil {
			return nil, err
		}
	}
}
func managedStopped(t *client.Torrent, hash, path string) bool {
	return t != nil && t.InfoHash == hash && path != "" && t.ContentPath == path && t.Category == "_iyuu" && t.HasTag(config.XSEED_TAG) && t.HasTag(client.XseedPendingTag) && t.HasAnyTag("iyuu-managed,iyuu-20261223-200,iyuu-full-20261223") && t.Downloaded == 0 && (t.LowLevelState == "stoppedUP" || t.LowLevelState == "stoppedDL")
}
func observationInterval(base time.Duration, attempt int, checking bool) time.Duration {
	if base <= 0 || !checking {
		return base
	}
	if attempt >= 30 {
		return max(base, 4*time.Second)
	}
	if attempt >= 5 {
		return max(base, time.Second)
	}
	return base
}
