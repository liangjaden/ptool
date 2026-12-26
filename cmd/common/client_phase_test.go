package common

import (
	"context"
	"github.com/gofrs/flock"
	"github.com/sagan/ptool/client"
	"testing"
)

type phaseClient struct {
	client.Client
	purged bool
}

func (c *phaseClient) PurgeCache() { c.purged = true }
func TestSiteReadOwnership(t *testing.T) {
	for _, interrupt := range []bool{false, true} {
		path := t.TempDir() + "/client"
		owner, other := flock.New(path), flock.New(path)
		if err := owner.Lock(); err != nil {
			t.Fatal(err)
		}
		defer owner.Unlock()
		defer other.Unlock()
		ci := &phaseClient{}
		ctx, cancel := context.WithCancel(ClientPhases(context.Background(), owner, ci))
		err := SiteRead(ctx, func() {
			if got, e := other.TryLock(); !got || e != nil {
				t.Fatal("client busy during site read")
			}
			if interrupt {
				cancel()
			} else {
				other.Unlock()
			}
		})
		cancel()
		if (err != nil) != interrupt || owner.Locked() == interrupt || ci.purged == interrupt {
			t.Fatalf("lock state incorrect: %v", err)
		}
	}
}
