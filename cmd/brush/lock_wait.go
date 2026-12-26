package brush

import (
	"context"
	"fmt"
	"time"

	"github.com/gofrs/flock"
	"github.com/sagan/ptool/config"
	log "github.com/sirupsen/logrus"
)

var brushClientLockWait time.Duration

func init() {
	command.Flags().DurationVar(&brushClientLockWait, "lock-wait", 0, "Maximum wait for the shared client lock; zero returns immediately")
}

func acquireBrushClientLock(ctx context.Context, name string, wait time.Duration) (*flock.Flock, error) {
	if wait < 0 {
		return nil, fmt.Errorf("client lock wait must not be negative")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	filename := fmt.Sprintf(config.CLIENT_LOCK_FILE, name)
	if wait == 0 {
		return config.LockConfigDirFile(filename)
	}
	started := time.Now()
	log.Printf("Brush client %s: waiting up to %s for the shared client lock", name, wait)
	lockCtx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	lock, err := config.LockConfigDirFileContext(lockCtx, filename, 200*time.Millisecond)
	if err == nil {
		log.Printf("Brush client %s: shared client lock acquired after %s", name, time.Since(started).Round(time.Millisecond))
	}
	return lock, err
}
