package devstack

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

// lockPoll is how often a caller waiting for a stack's lock tries again.
const lockPoll = 100 * time.Millisecond

// lockFile is where project's lock lives: outside its directory, which
// Down removes.
func lockFile(root, project string) string {
	return filepath.Join(root, ".thresh", "locks", project+".lock")
}

// Lock takes project's exclusive lock, which every process changing that
// stack's containers holds while it does, and returns its release. It
// waits for a holder in this process or another until ctx is done. It
// isn't reentrant: a holder that takes it again waits until ctx is done.
func Lock(ctx context.Context, root, project string) (func(), error) {
	path := lockFile(root, project)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return func() { _ = f.Close() }, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EINTR) {
			_ = f.Close()
			return nil, fmt.Errorf("devstack: lock stack %s: %w", project, err)
		}
		select {
		case <-ctx.Done():
			_ = f.Close()
			return nil, fmt.Errorf("devstack: waiting for stack %s's lock: %w", project, ctx.Err())
		case <-time.After(lockPoll):
		}
	}
}
