package statefun

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	customNatsKv "github.com/foliagecp/sdk/embedded/nats/kv"
	lg "github.com/foliagecp/sdk/statefun/logger"
	"github.com/foliagecp/sdk/statefun/system"
	"github.com/nats-io/nats.go"
)

var ErrMutexLocked = errors.New("mutex is locked")

// KeyMutexLock acquires a lease or, if errorOnLocked is set, returns ErrMutexLocked.
func KeyMutexLock(ctx context.Context, runtime *Runtime, key string, errorOnLocked bool) (uint64, error) {
	le := lg.GetLogger()
	dm := runtime.Domain
	keyMutex := key + ".mutex"
	le.Tracef(ctx, "Locking %s", keyMutex)
	// Only one blocking caller per local key needs a broker consumer. Other
	// keys and nonblocking callers can proceed independently.
	if !errorOnLocked {
		done := make(chan struct{})
		for {
			active, waiting := dm.mutexWaiters.LoadOrStore(keyMutex, done)
			if !waiting {
				defer func() {
					dm.mutexWaiters.Delete(keyMutex)
					close(done)
				}()
				break
			}
			select {
			case <-active.(chan struct{}):
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
	}
	ttl := int64(runtime.config.kvMutexLifeTimeSec) * int64(time.Second)
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		entry, err := customNatsKv.KVGet(dm.js, dm.kv, keyMutex)
		now := system.GetCurrentTimeNs()
		if errors.Is(err, nats.ErrKeyNotFound) {
			rev, err := customNatsKv.KVCreate(dm.js, dm.kv, keyMutex, system.Int64ToBytes(now))
			if errors.Is(err, nats.ErrKeyExists) {
				continue
			}
			if err == nil {
				le.Tracef(ctx, "Locked %s", keyMutex)
			}
			return rev, err
		}
		if err != nil {
			return 0, err
		}
		lockTime := system.BytesToInt64(entry.Value())
		expires := lockTime + ttl
		if lockTime == 0 || expires <= now {
			if lockTime != 0 {
				le.Warnf(ctx, "Taking over expired context mutex for key=%s", key)
			}
			rev, err := customNatsKv.KVUpdate(dm.js, dm.kv, keyMutex, system.Int64ToBytes(now), entry.Revision())
			if errors.Is(err, nats.ErrKeyExists) {
				continue
			}
			if err == nil {
				le.Tracef(ctx, "Locked %s", keyMutex)
			}
			return rev, err
		}
		if errorOnLocked {
			return 0, ErrMutexLocked
		}
		if err := waitForMutexChange(ctx, dm, entry, expires); err != nil {
			return 0, err
		}
	}
}

// A release or refresh wakes the waiter. Expiry needs a timer because it does
// not itself write anything to KV. In either case acquisition retries by CAS.
func waitForMutexChange(ctx context.Context, dm *Domain, entry nats.KeyValueEntry, expires int64) error {
	sub, err := customNatsKv.KVWatchKeyAfter(dm.js, dm.kv, entry.Key(), entry.Revision())
	if err != nil {
		return err
	}
	defer sub.Unsubscribe()
	wait, cancel := context.WithTimeout(ctx, time.Duration(expires-system.GetCurrentTimeNs()))
	defer cancel()
	_, err = sub.NextMsgWithContext(wait)
	if errors.Is(err, context.DeadlineExceeded) {
		return ctx.Err()
	}
	return err
}

// ErrMutexRevisionViolated means the lease being renewed or released no
// longer has the caller's revision. Another instance may now own the lock.
var ErrMutexRevisionViolated = errors.New("mutex lock revision violated by another instance")

func KeyMutexLockUpdate(ctx context.Context, runtime *Runtime, key string, lockRevisionID uint64) (uint64, error) {
	le := lg.GetLogger()
	dm := runtime.Domain

	keyMutex := key + ".mutex"
	entry, err := customNatsKv.KVGet(dm.js, dm.kv, keyMutex)
	if err != nil {
		return 0, err
	}
	if entry.Revision() != lockRevisionID {
		// Another instance has touched our lock entry. Historically this was
		// only a warning and the code then optimistically tried to overwrite
		// the lock using the freshly-read revision — which let A "steal back"
		// a lock that B had just legitimately seized, leading to split-brain
		// (both A and B convinced they are active). Return a typed error so
		// the runtime-lifecycle code can demote immediately without the
		// "kept lock during soft-TTL window" tolerance.
		le.Warnf(ctx, "Context mutex for key=%s with revision=%d was violated, new revision=%d!", key, lockRevisionID, entry.Revision())
		return 0, ErrMutexRevisionViolated
	}
	lockTime := system.BytesToInt64(entry.Value())
	if lockTime == 0 {
		return 0, fmt.Errorf("Context mutex for key=%s was already unlocked", key)
	}
	revId, err := customNatsKv.KVUpdate(dm.js, dm.kv, keyMutex, system.Int64ToBytes(system.GetCurrentTimeNs()), entry.Revision())
	if err != nil {
		return 0, err
	}
	le.Tracef(ctx, "Updated %s", keyMutex)
	return revId, nil
}

// lockRefreshAttemptTimeout bounds ONE attempt to refresh the runtime lock
// (env RUNTIME_LOCK_ATTEMPT_TIMEOUT_SEC, default 1s).
//
// The refresh is two KV calls, and each waits on the JetStream API — whose
// timeout is sized for data operations under saturation, several seconds. One
// slow call then consumed the whole tolerance window and the instance stepped
// down while it still held the lock. An attempt that takes longer than this is
// not worth waiting for: there is time for another before the window closes.
func lockRefreshAttemptTimeout() time.Duration {
	return time.Duration(system.GetEnvMustProceed("RUNTIME_LOCK_ATTEMPT_TIMEOUT_SEC", 1)) * time.Second
}

// lockRefreshAttemptTimeoutFor bounds one attempt so that at least two fit in a
// tick. A configured timeout longer than half the tick would make "retry within
// the tick" a promise the arithmetic cannot keep — on a short lock lifetime the
// tick itself is short.
func lockRefreshAttemptTimeoutFor(tick time.Duration) time.Duration {
	timeout := lockRefreshAttemptTimeout()
	if half := tick / 2; half > 0 && timeout > half {
		return half
	}
	return timeout
}

// KeyMutexLockUpdateWithRetries refreshes the lock, retrying short attempts
// until the deadline. It returns as soon as the answer is meaningful:
//
//	success            — the lock is ours for another TTL;
//	genuine loss       — someone else holds it, or it was released: the caller
//	                     must step down at once, and no retry can change that;
//	deadline exhausted — the last transient error, for the caller to weigh
//	                     against its tolerance window.
//
// Retrying inside the tick is what makes a slow KV survivable: a refresh that
// used to be one attempt against a saturated JetStream is now several.
func KeyMutexLockUpdateWithRetries(ctx context.Context, runtime *Runtime, key string, lockRevisionID uint64, attemptTimeout time.Duration, deadline time.Time) (uint64, int, error) {
	var lastErr error
	for attempt := 1; ; attempt++ {
		attemptCtx, cancel := context.WithTimeout(ctx, attemptTimeout)
		started := time.Now()
		revID, err := KeyMutexLockUpdate(attemptCtx, runtime, key, lockRevisionID)
		cancel()
		runtime.recordLockRefreshLatency(time.Since(started), err == nil)

		if err == nil {
			return revID, attempt, nil
		}
		lastErr = err
		// Someone else's revision, or an unlocked mutex: the answer is final.
		if errors.Is(err, ErrMutexRevisionViolated) || strings.Contains(err.Error(), "already unlocked") {
			return 0, attempt, err
		}
		if ctx.Err() != nil || !time.Now().Before(deadline) {
			return 0, attempt, lastErr
		}
	}
}

func KeyMutexUnlock(ctx context.Context, runtime *Runtime, key string, lockRevisionID uint64) error {
	le := lg.GetLogger()
	dm := runtime.Domain

	keyMutex := key + ".mutex"
	entry, err := customNatsKv.KVGet(dm.js, dm.kv, keyMutex)
	if err != nil {
		return err
	}
	lockTime := system.BytesToInt64(entry.Value())
	if lockTime != 0 {
		if entry.Revision() != lockRevisionID {
			return ErrMutexRevisionViolated
		}
		_, err := customNatsKv.KVUpdate(dm.js, dm.kv, keyMutex, system.Int64ToBytes(0), lockRevisionID)
		if err != nil {
			return err
		}
	} else {
		le.Warnf(ctx, "Context mutex for key=%s was already unlocked!", key)
	}
	le.Tracef(ctx, "Unlocked %s", keyMutex)
	return nil // Successfully unlocked
}

func ContextMutexLock(ctx context.Context, ft *FunctionType, id string, errorOnLocked bool) (uint64, error) {
	return KeyMutexLock(ctx, ft.runtime, ft.name+"."+id, errorOnLocked)
}

func ContextMutexUnlock(ctx context.Context, ft *FunctionType, id string, lockRevisionID uint64) error {
	return KeyMutexUnlock(ctx, ft.runtime, ft.name+"."+id, lockRevisionID)
}

func FunctionTypeMutexLock(ctx context.Context, ft *FunctionType, errorOnLocked bool) (uint64, error) {
	return KeyMutexLock(ctx, ft.runtime, ft.name, errorOnLocked)
}

func FunctionTypeMutexUnlock(ctx context.Context, ft *FunctionType, lockRevisionID uint64) error {
	return KeyMutexUnlock(ctx, ft.runtime, ft.name, lockRevisionID)
}
