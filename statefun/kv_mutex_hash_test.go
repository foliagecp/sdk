package statefun

import (
	"context"
	"errors"
	"testing"
	"time"

	customNatsKv "github.com/foliagecp/sdk/embedded/nats/kv"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
)

type mutexWatchProbe struct {
	nats.JetStreamContext
	beforeSubscribe func() error
}

func (p mutexWatchProbe) SubscribeSync(subject string, opts ...nats.SubOpt) (*nats.Subscription, error) {
	if err := p.beforeSubscribe(); err != nil {
		return nil, err
	}
	return p.JetStreamContext.SubscribeSync(subject, opts...)
}

func TestKeyMutexHashKey(t *testing.T) {
	nc, err := nats.Connect(newHABroker(t))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := nc.JetStream()
	require.NoError(t, err)
	kv, err := customNatsKv.CreateKeyValue(nc, js, &nats.KeyValueConfig{Bucket: "mutex"})
	require.NoError(t, err)
	newRuntime := func(js nats.JetStreamContext, ttl int) *Runtime {
		return &Runtime{Domain: &Domain{js: js, kv: kv}, config: RuntimeConfig{kvMutexLifeTimeSec: ttl}}
	}
	owner := newRuntime(js, 300)

	t.Run("LifecycleAfterDeleteMarker", func(t *testing.T) {
		ft := &FunctionType{runtime: owner, name: "test.mutex"}
		const id = "object#1"
		key := ft.name + "." + id
		require.NoError(t, customNatsKv.KVDeleteMarker(js, kv, key+".mutex"))
		rev, err := ContextMutexLock(t.Context(), ft, id, true)
		require.NoError(t, err)
		_, err = customNatsKv.KVCreate(js, kv, key+".mutex", nil)
		require.ErrorIs(t, err, nats.ErrKeyExists)
		_, err = ContextMutexLock(t.Context(), ft, id, true)
		require.ErrorIs(t, err, ErrMutexLocked)
		renewed, err := KeyMutexLockUpdate(t.Context(), owner, key, rev)
		require.NoError(t, err)
		require.Greater(t, renewed, rev)
		_, err = KeyMutexLockUpdate(t.Context(), owner, key, rev)
		require.ErrorIs(t, err, ErrMutexRevisionViolated)
		require.NoError(t, ContextMutexUnlock(t.Context(), ft, id, renewed))

		next, err := ContextMutexLock(t.Context(), ft, id, true)
		require.NoError(t, err)
		require.Greater(t, next, renewed)
		require.ErrorIs(t, ContextMutexUnlock(t.Context(), ft, id, renewed), ErrMutexRevisionViolated)
		require.NoError(t, ContextMutexUnlock(t.Context(), ft, id, next))
	})

	t.Run("WatchErrorAndReleaseBeforeSubscribe", func(t *testing.T) {
		const key = "held#lock"
		rev, err := KeyMutexLock(t.Context(), owner, key, true)
		require.NoError(t, err)
		watchErr := errors.New("watch creation failed")
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		attempts := 0
		waiter := newRuntime(mutexWatchProbe{js, func() error {
			attempts++
			if attempts == 1 {
				return watchErr
			}
			// Commit the release after the read but before subscribing.
			return KeyMutexUnlock(ctx, owner, key, rev)
		}}, 300)
		_, err = KeyMutexLock(ctx, waiter, key, false)
		require.ErrorIs(t, err, watchErr)
		next, err := KeyMutexLock(ctx, waiter, key, false)
		require.NoError(t, err)
		require.Equal(t, 2, attempts)
		require.Greater(t, next, rev)
		require.NoError(t, KeyMutexUnlock(ctx, waiter, key, next))
	})

	t.Run("CancelledWait", func(t *testing.T) {
		const key = "cancel#lock"
		rev, err := KeyMutexLock(t.Context(), owner, key, true)
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		waiter := newRuntime(mutexWatchProbe{js, func() error { cancel(); return nil }}, 300)
		_, err = KeyMutexLock(ctx, waiter, key, false)
		require.ErrorIs(t, err, context.Canceled)
		require.NoError(t, KeyMutexUnlock(t.Context(), owner, key, rev))
	})

	t.Run("ExpiryWithoutAnotherWrite", func(t *testing.T) {
		const key = "expired#lock"
		rt := newRuntime(js, 1)
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		rev, err := KeyMutexLock(ctx, rt, key, true)
		require.NoError(t, err)
		next, err := KeyMutexLock(ctx, rt, key, false)
		require.NoError(t, err)
		require.Greater(t, next, rev)
		require.ErrorIs(t, KeyMutexUnlock(ctx, rt, key, rev), ErrMutexRevisionViolated)
		require.NoError(t, KeyMutexUnlock(ctx, rt, key, next))
	})
}
