package statefun

// Worker-pool regression tests for the 116 incident class: a stuck handler must
// never wedge teardown. SFWorkerPool.Stop() must return immediately (observing
// the in-flight drain in the background) even while a worker is blocked forever,
// and a stopped pool must be recreatable via ensureWorkerPool. Before the fix,
// Stop() did a blocking wg.Wait() inline, so a single wedged handler froze the
// lifecycle loop and recovery never ran.

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/foliagecp/easyjson"
	"github.com/foliagecp/sdk/statefun/cache"
	sfPlugins "github.com/foliagecp/sdk/statefun/plugins"
	"github.com/foliagecp/sdk/statefun/system"
	"github.com/nats-io/nats-server/v2/server"
	natsservertest "github.com/nats-io/nats-server/v2/test"
	"github.com/stretchr/testify/require"
)

// startWorkerPoolTestRuntime brings up an embedded-NATS, single-instance
// (non-HA, always-active) runtime and runs `register` before Start so callers
// can register function types and capture their *FunctionType.
func startWorkerPoolTestRuntime(t *testing.T, register func(rt *Runtime)) (*Runtime, *server.Server) {
	t.Helper()
	if system.GlobalPrometrics == nil {
		system.GlobalPrometrics = system.NewPrometrics("", "")
	}
	opts := natsservertest.DefaultTestOptions
	opts.JetStream = true
	opts.Port = -1
	// DefaultTestOptions leaves StoreDir empty → nats-server falls back to the
	// FIXED shared path $TMPDIR/jetstream, which persists across runs and is
	// shared with sibling packages during `go test ./...`. Give every run its
	// own auto-cleaned store dir so stale streams/KV cannot poison it.
	opts.StoreDir = t.TempDir()
	srv := natsservertest.RunServer(&opts)

	cfg := NewRuntimeConfigSimple(srv.ClientURL(), "wp_test").SetActivePassiveMode(false)
	rt, err := NewRuntime(*cfg)
	require.NoError(t, err)
	// Tear the runtime down when the test ends. Without this every test on
	// this harness leaked a live runtime for the rest of the package run:
	// its lifecycle ticker kept refreshing per-function locks against the
	// by-then-dead embedded NATS every 5s (each attempt a 5s context
	// deadline), and its cache lazy-writer kept retrying WAL publishes —
	// dozens of zombie goroutines of pure noise that skewed
	// timing-sensitive tests later in the package. Emergency mode is the
	// documented path for a throwaway test runtime: it cancels the
	// background contexts without draining and does not depend on NATS
	// reachability (the tests' own `defer srv.Shutdown()` runs BEFORE
	// t.Cleanup, so NATS is already gone by the time this fires).
	t.Cleanup(func() { rt.Shutdown(true) })

	register(rt)

	ready := make(chan struct{})
	rt.RegisterOnAfterStartFunction(func(_ context.Context, _ *Runtime) error {
		close(ready)
		return nil
	}, false)

	go func() { _ = rt.Start(context.TODO(), cache.NewCacheConfig("wp_test_cache")) }()

	select {
	case <-ready:
	case <-time.After(20 * time.Second):
		srv.Shutdown()
		t.Fatal("runtime did not start in time")
	}

	deadline := time.Now().Add(5 * time.Second)
	for !rt.IsActiveInstance() && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	require.True(t, rt.IsActiveInstance(), "runtime must be active before enqueuing")
	return rt, srv
}

// A runtime that has stopped leaves no worker pool running, however it was
// stopped. A pool's manager wakes once a second for as long as it lives; one
// left behind per function type of every runtime a process has run is what a
// package of tests slowed down on, the later the test the more.
func Test_WorkerPool_StoppedWhenTheRuntimeStops(t *testing.T) {
	for _, mode := range []struct {
		name      string
		emergency bool
	}{{"graceful", false}, {"emergency", true}} {
		t.Run(mode.name, func(t *testing.T) {
			noop := func(_ sfPlugins.StatefunExecutor, _ *sfPlugins.StatefunContextProcessor) {}
			var fts []*FunctionType
			rt, srv := startWorkerPoolTestRuntime(t, func(rt *Runtime) {
				for _, name := range []string{"test.wp.stop.a", "test.wp.stop.b", "test.wp.stop.c"} {
					cfg := *NewFunctionTypeConfig().SetAllowedSignalProviders(sfPlugins.AutoSignalSelect)
					fts = append(fts, NewFunctionType(rt, name, noop, cfg))
				}
			})
			defer srv.Shutdown()

			pools := make([]*SFWorkerPool, 0, len(fts))
			for _, ft := range fts {
				wp := ft.sfWorkerPool.Load()
				require.NotNil(t, wp)
				require.Falsef(t, wp.IsStopped(), "the pool of %s serves while the runtime runs", ft.name)
				pools = append(pools, wp)
			}

			rt.Shutdown(mode.emergency)

			require.Eventually(t, func() bool {
				for i, ft := range fts {
					if ft.sfWorkerPool.Load() != pools[i] || !pools[i].IsStopped() {
						return false
					}
				}
				return true
			}, 30*time.Second, 10*time.Millisecond, "the runtime stopped and left a worker pool running")
		})
	}
}

func Test_WorkerPool_StopNonBlockingUnderStuckHandler_116(t *testing.T) {
	running := make(chan struct{})
	release := make(chan struct{})
	var startOnce, releaseOnce sync.Once
	releaseHandler := func() { releaseOnce.Do(func() { close(release) }) }

	// A handler that blocks forever until released — the "stuck handler".
	blocking := func(_ sfPlugins.StatefunExecutor, _ *sfPlugins.StatefunContextProcessor) {
		startOnce.Do(func() { close(running) })
		<-release
	}

	var ft *FunctionType
	_, srv := startWorkerPoolTestRuntime(t, func(rt *Runtime) {
		cfg := *NewFunctionTypeConfig().
			SetAllowedSignalProviders(sfPlugins.AutoSignalSelect).
			SetMaxIdHandlers(-1)
		ft = NewFunctionType(rt, "test.wp.block", blocking, cfg)
	})
	defer srv.Shutdown()
	defer releaseHandler() // unblock the wedged worker so it can exit at teardown

	// Occupy a worker with the stuck handler (feed the pool directly).
	ft.sendMsg("id1", FunctionTypeMsg{
		Caller:          &sfPlugins.StatefunAddress{Typename: "test", ID: "caller"},
		RefusalCallback: func(bool) {},
		AckCallback:     func(bool) {},
		Payload:         easyjson.NewJSONObject().GetPtr(),
	})
	select {
	case <-running:
	case <-time.After(10 * time.Second):
		t.Fatal("handler did not start — worker was not occupied")
	}

	wp := ft.sfWorkerPool.Load()
	require.NotNil(t, wp, "worker pool must exist after start")

	// Stop() must return immediately despite the blocked worker (the 116 fix:
	// the wg.Wait drain runs in the background, not inline).
	start := time.Now()
	wp.Stop()
	elapsed := time.Since(start)
	require.Lessf(t, elapsed, 1*time.Second,
		"Stop() must be non-blocking even with a stuck worker (116); took %s", elapsed)
	require.True(t, wp.IsStopped(), "pool must report stopped after Stop()")

	// A stopped pool must be recreatable into a fresh, live pool.
	ft.ensureWorkerPool()
	wp2 := ft.sfWorkerPool.Load()
	require.NotNil(t, wp2)
	require.Truef(t, wp != wp2, "ensureWorkerPool must replace a stopped pool with a new instance")
	require.False(t, wp2.IsStopped(), "recreated pool must be live")
}

// A graceful shutdown waits for the goroutines the after-start functions were
// launched in, and takes no more of them once it has begun to wait.
func Test_Runtime_AfterStartGoroutinesAndTheShutdownWait(t *testing.T) {
	rt := &Runtime{}

	release := make(chan struct{})
	require.True(t, rt.goAfterStart(func() { <-release }), "nothing is stopping yet")

	rt.afterStartMu.Lock()
	rt.afterStartClosed = true
	rt.afterStartMu.Unlock()
	waited := make(chan struct{})
	go func() {
		rt.afterStartFunctionsWaitGroup.Wait()
		close(waited)
	}()

	ran := make(chan struct{})
	require.False(t, rt.goAfterStart(func() { close(ran) }), "launched after the shutdown began to wait")
	select {
	case <-waited:
		t.Fatal("the shutdown did not wait for the goroutine launched before it")
	case <-ran:
		t.Fatal("a goroutine ran that was not to be launched")
	case <-time.After(200 * time.Millisecond):
	}

	close(release)
	select {
	case <-waited:
	case <-time.After(30 * time.Second):
		t.Fatal("the shutdown is still waiting for a goroutine that has ended")
	}
}
