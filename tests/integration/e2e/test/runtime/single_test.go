package statefun_test

import (
	"context"
	"fmt"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/foliagecp/sdk/internal/natstest"
	"github.com/foliagecp/sdk/statefun"
	"github.com/foliagecp/sdk/statefun/cache"
	"github.com/foliagecp/sdk/statefun/logger"
	"github.com/foliagecp/sdk/tests/integration/e2e/test/nats"
)

func TestKeyMutexLockUnlock(t *testing.T) {
	ctx0, stop := signal.NotifyContext(t.Context(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	setup, cancelSetup := context.WithTimeout(ctx0, 30*time.Second)
	defer cancelSetup()

	// Set up NATS cluster
	ct, err := nats.CreateCluster(setup, "cluster", 3, 0)
	if err != nil {
		t.Fatalf("Error creating NATS cluster: %v", err)
	}
	ct.Start(setup)

	// Complete a handshake through the mapped ports before starting the runtime.
	conn := strings.Join(ct.GetClusterConnection(setup), ",")
	probe, err := natstest.Connect(ctx0, conn)
	if err != nil {
		t.Fatalf("Cannot connect to NATS cluster: %v", err)
	}
	probe.Close()

	// A slow Docker startup must not consume the mutex exercise window.
	ctx, cancel := context.WithTimeout(ctx0, 30*time.Second)
	defer cancel()
	conf := statefun.NewRuntimeConfigSimple(conn, "basic")
	runtime, err := statefun.NewRuntime(*conf)
	if err != nil {
		t.Fatalf("Cannot create statefun runtime: %v", err)
	}

	// Register the test function to run after the runtime starts
	runtime.RegisterOnAfterStartFunction(func(ctx context.Context, runtime *statefun.Runtime) error {
		return runKeyMutexTests(ctx, t, runtime)
	}, true)
	go func() {
		// Start the runtime
		err = runtime.Start(ctx, cache.NewCacheConfig("main_cache"))
		if err != nil {
			t.Errorf("Cannot start runtime: %v", err)
			return
		}
	}()

	<-ctx.Done()

	runtime.Shutdown(false)
}

func runKeyMutexTests(ctx context.Context, t *testing.T, runtime *statefun.Runtime) error {
	tests := []struct {
		name            string
		workersCount    int
		workTimeMs      int
		afterWorkTimeMs int
	}{
		{"SingleWorker", 1, 100, 50},
		{"MultipleWorkers", 5, 100, 50},
		{"StressTest", 100, 5, 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lg := logger.GetLogger()
			lg.Debugf(ctx, ">>> Starting test: %s", tt.name)

			var wg sync.WaitGroup
			for i := 0; i < tt.workersCount; i++ {
				wg.Add(1)
				go func(workerID int) {
					defer wg.Done()
					for j := 0; j < 5; j++ {
						lockKey := fmt.Sprintf("test.object.%d", j)
						lockRevID, err := statefun.KeyMutexLock(ctx, runtime, lockKey, false)
						if err != nil {
							t.Errorf("Worker %d: KeyMutexLock failed: %v", workerID, err)
							return
						}
						lg.Tracef(ctx, "Worker %d acquired lock on %s", workerID, lockKey)

						time.Sleep(time.Duration(tt.workTimeMs) * time.Millisecond)

						err = statefun.KeyMutexUnlock(ctx, runtime, lockKey, lockRevID)
						if err != nil {
							t.Errorf("Worker %d: KeyMutexUnlock failed: %v", workerID, err)
							return
						}
						lg.Tracef(ctx, "Worker %d released lock on %s", workerID, lockKey)

						time.Sleep(time.Duration(tt.afterWorkTimeMs) * time.Millisecond)
					}
				}(i)
			}
			wg.Wait()
			lg.Debugf(ctx, "<<< Completed test: %s", tt.name)
		})
	}
	return nil
}
