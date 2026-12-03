package crud

import (
	"fmt"
	"os"
	"testing"

	"github.com/foliagecp/sdk/statefun/system"
)

// TestMain initializes process-global state required by the SDK runtime
// before any test in this package runs. In particular, system.GlobalPrometrics
// must be non-nil; otherwise FunctionType message-delivery metric updates
// nil-deref on the very first request.
//
// The test prometrics server binds to a random local port (":0") and is
// effectively invisible — the goal is only to satisfy the SDK's invariant.
//
// Every graph lock acquisition of the package's tests also checks the order
// graph locks are taken in (lock_order.go); the run fails if any broke it.
func TestMain(m *testing.M) {
	if system.GlobalPrometrics == nil {
		system.GlobalPrometrics = system.NewPrometrics("", "127.0.0.1:0")
	}
	SetLockOrderCheckForTest(true)
	code := m.Run()
	if violations := LockOrderViolationsForTest(); len(violations) > 0 {
		fmt.Println("FAIL: graph locks were taken out of order (embedded/graph/crud/lock_order.go):")
		for what, n := range violations {
			fmt.Printf("  %6d  %s\n", n, what)
		}
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}
