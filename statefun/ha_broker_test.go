package statefun

import (
	"testing"

	"github.com/foliagecp/sdk/statefun/internal/testbroker"
)

// Concurrent runtime startup creates broker resources in parallel. Exercise
// it against a real broker process: embedded NATS 2.10.12 has an upstream
// reservation-accounting race which otherwise fails the SDK race gate.
// SDK runtime and client code remain instrumented; dependency versions do not
// change and no detector exclusions or expected failures are introduced.
func newHABroker(t *testing.T) string {
	t.Helper()
	url, probe := testbroker.Start(t)
	probe.Close()
	return url
}
