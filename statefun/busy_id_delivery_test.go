package statefun

// PRENT-975. One subscription delivers the messages of every id of a function
// type, one at a time. A message to an id whose handler was running used to
// wait for that handler inside the subscription, so the messages of every
// other id waited too. These tests hold the handler of one id on a channel,
// queue more messages to that id, and check that the other ids are served
// meanwhile, that nothing queued to the busy id is refused or lost, and that
// the busy id still takes its messages one at a time, in their order.
//
// Each test waits for events, not for time: the handler of the busy id is
// released only after the check, so the deadlines are far from anything a
// loaded host needs.

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/foliagecp/easyjson"
	sfPlugins "github.com/foliagecp/sdk/statefun/plugins"
	"github.com/stretchr/testify/require"
)

const busyIDDeadline = 30 * time.Second

// busyIDFunction is a function type whose handler for id "x" with payload
// {"hold": true} stays until release is closed. Every invocation of "x"
// records its payload "n" in the order handlers ran.
type busyIDFunction struct {
	entered chan struct{} // one value per held invocation that has started
	release chan struct{}
	handled chan string // the id of every invocation, once it has finished

	mu      sync.Mutex
	xOrder  []int
	xActive int
	xMaxRun int
}

func newBusyIDFunction() *busyIDFunction {
	return &busyIDFunction{
		entered: make(chan struct{}, 16),
		release: make(chan struct{}),
		handled: make(chan string, 1024),
	}
}

func isBusyTestID(id, want string) bool {
	return id == want || strings.HasSuffix(id, "/"+want)
}

func (f *busyIDFunction) handler(_ sfPlugins.StatefunExecutor, ctx *sfPlugins.StatefunContextProcessor) {
	id := ctx.Self.ID
	if isBusyTestID(id, "x") {
		f.mu.Lock()
		f.xActive++
		if f.xActive > f.xMaxRun {
			f.xMaxRun = f.xActive
		}
		f.xOrder = append(f.xOrder, int(ctx.Payload.GetByPath("n").AsNumericDefault(-1)))
		f.mu.Unlock()
		if ctx.Payload.GetByPath("hold").AsBoolDefault(false) {
			f.entered <- struct{}{}
			<-f.release
		}
		f.mu.Lock()
		f.xActive--
		f.mu.Unlock()
	}
	if ctx.Reply != nil {
		ctx.Reply.With(easyjson.NewJSONObjectWithKeyValue("ok", easyjson.NewJSON(true)).GetPtr())
	}
	f.handled <- id
}

func (f *busyIDFunction) order() (order []int, maxConcurrent int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int(nil), f.xOrder...), f.xMaxRun
}

func busyPayload(n int, hold bool) *easyjson.JSON {
	p := easyjson.NewJSONObjectWithKeyValue("n", easyjson.NewJSON(n))
	if hold {
		p.SetByPath("hold", easyjson.NewJSON(true))
	}
	return &p
}

// waitFor polls cond until it holds or the deadline passes.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(busyIDDeadline)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", busyIDDeadline, what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func waitEntered(t *testing.T, f *busyIDFunction) {
	t.Helper()
	select {
	case <-f.entered:
	case <-time.After(busyIDDeadline):
		t.Fatal("the held handler of x did not start")
	}
}

func startBusyIDRuntime(t *testing.T, name string, f *busyIDFunction, signals bool) (*Runtime, *FunctionType) {
	t.Helper()
	rt, srv := startWorkerPoolTestRuntime(t, func(rt *Runtime) {
		cfg := NewFunctionTypeConfig().SetAllowedRequestProviders(sfPlugins.NatsCoreGlobalRequest)
		if signals {
			cfg.SetAllowedSignalProviders(sfPlugins.JetstreamGlobalSignal)
		}
		NewFunctionType(rt, name, f.handler, *cfg)
	})
	t.Cleanup(srv.Shutdown)
	// Let a held handler go before the runtime is torn down.
	t.Cleanup(func() {
		select {
		case <-f.release:
		default:
			close(f.release)
		}
	})
	ft, ok := rt.registeredFunctionType(name)
	require.True(t, ok)
	return rt, ft
}

type requestResult struct {
	n   int
	err error
}

func requestAsync(rt *Runtime, name, id string, n int, hold bool, out chan<- requestResult) {
	go func() {
		_, err := rt.Request(sfPlugins.NatsCoreGlobalRequest, name, id, busyPayload(n, hold), nil, 2*busyIDDeadline)
		out <- requestResult{n: n, err: err}
	}()
}

// The case of the report: x is busy, a second request to x waits for it, and
// a request to y comes next. y must be answered while x is still busy.
func Test_BusyID_RequestToAnotherIDIsServed(t *testing.T) {
	const name = "test.busyid.request"
	f := newBusyIDFunction()
	rt, ft := startBusyIDRuntime(t, name, f, false)

	results := make(chan requestResult, 2)
	requestAsync(rt, name, "x", 0, true, results)
	waitEntered(t, f)
	requestAsync(rt, name, "x", 1, false, results)
	waitFor(t, "the second request to x to wait for x apart from the subscription (it waits inside the subscription when the fix is out)", func() bool { return ft.waitingMsgCount() == 1 })

	start := time.Now()
	_, err := rt.Request(sfPlugins.NatsCoreGlobalRequest, name, "y", busyPayload(0, false), nil, busyIDDeadline)
	require.NoError(t, err, "a request to y must be served while x is busy; it was not served in %s", time.Since(start))
	t.Logf("y answered in %s while x was busy with a second request waiting", time.Since(start).Round(time.Millisecond))

	close(f.release)
	for i := 0; i < 2; i++ {
		r := <-results
		require.NoError(t, r.err, "request %d to x", r.n)
	}
	order, maxRun := f.order()
	require.Equal(t, []int{0, 1}, order, "x must take its requests in their order")
	require.Equal(t, 1, maxRun, "x must take its requests one at a time")
}

// Fifty requests wait for a busy x: more than its channel holds (10). None is
// refused, they run one at a time in their order, and y is served meanwhile.
func Test_BusyID_RequestsToTheBusyIDWaitTheirTurn(t *testing.T) {
	const name = "test.busyid.many"
	const queued = 50
	f := newBusyIDFunction()
	rt, ft := startBusyIDRuntime(t, name, f, false)

	results := make(chan requestResult, queued+1)
	requestAsync(rt, name, "x", 0, true, results)
	waitEntered(t, f)
	for n := 1; n <= queued; n++ {
		requestAsync(rt, name, "x", n, false, results)
		// One at a time, so they reach the function in this order.
		want := n
		waitFor(t, fmt.Sprintf("request %d to x to wait for x apart from the subscription", n), func() bool { return ft.waitingMsgCount() == want })
	}

	_, err := rt.Request(sfPlugins.NatsCoreGlobalRequest, name, "y", busyPayload(0, false), nil, busyIDDeadline)
	require.NoError(t, err, "a request to y must be served while x is busy")

	close(f.release)
	for i := 0; i <= queued; i++ {
		r := <-results
		require.NoError(t, r.err, "request %d to x was not answered", r.n)
	}
	order, maxRun := f.order()
	want := make([]int, 0, queued+1)
	for n := 0; n <= queued; n++ {
		want = append(want, n)
	}
	require.Equal(t, want, order, "x must take its requests in their order")
	require.Equal(t, 1, maxRun, "x must take its requests one at a time")
	waitFor(t, "the queue of x to empty", func() bool { return ft.waitingMsgCount() == 0 })
}

// The same through JetStream: signals to a busy x do not hold up a signal to y.
func Test_BusyID_SignalToAnotherIDIsHandled(t *testing.T) {
	const name = "test.busyid.signal"
	f := newBusyIDFunction()
	rt, ft := startBusyIDRuntime(t, name, f, true)

	require.NoError(t, rt.Signal(sfPlugins.JetstreamGlobalSignal, name, "x", busyPayload(0, true), nil))
	waitEntered(t, f)
	require.NoError(t, rt.Signal(sfPlugins.JetstreamGlobalSignal, name, "x", busyPayload(1, false), nil))
	waitFor(t, "the second signal to x to wait for x apart from the subscription (it waits inside the subscription when the fix is out)", func() bool { return ft.waitingMsgCount() == 1 })

	require.NoError(t, rt.Signal(sfPlugins.JetstreamGlobalSignal, name, "y", busyPayload(0, false), nil))
	deadline := time.After(busyIDDeadline)
	for done := false; !done; {
		select {
		case id := <-f.handled:
			done = isBusyTestID(id, "y")
		case <-deadline:
			t.Fatalf("a signal to y was not handled in %s while x was busy", busyIDDeadline)
		}
	}

	close(f.release)
	waitFor(t, "both signals to x to be handled", func() bool { o, _ := f.order(); return len(o) == 2 })
	order, maxRun := f.order()
	require.Equal(t, []int{0, 1}, order, "x must take its signals in their order")
	require.Equal(t, 1, maxRun, "x must take its signals one at a time")
}

// Past idWaitLimit the subscription waits, as it did for every busy id before:
// nothing is refused or lost, and the order holds.
func Test_BusyID_PastTheWaitLimitTheSubscriptionWaits(t *testing.T) {
	const name = "test.busyid.limit"
	const queued = 6
	const limit = 2
	saved := idWaitLimit.Swap(limit)
	t.Cleanup(func() { idWaitLimit.Store(saved) })

	f := newBusyIDFunction()
	rt, ft := startBusyIDRuntime(t, name, f, false)

	results := make(chan requestResult, queued+1)
	requestAsync(rt, name, "x", 0, true, results)
	waitEntered(t, f)
	for n := 1; n <= limit; n++ {
		requestAsync(rt, name, "x", n, false, results)
		want := n
		waitFor(t, fmt.Sprintf("request %d to x to wait for x apart from the subscription", n), func() bool { return ft.waitingMsgCount() == want })
	}
	// These find the limit reached; the subscription holds them in order.
	for n := limit + 1; n <= queued; n++ {
		requestAsync(rt, name, "x", n, false, results)
		time.Sleep(20 * time.Millisecond) // arrival order only; nothing is asserted on time
	}

	close(f.release)
	for i := 0; i <= queued; i++ {
		r := <-results
		require.NoError(t, r.err, "request %d to x was not answered", r.n)
	}
	order, maxRun := f.order()
	require.Len(t, order, queued+1)
	require.Equal(t, []int{0, 1, 2}, order[:3], "the requests that waited must run first, in their order")
	require.Equal(t, 1, maxRun, "x must take its requests one at a time")
	waitFor(t, "the queue of x to empty", func() bool { return ft.waitingMsgCount() == 0 })
}
