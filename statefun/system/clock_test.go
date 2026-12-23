package system

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// The virtual clock starts at a fixed date, possibly before a previous test's
// last timestamp. These tests run serially and restore the process clock state.
func withVirtualClock(t *testing.T, test func(*testing.T)) {
	t.Helper()
	last := lastTimeNs.Swap(0)
	shift := wallClockShiftNs.Swap(0)
	behind := clockBehind.Swap(false)
	warnings := clockStepBackWarnings.Load()
	defer func() {
		lastTimeNs.Store(last)
		clockBehind.Store(behind)
		clockStepBackWarnings.Store(warnings)
		if left := wallClockShiftNs.Swap(shift); left != 0 {
			t.Errorf("test left a wall clock shift of %s", time.Duration(left))
		}
	}()
	synctest.Test(t, test)
}

// Virtual time stands still throughout the loop, even if the host pauses.
func checkClockStep(t *testing.T, back time.Duration, calls int, wantWarnings int64) {
	t.Helper()
	before := GetCurrentTimeNs()
	warnings := clockStepBackWarnings.Load()
	undo := ShiftWallClockForTest(-back)
	defer undo()

	for i := 1; i <= calls; i++ {
		if got, want := GetCurrentTimeNs(), before+int64(i); got != want {
			t.Fatalf("call %d after a %s step back returned %d, want %d", i, back, got, want)
		}
	}
	if got := clockStepBackWarnings.Load() - warnings; got != wantWarnings {
		t.Fatalf("a %s step back produced %d warnings, want %d", back, got, wantWarnings)
	}

	// Advance the virtual wall clock to 1 ms past its pre-step value.
	time.Sleep(back + time.Millisecond)
	if got, want := GetCurrentTimeNs(), time.Now().Add(-back).UnixNano(); got != want {
		t.Fatalf("after the clock caught up, got %d, want wall time %d", got, want)
	}
}

func Test_GetCurrentTimeNs_StepBack(t *testing.T) {
	withVirtualClock(t, func(t *testing.T) {
		checkClockStep(t, 2*time.Millisecond, 1000, 0)
	})
}

// Calls from many goroutines never return the same value, and each goroutine
// sees its values grow.
func Test_GetCurrentTimeNs_DistinctAcrossGoroutines(t *testing.T) {
	const goroutines, calls = 4, 50000
	results := make([][]int64, goroutines)
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			vs := make([]int64, calls)
			for i := range vs {
				vs[i] = GetCurrentTimeNs()
			}
			results[g] = vs
		}(g)
	}
	wg.Wait()
	seen := make(map[int64]int, goroutines*calls)
	for g, vs := range results {
		for i, v := range vs {
			if i > 0 && v <= vs[i-1] {
				t.Fatalf("goroutine %d: call %d returned %d, not more than the previous %d", g, i, v, vs[i-1])
			}
			if other, dup := seen[v]; dup {
				t.Fatalf("goroutines %d and %d got the same time %d", other, g, v)
			}
			seen[v] = g
		}
	}
}

// A large step is logged once, and again after the clock catches up.
func Test_GetCurrentTimeNs_LargeStepBackIsLoggedOnce(t *testing.T) {
	withVirtualClock(t, func(t *testing.T) {
		checkClockStep(t, 2*time.Second, 100, 1)
		checkClockStep(t, 2*time.Second, 100, 1)
		checkClockStep(t, 2*time.Millisecond, 1, 0)
	})
}
