package system

import (
	"sync"
	"testing"
	"time"
)

// A step back of the wall clock does not take the time back: every call
// returns more than the one before, and the time follows the wall clock again
// once the clock catches up.
func Test_GetCurrentTimeNs_StepBack(t *testing.T) {
	before := GetCurrentTimeNs()
	undo := ShiftWallClockForTest(-2 * time.Millisecond)
	defer undo()

	prev := before
	for i := 0; i < 1000; i++ {
		v := GetCurrentTimeNs()
		if v <= prev {
			t.Fatalf("call %d after a step back of 2ms returned %d, not more than the previous %d", i, v, prev)
		}
		prev = v
	}
	if ahead := prev - before; ahead > int64(time.Millisecond) {
		t.Fatalf("1000 calls moved the time %s past the last value before the step back; each must add one nanosecond", time.Duration(ahead))
	}

	undo()
	undo = func() {}
	wallBefore := time.Now().UnixNano()
	v := GetCurrentTimeNs()
	wallAfter := time.Now().UnixNano()
	if v < wallBefore || v > wallAfter {
		t.Fatalf("once the clock caught up the time must be the wall clock: got %d, the wall clock read %d..%d", v, wallBefore, wallAfter)
	}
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

// A step back of more than a second is logged once, not on every call while
// the clock is behind, and again for the next such step.
func Test_GetCurrentTimeNs_LargeStepBackIsLoggedOnce(t *testing.T) {
	_ = GetCurrentTimeNs()
	start := clockStepBackWarnings.Load()

	undo := ShiftWallClockForTest(-2 * time.Second)
	for i := 0; i < 100; i++ {
		_ = GetCurrentTimeNs()
	}
	if n := clockStepBackWarnings.Load() - start; n != 1 {
		undo()
		t.Fatalf("a step back of 2s was logged %d times, want once", n)
	}
	undo()
	_ = GetCurrentTimeNs() // caught up

	undo = ShiftWallClockForTest(-2 * time.Second)
	defer undo()
	_ = GetCurrentTimeNs()
	if n := clockStepBackWarnings.Load() - start; n != 2 {
		t.Fatalf("a second step back of 2s after the clock caught up: %d warnings in all, want 2", n)
	}

	small := clockStepBackWarnings.Load()
	undo()
	undo = func() {}
	_ = GetCurrentTimeNs()
	back := ShiftWallClockForTest(-2 * time.Millisecond)
	defer back()
	_ = GetCurrentTimeNs()
	if n := clockStepBackWarnings.Load() - small; n != 0 {
		t.Fatalf("a step back of 2ms was logged %d times; only steps of more than a second are", n)
	}
}
