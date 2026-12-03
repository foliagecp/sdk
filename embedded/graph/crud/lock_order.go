package crud

import (
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	sfPlugins "github.com/foliagecp/sdk/statefun/plugins"
)

// The order graph locks are taken in.
//
// A graph lock is either a vertex lock (the vertex id) or an edge lock
// (edgeLockKey: one out-link, its owner and name). One acquisition takes its
// vertex locks first, then its edge locks, each sorted.
//
// A vertex deletion holds its vertex and takes, one at a time, the edge lock of
// every link of that vertex to clean it up; it waits for nothing while it holds
// one. It used to take the neighbour vertex instead, in the order opposite to
// the operations on the link, and the two waited for each other (PRENT-974).
//
// So whoever holds an edge lock must never wait for the vertex being deleted:
//
//   - An operation on a link guards both its ends with vertex locks before it
//     takes the edge lock. While it holds them, neither end can be held for a
//     deletion, so whatever it waits for afterwards is not that deletion.
//   - A deletion cleaning a link waits for nothing while it holds the edge.
//   - An edge lock held without any vertex lock (a link read) is followed by
//     no other lock: a vertex it waited for could be the one being deleted,
//     whose deletion waits for this very edge, and an edge it waited for could
//     be held by an operation that waits for that vertex.
//
// Those three leave the deletion waiting only for holders that are bound to
// let go. lockOrderCheck makes every acquisition verify the last rule; the
// tests of this package turn it on. Off, it costs one atomic load per
// acquisition.

const edgeLockKeyPrefix = "edge_"

func isEdgeLockKey(key string) bool { return strings.HasPrefix(key, edgeLockKeyPrefix) }

// sortLockKeys puts keys in the order they are taken: vertices, then edges,
// each sorted.
func sortLockKeys(keys []string) {
	sort.Slice(keys, func(i, j int) bool {
		ei, ej := isEdgeLockKey(keys[i]), isEdgeLockKey(keys[j])
		if ei != ej {
			return !ei
		}
		return keys[i] < keys[j]
	})
}

var (
	lockOrderCheck      atomic.Bool
	lockOrderViolations = struct {
		sync.Mutex
		seen map[string]int
	}{seen: map[string]int{}}
)

// checkLockOrder is called before an acquisition takes keys (in this order,
// already sorted by sortLockKeys). Keys the operation or its parent already
// holds are not taken again and are not checked.
func checkLockOrder(ctx *sfPlugins.StatefunContextProcessor, keys []string) {
	if !lockOrderCheck.Load() {
		return
	}
	held := map[string]string{}
	for _, path := range []string{"__key_locks", "__parent_holds_locks"} {
		locks := ctx.Payload.GetByPath(path)
		for _, seg := range locks.ObjectKeys() {
			k := locks.GetByPath(seg + ".k").AsStringDefault("")
			if k != "" {
				held[k] = locks.GetByPath(seg + ".m").AsStringDefault("")
			}
		}
	}
	edgeHeld, vertexHeld := false, false
	for k := range held {
		if isEdgeLockKey(k) {
			edgeHeld = true
		} else {
			vertexHeld = true
		}
	}
	if !edgeHeld || vertexHeld {
		return
	}
	for _, k := range keys {
		if _, ok := held[k]; !ok {
			recordLockOrderViolation(ctx, lockKind(k)+" lock taken while only an edge lock is held")
			return
		}
	}
}

func lockKind(key string) string {
	if isEdgeLockKey(key) {
		return "edge"
	}
	return "vertex"
}

func recordLockOrderViolation(ctx *sfPlugins.StatefunContextProcessor, what string) {
	lockOrderViolations.Lock()
	lockOrderViolations.seen[ctx.Self.Typename+": "+what]++
	lockOrderViolations.Unlock()
}
