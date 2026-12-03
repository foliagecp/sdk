package crud

import "sync"

// Test-only observability for the crud package globals. These caches live for
// the whole process (they are not bound to a Runtime), so leak tests need a
// way to measure them and to isolate themselves from earlier suites in the
// same test binary.

// ObjectTypeCacheSizeForTest returns the number of objectID->typeID entries in
// the package-global objectTypeCache.
func ObjectTypeCacheSizeForTest() int {
	n := 0
	objectTypeCache.Range(func(_, _ any) bool { n++; return true })
	return n
}

// BuiltInSchemaRunsForTest returns how many times EnsureBuiltInSchema has run
// to its end in this process. A test takes it before it starts a runtime and
// waits for it to grow: only then is the whole built-in schema in the graph.
// Waiting for one of its vertices is not enough — a type's vertex appears one
// request before the type is registered.
func BuiltInSchemaRunsForTest() int64 { return builtInSchemaRuns.Load() }

// TypeParentsReadsByRequestForTest returns how many times this process has
// resolved a type's parent types by a type.read request and not from the
// in-memory cache. A request is what a cold or stale type costs; a link
// between objects of warm types makes none.
func TypeParentsReadsByRequestForTest() int64 { return typeParentsReadsByRequest.Load() }

// GraphKeyMutexEntriesForTest returns the live entry count of the package-
// global graph per-key mutex. On a quiesced runtime this must be zero.
func GraphKeyMutexEntriesForTest() int {
	return graphIdKeyMutex.EntryCountForTest()
}

// TypeEdgeCacheSizeForTest returns the number of outer fromType entries in
// the package-global type2TypeObjectLinkTypeCache.
func TypeEdgeCacheSizeForTest() int {
	return syncMapLenForTest(&type2TypeObjectLinkTypeCache)
}

// CachedObjectsLinkTypeForTest returns the objects-link type the process holds
// for the fromType -> toType types link, valid or not, and "" when it holds
// none.
func CachedObjectsLinkTypeForTest(fromType, toType string) string {
	entry, _ := cacheLoadTypeEdge(fromType, toType)
	return entry.linkType
}

// TypeObjectTriggersCacheSizeForTest returns the number of entries in the
// package-global typeObjectTriggersCache.
func TypeObjectTriggersCacheSizeForTest() int {
	return syncMapLenForTest(&typeObjectTriggersCache)
}

// TypesLinkTriggersCacheSizeForTest returns the number of entries in the
// package-global typesLinkTriggersCache.
func TypesLinkTriggersCacheSizeForTest() int {
	return syncMapLenForTest(&typesLinkTriggersCache)
}

// TypeHRNFieldCacheSizeForTest returns the number of entries in the
// package-global typeHRNFieldCache.
func TypeHRNFieldCacheSizeForTest() int {
	return syncMapLenForTest(&typeHRNFieldCache)
}

func syncMapLenForTest(m *sync.Map) int {
	n := 0
	m.Range(func(_, _ any) bool { n++; return true })
	return n
}

// ResetPackageCachesForTest clears every package-global cache sync.Map
// (objectTypeCache, type2TypeObjectLinkTypeCache, typeObjectTriggersCache,
// typesLinkTriggersCache, typeHRNFieldCache). The caches survive across
// runtimes within one process, so tests call this to start from a clean,
// comparable baseline.
func ResetPackageCachesForTest() {
	clearSyncMapForTest(&objectTypeCache)
	cachePurgeTypeEdges()
	clearSyncMapForTest(&typeObjectTriggersCache)
	clearSyncMapForTest(&typesLinkTriggersCache)
	clearSyncMapForTest(&typeHRNFieldCache)
}

func clearSyncMapForTest(m *sync.Map) {
	m.Range(func(k, _ any) bool { m.Delete(k); return true })
}

// SetLockOrderCheckForTest turns the graph lock order check on or off (see
// lock_order.go) and returns the previous setting.
func SetLockOrderCheckForTest(on bool) (previous bool) { return lockOrderCheck.Swap(on) }

// LockOrderViolationsForTest returns, per function type and kind, how many
// acquisitions broke the graph lock order since the process started.
func LockOrderViolationsForTest() map[string]int {
	lockOrderViolations.Lock()
	defer lockOrderViolations.Unlock()
	out := make(map[string]int, len(lockOrderViolations.seen))
	for k, v := range lockOrderViolations.seen {
		out[k] = v
	}
	return out
}

// GraphKeyLockTimeoutsForTest returns how many graph lock acquisitions in this
// process gave up after the key-lock timeout and went on without the lock.
func GraphKeyLockTimeoutsForTest() int64 { return graphKeyLockTimeouts.Load() }
