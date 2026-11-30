package crud_test

// Functional tests of the graph-native trash can ("nothing dies instantly"):
// deleting an object keeps its body, cascades its links away and re-links it
// under the built-in trash-can type (original type + deletion moment on the
// edge); a true re-creation of the id restores it, grafting the protected
// body fields declared by the graph; the bin is capped by
// object count with oldest-first eviction.

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/foliagecp/easyjson"
	"github.com/foliagecp/sdk/clients/go/db"
	"github.com/foliagecp/sdk/embedded/graph/crud"
	"github.com/foliagecp/sdk/statefun"
	sfPlugins "github.com/foliagecp/sdk/statefun/plugins"
	"github.com/foliagecp/sdk/statefun/test"
	"github.com/stretchr/testify/suite"
)

type TrashCanTestSuite struct {
	test.StatefunTestSuite
	cmdb  db.CMDBSyncClient
	graph db.GraphSyncClient
}

func TestTrashCanTestSuite(t *testing.T) { suite.Run(t, new(TrashCanTestSuite)) }

func (s *TrashCanTestSuite) boot() {
	crud.RegisterAllFunctionTypes(s.Runtime(), "usr")
	// The built-in schema (and with it the protected-field list) is prepared by
	// an after-start hook. Hooks run in registration order, so a hook registered
	// AFTER crud's fires once that one is done — a deterministic signal, unlike
	// polling for a vertex the hook creates half-way through its work.
	schemaReady := make(chan struct{})
	s.Runtime().RegisterOnAfterStartFunction(func(context.Context, *statefun.Runtime) error {
		close(schemaReady)
		return nil
	}, false)
	s.NoError(s.StartRuntime())
	select {
	case <-schemaReady:
	case <-time.After(20 * time.Second):
		s.T().Fatal("built-in schema was not prepared in time")
	}
	dbc, err := db.NewDBSyncClientFromRequestFunction(s.Runtime().Request)
	s.NoError(err)
	s.cmdb, s.graph = dbc.CMDB, dbc.Graph
}

func usrBody(hostname, responsible string, tags ...string) easyjson.JSON {
	body := easyjson.NewJSONObjectWithKeyValue("hostname", easyjson.NewJSON(hostname))
	usr := easyjson.NewJSONObject()
	usr.SetByPath("attrs.responsible", easyjson.NewJSON(responsible))
	usr.SetByPath("tags", easyjson.NewJSON(tags))
	body.SetByPath("usr", usr)
	return body
}

func (s *TrashCanTestSuite) vertexExists(id string) bool {
	return s.Runtime().Domain.Cache().ExistsJson(s.SetThisDomainPreffix(id))
}

// typeHoldsObject reports whether the ltype index records typeName→__object→id.
func (s *TrashCanTestSuite) typeHoldsObject(typeName, id string) bool {
	key := fmt.Sprintf(crud.OutLinkTypeKeyPrefPattern+crud.KeySuff2Pattern,
		s.SetThisDomainPreffix(typeName), crud.OBJECT_TYPELINK, s.SetThisDomainPreffix(id))
	return s.Runtime().Domain.Cache().Exists(key)
}

// trashEdgeBody returns the trash-can→object edge body (null JSON if absent).
func (s *TrashCanTestSuite) trashEdgeBody(id string) *easyjson.JSON {
	key := fmt.Sprintf(crud.OutLinkBodyKeyPrefPattern+crud.KeySuff1Pattern,
		s.SetThisDomainPreffix(crud.BUILT_IN_TRASH_CAN), id)
	if b, err := s.Runtime().Domain.Cache().GetValueJSON(key); err == nil {
		return b
	}
	return easyjson.NewJSONNull().GetPtr()
}

// parkedLongAgo moves the time a parked object was parked at into the past.
func (s *TrashCanTestSuite) parkedLongAgo(id string, ago time.Duration) {
	key := fmt.Sprintf(crud.OutLinkBodyKeyPrefPattern+crud.KeySuff1Pattern,
		s.SetThisDomainPreffix(crud.BUILT_IN_TRASH_CAN), id)
	body, err := s.Runtime().Domain.Cache().GetValueJSON(key)
	s.Require().NoError(err, "the object is not parked")
	parkedAt := int64(body.GetByPath("deleted_at").AsNumericDefault(0))
	s.Require().Positive(parkedAt, "the parking carries no time")
	body.SetByPath("deleted_at", easyjson.NewJSON(parkedAt-ago.Nanoseconds()))
	s.Require().True(s.Runtime().Domain.Cache().SetValueJSON(key, body, true, -1))
}

func (s *TrashCanTestSuite) readBody(id string) easyjson.JSON {
	res, err := s.cmdb.ObjectRead(id)
	s.Require().NoError(err)
	return res.GetByPath("body")
}

// objectOp issues one functions.cmdb.api.<op> and returns its raw status, so a
// test can tell "idle" (nothing there to act on) from "ok" — a distinction the
// client hides behind a nil error on write paths.
func (s *TrashCanTestSuite) objectOp(op, id string, payload easyjson.JSON) string {
	res, err := s.Request(sfPlugins.AutoRequestSelect, "functions.cmdb.api."+op, id, &payload, nil)
	s.Require().NoError(err)
	return res.GetByPath("status").AsStringDefault("")
}

func updatePayload(body easyjson.JSON) easyjson.JSON {
	p := easyjson.NewJSONObjectWithKeyValue("replace", easyjson.NewJSON(true))
	p.SetByPath("body", body)
	return p
}

// parkedBody reads the body of a PARKED object — through the vertex API, the
// only one that still sees it.
func (s *TrashCanTestSuite) parkedBody(id string) easyjson.JSON {
	res, err := s.graph.VertexRead(id)
	s.Require().NoError(err)
	return res.GetByPath("body")
}

// Deleting a live object PARKS it: body kept, links gone, re-homed under the
// trash-can type with {original_type, deleted_at} on the edge.
func (s *TrashCanTestSuite) Test_Delete_ParksUnderTrashCan() {
	s.boot()
	s.NoError(s.cmdb.TypeCreate("tc_t"))
	s.NoError(s.cmdb.ObjectCreate("tc1", "tc_t", usrBody("srv", "alice", "prod")))

	s.NoError(s.cmdb.ObjectDelete("tc1"))

	s.True(s.vertexExists("tc1"), "parked object keeps its body in the graph")
	s.False(s.typeHoldsObject("tc_t", "tc1"), "the original type must not enumerate the parked object")
	s.True(s.typeHoldsObject(crud.BUILT_IN_TRASH_CAN, "tc1"), "the trash-can type must hold the parked object")

	edge := s.trashEdgeBody("tc1")
	s.Equal("tc_t", edge.GetByPath("original_type").AsStringDefault(""), "original type recorded on the trash edge")
	s.True(edge.GetByPath("deleted_at").AsNumericDefault(0) > 0, "deletion moment recorded on the trash edge")
}

// Re-creation of a parked id restores it: protected fields grafted, fresh
// discovery fields win, trash links gone, object typed back.
func (s *TrashCanTestSuite) Test_Recreate_RestoresProtectedOnly() {
	s.boot()
	s.NoError(s.cmdb.TypeCreate("tc_t"))
	s.NoError(s.cmdb.ObjectCreate("tc2", "tc_t", usrBody("srv-old", "alice", "prod")))
	s.NoError(s.cmdb.ObjectDelete("tc2"))

	s.NoError(s.cmdb.ObjectCreate("tc2", "tc_t", easyjson.NewJSONObjectWithKeyValue("hostname", easyjson.NewJSON("srv-new"))))

	body := s.readBody("tc2")
	s.Equal("srv-new", body.GetByPath("hostname").AsStringDefault(""), "fresh discovery fields win")
	s.Equal("alice", body.GetByPath("usr.attrs.responsible").AsStringDefault(""), "usr attrs must be restored")
	tags, _ := body.GetByPath("usr.tags").AsArrayString()
	s.Equal([]string{"prod"}, tags, "usr tags must be restored")

	s.True(s.typeHoldsObject("tc_t", "tc2"), "restored object is typed back")
	s.False(s.typeHoldsObject(crud.BUILT_IN_TRASH_CAN, "tc2"), "trash link must be gone after restore")
}

// An id never deleted creates clean — no usr materializes.
func (s *TrashCanTestSuite) Test_CleanCreate_NoRestore() {
	s.boot()
	s.NoError(s.cmdb.TypeCreate("tc_t"))
	s.NoError(s.cmdb.ObjectCreate("tc3", "tc_t", easyjson.NewJSONObjectWithKeyValue("hostname", easyjson.NewJSON("h"))))
	s.False(s.readBody("tc3").PathExists("usr"))
}

// Upsert (ObjectUpdate upsert=true) on a parked id is the object's RETURN —
// it restores exactly like plain create.
func (s *TrashCanTestSuite) Test_UpsertOnParked_Restores() {
	s.boot()
	s.NoError(s.cmdb.TypeCreate("tc_t"))
	s.NoError(s.cmdb.ObjectCreate("tc4", "tc_t", usrBody("h1", "bob")))
	s.NoError(s.cmdb.ObjectDelete("tc4"))

	s.NoError(s.cmdb.ObjectUpdate("tc4", easyjson.NewJSONObjectWithKeyValue("hostname", easyjson.NewJSON("h2")), true, "tc_t"))

	body := s.readBody("tc4")
	s.Equal("h2", body.GetByPath("hostname").AsStringDefault(""))
	s.Equal("bob", body.GetByPath("usr.attrs.responsible").AsStringDefault(""), "upsert-restored object must carry usr")
	s.True(s.typeHoldsObject("tc_t", "tc4"))
	s.False(s.typeHoldsObject(crud.BUILT_IN_TRASH_CAN, "tc4"))
}

// A creation that PASSES a protected field owns it — the parked value must
// not override the caller's.
func (s *TrashCanTestSuite) Test_IncomingProtectedFieldWins() {
	s.boot()
	s.NoError(s.cmdb.TypeCreate("tc_t"))
	s.NoError(s.cmdb.ObjectCreate("tc5", "tc_t", usrBody("h", "old-owner")))
	s.NoError(s.cmdb.ObjectDelete("tc5"))

	s.NoError(s.cmdb.ObjectCreate("tc5", "tc_t", usrBody("h", "new-owner")))
	s.Equal("new-owner", s.readBody("tc5").GetByPath("usr.attrs.responsible").AsStringDefault(""))
}

// A parked object DOES NOT EXIST for the object API: it was deleted, and the
// bin is outside the observable model. Read, update and delete all answer the
// same way they answer for an id that was never there — nothing about the
// parked state leaks out, and nothing can be done to it through this API.
func (s *TrashCanTestSuite) Test_ParkedObjectDoesNotExistForTheObjectAPI() {
	s.boot()
	s.NoError(s.cmdb.TypeCreate("tc_t"))
	s.NoError(s.cmdb.ObjectCreate("tc6", "tc_t", usrBody("h", "x")))
	s.NoError(s.cmdb.ObjectDelete("tc6")) // park
	s.True(s.vertexExists("tc6"), "the body is kept — that is what makes a restore possible")

	_, err := s.cmdb.ObjectRead("tc6")
	s.ErrorIs(err, db.ErrNotFound, "read of a parked object must look like reading a missing one")

	// Write ops answer "idle" — the status the API uses for "there is nothing
	// there to act on"; the client turns that into a plain no-op, as it does
	// for any id that does not exist.
	s.Equal("idle", s.objectOp("object.update", "tc6", updatePayload(usrBody("h2", "y"))),
		"a parked object cannot be modified")
	s.NoError(s.cmdb.ObjectUpdate("tc6", usrBody("h2", "y"), true))
	s.Equal("x", s.parkedBody("tc6").GetByPath("usr.attrs.responsible").AsStringDefault(""),
		"and the parked body must be untouched by the attempt")

	s.Equal("idle", s.objectOp("object.delete", "tc6", easyjson.NewJSONObject()),
		"deleting what is already deleted is a no-op, not a second, physical deletion")
	s.NoError(s.cmdb.ObjectDelete("tc6"))
	s.True(s.vertexExists("tc6"), "the parked object must survive it")
	s.True(s.typeHoldsObject(crud.BUILT_IN_TRASH_CAN, "tc6"))
}

// Erasing what sits in the bin is the low-level vertex API — the only one that
// still sees it. (Retention does exactly this on its own schedule.)
func (s *TrashCanTestSuite) Test_ParkedObject_ErasedThroughTheVertexAPI() {
	s.boot()
	s.NoError(s.cmdb.TypeCreate("tc_t"))
	s.NoError(s.cmdb.ObjectCreate("tc6b", "tc_t", usrBody("h", "x")))
	s.NoError(s.cmdb.ObjectDelete("tc6b")) // park

	s.NoError(s.graph.VertexDelete("tc6b"))
	s.False(s.vertexExists("tc6b"), "the vertex API erases the parked object")
	s.False(s.typeHoldsObject(crud.BUILT_IN_TRASH_CAN, "tc6b"), "and its trash link goes with it")
}

// Restore under a DIFFERENT type succeeds (warned in logs) — the object comes
// back under the requested type with its protected fields.
func (s *TrashCanTestSuite) Test_RestoreUnderDifferentType_WarnsButRestores() {
	s.boot()
	s.NoError(s.cmdb.TypeCreate("tc_t"))
	s.NoError(s.cmdb.TypeCreate("tc_other"))
	s.NoError(s.cmdb.ObjectCreate("tc7", "tc_t", usrBody("h", "keeper")))
	s.NoError(s.cmdb.ObjectDelete("tc7"))

	s.NoError(s.cmdb.ObjectCreate("tc7", "tc_other", easyjson.NewJSONObject()))

	s.Equal("keeper", s.readBody("tc7").GetByPath("usr.attrs.responsible").AsStringDefault(""))
	s.True(s.typeHoldsObject("tc_other", "tc7"), "restored under the requested (different) type")
	s.False(s.typeHoldsObject(crud.BUILT_IN_TRASH_CAN, "tc7"))
}

// Retention AGE: a parked object older than OBJECT_TRASH_CAN_MAX_AGE_SEC is
// physically evicted, while a freshly parked one survives — the count cap is
// left wide open so only the age dimension can be responsible.
//
// The two ages are an hour apart and the retention period lies between them.
// They used to be 250 ms apart with a period of 150 ms, and on a slow host the
// pass came to the fresh object more than 150 ms after it was parked.
func (s *TrashCanTestSuite) Test_RetentionAge_EvictsExpired() {
	crud.SetTrashCanWakeDebounceForTest(10 * time.Millisecond) // before StartRuntime
	defer crud.SetTrashCanWakeDebounceForTest(time.Second)
	s.boot()
	crud.SetTrashCanMaxAgeForTest(30 * time.Minute)
	defer crud.SetTrashCanMaxAgeForTest(7 * 24 * time.Hour)

	s.NoError(s.cmdb.TypeCreate("tc_t"))
	s.NoError(s.cmdb.ObjectCreate("tage_old", "tc_t", usrBody("h", "x")))
	s.NoError(s.cmdb.ObjectCreate("tage_new", "tc_t", usrBody("h", "y")))
	s.NoError(s.cmdb.ObjectCreate("tage_trigger", "tc_t", easyjson.NewJSONObject()))

	s.NoError(s.cmdb.ObjectDelete("tage_old")) // will age out
	s.parkedLongAgo("tage_old", time.Hour)
	s.NoError(s.cmdb.ObjectDelete("tage_new")) // fresh

	// Any parking WAKES the retention pass (it does not run it inline — that is
	// what made a mass cleanup quadratic), so the eviction lands shortly after.
	s.NoError(s.cmdb.ObjectDelete("tage_trigger"))

	s.Eventuallyf(func() bool { return !s.vertexExists("tage_old") }, 20*time.Second, 20*time.Millisecond,
		"a parked object past the retention age must be evicted")
	s.False(s.typeHoldsObject(crud.BUILT_IN_TRASH_CAN, "tage_old"))
	s.True(s.vertexExists("tage_new"), "a freshly parked object must survive the age pass")
	s.True(s.typeHoldsObject(crud.BUILT_IN_TRASH_CAN, "tage_new"))
}

// The periodic sweep enforces the age dimension WITHOUT any delete traffic:
// park one object, then simply wait — no further CRUD operations at all.
func (s *TrashCanTestSuite) Test_RetentionAge_PeriodicSweepWithoutTraffic() {
	crud.SetTrashCanSweepIntervalForTest(100 * time.Millisecond) // before StartRuntime
	defer crud.SetTrashCanSweepIntervalForTest(300 * time.Second)
	s.boot()
	crud.SetTrashCanMaxAgeForTest(100 * time.Millisecond)
	defer crud.SetTrashCanMaxAgeForTest(7 * 24 * time.Hour)

	s.NoError(s.cmdb.TypeCreate("tc_t"))
	s.NoError(s.cmdb.ObjectCreate("tsweep", "tc_t", usrBody("h", "z")))
	s.NoError(s.cmdb.ObjectDelete("tsweep"))
	s.True(s.vertexExists("tsweep"), "sanity: parked right after delete")

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && s.vertexExists("tsweep") {
		time.Sleep(50 * time.Millisecond)
	}
	s.False(s.vertexExists("tsweep"), "the periodic sweep must evict an expired parked object with no delete traffic")
	s.False(s.typeHoldsObject(crud.BUILT_IN_TRASH_CAN, "tsweep"))
}

// The per-run eviction cap (OBJECT_TRASH_CAN_EVICT_BATCH_SIZE) bounds one
// retention pass: with 3 expired objects and a batch of 1, a single pass evicts
// exactly one, and the remainder is picked up by subsequent passes.
func (s *TrashCanTestSuite) Test_EvictBatchSize_BoundsOneRunAndDefersRest() {
	// Only wake-driven passes: the periodic one is parked an hour away, so each
	// parking below accounts for exactly one retention pass.
	crud.SetTrashCanSweepIntervalForTest(time.Hour)
	defer crud.SetTrashCanSweepIntervalForTest(300 * time.Second)
	crud.SetTrashCanWakeDebounceForTest(10 * time.Millisecond)
	defer crud.SetTrashCanWakeDebounceForTest(time.Second)
	s.boot()
	crud.SetTrashCanMaxAgeForTest(100 * time.Millisecond)
	defer crud.SetTrashCanMaxAgeForTest(7 * 24 * time.Hour)
	crud.SetTrashCanEvictBatchSizeForTest(1)
	defer crud.SetTrashCanEvictBatchSizeForTest(64)

	s.NoError(s.cmdb.TypeCreate("tc_t"))
	expired := []string{"tbat1", "tbat2", "tbat3"}
	for _, id := range expired {
		s.NoError(s.cmdb.ObjectCreate(id, "tc_t", usrBody("h", "x")))
		s.NoError(s.cmdb.ObjectDelete(id))
	}
	for i := 1; i <= 3; i++ {
		s.NoError(s.cmdb.ObjectCreate(fmt.Sprintf("tbat_trig%d", i), "tc_t", easyjson.NewJSONObject()))
	}
	time.Sleep(200 * time.Millisecond) // all three are now past the retention age

	alive := func() int {
		n := 0
		for _, id := range expired {
			if s.vertexExists(id) {
				n++
			}
		}
		return n
	}

	// Each parking wakes exactly one retention pass → at most one eviction per
	// parking, and the remainder waits for the next pass rather than turning one
	// run into an eviction storm.
	waitAlive := func(n int, what string) {
		s.Eventuallyf(func() bool { return alive() == n }, 20*time.Second, 20*time.Millisecond, what)
		s.Equalf(n, alive(), "%s (and no pass may run ahead of its wake-up)", what)
	}
	s.NoError(s.cmdb.ObjectDelete("tbat_trig1"))
	waitAlive(2, "a single pass with batch=1 must evict exactly one expired object")
	s.NoError(s.cmdb.ObjectDelete("tbat_trig2"))
	waitAlive(1, "the second pass evicts the next one")
	s.NoError(s.cmdb.ObjectDelete("tbat_trig3"))
	waitAlive(0, "the deferred remainder is picked up by later passes")
}

// Capacity: parking beyond OBJECT_TRASH_CAN_MAX_OBJECTS evicts the OLDEST
// parked object (physically) and logs it. The age dimension is disabled so only
// the count cap can be responsible.
func (s *TrashCanTestSuite) Test_Capacity_EvictsOldest() {
	crud.SetTrashCanWakeDebounceForTest(10 * time.Millisecond) // before StartRuntime
	defer crud.SetTrashCanWakeDebounceForTest(time.Second)
	s.boot()
	crud.SetTrashCanMaxObjectsForTest(2)
	defer crud.SetTrashCanMaxObjectsForTest(10000)
	crud.SetTrashCanMaxAgeForTest(0) // age dimension off
	defer crud.SetTrashCanMaxAgeForTest(7 * 24 * time.Hour)

	s.NoError(s.cmdb.TypeCreate("tc_t"))
	for i := 1; i <= 3; i++ {
		id := fmt.Sprintf("tcap%d", i)
		s.NoError(s.cmdb.ObjectCreate(id, "tc_t", easyjson.NewJSONObject()))
	}

	// Park in a known order: tcap1 becomes the oldest parked object.
	s.NoError(s.cmdb.ObjectDelete("tcap1"))
	time.Sleep(5 * time.Millisecond)
	s.NoError(s.cmdb.ObjectDelete("tcap2"))
	time.Sleep(5 * time.Millisecond)
	s.NoError(s.cmdb.ObjectDelete("tcap3")) // pushes the bin to 3 > cap 2 → evict tcap1

	s.Eventuallyf(func() bool { return !s.vertexExists("tcap1") }, 20*time.Second, 20*time.Millisecond,
		"the oldest parked object must be physically evicted")
	s.True(s.vertexExists("tcap2"), "newer parked objects survive")
	s.True(s.vertexExists("tcap3"))
	s.False(s.typeHoldsObject(crud.BUILT_IN_TRASH_CAN, "tcap1"))
	s.True(s.typeHoldsObject(crud.BUILT_IN_TRASH_CAN, "tcap2"))
	s.True(s.typeHoldsObject(crud.BUILT_IN_TRASH_CAN, "tcap3"))
}

// Neither parking nor restoring may READ the bin.
//
// Retention starts by listing every parked object, and a list is O(parked) —
// so a delete that enforces retention makes each delete pay for all the
// deletions before it: a cleanup of N objects costs O(N²), and parking measured
// 165µs on an empty bin against 5.9ms with 2500 objects in it. The listing
// belongs to the sweep, off the request path.
//
// Counted, not timed: a timing assertion on a loaded machine proves nothing,
// while the number of parked entries the listing walked is exact.
func (s *TrashCanTestSuite) Test_ParkAndRestoreNeverReadTheBin() {
	// Keep every scheduled pass out of the measurement window: an hour to the
	// periodic sweep, an hour before a woken one may start.
	crud.SetTrashCanSweepIntervalForTest(time.Hour)
	defer crud.SetTrashCanSweepIntervalForTest(300 * time.Second)
	crud.SetTrashCanWakeDebounceForTest(time.Hour)
	defer crud.SetTrashCanWakeDebounceForTest(time.Second)
	s.boot()
	s.NoError(s.cmdb.TypeCreate("tc_scan_t"))

	// A bin with something in it, so a scan would have something to walk.
	const parked = 25
	for i := 0; i < parked; i++ {
		id := fmt.Sprintf("tcscan_bg%d", i)
		s.NoError(s.cmdb.ObjectCreate(id, "tc_scan_t", usrBody("h", "x")))
		s.NoError(s.cmdb.ObjectDelete(id))
	}

	scannedBefore := crud.TrashCanEntriesScannedForTest()

	const measured = 10
	for i := 0; i < measured; i++ {
		id := fmt.Sprintf("tcscan_m%d", i)
		s.NoError(s.cmdb.ObjectCreate(id, "tc_scan_t", usrBody("h", "y")))
		s.NoError(s.cmdb.ObjectDelete(id))                                  // park
		s.NoError(s.cmdb.ObjectCreate(id, "tc_scan_t", usrBody("h2", "y"))) // restore
		s.NoError(s.cmdb.ObjectDelete(id))                                  // park again
	}

	s.Equalf(scannedBefore, crud.TrashCanEntriesScannedForTest(),
		"%d parkings and %d restores walked the bin — the request path must never list it", measured*2, measured)
}
