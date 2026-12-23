package crud_test

// PRENT-974. Deleting an object and an operation on a link of that object,
// run at the same time, waited for each other until the key-lock timeout
// (GRAPH_KEY_LOCK_TIMEOUT_SEC, five minutes by default).
//
// ObjectDelete(B) holds B and, cleaning B's links, took the vertex at the
// other end of each link. An operation on the link A→B guards A and B in
// sorted order and then takes the edge. With A sorted before B the link
// operation held A and waited for B while the deletion held B and waited for
// A. Neither went on until one of the locks gave up. Two linked objects
// deleted at once waited for each other in any order: each held itself and
// took the other.
//
// The deletion now takes the edge of each link, not the vertex at its other
// end, and the link operation takes the edge only once it holds both ends.
//
// Each case runs the two operations at the same moment, many times over, with
// the ids ordered the way that deadlocked. Two operations waiting for each
// other end only when a lock gives up, so the check is the count of lock
// acquisitions that gave up, not a time; the timeout is long so that a
// loaded host never reaches it by being slow. After each run the graph must
// hold no link to the deleted object and the survivor must be consistent.

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/foliagecp/easyjson"
	"github.com/foliagecp/sdk/clients/go/db"
	"github.com/foliagecp/sdk/embedded/graph/crud"
	sfPlugins "github.com/foliagecp/sdk/statefun/plugins"
	"github.com/foliagecp/sdk/statefun/system"
	"github.com/foliagecp/sdk/statefun/test"
	"github.com/stretchr/testify/suite"
)

type DeleteLinkLockOrderTestSuite struct {
	test.StatefunTestSuite
	cmdb db.CMDBSyncClient
}

func TestDeleteLinkLockOrderTestSuite(t *testing.T) {
	suite.Run(t, new(DeleteLinkLockOrderTestSuite))
}

const lockOrderIterations = 40

func (s *DeleteLinkLockOrderTestSuite) start() {
	const lockTimeout = 60 * time.Second
	previous := crud.SetGraphKeyLockTimeoutForTest(lockTimeout)
	s.T().Cleanup(func() { crud.SetGraphKeyLockTimeoutForTest(previous) })

	crud.RegisterAllFunctionTypes(s.Runtime())
	// The key snapshots include objects, whose link to nav is registered
	// after types appears. Finish the schema before creating the fixtures.
	s.Require().NoError(startAndWaitForSchema(&s.StatefunTestSuite))
	dbc, err := db.NewDBSyncClientFromRequestFunction(s.Runtime().Request)
	s.Require().NoError(err)
	s.cmdb = dbc.CMDB

	// Objects of lo_a are named "a...", of lo_b "b...": an a-object sorts
	// before a b-object, the order that deadlocked.
	s.Require().NoError(s.cmdb.TypeCreate("lo_a"))
	s.Require().NoError(s.cmdb.TypeCreate("lo_b"))
	s.Require().NoError(s.cmdb.TypesLinkCreate("lo_a", "lo_b", "peer", nil))
	s.Require().NoError(s.cmdb.TypesLinkCreate("lo_b", "lo_a", "back", nil))
}

// together runs both operations at the same moment and returns their errors.
func together(first, second func() error) (error, error) {
	var wg sync.WaitGroup
	gate := make(chan struct{})
	var e1, e2 error
	wg.Add(2)
	go func() { defer wg.Done(); <-gate; e1 = first() }()
	go func() { defer wg.Done(); <-gate; e2 = second() }()
	close(gate)
	wg.Wait()
	return e1, e2
}

// requireNoLockGaveUp fails when a graph lock acquisition gave up after the
// key-lock timeout since `before`: two operations waited for each other.
func (s *DeleteLinkLockOrderTestSuite) requireNoLockGaveUp(before int64, what string, i int) {
	s.T().Helper()
	if n := crud.GraphKeyLockTimeoutsForTest() - before; n > 0 {
		s.FailNowf("operations waited for each other",
			"%s, run %d: %d graph lock acquisition(s) waited out the key-lock timeout, which only two operations waiting for each other do", what, i, n)
	}
}

// requireNoLinkTo checks that the object `from` keeps no link, on either side,
// to the deleted object `to`, and that `from` itself is consistent.
func (s *DeleteLinkLockOrderTestSuite) requireNoLinkTo(from, to, what string, i int) {
	s.T().Helper()
	c := s.Runtime().Domain.Cache()
	fromID, toID := s.SetThisDomainPreffix(from), s.SetThisDomainPreffix(to)
	for _, k := range c.GetKeysByPattern(fmt.Sprintf(crud.OutLinkTargetKeyPrefPattern+">", fromID)) {
		v, err := c.GetValue(k)
		s.Require().NoError(err)
		s.Require().Falsef(strings.HasSuffix(string(v), "."+toID), "%s, run %d: %s still links to the deleted %s (%s)", what, i, from, to, k)
	}
	s.Require().Emptyf(c.GetKeysByPattern(fmt.Sprintf(crud.InLinkKeyPrefPattern+"%s.>", fromID, toID)),
		"%s, run %d: %s still holds the in-link of the deleted %s", what, i, from, to)
	assertObjectConsistent(s.T(), c, fromID)
	_, err := s.cmdb.ObjectRead(to)
	s.Require().Errorf(err, "%s, run %d: the deleted %s still reads", what, i, to)
}

// The case of the report: B is deleted while the link A→B is deleted.
func (s *DeleteLinkLockOrderTestSuite) Test_ObjectDeleteAndIncomingLinkDelete() {
	s.start()
	const what = "ObjectDelete(B) with ObjectsLinkDelete(A, B)"
	for i := 0; i < lockOrderIterations; i++ {
		a, b := fmt.Sprintf("a_ild_%03d", i), fmt.Sprintf("b_ild_%03d", i)
		s.Require().NoError(s.cmdb.ObjectCreate(a, "lo_a"))
		s.Require().NoError(s.cmdb.ObjectCreate(b, "lo_b"))
		s.Require().NoError(s.cmdb.ObjectsLinkCreate(a, b, "l", nil))

		before := crud.GraphKeyLockTimeoutsForTest()
		eDel, _ := together(
			func() error { return s.cmdb.ObjectDelete(b) },
			func() error { return s.cmdb.ObjectsLinkDelete(a, b) }, // gone or not, both are right
		)
		s.requireNoLockGaveUp(before, what, i)
		s.Require().NoErrorf(eDel, "%s, run %d: the object delete failed", what, i)
		s.requireNoLinkTo(a, b, what, i)
	}
}

// B is deleted while the link A→B is created: the link either never appears
// or is removed with B.
//
// The client gives each operation its time (op_time) before sending it; the
// operation takes its locks when it arrives. When the create is given the
// later time but takes B first, it writes B's in-link with a time later than
// the delete's, and the delete is refused as the older of the two ("stale
// vertex deletion", deletionKeysAreStale) before it changes anything. That
// outcome is right: the link must then be whole, and a new delete removes B
// with it. A loaded host reaches it about once in a few hundred runs.
func (s *DeleteLinkLockOrderTestSuite) Test_ObjectDeleteAndIncomingLinkCreate() {
	s.start()
	const what = "ObjectDelete(B) with ObjectsLinkCreate(A, B)"
	c := s.Runtime().Domain.Cache()
	refused := 0
	for i := 0; i < lockOrderIterations; i++ {
		a, b := fmt.Sprintf("a_ilc_%03d", i), fmt.Sprintf("b_ilc_%03d", i)
		s.Require().NoError(s.cmdb.ObjectCreate(a, "lo_a"))
		s.Require().NoError(s.cmdb.ObjectCreate(b, "lo_b"))

		before := crud.GraphKeyLockTimeoutsForTest()
		eDel, eLink := together(
			func() error { return s.cmdb.ObjectDelete(b) },
			func() error { return s.cmdb.ObjectsLinkCreate(a, b, "l", nil) }, // refused once B is gone
		)
		s.requireNoLockGaveUp(before, what, i)
		if eDel != nil && strings.Contains(eDel.Error(), "stale vertex deletion") {
			refused++
			s.Require().NoErrorf(eLink, "%s, run %d: the delete was refused as older than the link create, which failed", what, i)
			aID, bID := s.SetThisDomainPreffix(a), s.SetThisDomainPreffix(b)
			s.Require().NotEmptyf(c.GetKeysByPattern(fmt.Sprintf(crud.InLinkKeyPrefPattern+"%s.>", bID, aID)),
				"%s, run %d: the delete was refused as older than the link create, but B holds no in-link of A", what, i)
			assertObjectConsistent(s.T(), c, aID)
			assertObjectConsistent(s.T(), c, bID)
			eDel = s.cmdb.ObjectDelete(b)
		}
		s.Require().NoErrorf(eDel, "%s, run %d: the object delete failed", what, i)
		s.requireNoLinkTo(a, b, what, i)
	}
	s.T().Logf("%d of %d deletes were refused as older than the link create and repeated", refused, lockOrderIterations)
}

// B is deleted while the link A→B is updated. As with the create above, the
// update may be stamped after the delete and reach the link first; the delete
// is then refused as the older of the two, before it changes anything
// (Test_ObjectDeleteOlderThanIncomingLinkUpdate), and a repeated delete
// succeeds.
func (s *DeleteLinkLockOrderTestSuite) Test_ObjectDeleteAndIncomingLinkUpdate() {
	s.start()
	const what = "ObjectDelete(B) with ObjectsLinkUpdate(A, B)"
	c := s.Runtime().Domain.Cache()
	refused := 0
	for i := 0; i < lockOrderIterations; i++ {
		a, b := fmt.Sprintf("a_ilu_%03d", i), fmt.Sprintf("b_ilu_%03d", i)
		s.Require().NoError(s.cmdb.ObjectCreate(a, "lo_a"))
		s.Require().NoError(s.cmdb.ObjectCreate(b, "lo_b"))
		s.Require().NoError(s.cmdb.ObjectsLinkCreate(a, b, "l", nil))

		body := easyjson.NewJSONObjectWithKeyValue("run", easyjson.NewJSON(i))
		before := crud.GraphKeyLockTimeoutsForTest()
		eDel, eLink := together(
			func() error { return s.cmdb.ObjectDelete(b) },
			func() error { return s.cmdb.ObjectsLinkUpdate(a, b, nil, body, false) }, // fails once B is gone
		)
		s.requireNoLockGaveUp(before, what, i)
		if eDel != nil && strings.Contains(eDel.Error(), "stale vertex deletion") {
			refused++
			s.Require().NoErrorf(eLink, "%s, run %d: the delete was refused as older than the link update, which failed", what, i)
			aID, bID := s.SetThisDomainPreffix(a), s.SetThisDomainPreffix(b)
			s.Require().NotEmptyf(c.GetKeysByPattern(fmt.Sprintf(crud.InLinkKeyPrefPattern+"%s.>", bID, aID)),
				"%s, run %d: the delete was refused as older than the link update, but B holds no in-link of A", what, i)
			read, err := s.cmdb.ObjectRead(b)
			s.Require().NoErrorf(err, "%s, run %d: B does not read after the refused delete", what, i)
			s.Require().Equalf(s.SetThisDomainPreffix("lo_b"), read.GetByPath("type").AsStringDefault(""), "%s, run %d: B lost its type in the refused delete", what, i)
			assertObjectConsistent(s.T(), c, aID)
			assertObjectConsistent(s.T(), c, bID)
			eDel = s.cmdb.ObjectDelete(b)
		}
		s.Require().NoErrorf(eDel, "%s, run %d: the object delete failed", what, i)
		s.requireNoLinkTo(a, b, what, i)
	}
	s.T().Logf("%d of %d deletes were refused as older than the link update and repeated", refused, lockOrderIterations)
}

// The runs of Test_ObjectDeleteAndIncomingLinkUpdate that failed at acceptance
// on 2026-12-04, made certain: the delete of B is stamped before the update of
// A→B but reaches B after it. The update never takes B's own keys, only A's
// side of the link, so the delete is the older of the two on that link and is
// refused. It must be refused before it changes anything: it used to remove
// B's outgoing links, the one to B's type among them, and stop at A→B.
func (s *DeleteLinkLockOrderTestSuite) Test_ObjectDeleteOlderThanIncomingLinkUpdate() {
	s.start()
	c := s.Runtime().Domain.Cache()
	const a, b = "a_olu", "b_olu"
	s.Require().NoError(s.cmdb.ObjectCreate(a, "lo_a"))
	s.Require().NoError(s.cmdb.ObjectCreate(b, "lo_b"))
	s.Require().NoError(s.cmdb.ObjectsLinkCreate(a, b, "l", nil))

	deleteTime := system.GetCurrentTimeNs()
	body := easyjson.NewJSONObjectWithKeyValue("updated", easyjson.NewJSON(true))
	s.Require().NoError(s.cmdb.ObjectsLinkUpdate(a, b, nil, body, false))

	ids := []string{a, b, "lo_a", "lo_b", crud.BUILT_IN_OBJECTS}
	keys := func() []string {
		var all []string
		for _, id := range ids {
			id = s.SetThisDomainPreffix(id)
			if c.Exists(id) {
				all = append(all, id)
			}
			all = append(all, c.GetKeysByPattern(id+".>")...)
		}
		return all
	}
	before := keys()
	s.Require().Contains(before, objectsNavLinkKey(&s.StatefunTestSuite), "the initial snapshot must include the objects-to-nav link")

	payload := easyjson.NewJSONObjectWithKeyValue("op_time", easyjson.NewJSON(deleteTime))
	res, err := s.Request(sfPlugins.AutoRequestSelect, "functions.cmdb.api.object.delete", b, &payload, nil)
	s.Require().NoError(err)
	status, details := res.GetByPath("status").AsStringDefault(""), res.GetByPath("details").AsStringDefault("")
	s.Require().Equalf("failed", status, "a delete older than the link update must be refused: %s", details)
	s.Require().ElementsMatchf(before, keys(), "the refused delete (%s) changed the graph", details)
	read, err := s.cmdb.ObjectRead(b)
	s.Require().NoError(err, "B does not read after the refused delete")
	s.Require().Equal(s.SetThisDomainPreffix("lo_b"), read.GetByPath("type").AsStringDefault(""), "B lost its type in the refused delete")
	assertObjectConsistent(s.T(), c, s.SetThisDomainPreffix(a))
	assertObjectConsistent(s.T(), c, s.SetThisDomainPreffix(b))

	s.Require().NoError(s.cmdb.ObjectDelete(b), "the repeated delete failed")
	s.requireNoLinkTo(a, b, "a repeated delete after a refused one", 0)
}

// B is deleted while its own link B→C is deleted, C sorting before B: the same
// wait through B's outgoing link.
func (s *DeleteLinkLockOrderTestSuite) Test_ObjectDeleteAndOutgoingLinkDelete() {
	s.start()
	const what = "ObjectDelete(B) with ObjectsLinkDelete(B, C)"
	for i := 0; i < lockOrderIterations; i++ {
		b, c := fmt.Sprintf("b_old_%03d", i), fmt.Sprintf("a_old_%03d", i)
		s.Require().NoError(s.cmdb.ObjectCreate(b, "lo_b"))
		s.Require().NoError(s.cmdb.ObjectCreate(c, "lo_a"))
		s.Require().NoError(s.cmdb.ObjectsLinkCreate(b, c, "l", nil))

		before := crud.GraphKeyLockTimeoutsForTest()
		eDel, _ := together(
			func() error { return s.cmdb.ObjectDelete(b) },
			func() error { return s.cmdb.ObjectsLinkDelete(b, c) },
		)
		s.requireNoLockGaveUp(before, what, i)
		s.Require().NoErrorf(eDel, "%s, run %d: the object delete failed", what, i)
		s.requireNoLinkTo(c, b, what, i)
	}
}

// Two linked objects are deleted at once. Each deletion held its own object and
// took the other's, so they waited for each other in any order of ids.
func (s *DeleteLinkLockOrderTestSuite) Test_TwoLinkedObjectsDeletedTogether() {
	s.start()
	const what = "ObjectDelete(A) with ObjectDelete(B), A→B"
	for i := 0; i < lockOrderIterations; i++ {
		a, b := fmt.Sprintf("a_tld_%03d", i), fmt.Sprintf("b_tld_%03d", i)
		s.Require().NoError(s.cmdb.ObjectCreate(a, "lo_a"))
		s.Require().NoError(s.cmdb.ObjectCreate(b, "lo_b"))
		s.Require().NoError(s.cmdb.ObjectsLinkCreate(a, b, "l", nil))

		before := crud.GraphKeyLockTimeoutsForTest()
		eA, eB := together(
			func() error { return s.cmdb.ObjectDelete(a) },
			func() error { return s.cmdb.ObjectDelete(b) },
		)
		s.requireNoLockGaveUp(before, what, i)
		s.Require().NoErrorf(eA, "%s, run %d: the delete of A failed", what, i)
		s.Require().NoErrorf(eB, "%s, run %d: the delete of B failed", what, i)
		_, err := s.cmdb.ObjectRead(a)
		s.Require().Errorf(err, "%s, run %d: the deleted A still reads", what, i)
		_, err = s.cmdb.ObjectRead(b)
		s.Require().Errorf(err, "%s, run %d: the deleted B still reads", what, i)
	}
}
