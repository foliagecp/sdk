package crud_test

// Updating or deleting an object link must not depend on how many links its
// FROM-vertex has.
//
// Both paths resolved the edge by searching (from → to): a walk over every
// out-link of the from-vertex, on every call. On a hub vertex — a rack holding
// a thousand hosts, a type holding its objects — that is thousands of visits
// per operation, and it was measured as the largest single share of the
// runtime's CPU under an inventory rebuild.
//
// The name is enough: the create path names an edge after its target unless the
// caller says otherwise, so the ordinary call knows the name before it asks.
// The search stays as the fallback for edges named otherwise.
//
// Counted, not timed: the number of keys the search walks is exact, while a
// timing threshold on a loaded machine proves nothing.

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

type LinkResolveTestSuite struct {
	test.StatefunTestSuite
	cmdb db.CMDBSyncClient
}

func TestLinkResolveTestSuite(t *testing.T) { suite.Run(t, new(LinkResolveTestSuite)) }

func (s *LinkResolveTestSuite) boot() {
	crud.RegisterAllFunctionTypes(s.Runtime())
	s.Require().NoError(startAndWaitForSchema(&s.StatefunTestSuite))
	dbc, err := db.NewDBSyncClientFromRequestFunction(s.Runtime().Request)
	s.Require().NoError(err)
	s.cmdb = dbc.CMDB
}

// Call after crud.RegisterAllFunctionTypes. Synchronous after-start hooks run
// in order, so this runtime has finished its schema writes before a test
// snapshots graph keys or starts counting link scans.
func startAndWaitForSchema(s *test.StatefunTestSuite) error {
	ready := make(chan struct{})
	s.Runtime().RegisterOnAfterStartFunction(func(context.Context, *statefun.Runtime) error {
		close(ready)
		return nil
	}, false)
	if err := s.StartRuntime(); err != nil {
		return err
	}
	select {
	case <-ready:
		return nil
	case <-time.After(time.Minute):
		return fmt.Errorf("built-in schema did not finish within one minute")
	}
}

func objectsNavLinkKey(s *test.StatefunTestSuite) string {
	return fmt.Sprintf(crud.OutLinkTargetKeyPrefPattern+crud.KeySuff1Pattern,
		s.SetThisDomainPreffix(crud.BUILT_IN_OBJECTS), crud.BUILT_IN_OBJECT_NAV)
}

// Hold the final built-in object registration after the roots already exist.
// The old vertex-polling bootstrap returned at this point, allowing schema
// recovery to add 22 unrelated scans while a 20-link hub was being measured.
func (s *LinkResolveTestSuite) Test_StartupWaitsForCompleteSchema() {
	crud.RegisterAllFunctionTypes(s.Runtime())
	entered, release := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	statefun.NewFunctionType(s.Runtime(), "functions.graph.api.link.create", func(exec sfPlugins.StatefunExecutor, ctx *sfPlugins.StatefunContextProcessor) {
		if ctx.Self.ID == ctx.Domain.CreateObjectIDWithHubDomain(crud.BUILT_IN_OBJECTS, false) && ctx.Payload.GetByPath("name").AsStringDefault("") == crud.BUILT_IN_OBJECT_NAV {
			close(entered)
			<-release
		}
		crud.LLAPILinkCreate(exec, ctx)
	}, *statefun.NewFunctionTypeConfig().SetAllowedRequestProviders(sfPlugins.AutoRequestSelect))

	started := make(chan error, 1)
	go func() { started <- startAndWaitForSchema(&s.StatefunTestSuite) }()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		s.T().Fatal("schema did not reach the delayed registration")
	}
	c := s.Runtime().Domain.Cache()
	navLink := objectsNavLinkKey(&s.StatefunTestSuite)
	s.True(c.ExistsJson(s.SetThisDomainPreffix(crud.BUILT_IN_TYPES)), "a root vertex alone is not a completion signal")
	s.False(c.Exists(navLink), "the objects-to-nav link is still blocked")
	select {
	case err := <-started:
		s.T().Fatalf("bootstrap returned before schema completion: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-started:
		s.Require().NoError(err)
	case <-time.After(10 * time.Second):
		s.T().Fatal("bootstrap did not observe schema completion")
	}
	s.True(c.ExistsJson(s.SetThisDomainPreffix(crud.BUILT_IN_OBJECT_NAV)))
	s.True(c.Exists(navLink), "startup must wait for the objects-to-nav link")
}

// hub builds one from-vertex with `fanout` outgoing links, so a search over its
// out-links has something to walk.
func (s *LinkResolveTestSuite) hub(tag string, fanout int) (from string, targets []string) {
	s.NoError(s.cmdb.TypeCreate(tag + "_t"))
	s.NoError(s.cmdb.TypesLinkCreate(tag+"_t", tag+"_t", tag+"_rel", nil))
	from = tag + "_from"
	s.NoError(s.cmdb.ObjectCreate(from, tag+"_t", easyjson.NewJSONObject()))
	for i := 0; i < fanout; i++ {
		to := fmt.Sprintf("%s_to%d", tag, i)
		s.NoError(s.cmdb.ObjectCreate(to, tag+"_t", easyjson.NewJSONObject()))
		s.NoError(s.cmdb.ObjectsLinkCreate(from, to, to, nil, easyjson.NewJSONObject()))
		targets = append(targets, to)
	}
	return from, targets
}

// The guarantee: an ordinary update and an ordinary delete resolve the edge by
// name and walk nothing.
func (s *LinkResolveTestSuite) Test_UpdateAndDeleteDoNotScanOutLinks() {
	s.boot()
	from, targets := s.hub("lrs", 20)

	scannedBefore := crud.LinkResolveScannedKeysForTest()

	body := easyjson.NewJSONObjectWithKeyValue("weight", easyjson.NewJSON(1))
	for _, to := range targets {
		s.NoError(s.cmdb.ObjectsLinkUpdate(from, to, nil, body, false))
	}
	for _, to := range targets {
		s.NoError(s.cmdb.ObjectsLinkDelete(from, to))
	}

	s.Equalf(scannedBefore, crud.LinkResolveScannedKeysForTest(),
		"%d updates and %d deletes walked the from-vertex's out-links — the ordinary path must resolve by name",
		len(targets), len(targets))
}

// An edge named by the caller (not after its target) is still resolved — by the
// name the caller passes back.
func (s *LinkResolveTestSuite) Test_CustomNamedLinkResolvesByItsName() {
	s.boot()
	s.NoError(s.cmdb.TypeCreate("lrc_t"))
	s.NoError(s.cmdb.TypesLinkCreate("lrc_t", "lrc_t", "lrc_rel", nil))
	s.NoError(s.cmdb.ObjectCreate("lrc_a", "lrc_t", easyjson.NewJSONObject()))
	s.NoError(s.cmdb.ObjectCreate("lrc_b", "lrc_t", easyjson.NewJSONObject()))
	s.NoError(s.cmdb.ObjectsLinkCreate("lrc_a", "lrc_b", "custom", nil, easyjson.NewJSONObject()))

	scannedBefore := crud.LinkResolveScannedKeysForTest()

	p := easyjson.NewJSONObjectWithKeyValue("to", easyjson.NewJSON("lrc_b"))
	p.SetByPath("name", easyjson.NewJSON("custom"))
	p.SetByPath("body", easyjson.NewJSONObjectWithKeyValue("weight", easyjson.NewJSON(2)))
	res, err := s.Request(sfPlugins.AutoRequestSelect, "functions.cmdb.api.objects.link.update", "lrc_a", &p, nil)
	s.Require().NoError(err)
	s.Equal("ok", res.GetByPath("status").AsStringDefault(""), res.ToString())

	s.Equal(scannedBefore, crud.LinkResolveScannedKeysForTest(),
		"a caller-supplied name must resolve without a search either")
}

// A name that belongs to an edge pointing SOMEWHERE ELSE must not be taken at
// face value: the operation is addressed to (from → to), and the name is only a
// shortcut to it.
func (s *LinkResolveTestSuite) Test_NameOfAnotherTargetIsNotUsed() {
	s.boot()
	s.NoError(s.cmdb.TypeCreate("lrn_t"))
	s.NoError(s.cmdb.TypesLinkCreate("lrn_t", "lrn_t", "lrn_rel", nil))
	for _, id := range []string{"lrn_a", "lrn_b", "lrn_c"} {
		s.NoError(s.cmdb.ObjectCreate(id, "lrn_t", easyjson.NewJSONObject()))
	}
	// a → b under the name "shared"; a → c does not exist at all.
	s.NoError(s.cmdb.ObjectsLinkCreate("lrn_a", "lrn_b", "shared", nil,
		easyjson.NewJSONObjectWithKeyValue("weight", easyjson.NewJSON(1))))

	// Delete a → c naming the edge that points to b.
	p := easyjson.NewJSONObjectWithKeyValue("to", easyjson.NewJSON("lrn_c"))
	p.SetByPath("name", easyjson.NewJSON("shared"))
	res, err := s.Request(sfPlugins.AutoRequestSelect, "functions.cmdb.api.objects.link.delete", "lrn_a", &p, nil)
	s.Require().NoError(err)
	s.Equal("idle", res.GetByPath("status").AsStringDefault(""),
		"deleting a link that does not exist must be a no-op, whatever name was passed")

	read, err := s.cmdb.ObjectsLinkRead("lrn_a", "lrn_b")
	s.Require().NoError(err, "the edge to another target must survive untouched")
	s.Equal(int64(1), int64(read.GetByPath("body.weight").AsNumericDefault(0)))
}

// F4: a claim edge belongs to the supertype API, and the base API must not
// touch it — even though both name an edge after its target, so the base call
// meets the claim edge under exactly the name it would look for.
func (s *LinkResolveTestSuite) Test_BaseApiDoesNotTouchAClaimEdge() {
	s.boot()

	// Two parent types with a schema link between them, and children of each.
	for _, t := range []string{"lrf_SuperFrom", "lrf_SuperTo", "lrf_ChildFrom", "lrf_ChildTo"} {
		s.NoError(s.cmdb.TypeCreate(t))
	}
	s.setSubtype("lrf_SuperFrom", "lrf_ChildFrom")
	s.setSubtype("lrf_SuperTo", "lrf_ChildTo")
	s.NoError(s.cmdb.TypesLinkCreate("lrf_SuperFrom", "lrf_SuperTo", "lrf_rel", nil))

	s.NoError(s.cmdb.ObjectCreate("lrf_a", "lrf_ChildFrom", easyjson.NewJSONObject()))
	s.NoError(s.cmdb.ObjectCreate("lrf_b", "lrf_ChildTo", easyjson.NewJSONObject()))

	// A claim edge named after its target — the name the base API looks for.
	s.NoError(s.cmdb.ObjectsLinkSuperTypeCreate("lrf_a", "lrf_b", "lrf_SuperFrom", "lrf_SuperTo", "lrf_b", nil,
		easyjson.NewJSONObjectWithKeyValue("weight", easyjson.NewJSON(1))))
	compound := "lrf_SuperFrom#lrf_SuperTo#lrf_rel"
	s.Require().True(s.claimEdgeExists("lrf_a", compound, "lrf_b"), "sanity: the claim edge is there")

	// The base API has no edge of its own between this pair: it must say so and
	// leave the claim edge alone, not adopt it.
	s.Error(s.cmdb.ObjectsLinkUpdate("lrf_a", "lrf_b", nil,
		easyjson.NewJSONObjectWithKeyValue("weight", easyjson.NewJSON(99)), true),
		"a base update must not silently take over a claim edge")
	s.NoError(s.cmdb.ObjectsLinkDelete("lrf_a", "lrf_b"))

	s.True(s.claimEdgeExists("lrf_a", compound, "lrf_b"), "the claim edge must survive the base API")
	s.Equal(int64(1), int64(s.claimEdgeBody("lrf_a", "lrf_b").GetByPath("weight").AsNumericDefault(0)),
		"and keep its body untouched")
}

// The supertype flavour of read and delete resolved the edge by walking the
// from-vertex's out-links for a compound-type PREFIX, on every call, found or
// not. The rel is fixed by the claim types' link, so the full compound type is
// known and the ltype key it addresses names the edge: one read. Two hubs,
// one eight times the other, the same eight reads and deletes on each — the
// store hands out the same number of keys for both, and the walk counter does
// not move.
func (s *LinkResolveTestSuite) Test_SuperTypeReadAndDeleteDoNotScanOutLinks() {
	s.boot()
	store := s.Runtime().Domain.Cache()

	measure := func(tag string, fanout int) (reads, deletes int64) {
		from, targets := s.claimHub(tag, fanout, 8)
		scannedBefore := crud.LinkResolveScannedKeysForTest()

		before := store.EnumeratedKeys()
		for _, to := range targets {
			p := easyjson.NewJSONObjectWithKeyValue("to", easyjson.NewJSON(to))
			p.SetByPath("from_super_type", easyjson.NewJSON(tag+"_SuperFrom"))
			p.SetByPath("to_super_type", easyjson.NewJSON(tag+"_SuperTo"))
			res, err := s.Request(sfPlugins.AutoRequestSelect, "functions.cmdb.api.objects.link.supertype.read", from, &p, nil)
			s.Require().NoError(err)
			s.Require().Equal("ok", res.GetByPath("status").AsStringDefault(""), res.ToString())
			s.Equal(int64(1), int64(res.GetByPath("data.body.weight").AsNumericDefault(0)), "the read must return the claim edge's body")
		}
		reads = store.EnumeratedKeys() - before

		before = store.EnumeratedKeys()
		for _, to := range targets {
			s.Require().NoError(s.cmdb.ObjectsLinkSuperTypeDelete(from, to, tag+"_SuperFrom", tag+"_SuperTo"))
		}
		deletes = store.EnumeratedKeys() - before

		s.Equal(scannedBefore, crud.LinkResolveScannedKeysForTest(), "a supertype read or delete walked the from-vertex's out-links")
		for _, to := range targets {
			s.False(s.claimEdgeExists(from, tag+"_SuperFrom#"+tag+"_SuperTo#"+tag+"_rel", to), "the delete must have removed the claim edge")
		}
		return
	}

	smallReads, smallDeletes := measure("lsr", 16)
	bigReads, bigDeletes := measure("lsb", 128)
	s.T().Logf("keys enumerated by eight supertype reads: %d on a hub of 16 links, %d on a hub of 128; by eight deletes: %d and %d",
		smallReads, bigReads, smallDeletes, bigDeletes)
	s.LessOrEqualf(bigReads, smallReads, "supertype reads enumerated %d keys on a hub of 128 links and %d on a hub of 16", bigReads, smallReads)
	s.LessOrEqualf(bigDeletes, smallDeletes, "supertype deletes enumerated %d keys on a hub of 128 links and %d on a hub of 16", bigDeletes, smallDeletes)
}

// claimHub builds a from-object of a child type with `fanout` base links of
// its own, and `claims` claim edges to objects of another child type — the
// shape a cross-pack hub has. Returns the from-object and the claim targets.
func (s *LinkResolveTestSuite) claimHub(tag string, fanout, claims int) (from string, targets []string) {
	for _, t := range []string{tag + "_SuperFrom", tag + "_SuperTo", tag + "_ChildFrom", tag + "_ChildTo"} {
		s.NoError(s.cmdb.TypeCreate(t))
	}
	s.setSubtype(tag+"_SuperFrom", tag+"_ChildFrom")
	s.setSubtype(tag+"_SuperTo", tag+"_ChildTo")
	s.NoError(s.cmdb.TypesLinkCreate(tag+"_SuperFrom", tag+"_SuperTo", tag+"_rel", nil))
	s.NoError(s.cmdb.TypesLinkCreate(tag+"_ChildFrom", tag+"_ChildFrom", tag+"_self", nil))
	from = tag + "_from"
	s.NoError(s.cmdb.ObjectCreate(from, tag+"_ChildFrom", easyjson.NewJSONObject()))
	for i := 0; i < fanout; i++ {
		peer := fmt.Sprintf("%s_peer%d", tag, i)
		s.NoError(s.cmdb.ObjectCreate(peer, tag+"_ChildFrom", easyjson.NewJSONObject()))
		s.NoError(s.cmdb.ObjectsLinkCreate(from, peer, peer, nil, easyjson.NewJSONObject()))
	}
	body := easyjson.NewJSONObjectWithKeyValue("weight", easyjson.NewJSON(1))
	for i := 0; i < claims; i++ {
		to := fmt.Sprintf("%s_claim%d", tag, i)
		s.NoError(s.cmdb.ObjectCreate(to, tag+"_ChildTo", easyjson.NewJSONObject()))
		s.NoError(s.cmdb.ObjectsLinkSuperTypeCreate(from, to, tag+"_SuperFrom", tag+"_SuperTo", to, nil, body))
		targets = append(targets, to)
	}
	return from, targets
}

func (s *LinkResolveTestSuite) setSubtype(parent, child string) {
	p := easyjson.NewJSONObjectWithKeyValue("sub_type", easyjson.NewJSON(child))
	res, err := s.Request(sfPlugins.AutoRequestSelect, "functions.cmdb.api.type.subtype.set", parent, &p, nil)
	s.Require().NoError(err)
	s.Require().Equal("ok", res.GetByPath("status").AsStringDefault(""), res.ToString())
}

// claimEdgeBody reads the edge body straight from the store: the base read API
// deliberately does not see a claim edge, which is the point of the test.
func (s *LinkResolveTestSuite) claimEdgeBody(from, name string) easyjson.JSON {
	key := fmt.Sprintf(crud.OutLinkBodyKeyPrefPattern+crud.KeySuff1Pattern, s.SetThisDomainPreffix(from), name)
	b, err := s.Runtime().Domain.Cache().GetValueJSON(key)
	s.Require().NoError(err)
	return *b
}

func (s *LinkResolveTestSuite) claimEdgeExists(from, linkType, to string) bool {
	key := fmt.Sprintf(crud.OutLinkTypeKeyPrefPattern+crud.KeySuff2Pattern,
		s.SetThisDomainPreffix(from), linkType, s.SetThisDomainPreffix(to))
	return s.Runtime().Domain.Cache().Exists(key)
}
