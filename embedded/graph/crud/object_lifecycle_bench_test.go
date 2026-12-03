package crud_test

// Cost of an object's whole life with links: create it, link it to a shared
// hub object and from another one, read the link, delete it (the deletion
// cleans both links). Serial, and in parallel on distinct objects around the
// same hub. Compare before and after a change to graph locking:
//
//   go test ./embedded/graph/crud -run '^$' -bench BenchmarkObjectLifecycle -count 6

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/foliagecp/sdk/clients/go/db"
	"github.com/foliagecp/sdk/embedded/graph/crud"
	"github.com/foliagecp/sdk/statefun"
	"github.com/foliagecp/sdk/statefun/cache"
	"github.com/foliagecp/sdk/statefun/system"
	natsservertest "github.com/nats-io/nats-server/v2/test"
)

func BenchmarkObjectLifecycle(b *testing.B) {
	for _, parallel := range []bool{false, true} {
		name := "Serial"
		if parallel {
			name = "Parallel"
		}
		b.Run(name, func(b *testing.B) {
			cmdb := startLifecycleBenchRuntime(b)
			var seq atomic.Int64
			life := func() {
				n := seq.Add(1)
				x, src := fmt.Sprintf("bx_%d", n), fmt.Sprintf("bs_%d", n)
				must(b, cmdb.ObjectCreate(x, "bl_node"))
				must(b, cmdb.ObjectCreate(src, "bl_node"))
				must(b, cmdb.ObjectsLinkCreate(x, "bl_hub", "hub", nil))
				must(b, cmdb.ObjectsLinkCreate(src, x, "next", nil))
				if _, err := cmdb.ObjectsLinkRead(x, "bl_hub"); err != nil {
					b.Fatal(err)
				}
				must(b, cmdb.ObjectDelete(x))
				must(b, cmdb.ObjectDelete(src))
			}
			b.ResetTimer()
			if parallel {
				b.SetParallelism(4)
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						life()
					}
				})
			} else {
				for i := 0; i < b.N; i++ {
					life()
				}
			}
		})
	}
}

func must(b *testing.B, err error) {
	if err != nil {
		b.Fatal(err)
	}
}

func startLifecycleBenchRuntime(b *testing.B) db.CMDBSyncClient {
	b.Helper()
	if system.GlobalPrometrics == nil {
		system.GlobalPrometrics = system.NewPrometrics("", "127.0.0.1:0")
	}
	opts := natsservertest.DefaultTestOptions
	opts.JetStream = true
	opts.Port = -1
	opts.StoreDir = b.TempDir()
	srv := natsservertest.RunServer(&opts)

	rt, err := statefun.NewRuntime(*statefun.NewRuntimeConfigSimple(srv.ClientURL(), "bench_lifecycle"))
	if err != nil {
		b.Fatal(err)
	}
	crud.RegisterAllFunctionTypes(rt)
	ctx, cancel := context.WithCancel(context.Background())
	b.Cleanup(func() { cancel(); rt.Shutdown(true); srv.Shutdown() })
	go func() { _ = rt.Start(ctx, cache.NewCacheConfig("bench_lifecycle_cache")) }()

	deadline := time.Now().Add(60 * time.Second)
	for {
		if c := rt.Domain.Cache(); c != nil {
			if _, err := c.GetValueJSON(rt.Domain.CreateObjectIDWithThisDomain(crud.BUILT_IN_TYPES, true)); err == nil {
				break
			}
		}
		if time.Now().After(deadline) {
			b.Fatal("runtime did not become ready")
		}
		time.Sleep(20 * time.Millisecond)
	}
	dbc, err := db.NewDBSyncClientFromRequestFunction(rt.Request)
	if err != nil {
		b.Fatal(err)
	}
	cmdb := dbc.CMDB
	var lastErr error
	for time.Now().Before(deadline) { // the built-in schema may still be landing
		if lastErr = cmdb.TypeCreate("bl_node"); lastErr == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	must(b, lastErr)
	must(b, cmdb.TypeCreate("bl_hubtype"))
	must(b, cmdb.TypesLinkCreate("bl_node", "bl_hubtype", "to_hub", nil))
	must(b, cmdb.TypesLinkCreate("bl_node", "bl_node", "chain", nil))
	must(b, cmdb.ObjectCreate("bl_hub", "bl_hubtype"))
	return cmdb
}
