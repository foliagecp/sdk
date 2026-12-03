package statefun

// Throughput of requests delivered through the NATS subscription of a function
// type: to distinct ids, and all to one id (an id runs its requests one at a
// time, so these wait for each other). Compare before and after a change to
// the delivery path (deliverMsg, the worker pool):
//
//   go test ./statefun -run '^$' -bench BenchmarkRequestDelivery -count 6

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/foliagecp/easyjson"
	"github.com/foliagecp/sdk/statefun/cache"
	sfPlugins "github.com/foliagecp/sdk/statefun/plugins"
	"github.com/foliagecp/sdk/statefun/system"
	natsservertest "github.com/nats-io/nats-server/v2/test"
)

func BenchmarkRequestDelivery(b *testing.B) {
	for _, tc := range []struct {
		name   string
		sameID bool
	}{{"DistinctIDs", false}, {"OneID", true}} {
		b.Run(tc.name, func(b *testing.B) {
			const name = "bench.delivery"
			rt := startDeliveryBenchRuntime(b, name)

			var gid, refused atomic.Int64
			payload := easyjson.NewJSONObjectWithKeyValue("n", easyjson.NewJSON(1))
			b.SetParallelism(8)
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				id := "one"
				if !tc.sameID {
					id = fmt.Sprintf("id%d", gid.Add(1))
				}
				for pb.Next() {
					// A request the function type refuses (its id's queue is
					// full) is answered at once with an empty reply.
					if _, err := rt.Request(sfPlugins.NatsCoreGlobalRequest, name, id, &payload, nil, time.Minute); err != nil {
						refused.Add(1)
					}
				}
			})
			b.ReportMetric(float64(refused.Load())/float64(b.N), "refused/op")
		})
	}
}

func startDeliveryBenchRuntime(b *testing.B, name string) *Runtime {
	b.Helper()
	if system.GlobalPrometrics == nil {
		system.GlobalPrometrics = system.NewPrometrics("", "")
	}
	opts := natsservertest.DefaultTestOptions
	opts.JetStream = true
	opts.Port = -1
	opts.StoreDir = b.TempDir()
	srv := natsservertest.RunServer(&opts)

	rt, err := NewRuntime(*NewRuntimeConfigSimple(srv.ClientURL(), "bench_delivery").SetActivePassiveMode(false))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { rt.Shutdown(true); srv.Shutdown() })

	NewFunctionType(rt, name, func(_ sfPlugins.StatefunExecutor, ctx *sfPlugins.StatefunContextProcessor) {
		ctx.Reply.With(easyjson.NewJSONObjectWithKeyValue("ok", easyjson.NewJSON(true)).GetPtr())
	}, *NewFunctionTypeConfig().SetAllowedRequestProviders(sfPlugins.NatsCoreGlobalRequest))

	ready := make(chan struct{})
	rt.RegisterOnAfterStartFunction(func(_ context.Context, _ *Runtime) error {
		close(ready)
		return nil
	}, false)
	go func() { _ = rt.Start(context.TODO(), cache.NewCacheConfig("bench_delivery_cache")) }()
	select {
	case <-ready:
	case <-time.After(30 * time.Second):
		b.Fatal("runtime did not start in time")
	}
	for !rt.IsActiveInstance() {
		time.Sleep(20 * time.Millisecond)
	}
	return rt
}
