package statefun

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/foliagecp/easyjson"

	lg "github.com/foliagecp/sdk/statefun/logger"
	sfPlugins "github.com/foliagecp/sdk/statefun/plugins"
	"github.com/foliagecp/sdk/statefun/system"
)

type FunctionLogicHandler func(sfPlugins.StatefunExecutor, *sfPlugins.StatefunContextProcessor)

type FunctionType struct {
	runtime      *Runtime
	name         string
	subject      string
	config       FunctionTypeConfig
	logicHandler FunctionLogicHandler

	idHandlersChannel     sync.Map
	idKeyMutex            *system.KeyMutex
	idHandlersLastMsgTime sync.Map

	// Messages whose id had its handler running when they arrived (the
	// handler holds idKeyMutex for its whole run). Each such id has one
	// goroutine that takes them in arrival order, waits for the handler and
	// dispatches them; the subscription that delivered them goes on to the
	// next message meanwhile. See deliverMsg.
	idWaitMu    sync.Mutex
	idWaitCond  *sync.Cond // on idWaitMu; created with idWaiting
	idWaiting   map[string]*idWaitQueue
	idWaitCount int // messages in all idWaiting queues

	contextProcessors sync.Map

	// saltedCtxIndex tracks contexts stored under SALTED ids: unsalted origId
	// -> *sync.Map(full salted id -> struct{}). A salted invocation
	// (`<id>===<hash>`, the sequence-free parallelization suffix) stores its
	// context under the full salted id — a sibling key of the plain one. When
	// the vertex dies, those siblings must die too; this index makes that a
	// point lookup instead of the previous scan of the ENTIRE `<typename>.*`
	// context level on every vertex.delete (O(all contexts of the type)).
	// Fed by setContext, pruned by setContext(nil)/the context gc sweep,
	// dropped whole per origId on vertex deletion. Contexts persist in KV
	// across restarts while this index starts empty, so it is lazily restored
	// by ONE level scan per process (saltedCtxIndexOnce). An origId entry
	// whose salt set has been emptied by prunes is kept until the vertex
	// dies — one small record per object that ever stored a salted context.
	saltedCtxIndex     sync.Map
	saltedCtxIndexOnce sync.Once

	// activeIDChannels mirrors the live entry count of idHandlersChannel.
	// Channels are created in exactly one place (enqueueMsgLocked, under the
	// per-id key mutex) and deleted in exactly one place (gc, under the same lock),
	// so the incremental counter is exact. The ft_active_id_channels gauge
	// used to be computed with a full idHandlersChannel.Range on EVERY
	// NATS-delivered message; under a stream of fresh (salted `id===hash`)
	// ids the map holds rate×5-10s entries, and the Store-new-key/Range
	// interleaving additionally forces sync.Map to rebuild its dirty map —
	// an O(N) copy — on almost every message (measured: 683 µs/msg at
	// N=10k, 6.7 ms/msg at N=50k, vs ~3 µs without the scan).
	activeIDChannels atomic.Int64

	executor      *sfPlugins.TypenameExecutorPlugin
	resourceMutex sync.Mutex

	// sfWorkerPool is an atomic.Pointer so it can be replaced on
	// re-activation: becomePassive stops the pool (Stop marks it stopped
	// for good), and a passive→active transition needs a fresh, working
	// pool. Atomic swap keeps the hot read path (sendMsg) lock-free.
	sfWorkerPool atomic.Pointer[SFWorkerPool]
	tokens       system.TokenBucket
	//-------for graceful shutdown-------
	signalSubscription  *nats.Subscription
	requestSubscription *nats.Subscription
	shutdownCh          chan struct{}
	lastMsgTimeNs       atomic.Uint64
	//-----------------------------------

	// metrics caches this function type's prometheus series. Every label set
	// here is constant (typename / delivery type), yet the hot paths used to
	// resolve each series through Ensure*VecSimple on EVERY message — and that
	// helper takes the process-global Prometrics.metricsMutex, so token
	// acquire/release, the execution-time gauge and the delivery histogram
	// cost 4-5 global mutex acquisitions per message between them. Built
	// lazily (GlobalPrometrics may not exist yet when the function type is
	// constructed) and retried on the next call after a failure.
	metrics atomic.Pointer[ftMetrics]
}

type ftMetrics struct {
	activeIdChannels prometheus.Gauge
	tokensLoad       prometheus.Gauge
	execTime         prometheus.Gauge
	msgDeliver       map[MeasureMsgDeliverType]prometheus.Observer
}

// getMetrics returns the cached per-function-type metric series, resolving
// them once. Returns nil (and stays retryable) while GlobalPrometrics is
// absent or registration fails — callers then skip the measurement exactly
// like the old per-call Ensure* error path did. A concurrent double build is
// harmless: both resolve the same registered collectors.
func (ft *FunctionType) getMetrics() *ftMetrics {
	if m := ft.metrics.Load(); m != nil {
		return m
	}
	gp := system.GlobalPrometrics
	if gp == nil {
		return nil
	}
	gaugeFor := func(name string) prometheus.Gauge {
		if gv, err := gp.EnsureGaugeVecSimple(name, "", []string{"typename"}); err == nil {
			return gv.With(prometheus.Labels{"typename": ft.name})
		}
		return nil
	}
	m := &ftMetrics{
		activeIdChannels: gaugeFor("ft_active_id_channels"),
		tokensLoad:       gaugeFor("ft_tokens_percentage"),
		execTime:         gaugeFor("ft_execution_time"),
	}
	if m.activeIdChannels == nil || m.tokensLoad == nil || m.execTime == nil {
		return nil
	}
	hv, err := gp.EnsureHistogramVecSimple("ft_msg_delivery", "messages receive", []float64{1.0}, []string{"typename", "delivery_type"})
	if err != nil {
		return nil
	}
	m.msgDeliver = make(map[MeasureMsgDeliverType]prometheus.Observer, 4)
	for _, dt := range []MeasureMsgDeliverType{NatsPub, NatsPubRedelivery, NatsReq, GolangReq} {
		m.msgDeliver[dt] = hv.WithLabelValues(ft.name, string(dt))
	}
	ft.metrics.Store(m)
	return m
}

const (
	contextExpirationKey = "____ctx_expires_after_ms"
	sendMsgFuncErrorMsg  = "task refuse for statefun %s with id=%s: %s"
)

func NewFunctionType(runtime *Runtime, name string, logicHandler FunctionLogicHandler, config FunctionTypeConfig) *FunctionType {
	ft := &FunctionType{
		runtime:      runtime,
		name:         name,
		subject:      fmt.Sprintf(DomainIngressSubjectsTmpl, runtime.Domain.name, fmt.Sprintf("%s.%s.%s.%s", SignalPrefix, runtime.Domain.name, name, "*")),
		logicHandler: logicHandler,
		idKeyMutex:   system.NewKeyMutex(),
		config:       config,
		tokens:       *system.NewTokenBucket(config.functionWorkerPoolConfig.MaxWorkers + config.functionWorkerPoolConfig.TaskQueueLen),
		shutdownCh:   make(chan struct{}, 1),
	}
	if runtime.canRegisterNewFunctionType {
		ft.sfWorkerPool.Store(NewSFWorkerPool(ft, config.functionWorkerPoolConfig))
		runtime.ftMu.Lock()
		runtime.registeredFunctionTypes[ft.name] = ft
		runtime.ftMu.Unlock()
	} else {
		lg.Logf(lg.ErrorLevel, "Function type '%s' is not registered. Ensure that all function types are registered before starting the runtime, or use RegisterDynamicFunctionType.", ft.name)
	}
	return ft
}

// RegisterDynamicFunctionType registers a function type after the runtime has already started.
// Returns an error if:
//   - runtime has not started yet (use NewFunctionType instead),
//   - runtime is shutting down,
//   - a function type with the same name is already registered,
//   - JetStream stream / NATS subscription creation fails.
//
// An active runtime starts subscriptions immediately if it can acquire the
// single-instance lease. If another instance owns the lease, registration
// succeeds locally and the lifecycle retries acquisition until it is available.
// A passive HA runtime registers locally without taking a function lease or
// subscribing. Its lifecycle acquires the lease and subscribes on promotion.
// Acquired dynamic leases are refreshed and released like static leases.
func RegisterDynamicFunctionType(runtime *Runtime, name string, logicHandler FunctionLogicHandler, config FunctionTypeConfig) (*FunctionType, error) {
	if !runtime.isReady.Load() {
		return nil, fmt.Errorf("runtime has not started yet; use NewFunctionType for compile-time registration")
	}

	// Hold phaseTransitionMu in read mode for the entire registration so that
	// a concurrent shutdown waits for us to finish (or we see shutdown started
	// and abort before doing any work).
	runtime.gs.phaseTransitionMu.RLock()
	defer runtime.gs.phaseTransitionMu.RUnlock()

	if runtime.gs.currentPhase() != ShutdownPhaseNone || runtime.gs.ctxPhaseThree.Err() != nil {
		return nil, fmt.Errorf("runtime is shutting down; cannot register new function type '%s'", name)
	}

	runtime.ftMu.RLock()
	_, exists := runtime.registeredFunctionTypes[name]
	runtime.ftMu.RUnlock()
	if exists {
		return nil, fmt.Errorf("function type '%s' is already registered", name)
	}

	ft := &FunctionType{
		runtime:      runtime,
		name:         name,
		subject:      fmt.Sprintf(DomainIngressSubjectsTmpl, runtime.Domain.name, fmt.Sprintf("%s.%s.%s.%s", SignalPrefix, runtime.Domain.name, name, "*")),
		logicHandler: logicHandler,
		idKeyMutex:   system.NewKeyMutex(),
		config:       config,
		tokens:       *system.NewTokenBucket(config.functionWorkerPoolConfig.MaxWorkers + config.functionWorkerPoolConfig.TaskQueueLen),
		shutdownCh:   make(chan struct{}, 1),
	}
	// Ensure JetStream stream exists for signal-enabled functions
	if ft.config.IsSignalProviderAllowed(sfPlugins.JetstreamGlobalSignal) {
		streamName := ft.getStreamName()
		streamExists := false
		for info := range runtime.js.StreamsInfo() {
			if info.Config.Name == streamName {
				streamExists = true
				break
			}
		}
		if !streamExists {
			if _, err := runtime.js.AddStream(&nats.StreamConfig{
				Name:      streamName,
				Subjects:  []string{ft.subject},
				Retention: nats.InterestPolicy,
				Replicas:  runtime.Domain.ftSC.replicasCount,
				MaxMsgs:   runtime.Domain.ftSC.maxMsgs,
				MaxBytes:  runtime.Domain.ftSC.maxBytes,
				MaxAge:    runtime.Domain.ftSC.maxAge,
			}); err != nil {
				return nil, fmt.Errorf("failed to create JetStream stream for function type '%s': %w", name, err)
			}
		}
	}

	runtime.ftLifecycleMu.Lock()
	defer runtime.ftLifecycleMu.Unlock()
	if runtime.gs.currentPhase() != ShutdownPhaseNone || runtime.gs.ctxPhaseThree.Err() != nil {
		return nil, fmt.Errorf("runtime is shutting down; cannot register new function type '%s'", name)
	}
	runtime.ftMu.Lock()
	if _, exists := runtime.registeredFunctionTypes[name]; exists {
		runtime.ftMu.Unlock()
		return nil, fmt.Errorf("function type '%s' is already registered", name)
	}
	ft.sfWorkerPool.Store(NewSFWorkerPool(ft, config.functionWorkerPoolConfig))
	runtime.registeredFunctionTypes[name] = ft
	runtime.ftMu.Unlock()

	var revision uint64
	releaseLease := func() {
		if revision != 0 {
			system.MsgOnErrorReturn(KeyMutexUnlock(runtime.gs.ctxPhaseThree, runtime, system.GetHashStr(name), revision))
			revision = 0
			runtime.singleInstanceFunctionRevisions[name] = 0
		}
	}
	park := func() {
		ft.stopSignalSubscription()
		ft.stopRequestSubscription()
		if wp := ft.sfWorkerPool.Load(); wp != nil {
			wp.Stop()
		}
		releaseLease()
	}
	rollback := func() {
		park()
		delete(runtime.singleInstanceFunctionRevisions, name)
		runtime.ftMu.Lock()
		delete(runtime.registeredFunctionTypes, name)
		runtime.ftMu.Unlock()
	}

	// Both acquired and contended leases must be visible to the lifecycle.
	// Passive registration never competes for ownership in KV.
	isActive := runtime.IsActiveInstance()
	if !ft.config.multipleInstancesAllowed {
		runtime.singleInstanceFunctionRevisions[name] = 0
		if isActive {
			var err error
			revision, err = KeyMutexLock(runtime.gs.ctxPhaseThree, runtime, system.GetHashStr(name), true)
			if err != nil {
				if errors.Is(err, ErrMutexLocked) {
					lg.Logf(lg.WarnLevel, "Dynamic function type '%s' single-instance lock is held elsewhere; registered locally and will retry", name)
					return ft, nil
				}
				rollback()
				return nil, fmt.Errorf("failed to acquire single-instance lock for '%s': %w", name, err)
			}
			runtime.singleInstanceFunctionRevisions[name] = revision
		}
	}
	if isActive {
		if !runtime.IsActiveInstance() {
			park()
			return ft, nil
		}
		if err := ft.startSubscriptions(); err != nil {
			rollback()
			return nil, fmt.Errorf("failed to start subscriptions for function type '%s': %w", name, err)
		}
		if runtime.gs.ctxPhaseThree.Err() != nil {
			rollback()
			return nil, fmt.Errorf("runtime is shutting down; cannot register new function type '%s'", name)
		}
		if !runtime.IsActiveInstance() {
			park()
		}
	}

	return ft, nil
}

// --------------------------------------------------------------------------------------------------------------------

func (ft *FunctionType) SetExecutor(alias string, content string, constructor func(alias string, source string) sfPlugins.StatefunExecutor) error {
	ft.executor = sfPlugins.NewTypenameExecutor(alias, content, constructor)
	return nil
}

// startSubscriptions creates NATS signal/request subscriptions according to the FT config.
// Used both at runtime startup and for dynamically registered function types.
// ensureWorkerPool guarantees a live (non-stopped) worker pool. becomePassive
// stops the pool permanently; a passive→active transition calls this to spin
// up a fresh one so the function type can process messages again.
func (ft *FunctionType) ensureWorkerPool() {
	if wp := ft.sfWorkerPool.Load(); wp == nil || wp.IsStopped() {
		ft.sfWorkerPool.Store(NewSFWorkerPool(ft, ft.config.functionWorkerPoolConfig))
	}
}

func (ft *FunctionType) startSubscriptions() error {
	// Re-activation path: the pool may have been stopped by a previous
	// becomePassive. Make sure we have a working one before resubscribing.
	ft.ensureWorkerPool()
	if ft.config.IsSignalProviderAllowed(sfPlugins.JetstreamGlobalSignal) &&
		(ft.signalSubscription == nil || !ft.signalSubscription.IsValid()) {
		if err := AddSignalSourceJetstreamQueuePushConsumer(ft); err != nil {
			return err
		}
	}
	if ft.config.IsRequestProviderAllowed(sfPlugins.NatsCoreGlobalRequest) &&
		(ft.requestSubscription == nil || !ft.requestSubscription.IsValid()) {
		if err := AddRequestSourceNatsCore(ft); err != nil {
			return err
		}
	}
	return nil
}

func (ft *FunctionType) prometricsMeasureIdChannels() {
	if m := ft.getMetrics(); m != nil {
		m.activeIdChannels.Set(float64(ft.activeIDChannels.Load()))
	}
}

type MeasureMsgDeliverType string

const (
	NatsPub           MeasureMsgDeliverType = "nats_pub"
	NatsPubRedelivery MeasureMsgDeliverType = "nats_pub_redeliver"
	NatsReq           MeasureMsgDeliverType = "nats_req"
	GolangReq         MeasureMsgDeliverType = "golang_req"
)

func (ft *FunctionType) prometricsMeasureMsgDeliver(deliveryType MeasureMsgDeliverType) {
	if m := ft.getMetrics(); m != nil {
		if obs, ok := m.msgDeliver[deliveryType]; ok {
			obs.Observe(1.0)
		}
	}
}

func (ft *FunctionType) prometricsMeasureTokensLoad() {
	if m := ft.getMetrics(); m != nil {
		m.tokensLoad.Set(ft.tokens.GetLoadPercentage())
	}
}

func (ft *FunctionType) TokenTryAcquire() bool {
	defer ft.prometricsMeasureTokensLoad()
	return ft.tokens.TryAcquire()
}

func (ft *FunctionType) TokenRelease() {
	defer ft.prometricsMeasureTokensLoad()
	ft.tokens.Release()
}

func (ft *FunctionType) TokenCapacity() int {
	return ft.tokens.Capacity
}

// idWaitLimit bounds the messages waiting in idWaiting queues of one function
// type. Up to it a message whose id is busy does not hold up the subscription;
// past it the subscription waits, as it did for every busy id before. The
// waiting messages used to sit in the subscription's own buffer instead.
// Atomic: a test lowers it while other runtimes of the process may run.
var idWaitLimit atomic.Int64

func init() { idWaitLimit.Store(4096) }

type idWaitQueue struct {
	msgs []FunctionTypeMsg
}

// sendMsg dispatches a message once the handler of its id is not running. It
// waits for that handler; a subscription must use deliverMsg instead.
func (ft *FunctionType) sendMsg(originId string, msg FunctionTypeMsg) {
	id := ft.runtime.Domain.CreateObjectIDWithThisDomain(originId, false)
	if !ft.admitMsg(id, msg) {
		return
	}
	ft.idKeyMutex.Lock(id)
	ft.enqueueMsgLocked(id, msg)
}

// deliverMsg dispatches a message a subscription of this function type has
// delivered. A subscription calls it for one message at a time, for every id
// of the type, so it must not wait for the handler of the message's id: the
// messages of all the other ids would wait behind it. When that handler is
// running the message waits for it in a goroutine of its id, behind the
// messages of the same id that already wait there, and is then dispatched
// exactly as it would have been on arrival.
func (ft *FunctionType) deliverMsg(originId string, msg FunctionTypeMsg) {
	id := ft.runtime.Domain.CreateObjectIDWithThisDomain(originId, false)

	ft.idWaitMu.Lock()
	if ft.idWaiting == nil {
		ft.idWaiting = map[string]*idWaitQueue{}
		ft.idWaitCond = sync.NewCond(&ft.idWaitMu)
	}
	for {
		q, waiting := ft.idWaiting[id]
		// Nothing of this id waits, so this message is next in its line.
		if !waiting && ft.idKeyMutex.TryLock(id) {
			ft.idWaitMu.Unlock()
			ft.dispatchMsgLocked(id, msg)
			return
		}
		if int64(ft.idWaitCount) < idWaitLimit.Load() {
			if !waiting {
				q = &idWaitQueue{}
				ft.idWaiting[id] = q
				go ft.dispatchWaitingMsgs(id, q)
			}
			q.msgs = append(q.msgs, msg)
			ft.idWaitCount++
			ft.idWaitMu.Unlock()
			return
		}
		ft.idWaitCond.Wait()
	}
}

// dispatchWaitingMsgs dispatches the messages of one id that arrived while its
// handler was running, in their order, each once the id's handler is done. A
// message leaves the queue, and the count, only once it is dispatched. The
// goroutine ends when none is left; a message arriving after that finds no
// queue.
func (ft *FunctionType) dispatchWaitingMsgs(id string, q *idWaitQueue) {
	ft.idWaitMu.Lock()
	for len(q.msgs) > 0 {
		msg := q.msgs[0]
		ft.idWaitMu.Unlock()

		ft.idKeyMutex.Lock(id)
		for ft.idChannelFullLocked(id) {
			// The worker pool has not taken the messages dispatched before
			// this one yet. A full channel refuses a message on arrival; this
			// one has already waited for its turn, so it waits for room too.
			ft.idKeyMutex.Unlock(id)
			time.Sleep(time.Millisecond)
			ft.idKeyMutex.Lock(id)
		}
		// The next message goes only once a worker has started this one.
		// Two messages of one id in the pool at once both wait for the id's
		// lock, and a lock does not keep the order of its waiters.
		msg.taken = newMsgTaken()
		wp := ft.sfWorkerPool.Load()
		if ft.dispatchMsgLocked(id, msg) && wp != nil {
			select {
			case <-msg.taken.ch:
			case <-wp.stopCh:
			}
		}

		ft.idWaitMu.Lock()
		q.msgs[0] = FunctionTypeMsg{}
		q.msgs = q.msgs[1:]
		ft.idWaitCount--
		ft.idWaitCond.Broadcast()
	}
	delete(ft.idWaiting, id)
	ft.idWaitMu.Unlock()
}

// idChannelFullLocked reports whether the channel of id is full while a working
// worker pool will take from it. With no pool, or a stopped one, nothing will:
// the message is then dispatched as on arrival. The caller holds idKeyMutex.
func (ft *FunctionType) idChannelFullLocked(id string) bool {
	wp := ft.sfWorkerPool.Load()
	if wp == nil || wp.IsStopped() {
		return false
	}
	v, ok := ft.idHandlersChannel.Load(id)
	if !ok {
		return false
	}
	ch := v.(chan FunctionTypeMsg)
	return len(ch) >= cap(ch)
}

// waitingMsgCount is how many delivered messages are waiting for the handler
// of their id (see deliverMsg).
func (ft *FunctionType) waitingMsgCount() int {
	ft.idWaitMu.Lock()
	defer ft.idWaitMu.Unlock()
	return ft.idWaitCount
}

// dispatchMsgLocked admits a message and puts it into the channel of its id
// for the worker pool; false if it was refused instead. The caller holds
// idKeyMutex for id; it is released here.
func (ft *FunctionType) dispatchMsgLocked(id string, msg FunctionTypeMsg) bool {
	if !ft.admitMsg(id, msg) {
		ft.idKeyMutex.Unlock(id)
		return false
	}
	return ft.enqueueMsgLocked(id, msg)
}

// admitMsg takes a token for a message, or refuses it: a passive runtime and a
// function type out of tokens take no new tasks.
func (ft *FunctionType) admitMsg(id string, msg FunctionTypeMsg) bool {
	// In HA mode passive runtime must not enqueue new tasks
	if ft.runtime.config.activePassiveMode && !ft.runtime.IsActiveInstance() {
		if msg.RefusalCallback != nil {
			msg.RefusalCallback(false) // try to redeliver
		}
		lg.Logf(lg.DebugLevel, sendMsgFuncErrorMsg, ft.name, id, "runtime is passive")
		return false
	}

	if !ft.TokenTryAcquire() {
		msg.RefusalCallback(true) // No redelivering cause system have no more scaling resources!
		lg.Logf(lg.ErrorLevel, sendMsgFuncErrorMsg, ft.name, id, "no tokens left")
		return false
	}
	return true
}

// enqueueMsgLocked puts an admitted message into the channel of its id; false
// if the channel was full and the message was refused. The caller holds
// idKeyMutex for id; it is released here.
func (ft *FunctionType) enqueueMsgLocked(id string, msg FunctionTypeMsg) bool {
	defer ft.idKeyMutex.Unlock(id)

	var msgChannel chan FunctionTypeMsg
	if value, ok := ft.idHandlersChannel.Load(id); ok {
		msgChannel = value.(chan FunctionTypeMsg)
	} else {
		msgChannel = make(chan FunctionTypeMsg, ft.config.idChannelSize)
		ft.idHandlersChannel.Store(id, msgChannel)
		ft.idHandlersLastMsgTime.Store(id, int64(0)) // no time yet
		ft.activeIDChannels.Add(1)
	}
	ft.prometricsMeasureIdChannels()

	select {
	case msgChannel <- msg:
		ft.idHandlersLastMsgTime.Store(id, time.Now().UnixNano())
		if wp := ft.sfWorkerPool.Load(); wp != nil {
			wp.NotifyId(id)
		}
		return true
	default:
		ft.TokenRelease()
		msg.RefusalCallback(false) // Can try to rediliver cause free tokens still exists, system have scaling resources
		lg.Logf(lg.WarnLevel, sendMsgFuncErrorMsg, ft.name, id, "queue for current id is full")
		return false
	}
}

func (ft *FunctionType) workerTaskExecutor(id string, msg FunctionTypeMsg) {
	id = ft.runtime.Domain.CreateObjectIDWithThisDomain(id, false)
	ft.idKeyMutex.Lock(id)
	msg.markTaken()
	defer func() {
		if r := recover(); r != nil {
			lg.Logf(lg.ErrorLevel, "panic in workerTaskExecutor for %s:%s: %v", ft.name, id, r)
		}
		ft.idKeyMutex.Unlock(id)
	}()

	// Refresh idHandlersLastMsgTime on every invocation, regardless of which
	// path got us here. Without this, the gc loop in (*FunctionType).gc would
	// only ever see ids that arrived via sendMsg/handleMsgForID through the
	// worker pool — calls from io.go:343 (goLangLocalRequest, an in-process
	// ctx.Request from one statefun to another in the same runtime) bypass
	// sendMsg entirely and would therefore never register their id with the
	// gc map. The contextProcessors entry they create on the next line, plus
	// its ~10 closures and captured Payload/Options/Caller/Reply state, would
	// then leak until either the same id arrived through the NATS path or
	// the runtime shut down. Under a workload with high unique-id rate (e.g.
	// CMDB CRUD with fresh vertex/link ids every iteration) this accumulates
	// hundreds of thousands of orphan processors and drives heap_objects
	// growth — diagnosed against tests/soak/leak-hunt: heap_objects climbed
	// 3 M → 11 M in 10 min with the older code, and pprof traced 90.82 % of
	// inuse_objects back to a Request-closure (this function's `Request`
	// field assigned below) retained via the contextProcessors map.
	//
	// Store is unconditional (overwrite-OK) so calls that DID come through
	// sendMsg also keep their lastMsgTime monotonically updated — sendMsg's
	// own Store happens earlier in the path and would otherwise stay stale
	// across long in-process call chains.
	ft.idHandlersLastMsgTime.Store(id, time.Now().UnixNano())

	if ft.executor != nil {
		ft.executor.AddForID(id)
	}

	var typenameIDContextProcessor *sfPlugins.StatefunContextProcessor

	if v, ok := ft.contextProcessors.Load(id); ok {
		typenameIDContextProcessor = v.(*sfPlugins.StatefunContextProcessor)
	} else {
		v := sfPlugins.StatefunContextProcessor{
			GetFunctionContext:          func() *easyjson.JSON { return ft.getContext(ft.name + "." + id) },
			SetFunctionContext:          func(context *easyjson.JSON) { ft.setContext(ft.name+"."+id, context) },
			SetContextExpirationAfter:   func(after time.Duration) { ft.setContextExpirationAfter(ft.name+"."+id, after) },
			GetObjectContext:            func() *easyjson.JSON { return ft.getObjectContext(id) },
			SetObjectContext:            func(context *easyjson.JSON) { ft.setObjectContext(id, context) },
			GetObjectImplTypes:          func() (types []string, err error) { return ft.getObjectImplTypes(id) },
			ListRegisteredFunctionTypes: func() []string { return ft.runtime.registeredFunctionTypeNames() },
			DropFunctionContextsForID: func(id string, opTime int64) {
				ft.runtime.dropAllFunctionTypesContextsForID(id, opTime)
			},
			Domain: ft.runtime.Domain,
			Self:   sfPlugins.StatefunAddress{Typename: ft.name, ID: id},
			ObjectSignal: func(signalProvider sfPlugins.SignalProvider, query sfPlugins.LinkQuery, typename string, id string, payload *easyjson.JSON, options *easyjson.JSON) (map[string]error, error) {
				return ft.runtime.ObjectCallSignal(signalProvider, query, typename, id, payload, options)
			},
			ObjectRequest: func(requestProvider sfPlugins.RequestProvider, query sfPlugins.LinkQuery, typename string, id string, payload *easyjson.JSON, options *easyjson.JSON, timeout ...time.Duration) (map[string]*sfPlugins.ObjectRequestReply, error) {
				return ft.runtime.ObjectCallRequest(requestProvider, query, typename, id, payload, options, timeout...)
			},
			Egress: func(egressProvider sfPlugins.EgressProvider, j *easyjson.JSON, customId ...string) error {
				egressId := id
				if len(customId) > 0 {
					egressId = customId[0]
				}
				return ft.runtime.egress(egressProvider, ft.name, egressId, j)
			},
			// To be assigned later:
			// Call: ...
			// Payload: ...
			// Options: ... // Options from initial typename declaration will be merged and overwritten by the incoming one in message
			// Caller: ...
		}
		ft.contextProcessors.Store(id, &v)
		typenameIDContextProcessor = &v
		// Signal and Request are assigned after initialization because they depend on the initialized context for TraceContext propagation
		typenameIDContextProcessor.Signal = func(sp sfPlugins.SignalProvider, targetTypename, targetID string, p, o *easyjson.JSON) error {
			var child *easyjson.JSON
			if cur := typenameIDContextProcessor.GetTraceContext(); cur != nil {
				if tc := TraceContextFromJSON(cur); tc != nil {
					child = NewTraceContext(tc.TraceID, tc.SpanID).ToJSON()
				}
			}
			return ft.runtime.signal(sp, ft.name, id, targetTypename, targetID, p, o, child)
		}
		typenameIDContextProcessor.Request = func(rp sfPlugins.RequestProvider, targetTypename, targetID string, p, o *easyjson.JSON, timeout ...time.Duration) (*easyjson.JSON, error) {
			var child *easyjson.JSON
			if cur := typenameIDContextProcessor.GetTraceContext(); cur != nil {
				if tc := TraceContextFromJSON(cur); tc != nil {
					child = NewTraceContext(tc.TraceID, tc.SpanID).ToJSON()
				}
			}
			return ft.runtime.request(rp, ft.name, id, targetTypename, targetID, p, o, child, timeout...)
		}
	}

	ft.handleMsgForID(id, msg, typenameIDContextProcessor)
}

func (ft *FunctionType) handleMsgForID(id string, msg FunctionTypeMsg, typenameIDContextProcessor *sfPlugins.StatefunContextProcessor) {
	// In HA mode passive runtime must not enqueue new tasks
	// request will reject by timeout
	if ft.runtime.config.activePassiveMode && !ft.runtime.IsActiveInstance() {
		if msg.AckCallback != nil {
			msg.AckCallback(true) // we dont want to redeliver this
		}
		lg.Logf(lg.DebugLevel, sendMsgFuncErrorMsg, ft.name, id, "runtime is passive")
		return
	}

	ft.lastMsgTimeNs.Store(uint64(system.GetCurrentTimeNs()))
	msgRequestCallback := msg.RequestCallback
	replyDataChannel := make(chan *easyjson.JSON, 1)
	typenameIDContextProcessor.Reply = nil
	if msgRequestCallback != nil {
		typenameIDContextProcessor.Reply = &sfPlugins.SyncReply{}

		replyDataChannel <- easyjson.NewJSONObject().GetPtr()
		cancelReplyIfExists := func() {
			select { // Remove old value if exists
			case <-replyDataChannel:
			default:
			}
		}
		typenameIDContextProcessor.Reply.CancelDefaultReply = func() {
			cancelReplyIfExists()
		}
		typenameIDContextProcessor.Reply.With = func(data *easyjson.JSON) {
			cancelReplyIfExists()
			replyDataChannel <- data // Put new value that will replace existing
		}
		typenameIDContextProcessor.Reply.OverrideRequestCallback = func() *sfPlugins.SyncReply {
			msgRequestCallback = nil

			overridenReply := &sfPlugins.SyncReply{}
			overridenReply.With = func(data *easyjson.JSON) {
				msg.RequestCallback(data)
			}
			overridenReply.CancelDefaultReply = func() {}
			overridenReply.OverrideRequestCallback = func() *sfPlugins.SyncReply { return nil }
			return overridenReply
		}
	}

	typenameIDContextProcessor.Payload = msg.Payload
	if typenameIDContextProcessor.Payload == nil {
		typenameIDContextProcessor.Payload = easyjson.NewJSONObject().GetPtr()
	}
	ft.resourceMutex.Lock()
	typenameIDContextProcessor.Options = ft.config.options.Clone().GetPtr()
	ft.resourceMutex.Unlock()
	if msg.Options != nil {
		typenameIDContextProcessor.Options.DeepMerge(*msg.Options)
	}
	// Guard against a nil Caller: a malformed message must degrade to an empty
	// caller address, not panic the worker and silently drop the task.
	if msg.Caller != nil {
		typenameIDContextProcessor.Caller = *msg.Caller
	} else {
		typenameIDContextProcessor.Caller = sfPlugins.StatefunAddress{}
	}

	typenameIDContextProcessor.SetTraceContext(msg.TraceContext)
	if msg.TraceContext != nil {
		traceCtx := TraceContextFromJSON(msg.TraceContext)
		if traceCtx != nil {
			startEvent := &TraceEvent{
				TraceID:      traceCtx.TraceID,
				SpanID:       traceCtx.SpanID,
				ParentSpanID: traceCtx.ParentSpanID,
				EventType:    "span_start",
				FuncTypename: ft.name,
				VertexID:     id,
				Timestamp:    system.GetCurrentTimeNs(),
			}
			PublishTraceEvent(ft.runtime.nc, ft.runtime.Domain.name, startEvent)
		}
	}

	typenameIDContextProcessor.ObjectMutexLock = func(objectId string, errorOnLocked bool) error {
		lockId := fmt.Sprintf("%s-lock", objectId)
		revId, err := KeyMutexLock(context.TODO(), ft.runtime, lockId, errorOnLocked)
		if err == nil {
			objCtx := ft.getContext(lockId)
			objCtx.SetByPath("__lock_rev_id", easyjson.NewJSON(revId))
			ft.setContext(lockId, objCtx)
			return nil
		}
		return err
	}
	typenameIDContextProcessor.ObjectMutexUnlock = func(objectId string) error {
		lockId := fmt.Sprintf("%s-lock", objectId)

		objCtx := ft.getContext(lockId)
		v, ok := objCtx.GetByPath("__lock_rev_id").AsNumeric()
		if !ok {
			return fmt.Errorf("object:%s was not locked", lockId)
		}
		revId := uint64(v)

		err := KeyMutexUnlock(context.TODO(), ft.runtime, lockId, revId)
		if err != nil {
			return err
		}
		ft.runtime.Domain.cache.DeleteValue(lockId, true, -1)
		return nil
	}

	start := time.Now()

	// Calling typename handler function --------------------
	if ft.executor != nil {
		ft.logicHandler(ft.executor.GetForID(id), typenameIDContextProcessor)
	} else {
		ft.logicHandler(nil, typenameIDContextProcessor)
	}
	// -------------------------------------------------------

	if m := ft.getMetrics(); m != nil {
		m.execTime.Set(float64(time.Since(start).Microseconds()))
	}

	if msg.AckCallback != nil {
		msg.AckCallback(true)
	}
	if msgRequestCallback != nil {
		var replyData *easyjson.JSON = nil
		timer := time.NewTimer(time.Duration(ft.runtime.config.requestTimeoutSec) * time.Second)
		defer timer.Stop()
		select {
		case replyData = <-replyDataChannel:
		case <-timer.C:
			replyData.SetByPath("status", easyjson.NewJSON("timeout"))
		}
		msgRequestCallback(replyData)
	}

	atomic.StoreInt64(&ft.runtime.glce, time.Now().UnixNano())
}

func (ft *FunctionType) gc(typenameIDLifetimeMs int) (garbageCollected int, handlersRunning int) {
	now := time.Now().UnixNano()

	// Deleting function contexts which are expired ---------
	for _, funcCtxKey := range ft.runtime.Domain.Cache().GetKeysByPattern(ft.name + ".>") {
		// Read ONLY the expiration mark. getContext/GetValueJSON would
		// deep-clone the whole stored context for every key on every gc
		// tick just to inspect this one field — namegen contexts carry
		// full object+type bodies, so on C live contexts that was O(C)
		// full-body clones every gcIntervalSec.
		expirationTime := int64(-1)
		if v, err := ft.runtime.Domain.cache.GetValueJSONByPath(funcCtxKey, contextExpirationKey); err == nil {
			expirationTime = int64(v.AsNumericDefault(-1))
		}
		if expirationTime > 0 {
			if expirationTime < now {
				ft.runtime.Domain.Cache().DeleteValue(funcCtxKey, true, -1)
				ft.saltedCtxIndexTrack(funcCtxKey, false)
			}
		}
	}
	// ------------------------------------------------------

	ft.idHandlersLastMsgTime.Range(func(key, value interface{}) bool {
		id := key.(string)
		lastMsgTime := value.(int64)

		if lastMsgTime+int64(typenameIDLifetimeMs)*int64(time.Millisecond) < now {
			ft.idKeyMutex.Lock(id)

			remove := true
			if chRaw, ok := ft.idHandlersChannel.Load(id); ok {
				ch := chRaw.(chan FunctionTypeMsg)
				if len(ch) > 0 {
					remove = false
				}
			}
			if remove {
				ft.idHandlersLastMsgTime.Delete(id)
				// Conditional decrement: ids that arrived only via the
				// in-process golang path (workerTaskExecutor) have a
				// lastMsgTime entry but never got a channel — blindly
				// decrementing here would drift the counter negative.
				if _, hadChannel := ft.idHandlersChannel.LoadAndDelete(id); hadChannel {
					ft.activeIDChannels.Add(-1)
				}
				ft.contextProcessors.Delete(id)
				if ft.executor != nil {
					ft.executor.RemoveForID(id)
				}
				garbageCollected++
			} else {
				handlersRunning++
			}

			ft.idKeyMutex.Unlock(id)
		} else {
			handlersRunning++
		}
		return true
	})
	ft.prometricsMeasureIdChannels()
	if garbageCollected > 0 && handlersRunning == 0 {
		lg.Logf(lg.TraceLevel, "Garbage collected for typename %s - no id handlers left", ft.name)
	}
	return
}

func (ft *FunctionType) getContext(keyValueID string) *easyjson.JSON {
	if j, err := ft.runtime.Domain.cache.GetValueJSON(keyValueID); err == nil {
		return j
	}
	j := easyjson.NewJSONObject()
	return &j
}

func (ft *FunctionType) setContext(keyValueID string, context *easyjson.JSON) {
	if context == nil {
		ft.runtime.Domain.cache.DeleteValue(keyValueID, true, -1)
	} else {
		ft.runtime.Domain.cache.SetValueJSON(keyValueID, context, true, -1)
	}
	ft.saltedCtxIndexTrack(keyValueID, context != nil)
}

// saltedCtxIndexTrack keeps saltedCtxIndex in sync with a context write or
// delete. keyValueID is the full cache key `<typename>.<id>`; only salted ids
// are tracked. Removing a salt leaves the (possibly empty) per-origId set in
// place — deleting it here would race a concurrent Store on the same origId,
// and the whole entry is dropped anyway when the vertex dies.
func (ft *FunctionType) saltedCtxIndexTrack(keyValueID string, stored bool) {
	id := strings.TrimPrefix(keyValueID, ft.name+".")
	sep := strings.Index(id, "===")
	if sep < 0 {
		return
	}
	origId := id[:sep]
	if stored {
		set, _ := ft.saltedCtxIndex.LoadOrStore(origId, &sync.Map{})
		set.(*sync.Map).Store(id, struct{}{})
	} else if set, ok := ft.saltedCtxIndex.Load(origId); ok {
		set.(*sync.Map).Delete(id)
	}
}

// ensureSaltedCtxIndex restores the index from the cache once per process:
// contexts persist in KV across restarts while the in-memory index starts
// empty. One `<typename>.*` level scan per function type per process replaces
// the level scan the vertex-delete path used to pay on EVERY deletion.
// Concurrent setContext calls during the scan index themselves, and a key
// deleted mid-scan at worst leaves a phantom salt whose DeleteValue is a
// no-op.
func (ft *FunctionType) ensureSaltedCtxIndex() {
	ft.saltedCtxIndexOnce.Do(func() {
		for _, key := range ft.runtime.Domain.Cache().GetKeysByPattern(ft.name + ".*") {
			ft.saltedCtxIndexTrack(key, true)
		}
	})
}

// dropContextsForID deletes this function type's stored contexts for the given
// UNSALTED id: the exact `<typename>.<id>` key plus every salted
// `<typename>.<id>===<hash>` sibling known to the index.
func (ft *FunctionType) dropContextsForID(origId string, opTime int64) {
	ft.ensureSaltedCtxIndex()
	ft.runtime.Domain.Cache().DeleteValue(ft.name+"."+origId, true, opTime)
	if set, ok := ft.saltedCtxIndex.LoadAndDelete(origId); ok {
		set.(*sync.Map).Range(func(saltedId, _ any) bool {
			ft.runtime.Domain.Cache().DeleteValue(ft.name+"."+saltedId.(string), true, opTime)
			return true
		})
	}
}

func (ft *FunctionType) getObjectContext(keyValueID string) *easyjson.JSON {
	response, err := ft.runtime.Request(sfPlugins.AutoRequestSelect, "functions.graph.api.vertex.read", keyValueID, nil, nil)
	if err == nil {
		body := response.GetByPath("data.body")
		if body.IsObject() {
			return &body
		}
	}
	j := easyjson.NewJSONObject()
	return &j
}

func (ft *FunctionType) setObjectContext(keyValueID string, context *easyjson.JSON) {
	if context == nil {
		payload := easyjson.NewJSONObject()
		payload.SetByPath("op_time", easyjson.NewJSON(system.GetCurrentTimeNs()))
		system.MsgOnErrorReturn(ft.runtime.Request(sfPlugins.AutoRequestSelect, "functions.graph.api.vertex.delete", keyValueID, &payload, nil))
	} else {
		payload := easyjson.NewJSONObject()
		payload.SetByPath("op_time", easyjson.NewJSON(system.GetCurrentTimeNs()))
		payload.SetByPath("replace", easyjson.NewJSON(true))
		payload.SetByPath("body", *context)
		system.MsgOnErrorReturn(ft.runtime.Request(sfPlugins.AutoRequestSelect, "functions.graph.api.vertex.update", keyValueID, &payload, nil))
	}
}

// Negative duration removes expiration
func (ft *FunctionType) setContextExpirationAfter(keyValueID string, after time.Duration) {
	if j, err := ft.runtime.Domain.cache.GetValueJSON(keyValueID); err == nil {
		if after < 0 {
			j.RemoveByPath(contextExpirationKey)
		} else {
			j.SetByPath(contextExpirationKey, easyjson.NewJSON(time.Now().Add(after).UnixNano()))
		}
		ft.runtime.Domain.cache.SetValueJSON(keyValueID, j, true, -1)
	}
}

func (ft *FunctionType) getStreamName() string {
	return fmt.Sprintf("%s_stream", system.GetHashStr(ft.subject))
}

func (ft *FunctionType) getObjectImplTypes(id string) ([]string, error) {
	objectType, err := ft.findObjectType(id)
	if err != nil {
		return nil, err
	}
	if objectType == "" {
		return nil, fmt.Errorf("object type is empty for id: %s", id)
	}

	types := []string{objectType}

	result := map[string]struct{}{}
	result[objectType] = struct{}{}

	response, err := ft.runtime.Request(sfPlugins.AutoRequestSelect, "functions.cmdb.api.type.read", objectType, nil, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to read type %s: %s", objectType, err.Error())
	}

	if response.PathExists("data.body.cache.parent_types") {
		parentTypes := response.GetByPath("data.body.cache.parent_types")
		for i := 0; i < parentTypes.ArraySize(); i++ {
			parentType := parentTypes.ArrayElement(i).AsStringDefault("")
			parentType = ft.runtime.Domain.CreateObjectIDWithHubDomain(parentType, true)
			if len(parentType) > 0 {
				result[parentType] = struct{}{}
			}
		}
	}

	for _type := range result {
		if _type != objectType {
			types = append(types, _type)
		}
	}

	return types, nil
}

func (ft *FunctionType) findObjectType(id string) (string, error) {
	response, err := ft.runtime.Request(sfPlugins.AutoRequestSelect, "functions.cmdb.api.object.read", id, nil, nil)
	if err != nil {
		return "", err
	}
	return response.GetByPath("data.type").AsStringDefault(""), nil
}

// stopSignalSubscription tears the signal subscription down for a passive
// transition. Uses Unsubscribe(), not Drain(): becomePassive is an emergency
// stop, not a graceful shutdown.
//
// Why this matters — production incident 116-class:
//
// becomePassive runs synchronously on the lifecycle ticker goroutine. The
// previous Drain() + 10-second per-subscription wait turned this into a
// 20-30 second hostage situation across all ~26 function types whenever
// NATS was momentarily unreachable (Drain() blocks on round-trips that
// won't complete). During those 20-30 s the lifecycle ticker is frozen
// and CANNOT attempt to re-acquire the runtime lock, so by the time
// becomePassive returns the lock TTL has expired and recovery is already
// far behind. The soak test (tests/soak/nats-stall-recovery) reproduced
// exactly this: a 30 s NATS pause + 26 s drain pushed total stall past
// the 30 s SLO every time.
//
// Unsubscribe() returns once the local subscription is cleared, regardless
// of NATS reachability. Any in-flight signal that already crossed sendMsg
// into ft.idHandlersChannel is then dropped by dropAllFunctionPendingTasks
// in the very next line of becomePassive; anything still unacked at the
// JetStream broker is automatically redelivered to the next active
// subscriber in the queue group. Both cases are safe — what we lose by
// not waiting for in-flight callbacks is exactly nothing of correctness,
// only the symmetric "graceful" log line. Worth it: recovery now starts
// within milliseconds of the lock being lost.
func (ft *FunctionType) stopSignalSubscription() {
	if ft.signalSubscription == nil || !ft.signalSubscription.IsValid() {
		return
	}
	if err := ft.signalSubscription.Unsubscribe(); err != nil {
		lg.Logf(lg.ErrorLevel, "failed to unsubscribe signal subscription for typename %s: %s", ft.name, err.Error())
		return
	}
	lg.Logf(lg.DebugLevel, "unsubscribe signal subscription for typename %s", ft.name)
}

func (ft *FunctionType) stopRequestSubscription() {
	if ft.requestSubscription == nil || !ft.requestSubscription.IsValid() {
		return
	}
	if wp := ft.sfWorkerPool.Load(); wp != nil {
		wp.Stop()
	}
	_ = ft.requestSubscription.Unsubscribe()
	lg.Logf(lg.DebugLevel, "unsubscribe request subscription for typename %s", ft.name)
}
