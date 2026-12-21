package bench

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/archersmart/arkin/pkg/apigroup"
	"github.com/archersmart/arkin/pkg/db"
	"github.com/archersmart/arkin/pkg/server"
	"github.com/archersmart/arkin/pkg/stores"
	"github.com/archersmart/arkin/pkg/strategy"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/registry/rest"
	apiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/apiserver/pkg/storage"
	k8srest "k8s.io/client-go/rest"
	"k8s.io/klog/v2"
	kclient "sigs.k8s.io/controller-runtime/pkg/client"
)

func TestMain(m *testing.M) {
	// Keep klog and logrus output out of benchmark stdout/stderr so go test
	// -bench produces clean, benchstat-compatible output.
	klog.InitFlags(nil)
	_ = flag.Set("logtostderr", "false")
	_ = flag.Set("alsologtostderr", "false")
	_ = flag.Set("stderrthreshold", "FATAL")
	klog.SetOutput(io.Discard)
	logrus.SetOutput(io.Discard)
	os.Exit(m.Run())
}

// opCountingMetrics embeds db.AtomicMetrics and tracks per-operation SQL query
// counters so Gate 2 tests can verify zero idle queries and zero extra watch
// list/tablemeta queries through the public db.MetricsRecorder seam.
type opCountingMetrics struct {
	*db.AtomicMetrics
	mu     sync.Mutex
	byOp   map[string]*atomic.Int64
	byKind map[string]*atomic.Int64
}

func newOpCountingMetrics() *opCountingMetrics {
	return &opCountingMetrics{
		AtomicMetrics: db.NewAtomicMetrics(),
		byOp:          make(map[string]*atomic.Int64),
		byKind:        make(map[string]*atomic.Int64),
	}
}

func (m *opCountingMetrics) IncDBQuery(kind, op string) {
	m.AtomicMetrics.IncDBQuery(kind, op)
	m.counterFor(m.byOp, op).Add(1)
	m.counterFor(m.byKind, kind).Add(1)
}

func (m *opCountingMetrics) counterFor(table map[string]*atomic.Int64, key string) *atomic.Int64 {
	m.mu.Lock()
	c, ok := table[key]
	if !ok {
		c = &atomic.Int64{}
		table[key] = c
	}
	m.mu.Unlock()
	return c
}

func (m *opCountingMetrics) OpCount(op string) int64 {
	m.mu.Lock()
	c := m.byOp[op]
	m.mu.Unlock()
	if c == nil {
		return 0
	}
	return c.Load()
}

type benchServerOptions struct {
	dbPath                string
	certDir               string
	disableOpenAPIV2      bool
	disableDirectLoopback bool
	factoryOpts           []db.FactoryOption
}

type benchHarness struct {
	factory    *db.Factory
	server     *server.Server
	scheme     *runtime.Scheme
	client     kclient.WithWatch
	metrics    *opCountingMetrics
	strategies map[string]strategy.CompleteStrategy
	cancel     context.CancelFunc
	dbPath     string
}

func (h *benchHarness) Close() {
	if h.cancel != nil {
		h.cancel()
	}
	if h.factory != nil {
		h.factory.Close()
	}
}

func pickFreePort(tb testing.TB) int {
	tb.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(tb, err)
	port := ln.Addr().(*net.TCPAddr).Port
	require.NoError(tb, ln.Close())
	return port
}

func startBenchServer(tb testing.TB, opts benchServerOptions) *benchHarness {
	tb.Helper()

	if opts.dbPath == "" {
		opts.dbPath = filepath.Join(tb.TempDir(), "arkin-bench.db")
	}
	if opts.certDir == "" {
		opts.certDir = tb.TempDir()
	}

	scheme := NewScheme()
	metrics := newOpCountingMetrics()

	fOpts := make([]db.FactoryOption, 0, len(opts.factoryOpts)+1)
	fOpts = append(fOpts, db.WithMetrics(metrics))
	fOpts = append(fOpts, opts.factoryOpts...)

	factory, err := db.NewFactory(scheme, "sqlite://"+opts.dbPath, fOpts...)
	require.NoError(tb, err)

	kinds := AllKinds()
	storeMap := make(map[string]rest.Storage, len(kinds)*2)
	strats := make(map[string]strategy.CompleteStrategy, len(kinds))
	for _, kd := range kinds {
		strat, err := factory.NewDBStrategy(kd.NewObject())
		require.NoError(tb, err)
		strats[kd.Kind] = strat
		storeMap[kd.Resource] = stores.NewComplete(scheme, strat)
		storeMap[kd.Resource+"/status"] = stores.NewStatus(scheme, strat)
	}

	groupInfo, err := apigroup.ForStores(AddToScheme, storeMap, BenchGroupVersion)
	require.NoError(tb, err)

	srvOpts := server.DefaultOpts()
	srvOpts.SecureServing.ServerCert.CertDirectory = opts.certDir
	srvOpts.SecureServing.BindAddress = net.ParseIP("127.0.0.1")

	cfg := &server.Config{
		Name:                  "arkin-bench",
		Version:               "v0.1.0",
		HTTPListenPort:        pickFreePort(tb),
		HTTPSListenPort:       pickFreePort(tb),
		Scheme:                scheme,
		APIGroups:             []*apiserver.APIGroupInfo{groupInfo},
		OpenAPIConfig:         OpenAPIDefinitions,
		DefaultOptions:        srvOpts,
		DisableOpenAPIV2:      opts.disableOpenAPIV2,
		DisableDirectLoopback: opts.disableDirectLoopback,
		IgnoreStartFailure:    true,
	}

	srv, err := server.New(cfg)
	require.NoError(tb, err)

	ctx, cancel := context.WithCancel(context.Background())
	_ = srv.Handler(ctx)
	require.NotNil(tb, srv.Loopback, "server Loopback config must be initialized")

	// Disable client-side QPS throttling so benchmarks measure real server throughput.
	loopbackCfg := k8srest.CopyConfig(srv.Loopback)
	loopbackCfg.QPS = -1
	loopbackCfg.Burst = 0

	client, err := kclient.NewWithWatch(loopbackCfg, kclient.Options{
		Scheme: scheme,
		Mapper: NewRESTMapper(),
	})
	require.NoError(tb, err)

	h := &benchHarness{
		factory:    factory,
		server:     srv,
		scheme:     scheme,
		client:     client,
		metrics:    metrics,
		strategies: strats,
		cancel:     cancel,
		dbPath:     opts.dbPath,
	}
	return h
}

func TestProfile54KindsSmoke(t *testing.T) {
	kinds := AllKinds()
	require.Len(t, kinds, TotalKindCount)

	var clusterCount, namespacedCount int
	for _, kd := range kinds {
		if kd.ClusterScoped {
			clusterCount++
		} else {
			namespacedCount++
		}
	}
	require.Equal(t, ClusterKindCount, clusterCount)
	require.Equal(t, NamespacedKindCount, namespacedCount)

	h := startBenchServer(t, benchServerOptions{
		disableOpenAPIV2: true,
		factoryOpts:      []db.FactoryOption{db.WithDisableCompaction()},
	})
	defer h.Close()

	ctx := context.Background()

	// Exercise cluster-scoped CRUD + status update.
	cObj := &ClusterKind01{
		ObjectMeta: metav1.ObjectMeta{Name: "global-1"},
		Spec:       BenchSpec{WorkspaceUID: "ws-root", Category: "cluster", Payload: "hello-cluster"},
	}
	require.NoError(t, h.client.Create(ctx, cObj))
	var cGot ClusterKind01
	require.NoError(t, h.client.Get(ctx, kclient.ObjectKey{Name: "global-1"}, &cGot))
	require.Equal(t, "hello-cluster", cGot.Spec.Payload)
	cGot.Status = BenchStatus{Phase: "Ready", ObservedGeneration: cGot.Generation, Message: "ok"}
	require.NoError(t, h.client.Status().Update(ctx, &cGot))

	// Exercise namespaced CRUD + status update + list.
	nObj := &NamespacedKind01{
		ObjectMeta: metav1.ObjectMeta{Name: "item-1", Namespace: "default"},
		Spec:       BenchSpec{WorkspaceUID: "ws-1", Category: "alpha", Payload: "hello-ns"},
	}
	require.NoError(t, h.client.Create(ctx, nObj))
	var nList NamespacedKind01List
	require.NoError(t, h.client.List(ctx, &nList, kclient.InNamespace("default")))
	require.Equal(t, 1, meta.LenList(&nList))
	require.Equal(t, "hello-ns", nList.Items[0].Spec.Payload)

	// Confirm every one of the 54 Kinds is registered and listable over Direct Loopback.
	for i, kd := range kinds {
		list := kd.NewList()
		var opts []kclient.ListOption
		if !kd.ClusterScoped {
			opts = append(opts, kclient.InNamespace("default"))
		}
		require.NoErrorf(t, h.client.List(ctx, list, opts...), "kind %d (%s) list failed", i, kd.Kind)
	}
	_ = fmt.Sprintf("verified %d kinds", len(kinds))
}

func percentileDuration(samples []time.Duration, p float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sorted := slices.Clone(samples)
	slices.Sort(sorted)
	idx := int(float64(len(sorted)-1) * p)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// Gate 2.1: 54 Kinds all with active Watches idle -> 0 background SQLite DB queries.
func TestGate2_54KindsIdleWatchesZeroDBQueries(t *testing.T) {
	h := startBenchServer(t, benchServerOptions{
		disableOpenAPIV2: true,
		// Keep unified compactor active on a short cadence to prove idle tables
		// execute zero background compaction queries as well as zero watch polls.
		factoryOpts: []db.FactoryOption{db.WithCompactionInterval(250 * time.Millisecond)},
	})
	defer h.Close()

	watchCtx, cancelWatches := context.WithCancel(context.Background())
	defer cancelWatches()

	kinds := AllKinds()
	watchers := make([]watch.Interface, 0, len(kinds))
	for _, kd := range kinds {
		list := kd.NewList()
		var listOpts []kclient.ListOption
		if !kd.ClusterScoped {
			listOpts = append(listOpts, kclient.InNamespace("default"))
		}
		require.NoError(t, h.client.List(watchCtx, list, listOpts...))
		rv := list.GetResourceVersion()

		watchOpts := append([]kclient.ListOption{}, listOpts...)
		watchOpts = append(watchOpts, &kclient.ListOptions{
			Raw: &metav1.ListOptions{ResourceVersion: rv},
		})
		wi, err := h.client.Watch(watchCtx, kd.NewList(), watchOpts...)
		require.NoErrorf(t, err, "start watch on %s", kd.Kind)
		watchers = append(watchers, wi)
	}
	defer func() {
		cancelWatches()
		for _, wi := range watchers {
			wi.Stop()
		}
	}()

	// Wait briefly for all 54 Watch Streams to park on their in-memory ring buffers.
	time.Sleep(250 * time.Millisecond)

	beforeQueries := h.metrics.DBQueries.Load()
	beforeLists := h.metrics.OpCount("list")
	beforeMeta := h.metrics.OpCount("tablemeta")

	// Stay idle for 3 seconds (> kinm's old 2s fallback poll interval).
	const idleWindow = 3 * time.Second
	time.Sleep(idleWindow)

	deltaQueries := h.metrics.DBQueries.Load() - beforeQueries
	deltaLists := h.metrics.OpCount("list") - beforeLists
	deltaMeta := h.metrics.OpCount("tablemeta") - beforeMeta

	t.Logf("Gate 2 idle 54-Kind watches over %v: DBQueries delta=%d (list=%d, tablemeta=%d)",
		idleWindow, deltaQueries, deltaLists, deltaMeta)
	require.Equal(t, int64(0), deltaQueries, "54 active idle SQLite watches must execute 0 background DB queries")
	require.Equal(t, int64(0), deltaLists)
	require.Equal(t, int64(0), deltaMeta)

	// Confirm the watches are live by mutating NamespacedKind01 and observing Added.
	probe := &NamespacedKind01{
		ObjectMeta: metav1.ObjectMeta{Name: "idle-probe", Namespace: "default"},
		Spec:       BenchSpec{WorkspaceUID: "ws-probe", Category: "probe", Payload: "alive"},
	}
	require.NoError(t, h.client.Create(context.Background(), probe))

	// NamespacedKind01 sits at index ClusterKindCount (4).
	select {
	case ev, ok := <-watchers[ClusterKindCount].ResultChan():
		require.True(t, ok, "watch channel closed unexpectedly")
		require.Equal(t, watch.Added, ev.Type)
		require.Equal(t, "idle-probe", ev.Object.(*NamespacedKind01).Name)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for live event after 54-Kind idle period")
	}
}

// Gate 2.2: Single-process Watch event delivery P99 latency < 1ms.
func TestGate2_SingleProcessWatchLatencyP99Under1ms(t *testing.T) {
	h := startBenchServer(t, benchServerOptions{
		disableOpenAPIV2: true,
		factoryOpts:      []db.FactoryOption{db.WithDisableCompaction()},
	})
	defer h.Close()

	ctx := context.Background()

	// Seed target object.
	seed := &NamespacedKind01{
		ObjectMeta: metav1.ObjectMeta{Name: "latency-target", Namespace: "default"},
		Spec:       BenchSpec{WorkspaceUID: "ws-1", Category: "lat", Payload: "init"},
	}
	require.NoError(t, h.client.Create(ctx, seed))

	// Measure 1: storage-engine Watch delivery latency via public db.Strategy seam.
	strat := h.strategies["NamespacedKind01"]
	require.NotNil(t, strat)

	stratWatchCtx, cancelStratWatch := context.WithCancel(ctx)
	defer cancelStratWatch()
	stratCh, err := strat.Watch(stratWatchCtx, "default", storage.ListOptions{
		ResourceVersion: seed.ResourceVersion,
	})
	require.NoError(t, err)
	time.Sleep(30 * time.Millisecond)

	// Also open an end-to-end Direct Loopback Watch via kclient.WithWatch.
	apiWatchCtx, cancelAPIWatch := context.WithCancel(ctx)
	defer cancelAPIWatch()
	apiWi, err := h.client.Watch(apiWatchCtx, &NamespacedKind01List{},
		kclient.InNamespace("default"),
		&kclient.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: seed.ResourceVersion}},
	)
	require.NoError(t, err)
	defer apiWi.Stop()
	time.Sleep(30 * time.Millisecond)

	const (
		warmupSamples   = 10
		measuredSamples = 100
	)
	stratLatencies := make([]time.Duration, 0, measuredSamples)
	apiLatencies := make([]time.Duration, 0, measuredSamples)

	// Use persistent reader goroutines so per-sample latency measures Watch
	// delivery rather than goroutine-spawn or timer-allocation scheduling noise.
	stratRecv := make(chan time.Time, 1)
	apiRecv := make(chan time.Time, 1)
	go func() {
		for range stratCh {
			stratRecv <- time.Now()
		}
	}()
	go func() {
		for range apiWi.ResultChan() {
			apiRecv <- time.Now()
		}
	}()

	cur := seed.DeepCopyObject().(*NamespacedKind01)
	for i := range warmupSamples + measuredSamples {
		cur.Spec.Revision = int64(i + 1)
		cur.Spec.Payload = fmt.Sprintf("payload-%d", i)

		// Commit directly at the storage Strategy seam so commitTime captures the
		// exact moment the SQLite transaction commits, with zero writer-side HTTP
		// response delay hiding Watch delivery cost.
		updatedObj, err := strat.Update(ctx, cur)
		require.NoError(t, err)
		commitTime := time.Now()
		cur = updatedObj.(*NamespacedKind01)

		var tStrat, tAPI time.Time
		select {
		case tStrat = <-stratRecv:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for strategy watch event %d", i)
		}
		select {
		case tAPI = <-apiRecv:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for Direct Loopback watch event %d", i)
		}

		if i >= warmupSamples {
			dStrat := tStrat.Sub(commitTime)
			if dStrat < 0 {
				dStrat = 0
			}
			dAPI := tAPI.Sub(commitTime)
			if dAPI < 0 {
				dAPI = 0
			}
			stratLatencies = append(stratLatencies, dStrat)
			apiLatencies = append(apiLatencies, dAPI)
		}
	}

	stratP50 := percentileDuration(stratLatencies, 0.50)
	stratP99 := percentileDuration(stratLatencies, 0.99)
	apiP50 := percentileDuration(apiLatencies, 0.50)
	apiP99 := percentileDuration(apiLatencies, 0.99)

	t.Logf("Gate 2 single-process Watch latency (n=%d, race=%v): Strategy P50=%v P99=%v | DirectLoopback API P50=%v P99=%v",
		measuredSamples, raceDetectorEnabled, stratP50, stratP99, apiP50, apiP99)

	// Enforce the strict <1ms P99 Gate 2 SLA on uninstrumented builds (run in CI
	// by the non-race Gate 2 step); under -race (5-10x CPU overhead on 2-vCPU CI
	// runners), enforce bounded sanity thresholds so concurrency checks stay fast
	// and non-flaky without weakening the real SLA gate.
	if raceDetectorEnabled {
		require.Less(t, stratP50, time.Millisecond, "Strategy Watch P50 under -race must be < 1ms")
		require.Less(t, stratP99, 5*time.Millisecond, "Strategy Watch P99 under -race must be < 5ms")
		require.Less(t, apiP50, 2*time.Millisecond, "Direct Loopback Watch P50 under -race must be < 2ms")
		require.Less(t, apiP99, 15*time.Millisecond, "Direct Loopback Watch P99 under -race must be < 15ms")
	} else {
		require.Less(t, stratP99, time.Millisecond, "Strategy Watch event delivery P99 must be < 1ms")
		require.Less(t, apiP99, time.Millisecond, "Direct Loopback Watch event delivery P99 must be < 1ms")
	}
}

// Gate 2.3: 10 concurrent Watches on 1 table -> 0 extra DB queries after initial list (1x fanout).
func TestGate2_TenConcurrentWatchesSingleTableZeroExtraDBQueries(t *testing.T) {
	h := startBenchServer(t, benchServerOptions{
		disableOpenAPIV2: true,
		factoryOpts:      []db.FactoryOption{db.WithDisableCompaction()},
	})
	defer h.Close()

	ctx := context.Background()

	var initialList NamespacedKind02List
	require.NoError(t, h.client.List(ctx, &initialList, kclient.InNamespace("default")))
	startRV := initialList.ResourceVersion

	const (
		numWatches = 10
		numWrites  = 15
	)
	watchCtx, cancelWatches := context.WithCancel(ctx)
	defer cancelWatches()

	watchers := make([]watch.Interface, numWatches)
	for i := range numWatches {
		wi, err := h.client.Watch(watchCtx, &NamespacedKind02List{},
			kclient.InNamespace("default"),
			&kclient.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: startRV}},
		)
		require.NoError(t, err)
		watchers[i] = wi
	}
	defer func() {
		cancelWatches()
		for _, wi := range watchers {
			wi.Stop()
		}
	}()

	// Let all 10 watchers enter the watch ring wait state.
	time.Sleep(150 * time.Millisecond)

	var wg sync.WaitGroup
	receivedCounts := make([]atomic.Int64, numWatches)
	for i := range numWatches {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for range numWrites {
				select {
				case ev, ok := <-watchers[idx].ResultChan():
					if !ok {
						return
					}
					if ev.Type == watch.Added || ev.Type == watch.Modified || ev.Type == watch.Deleted {
						receivedCounts[idx].Add(1)
					}
				case <-time.After(5 * time.Second):
					return
				}
			}
		}(i)
	}

	listsBefore := h.metrics.OpCount("list")
	metaBefore := h.metrics.OpCount("tablemeta")
	fallbacksBefore := h.metrics.WatchDBFallbacks.Load()
	fanoutBefore := h.metrics.WatchFanoutEvents.Load()

	// Execute 15 writes (Create + Updates + Delete).
	obj := &NamespacedKind02{
		ObjectMeta: metav1.ObjectMeta{Name: "fanout-obj", Namespace: "default"},
		Spec:       BenchSpec{WorkspaceUID: "ws-fan", Category: "fanout", Payload: "v0"},
	}
	require.NoError(t, h.client.Create(ctx, obj))
	for i := 1; i < numWrites-1; i++ {
		obj.Spec.Revision = int64(i)
		obj.Spec.Payload = fmt.Sprintf("v%d", i)
		require.NoError(t, h.client.Update(ctx, obj))
	}
	require.NoError(t, h.client.Delete(ctx, obj))

	wg.Wait()
	time.Sleep(100 * time.Millisecond)

	listsDelta := h.metrics.OpCount("list") - listsBefore
	metaDelta := h.metrics.OpCount("tablemeta") - metaBefore
	fallbacksDelta := h.metrics.WatchDBFallbacks.Load() - fallbacksBefore
	fanoutDelta := h.metrics.WatchFanoutEvents.Load() - fanoutBefore

	for i := range numWatches {
		require.Equal(t, int64(numWrites), receivedCounts[i].Load(), "watcher %d must receive all %d events", i, numWrites)
	}

	t.Logf("Gate 2 10x concurrent watches (%d writes -> %d deliveries): listQueries=%d tablemeta=%d fallbacks=%d fanoutEvents=%d",
		numWrites, numWatches*numWrites, listsDelta, metaDelta, fallbacksDelta, fanoutDelta)

	require.Equal(t, int64(0), listsDelta, "10 concurrent watches must execute 0 extra list DB queries after initial list")
	require.Equal(t, int64(0), metaDelta, "10 concurrent watches must execute 0 extra tablemeta DB queries after initial list")
	require.Equal(t, int64(0), fallbacksDelta, "10 concurrent watches must experience 0 WatchDBFallbacks")
	require.GreaterOrEqual(t, fanoutDelta, int64(numWatches*numWrites), "Watch Ring Buffer must fan out all events in memory")
}

// Gate 4.1: Compaction strips historical created=1 value payloads, reducing
// stored payload bytes by >= 45% without violating UNIQUE(name, namespace, created).
func TestGate4_CompactionValueStrippingReducesHistoricalBytes(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "gate4-compact.db")
	dsn := "sqlite://" + dbPath
	scheme := NewScheme()

	const (
		numObjects  = 80
		payloadSize = 4096
	)
	payloadV1 := strings.Repeat("A", payloadSize)
	payloadV2 := strings.Repeat("B", payloadSize)
	payloadV3 := strings.Repeat("C", payloadSize)

	// Phase 1: Seed 80 objects and update once with compaction disabled to record
	// the exact 2-row-per-object baseline (created=1 + live row) that kinm retains forever.
	f1, err := db.NewFactory(scheme, dsn, db.WithDisableCompaction())
	require.NoError(t, err)

	s1, err := f1.NewDBStrategy(&NamespacedKind03{})
	require.NoError(t, err)

	objs := make([]*NamespacedKind03, numObjects)
	for i := range numObjects {
		created, err := s1.Create(ctx, &NamespacedKind03{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("compact-obj-%03d", i),
				Namespace: "default",
				UID:       ktypes.UID(fmt.Sprintf("uid-%03d", i)),
			},
			Spec: BenchSpec{
				WorkspaceUID: "ws-compact",
				Category:     "compact",
				Payload:      payloadV1,
				Revision:     1,
			},
		})
		require.NoError(t, err)

		upd := created.DeepCopyObject().(*NamespacedKind03)
		upd.Spec.Payload = payloadV2
		upd.Spec.Revision = 2
		updated, err := s1.Update(ctx, upd)
		require.NoError(t, err)
		objs[i] = updated.(*NamespacedKind03)
	}

	var beforeTotalBytes, beforeCreatedBytes int64
	require.NoError(t, f1.SQLDB.QueryRow(`SELECT COALESCE(SUM(LENGTH(value)), 0) FROM "namespacedkind03"`).Scan(&beforeTotalBytes))
	require.NoError(t, f1.SQLDB.QueryRow(`SELECT COALESCE(SUM(LENGTH(value)), 0) FROM "namespacedkind03" WHERE created = 1`).Scan(&beforeCreatedBytes))
	require.Greater(t, beforeCreatedBytes, int64(numObjects*payloadSize))
	f1.Close()

	// Phase 2: Reopen with unified Factory compactor active, perform a third
	// revision on every object, and wait for compaction to purge intermediate rows
	// and strip historical created=1 values.
	metrics := newOpCountingMetrics()
	f2, err := db.NewFactory(scheme, dsn,
		db.WithCompactionInterval(25*time.Millisecond),
		db.WithMetrics(metrics),
	)
	require.NoError(t, err)
	defer f2.Close()

	s2, err := f2.NewDBStrategy(&NamespacedKind03{})
	require.NoError(t, err)

	for i := range numObjects {
		upd := objs[i].DeepCopyObject().(*NamespacedKind03)
		upd.Spec.Payload = payloadV3
		upd.Spec.Revision = 3
		_, err := s2.Update(ctx, upd)
		require.NoError(t, err)
	}

	require.Eventually(t, func() bool {
		var createdBytes, rows int64
		if err := f2.SQLDB.QueryRow(`SELECT COALESCE(SUM(LENGTH(value)), 0) FROM "namespacedkind03" WHERE created = 1`).Scan(&createdBytes); err != nil {
			return false
		}
		if err := f2.SQLDB.QueryRow(`SELECT COUNT(*) FROM "namespacedkind03"`).Scan(&rows); err != nil {
			return false
		}
		return createdBytes == 0 && rows == int64(2*numObjects) && metrics.CompactionRevisionsPurged.Load() >= int64(numObjects)
	}, 5*time.Second, 25*time.Millisecond, "unified compactor must purge intermediate rows and strip historical created=1 row values")

	var afterTotalBytes, afterCreatedBytes, remainingRows int64
	require.NoError(t, f2.SQLDB.QueryRow(`SELECT COALESCE(SUM(LENGTH(value)), 0) FROM "namespacedkind03"`).Scan(&afterTotalBytes))
	require.NoError(t, f2.SQLDB.QueryRow(`SELECT COALESCE(SUM(LENGTH(value)), 0) FROM "namespacedkind03" WHERE created = 1`).Scan(&afterCreatedBytes))
	require.NoError(t, f2.SQLDB.QueryRow(`SELECT COUNT(*) FROM "namespacedkind03"`).Scan(&remainingRows))

	totalReductionPct := 100.0 * float64(beforeTotalBytes-afterTotalBytes) / float64(beforeTotalBytes)
	createdReductionPct := 100.0 * float64(beforeCreatedBytes-afterCreatedBytes) / float64(beforeCreatedBytes)

	t.Logf("Gate 4 compaction value-stripping (n=%d): total value bytes %d -> %d (%.1f%% reduction), created=1 value bytes %d -> %d (%.1f%% reduction), rows=%d, metrics purged=%d reclaimed=%dB",
		numObjects, beforeTotalBytes, afterTotalBytes, totalReductionPct,
		beforeCreatedBytes, afterCreatedBytes, createdReductionPct,
		remainingRows, metrics.CompactionRevisionsPurged.Load(), metrics.CompactionBytesReclaimed.Load())

	require.Equal(t, int64(0), afterCreatedBytes, "historical created=1 value bytes must be stripped to 0")
	require.GreaterOrEqual(t, createdReductionPct, 45.0, "historical created=1 value byte reduction must be >= 45%%")
	require.GreaterOrEqual(t, totalReductionPct, 45.0, "total stored value byte reduction vs 2-row baseline must be >= 45%%")
	require.GreaterOrEqual(t, metrics.CompactionRevisionsPurged.Load(), int64(numObjects))
	require.Greater(t, metrics.CompactionBytesReclaimed.Load(), int64(numObjects*payloadSize))

	// Every live object remains intact and readable at v3.
	for i := range numObjects {
		got, err := s2.Get(ctx, "default", fmt.Sprintf("compact-obj-%03d", i))
		require.NoError(t, err)
		require.Equal(t, payloadV3, got.(*NamespacedKind03).Spec.Payload)
	}

	// UNIQUE(name, namespace, created) still rejects duplicate Create after stripping.
	_, err = s2.Create(ctx, &NamespacedKind03{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "compact-obj-000",
			Namespace: "default",
			UID:       "uid-dup-000",
		},
	})
	require.True(t, apierrors.IsAlreadyExists(err), "UNIQUE(name, namespace, created) must stay enforced after value stripping")
}

// Gate 4.2: Measure and log 54-Kind cold start timing (with and without OpenAPI v2).
func TestGate4_54KindsColdStartTiming(t *testing.T) {
	measureColdStart := func(name string, disableOpenAPIV2 bool) time.Duration {
		t.Helper()
		start := time.Now()
		h := startBenchServer(t, benchServerOptions{
			disableOpenAPIV2: disableOpenAPIV2,
			factoryOpts:      []db.FactoryOption{db.WithDisableCompaction()},
		})
		defer h.Close()

		var list NamespacedKind01List
		require.NoError(t, h.client.List(context.Background(), &list, kclient.InNamespace("default")))
		elapsed := time.Since(start)
		t.Logf("Gate 4 54-Kind cold start (%s): %v", name, elapsed)
		return elapsed
	}

	dWithV2 := measureColdStart("OpenAPIV2Enabled", false)
	dWithoutV2 := measureColdStart("DisableOpenAPIV2", true)
	require.Greater(t, dWithV2, time.Duration(0))
	require.Greater(t, dWithoutV2, time.Duration(0))
}

// Gate 5.1: Goroutine leak check after CRUD churn + repeated 54-Kind Watch open/close cycles.
func TestGate5_GoroutineLeakCheckAfterChurnAndWatchCycles(t *testing.T) {
	h := startBenchServer(t, benchServerOptions{
		disableOpenAPIV2: true,
		factoryOpts: []db.FactoryOption{
			db.WithCompactionInterval(100 * time.Millisecond),
			db.WithReaderPoolSize(4),
		},
	})
	defer h.Close()

	ctx := context.Background()
	kinds := AllKinds()

	// Warm up client/server pools and reader pool before recording goroutine baseline.
	warmObj := &NamespacedKind01{
		ObjectMeta: metav1.ObjectMeta{Name: "warmup", Namespace: "default"},
		Spec:       BenchSpec{WorkspaceUID: "ws-warm", Category: "warm", Payload: "init"},
	}
	require.NoError(t, h.client.Create(ctx, warmObj))
	var warmList NamespacedKind01List
	require.NoError(t, h.client.List(ctx, &warmList, kclient.InNamespace("default")))
	require.NoError(t, h.client.Delete(ctx, warmObj))

	goruntime.GC()
	time.Sleep(150 * time.Millisecond)
	baseline := goruntime.NumGoroutine()
	peak := baseline

	const cycles = 3
	for cycle := range cycles {
		watchCtx, cancelWatches := context.WithCancel(ctx)
		watchers := make([]watch.Interface, 0, len(kinds))
		for _, kd := range kinds {
			var opts []kclient.ListOption
			if !kd.ClusterScoped {
				opts = append(opts, kclient.InNamespace("default"))
			}
			wi, err := h.client.Watch(watchCtx, kd.NewList(), opts...)
			require.NoErrorf(t, err, "cycle %d watch %s", cycle, kd.Kind)
			watchers = append(watchers, wi)
		}

		if g := goruntime.NumGoroutine(); g > peak {
			peak = g
		}

		// Exercise churn across both cluster-scoped and namespaced Kinds while watches are open.
		for idx := range 12 {
			kd := kinds[idx]
			obj := kd.NewObject()
			obj.SetName(fmt.Sprintf("churn-c%d-k%d", cycle, idx))
			if !kd.ClusterScoped {
				obj.SetNamespace("default")
			}
			spec := obj.GetBenchSpec()
			spec.WorkspaceUID = "ws-churn"
			spec.Category = "churn"
			spec.Payload = fmt.Sprintf("v1-c%d", cycle)

			require.NoError(t, h.client.Create(ctx, obj))
			spec.Revision = int64(cycle + 1)
			spec.Payload = fmt.Sprintf("v2-c%d", cycle)
			require.NoError(t, h.client.Update(ctx, obj))
			require.NoError(t, h.client.Delete(ctx, obj))

			// Drain at least one event from the corresponding watcher.
			select {
			case <-watchers[idx].ResultChan():
			case <-time.After(2 * time.Second):
				t.Fatalf("cycle %d: watcher for %s received no event", cycle, kd.Kind)
			}
		}

		cancelWatches()
		for _, wi := range watchers {
			wi.Stop()
		}
	}

	var after int
	require.Eventually(t, func() bool {
		goruntime.GC()
		after = goruntime.NumGoroutine()
		return after <= baseline+4
	}, 5*time.Second, 50*time.Millisecond, "goroutines leaked after %d cycles of 54-Kind watches + churn (baseline=%d, peak=%d, after=%d)",
		cycles, baseline, peak, after)

	t.Logf("Gate 5 goroutine leak check (%d x 54-Kind watch/churn cycles): baseline=%d peak=%d after=%d (delta=%+d)",
		cycles, baseline, peak, after, after-baseline)
}

// Gate 5.2: End-to-end concurrent -race verification across all 54 Kinds with
// Read Cache, Direct Loopback, WAL dual pool, and unified Compaction active.
func TestGate5_All54KindsConcurrentEndToEndRace(t *testing.T) {
	h := startBenchServer(t, benchServerOptions{
		disableOpenAPIV2: true,
		factoryOpts: []db.FactoryOption{
			db.WithReaderPoolSize(4),
			db.WithCompactionInterval(50 * time.Millisecond),
			db.WithReadCache(db.ReadCacheOptions{Enabled: true}),
		},
	})
	defer h.Close()

	ctx := context.Background()
	kinds := AllKinds()

	var (
		wg     sync.WaitGroup
		errMu  sync.Mutex
		errs   []error
		addErr = func(err error) {
			if err == nil {
				return
			}
			errMu.Lock()
			errs = append(errs, err)
			errMu.Unlock()
		}
	)

	// Run bounded concurrency across all 54 Kinds simultaneously.
	sem := make(chan struct{}, 18)
	for i, kd := range kinds {
		wg.Add(1)
		go func(idx int, desc KindDescriptor) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			wCtx, cancelW := context.WithCancel(ctx)
			defer cancelW()

			var listOpts []kclient.ListOption
			if !desc.ClusterScoped {
				listOpts = append(listOpts, kclient.InNamespace("ns-race"))
			}

			wi, err := h.client.Watch(wCtx, desc.NewList(), listOpts...)
			if err != nil {
				addErr(fmt.Errorf("%s watch: %w", desc.Kind, err))
				return
			}
			defer wi.Stop()

			name := fmt.Sprintf("race-obj-%02d", idx)
			obj := desc.NewObject()
			obj.SetName(name)
			if !desc.ClusterScoped {
				obj.SetNamespace("ns-race")
			}
			obj.GetBenchSpec().WorkspaceUID = fmt.Sprintf("ws-%02d", idx%5)
			obj.GetBenchSpec().Category = "race"
			obj.GetBenchSpec().Payload = "initial"

			if err := h.client.Create(ctx, obj); err != nil {
				addErr(fmt.Errorf("%s create: %w", desc.Kind, err))
				return
			}

			got := desc.NewObject()
			key := kclient.ObjectKey{Name: name}
			if !desc.ClusterScoped {
				key.Namespace = "ns-race"
			}
			if err := h.client.Get(ctx, key, got); err != nil {
				addErr(fmt.Errorf("%s get: %w", desc.Kind, err))
				return
			}

			list := desc.NewList()
			if err := h.client.List(ctx, list, listOpts...); err != nil {
				addErr(fmt.Errorf("%s list: %w", desc.Kind, err))
				return
			}
			if meta.LenList(list) != 1 {
				addErr(fmt.Errorf("%s list len=%d want 1", desc.Kind, meta.LenList(list)))
				return
			}

			got.GetBenchSpec().Payload = "updated"
			got.GetBenchSpec().Revision = 2
			if err := h.client.Update(ctx, got); err != nil {
				addErr(fmt.Errorf("%s update: %w", desc.Kind, err))
				return
			}

			got.GetBenchStatus().Phase = "Active"
			got.GetBenchStatus().Message = "verified"
			if err := h.client.Status().Update(ctx, got); err != nil {
				addErr(fmt.Errorf("%s status update: %w", desc.Kind, err))
				return
			}

			// Exercise cache invalidation mid-flight on a subset of Kinds.
			if idx%10 == 0 {
				h.factory.Invalidate(desc.Kind)
				if err := h.client.Get(ctx, key, desc.NewObject()); err != nil {
					addErr(fmt.Errorf("%s get after invalidate: %w", desc.Kind, err))
					return
				}
			}

			if err := h.client.Delete(ctx, got); err != nil {
				addErr(fmt.Errorf("%s delete: %w", desc.Kind, err))
				return
			}

			// Observe at least one live event from the watch stream.
			select {
			case ev, ok := <-wi.ResultChan():
				if !ok || ev.Type == watch.Error {
					addErr(fmt.Errorf("%s watch unexpected event: ok=%v type=%v", desc.Kind, ok, ev.Type))
				}
			case <-time.After(3 * time.Second):
				addErr(fmt.Errorf("%s watch timed out waiting for event", desc.Kind))
			}
		}(i, kd)
	}

	wg.Wait()
	require.Empty(t, errs, "concurrent 54-Kind end-to-end operations must succeed with 0 errors")
	t.Logf("Gate 5 concurrent 54-Kind -race check: all %d Kinds passed CRUD + Status + Watch + ReadCache + Compaction (cacheHits=%d, cacheMisses=%d)",
		len(kinds), h.metrics.ReadCacheHits.Load(), h.metrics.ReadCacheMisses.Load())
}

// seedSQLiteFixture populates a SQLite WAL database with count objects of
// NamespacedKind01 (and optional extra objects in another namespace) using the
// public db.Strategy.Create seam, then checkpoints WAL and closes the setup
// Factory so benchmark runs open the DB with 100% default arkin settings.
func seedSQLiteFixture(tb testing.TB, targetNS string, targetCount int, otherNS string, otherCount int) string {
	tb.Helper()
	dbPath := filepath.Join(tb.TempDir(), "seeded.db")
	scheme := NewScheme()

	f, err := db.NewFactory(scheme, "sqlite://"+dbPath, db.WithDisableCompaction(), db.WithDisableReaderPool())
	require.NoError(tb, err)

	// Speed up one-time fixture seeding; benchmark factories open dbPath with
	// completely unmodified default SQLite settings.
	_, _ = f.SQLDB.Exec("PRAGMA synchronous = NORMAL")

	strat, err := f.NewDBStrategy(&NamespacedKind01{})
	require.NoError(tb, err)

	ctx := context.Background()
	payload := strings.Repeat("x", 256)

	for i := range targetCount {
		_, err := strat.Create(ctx, &NamespacedKind01{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("obj-%05d", i),
				Namespace: targetNS,
				UID:       ktypes.UID(fmt.Sprintf("uid-t-%05d", i)),
			},
			Spec: BenchSpec{
				WorkspaceUID: fmt.Sprintf("ws-%02d", i%16),
				Category:     fmt.Sprintf("cat-%02d", i%8),
				Payload:      payload,
				Revision:     1,
			},
		})
		require.NoError(tb, err)
	}
	for i := range otherCount {
		_, err := strat.Create(ctx, &NamespacedKind01{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("other-%05d", i),
				Namespace: otherNS,
				UID:       ktypes.UID(fmt.Sprintf("uid-o-%05d", i)),
			},
			Spec: BenchSpec{
				WorkspaceUID: "ws-other",
				Category:     "other",
				Payload:      payload,
				Revision:     1,
			},
		})
		require.NoError(tb, err)
	}

	_, _ = f.SQLDB.Exec("PRAGMA wal_checkpoint(TRUNCATE)")
	f.Close()
	return dbPath
}

func reportLatencyPercentiles(b *testing.B, samples []time.Duration) {
	b.Helper()
	if len(samples) == 0 {
		return
	}
	p50 := percentileDuration(samples, 0.50)
	p99 := percentileDuration(samples, 0.99)
	b.ReportMetric(float64(p50.Nanoseconds())/1e3, "p50-us/op")
	b.ReportMetric(float64(p99.Nanoseconds())/1e3, "p99-us/op")
}

// BenchmarkGate3_Get10K compares 10,000-object single-Resource Get across:
//   - DefaultSQL_HTTPS (real loopback TCP/TLS, Read Cache OFF)
//   - DefaultSQL_DirectLoopback (Direct Loopback, Read Cache OFF)
//   - ReadCache_DirectLoopback (Direct Loopback, Read Cache ON)
func BenchmarkGate3_Get10K(b *testing.B) {
	const totalObjects = 10000
	dbPath := seedSQLiteFixture(b, "default", totalObjects, "", 0)

	cases := []struct {
		name                  string
		disableDirectLoopback bool
		enableReadCache       bool
	}{
		{
			name:                  "DefaultSQL_HTTPS",
			disableDirectLoopback: true,
			enableReadCache:       false,
		},
		{
			name:                  "DefaultSQL_DirectLoopback",
			disableDirectLoopback: false,
			enableReadCache:       false,
		},
		{
			name:                  "ReadCache_DirectLoopback",
			disableDirectLoopback: false,
			enableReadCache:       true,
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			fOpts := []db.FactoryOption{
				db.WithDisableCompaction(),
				db.WithReaderPoolSize(4),
			}
			if tc.enableReadCache {
				fOpts = append(fOpts, db.WithReadCache(db.ReadCacheOptions{Enabled: true}))
			}

			h := startBenchServer(b, benchServerOptions{
				dbPath:                dbPath,
				disableOpenAPIV2:      true,
				disableDirectLoopback: tc.disableDirectLoopback,
				factoryOpts:           fOpts,
			})
			defer h.Close()

			ctx := context.Background()
			// Warm up connection pool and Read Cache snapshot before measuring.
			var warm NamespacedKind01
			require.NoError(b, h.client.Get(ctx, kclient.ObjectKey{Namespace: "default", Name: "obj-00000"}, &warm))

			samples := make([]time.Duration, 0, b.N)
			b.ReportAllocs()
			b.ResetTimer()

			for i := range b.N {
				var got NamespacedKind01
				key := kclient.ObjectKey{
					Namespace: "default",
					Name:      fmt.Sprintf("obj-%05d", (i*997)%totalObjects),
				}
				t0 := time.Now()
				if err := h.client.Get(ctx, key, &got); err != nil {
					b.Fatalf("get %s failed: %v", key.Name, err)
				}
				samples = append(samples, time.Since(t0))
			}

			b.StopTimer()
			reportLatencyPercentiles(b, samples)
		})
	}

	// Also measure the direct storage engine Strategy seam (DefaultSQL vs ReadCache).
	for _, tc := range []struct {
		name            string
		enableReadCache bool
	}{
		{name: "Strategy_DefaultSQL", enableReadCache: false},
		{name: "Strategy_ReadCache", enableReadCache: true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			fOpts := []db.FactoryOption{
				db.WithDisableCompaction(),
				db.WithReaderPoolSize(4),
			}
			if tc.enableReadCache {
				fOpts = append(fOpts, db.WithReadCache(db.ReadCacheOptions{Enabled: true}))
			}
			f, err := db.NewFactory(NewScheme(), "sqlite://"+dbPath, fOpts...)
			require.NoError(b, err)
			defer f.Close()

			strat, err := f.NewDBStrategy(&NamespacedKind01{})
			require.NoError(b, err)

			ctx := context.Background()
			_, err = strat.Get(ctx, "default", "obj-00000")
			require.NoError(b, err)

			samples := make([]time.Duration, 0, b.N)
			b.ReportAllocs()
			b.ResetTimer()

			for i := range b.N {
				name := fmt.Sprintf("obj-%05d", (i*997)%totalObjects)
				t0 := time.Now()
				if _, err := strat.Get(ctx, "default", name); err != nil {
					b.Fatalf("strategy get %s failed: %v", name, err)
				}
				samples = append(samples, time.Since(t0))
			}

			b.StopTimer()
			reportLatencyPercentiles(b, samples)
		})
	}
}

// BenchmarkGate3_List1K compares 1,000-object namespaced List across:
//   - DefaultSQL_HTTPS (real loopback TCP/TLS, Read Cache OFF)
//   - DefaultSQL_DirectLoopback (Direct Loopback, Read Cache OFF)
//   - ReadCache_DirectLoopback (Direct Loopback, Read Cache ON)
func BenchmarkGate3_List1K(b *testing.B) {
	const (
		targetObjects = 1000
		otherObjects  = 500
	)
	dbPath := seedSQLiteFixture(b, "bench-target", targetObjects, "bench-other", otherObjects)

	cases := []struct {
		name                  string
		disableDirectLoopback bool
		enableReadCache       bool
	}{
		{
			name:                  "DefaultSQL_HTTPS",
			disableDirectLoopback: true,
			enableReadCache:       false,
		},
		{
			name:                  "DefaultSQL_DirectLoopback",
			disableDirectLoopback: false,
			enableReadCache:       false,
		},
		{
			name:                  "ReadCache_DirectLoopback",
			disableDirectLoopback: false,
			enableReadCache:       true,
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			fOpts := []db.FactoryOption{
				db.WithDisableCompaction(),
				db.WithReaderPoolSize(4),
			}
			if tc.enableReadCache {
				fOpts = append(fOpts, db.WithReadCache(db.ReadCacheOptions{Enabled: true}))
			}

			h := startBenchServer(b, benchServerOptions{
				dbPath:                dbPath,
				disableOpenAPIV2:      true,
				disableDirectLoopback: tc.disableDirectLoopback,
				factoryOpts:           fOpts,
			})
			defer h.Close()

			ctx := context.Background()
			// Warm up Read Cache snapshot and transport before timing.
			var warm NamespacedKind01List
			require.NoError(b, h.client.List(ctx, &warm, kclient.InNamespace("bench-target")))
			require.Len(b, warm.Items, targetObjects)

			samples := make([]time.Duration, 0, b.N)
			b.ReportAllocs()
			b.ResetTimer()

			for range b.N {
				var list NamespacedKind01List
				t0 := time.Now()
				if err := h.client.List(ctx, &list, kclient.InNamespace("bench-target")); err != nil {
					b.Fatalf("list failed: %v", err)
				}
				samples = append(samples, time.Since(t0))
				if len(list.Items) != targetObjects {
					b.Fatalf("expected %d items, got %d", targetObjects, len(list.Items))
				}
			}

			b.StopTimer()
			reportLatencyPercentiles(b, samples)
		})
	}

	// Also measure the direct storage engine Strategy seam (DefaultSQL vs ReadCache).
	for _, tc := range []struct {
		name            string
		enableReadCache bool
	}{
		{name: "Strategy_DefaultSQL", enableReadCache: false},
		{name: "Strategy_ReadCache", enableReadCache: true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			fOpts := []db.FactoryOption{
				db.WithDisableCompaction(),
				db.WithReaderPoolSize(4),
			}
			if tc.enableReadCache {
				fOpts = append(fOpts, db.WithReadCache(db.ReadCacheOptions{Enabled: true}))
			}
			f, err := db.NewFactory(NewScheme(), "sqlite://"+dbPath, fOpts...)
			require.NoError(b, err)
			defer f.Close()

			strat, err := f.NewDBStrategy(&NamespacedKind01{})
			require.NoError(b, err)

			ctx := context.Background()
			warm, err := strat.List(ctx, "bench-target", storage.ListOptions{})
			require.NoError(b, err)
			require.Equal(b, targetObjects, meta.LenList(warm))

			samples := make([]time.Duration, 0, b.N)
			b.ReportAllocs()
			b.ResetTimer()

			for range b.N {
				t0 := time.Now()
				list, err := strat.List(ctx, "bench-target", storage.ListOptions{})
				if err != nil {
					b.Fatalf("strategy list failed: %v", err)
				}
				samples = append(samples, time.Since(t0))
				if meta.LenList(list) != targetObjects {
					b.Fatalf("expected %d items, got %d", targetObjects, meta.LenList(list))
				}
			}

			b.StopTimer()
			reportLatencyPercentiles(b, samples)
		})
	}
}

// BenchmarkGate4_ColdStart54Kinds measures full 54-Kind cold start (SQLite WAL
// schema init + ECDSA cert + APIServer + first List) with and without OpenAPI v2.
func BenchmarkGate4_ColdStart54Kinds(b *testing.B) {
	cases := []struct {
		name             string
		disableOpenAPIV2 bool
	}{
		{name: "OpenAPIV2Enabled", disableOpenAPIV2: false},
		{name: "DisableOpenAPIV2", disableOpenAPIV2: true},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := range b.N {
				b.StopTimer()
				dbPath := filepath.Join(b.TempDir(), fmt.Sprintf("cold-%d.db", i))
				certDir := b.TempDir()
				b.StartTimer()

				h := startBenchServer(b, benchServerOptions{
					dbPath:           dbPath,
					certDir:          certDir,
					disableOpenAPIV2: tc.disableOpenAPIV2,
					factoryOpts:      []db.FactoryOption{db.WithDisableCompaction()},
				})
				var list NamespacedKind01List
				if err := h.client.List(context.Background(), &list, kclient.InNamespace("default")); err != nil {
					b.Fatalf("cold start first list failed: %v", err)
				}

				b.StopTimer()
				h.Close()
			}
		})
	}
}

// BenchmarkGate4_Mixed80Read20Write measures concurrent 80% Get / 20% Update
// throughput under SQLite WAL dual pool vs single pool and Read Cache.
func BenchmarkGate4_Mixed80Read20Write(b *testing.B) {
	const (
		readKeyCount = 200
		writeSlots   = 64
	)

	cases := []struct {
		name              string
		disableReaderPool bool
		enableReadCache   bool
	}{
		{
			name:              "SQLiteWAL_SinglePool_DefaultSQL",
			disableReaderPool: true,
			enableReadCache:   false,
		},
		{
			name:              "SQLiteWAL_DualPool_DefaultSQL",
			disableReaderPool: false,
			enableReadCache:   false,
		},
		{
			name:              "SQLiteWAL_DualPool_ReadCache",
			disableReaderPool: false,
			enableReadCache:   true,
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			fOpts := []db.FactoryOption{db.WithDisableCompaction()}
			if tc.disableReaderPool {
				fOpts = append(fOpts, db.WithDisableReaderPool())
			} else {
				fOpts = append(fOpts, db.WithReaderPoolSize(4))
			}
			if tc.enableReadCache {
				fOpts = append(fOpts, db.WithReadCache(db.ReadCacheOptions{Enabled: true}))
			}

			h := startBenchServer(b, benchServerOptions{
				disableOpenAPIV2: true,
				factoryOpts:      fOpts,
			})
			defer h.Close()

			ctx := context.Background()
			// Seed read objects and disjoint per-worker write objects.
			for i := range readKeyCount {
				require.NoError(b, h.client.Create(ctx, &NamespacedKind04{
					ObjectMeta: metav1.ObjectMeta{
						Name:      fmt.Sprintf("mix-r-%03d", i),
						Namespace: "default",
					},
					Spec: BenchSpec{
						WorkspaceUID: "ws-mix",
						Category:     "read",
						Payload:      "read-payload",
						Revision:     1,
					},
				}))
			}

			writeObjs := make([]*NamespacedKind04, writeSlots)
			slotMu := make([]sync.Mutex, writeSlots)
			for i := range writeSlots {
				obj := &NamespacedKind04{
					ObjectMeta: metav1.ObjectMeta{
						Name:      fmt.Sprintf("mix-w-%03d", i),
						Namespace: "default",
					},
					Spec: BenchSpec{
						WorkspaceUID: "ws-mix",
						Category:     "write",
						Payload:      "write-payload-0",
						Revision:     1,
					},
				}
				require.NoError(b, h.client.Create(ctx, obj))
				writeObjs[i] = obj
			}

			// Warm up Read Cache if enabled.
			var warm NamespacedKind04
			require.NoError(b, h.client.Get(ctx, kclient.ObjectKey{Namespace: "default", Name: "mix-r-000"}, &warm))

			var workerSeq atomic.Int64
			b.ReportAllocs()
			b.ResetTimer()

			b.RunParallel(func(pb *testing.PB) {
				slot := int((workerSeq.Add(1) - 1) % writeSlots)
				iter := 0
				for pb.Next() {
					if iter%5 == 0 {
						// 20% write path (Update on worker's slot object).
						slotMu[slot].Lock()
						obj := writeObjs[slot]
						obj.Spec.Revision++
						obj.Spec.Payload = fmt.Sprintf("w-%d-%d", slot, obj.Spec.Revision)
						err := h.client.Update(ctx, obj)
						slotMu[slot].Unlock()
						if err != nil {
							b.Fatalf("mixed update failed: %v", err)
						}
					} else {
						// 80% read path (Get across pre-seeded read keys).
						var got NamespacedKind04
						key := kclient.ObjectKey{
							Namespace: "default",
							Name:      fmt.Sprintf("mix-r-%03d", (slot*31+iter)%readKeyCount),
						}
						if err := h.client.Get(ctx, key, &got); err != nil {
							b.Fatalf("mixed get failed: %v", err)
						}
					}
					iter++
				}
			})
		})
	}
}
