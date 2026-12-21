package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/archersmart/arkin/pkg/apigroup"
	"github.com/archersmart/arkin/pkg/stores"
	"github.com/archersmart/arkin/pkg/strategy"
	"github.com/archersmart/arkin/pkg/types"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/registry/rest"
	apiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/apiserver/pkg/storage"
	k8srest "k8s.io/client-go/rest"
	openapicommon "k8s.io/kube-openapi/pkg/common"
	"k8s.io/kube-openapi/pkg/validation/spec"
	kclient "sigs.k8s.io/controller-runtime/pkg/client"
)

type loopbackWidget struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              loopbackWidgetSpec `json:"spec,omitempty"`
}

type loopbackWidgetSpec struct {
	Value string `json:"value,omitempty"`
}

func (w *loopbackWidget) DeepCopyObject() runtime.Object {
	cp := *w
	w.ObjectMeta.DeepCopyInto(&cp.ObjectMeta)
	return &cp
}

type loopbackWidgetList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []loopbackWidget `json:"items"`
}

func (l *loopbackWidgetList) DeepCopyObject() runtime.Object {
	cp := *l
	l.ListMeta.DeepCopyInto(&cp.ListMeta)
	if l.Items != nil {
		cp.Items = make([]loopbackWidget, len(l.Items))
		for i := range l.Items {
			cp.Items[i] = *l.Items[i].DeepCopyObject().(*loopbackWidget)
		}
	}
	return &cp
}

var loopbackWidgetGV = schema.GroupVersion{Group: "loopback.arkin.io", Version: "v1"}

func addLoopbackWidgetToScheme(s *runtime.Scheme) error {
	s.AddKnownTypes(loopbackWidgetGV, &loopbackWidget{}, &loopbackWidgetList{})
	metav1.AddToGroupVersion(s, loopbackWidgetGV)
	metav1.AddToGroupVersion(s, schema.GroupVersion{Version: "v1"})
	return nil
}

type memWidgetStrategy struct {
	scheme        *runtime.Scheme
	mu            sync.Mutex
	rv            int
	items         map[string]*loopbackWidget
	watchers      map[chan watch.Event]struct{}
	activeWatches atomic.Int32
}

func newMemWidgetStrategy(scheme *runtime.Scheme) *memWidgetStrategy {
	return &memWidgetStrategy{
		scheme:   scheme,
		items:    make(map[string]*loopbackWidget),
		watchers: make(map[chan watch.Event]struct{}),
	}
}

func (m *memWidgetStrategy) key(ns, name string) string { return ns + "/" + name }

func (m *memWidgetStrategy) broadcastLocked(ev watch.Event) {
	for ch := range m.watchers {
		select {
		case ch <- ev:
		default:
		}
	}
}

func (m *memWidgetStrategy) New() types.Object         { return &loopbackWidget{} }
func (m *memWidgetStrategy) NewList() types.ObjectList { return &loopbackWidgetList{} }
func (m *memWidgetStrategy) Destroy()                  {}
func (m *memWidgetStrategy) Scheme() *runtime.Scheme   { return m.scheme }

func (m *memWidgetStrategy) Create(_ context.Context, obj types.Object) (types.Object, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	w := obj.DeepCopyObject().(*loopbackWidget)
	k := m.key(w.Namespace, w.Name)
	if _, exists := m.items[k]; exists {
		return nil, apierrors.NewAlreadyExists(schema.GroupResource{Group: loopbackWidgetGV.Group, Resource: "loopbackwidgets"}, w.Name)
	}
	m.rv++
	w.ResourceVersion = strconv.Itoa(m.rv)
	m.items[k] = w
	m.broadcastLocked(watch.Event{Type: watch.Added, Object: w.DeepCopyObject()})
	return w.DeepCopyObject().(types.Object), nil
}

func (m *memWidgetStrategy) Get(_ context.Context, ns, name string) (types.Object, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	w, ok := m.items[m.key(ns, name)]
	if !ok {
		return nil, apierrors.NewNotFound(schema.GroupResource{Group: loopbackWidgetGV.Group, Resource: "loopbackwidgets"}, name)
	}
	return w.DeepCopyObject().(types.Object), nil
}

func (m *memWidgetStrategy) List(_ context.Context, ns string, _ storage.ListOptions) (types.ObjectList, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	list := &loopbackWidgetList{}
	list.ResourceVersion = strconv.Itoa(m.rv)
	for _, w := range m.items {
		if ns == "" || w.Namespace == ns {
			list.Items = append(list.Items, *w.DeepCopyObject().(*loopbackWidget))
		}
	}
	return list, nil
}

func (m *memWidgetStrategy) Update(_ context.Context, obj types.Object) (types.Object, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	w := obj.DeepCopyObject().(*loopbackWidget)
	k := m.key(w.Namespace, w.Name)
	if _, ok := m.items[k]; !ok {
		return nil, apierrors.NewNotFound(schema.GroupResource{Group: loopbackWidgetGV.Group, Resource: "loopbackwidgets"}, w.Name)
	}
	m.rv++
	w.ResourceVersion = strconv.Itoa(m.rv)
	m.items[k] = w
	m.broadcastLocked(watch.Event{Type: watch.Modified, Object: w.DeepCopyObject()})
	return w.DeepCopyObject().(types.Object), nil
}

func (m *memWidgetStrategy) UpdateStatus(ctx context.Context, obj types.Object) (types.Object, error) {
	return m.Update(ctx, obj)
}

func (m *memWidgetStrategy) Delete(_ context.Context, obj types.Object) (types.Object, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := m.key(obj.GetNamespace(), obj.GetName())
	existing, ok := m.items[k]
	if !ok {
		return nil, apierrors.NewNotFound(schema.GroupResource{Group: loopbackWidgetGV.Group, Resource: "loopbackwidgets"}, obj.GetName())
	}
	delete(m.items, k)
	m.rv++
	cp := existing.DeepCopyObject().(*loopbackWidget)
	cp.ResourceVersion = strconv.Itoa(m.rv)
	m.broadcastLocked(watch.Event{Type: watch.Deleted, Object: cp.DeepCopyObject()})
	return cp, nil
}

func (m *memWidgetStrategy) Watch(ctx context.Context, _ string, _ storage.ListOptions) (<-chan watch.Event, error) {
	src := make(chan watch.Event, 16)
	out := make(chan watch.Event, 16)

	m.mu.Lock()
	m.watchers[src] = struct{}{}
	m.mu.Unlock()

	m.activeWatches.Add(1)
	go func() {
		defer m.activeWatches.Add(-1)
		defer func() {
			m.mu.Lock()
			delete(m.watchers, src)
			m.mu.Unlock()
			close(out)
		}()
		for {
			select {
			case <-ctx.Done():
				return
			case ev := <-src:
				select {
				case out <- ev:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return out, nil
}

var _ strategy.CompleteStrategy = (*memWidgetStrategy)(nil)

func newLoopbackTestServer(t *testing.T, disableDirectLoopback bool) (*Server, *runtime.Scheme, *memWidgetStrategy) {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, addLoopbackWidgetToScheme(scheme))

	st := newMemWidgetStrategy(scheme)
	groupInfo, err := apigroup.ForStores(addLoopbackWidgetToScheme, map[string]rest.Storage{
		"loopbackwidgets": stores.NewComplete(scheme, st),
	}, loopbackWidgetGV)
	require.NoError(t, err)

	cfg := newTestServerConfig(t)
	cfg.Scheme = scheme
	cfg.DisableOpenAPIV2 = true
	cfg.DisableDirectLoopback = disableDirectLoopback
	cfg.APIGroups = []*apiserver.APIGroupInfo{groupInfo}
	cfg.OpenAPIConfig = func(ref openapicommon.ReferenceCallback) map[string]openapicommon.OpenAPIDefinition {
		defs := minimalOpenAPIDefs(ref)
		defs["github.com/archersmart/arkin/pkg/server.loopbackWidget"] = openapicommon.OpenAPIDefinition{
			Schema: spec.Schema{SchemaProps: spec.SchemaProps{Type: []string{"object"}}},
		}
		defs["github.com/archersmart/arkin/pkg/server.loopbackWidgetList"] = openapicommon.OpenAPIDefinition{
			Schema: spec.Schema{SchemaProps: spec.SchemaProps{Type: []string{"object"}}},
		}
		return defs
	}

	srv, err := New(cfg)
	require.NoError(t, err)
	return srv, scheme, st
}

func TestDirectLoopbackEnabledByDefaultCRUDWatchAndRealHTTPS(t *testing.T) {
	srv, scheme, st := newLoopbackTestServer(t, false)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	_ = srv.Handler(ctx)

	// 1. Loopback preserves Host, BearerToken, CAData, AND sets WrapTransport.
	require.NotNil(t, srv.Loopback)
	require.NotEmpty(t, srv.Loopback.Host)
	require.NotEmpty(t, srv.Loopback.BearerToken)
	require.NotEmpty(t, srv.Loopback.CAData)
	require.NotNil(t, srv.Loopback.WrapTransport, "Direct Loopback must be enabled by default via WrapTransport")

	// 2. Prove zero TCP dials occur when using Loopback (direct in-process dispatch).
	var dialCount atomic.Int64
	loopbackCopy := k8srest.CopyConfig(srv.Loopback)
	loopbackCopy.Dial = func(ctx context.Context, network, addr string) (net.Conn, error) {
		dialCount.Add(1)
		return nil, errors.New("TCP dial must not be used when Direct Loopback is enabled")
	}

	c, err := kclient.NewWithWatch(loopbackCopy, kclient.Options{Scheme: scheme})
	require.NoError(t, err)

	// 3. Unary CRUD over Direct Loopback.
	w := &loopbackWidget{
		ObjectMeta: metav1.ObjectMeta{Name: "alpha", Namespace: "default"},
		Spec:       loopbackWidgetSpec{Value: "v1"},
	}
	require.NoError(t, c.Create(ctx, w))
	require.NotEmpty(t, w.ResourceVersion)

	var got loopbackWidget
	require.NoError(t, c.Get(ctx, kclient.ObjectKey{Namespace: "default", Name: "alpha"}, &got))
	require.Equal(t, "v1", got.Spec.Value)

	var list loopbackWidgetList
	require.NoError(t, c.List(ctx, &list, kclient.InNamespace("default")))
	require.Len(t, list.Items, 1)

	got.Spec.Value = "v2"
	require.NoError(t, c.Update(ctx, &got))
	require.NoError(t, c.Get(ctx, kclient.ObjectKey{Namespace: "default", Name: "alpha"}, &got))
	require.Equal(t, "v2", got.Spec.Value)

	// 4. Streaming Watch + live events + cancel propagation (zero goroutine leaks).
	watchCtx, cancelWatch := context.WithCancel(ctx)
	wi, err := c.Watch(watchCtx, &loopbackWidgetList{}, kclient.InNamespace("default"))
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		return st.activeWatches.Load() == 1
	}, 2*time.Second, 10*time.Millisecond)

	// Trigger Added, Modified, Deleted while Watch is open.
	w2 := &loopbackWidget{
		ObjectMeta: metav1.ObjectMeta{Name: "beta", Namespace: "default"},
		Spec:       loopbackWidgetSpec{Value: "init"},
	}
	require.NoError(t, c.Create(ctx, w2))

	select {
	case ev, ok := <-wi.ResultChan():
		require.True(t, ok)
		require.Equal(t, watch.Added, ev.Type)
		require.Equal(t, "beta", ev.Object.(*loopbackWidget).Name)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Added watch event over Direct Loopback")
	}

	w2.Spec.Value = "updated"
	require.NoError(t, c.Update(ctx, w2))

	select {
	case ev, ok := <-wi.ResultChan():
		require.True(t, ok)
		require.Equal(t, watch.Modified, ev.Type)
		require.Equal(t, "updated", ev.Object.(*loopbackWidget).Spec.Value)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Modified watch event over Direct Loopback")
	}

	require.NoError(t, c.Delete(ctx, w2))

	select {
	case ev, ok := <-wi.ResultChan():
		require.True(t, ok)
		require.Equal(t, watch.Deleted, ev.Type)
		require.Equal(t, "beta", ev.Object.(*loopbackWidget).Name)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Deleted watch event over Direct Loopback")
	}

	// Cancel watch and verify server-side watch exits cleanly.
	cancelWatch()
	wi.Stop()
	require.Eventually(t, func() bool {
		return st.activeWatches.Load() == 0
	}, 3*time.Second, 10*time.Millisecond, "server-side watch must exit after client cancels Watch")

	require.NoError(t, c.Delete(ctx, &got))
	require.Zero(t, dialCount.Load(), "Direct Loopback must not dial TCP")

	// 5. Real HTTPS listener must still be reachable externally without WrapTransport.
	externalCfg := &k8srest.Config{
		Host:        srv.Loopback.Host,
		BearerToken: srv.Loopback.BearerToken,
		TLSClientConfig: k8srest.TLSClientConfig{
			CAData:     srv.Loopback.CAData,
			ServerName: srv.Loopback.ServerName,
		},
		ContentConfig: k8srest.ContentConfig{
			ContentType: runtime.ContentTypeJSON,
		},
	}
	extHTTP, err := k8srest.HTTPClientFor(externalCfg)
	require.NoError(t, err)
	resp, err := extHTTP.Get(externalCfg.Host + "/healthz")
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, "ok", string(body))
}

func TestDisableDirectLoopbackUsesRealTCPTLS(t *testing.T) {
	srv, scheme, _ := newLoopbackTestServer(t, true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	_ = srv.Handler(ctx)

	require.NotNil(t, srv.Loopback)
	require.Nil(t, srv.Loopback.WrapTransport, "DisableDirectLoopback: true must leave WrapTransport nil")

	var dialCount atomic.Int64
	loopbackCopy := k8srest.CopyConfig(srv.Loopback)
	var dialer net.Dialer
	loopbackCopy.Dial = func(ctx context.Context, network, addr string) (net.Conn, error) {
		dialCount.Add(1)
		return dialer.DialContext(ctx, network, addr)
	}

	c, err := kclient.NewWithWatch(loopbackCopy, kclient.Options{Scheme: scheme})
	require.NoError(t, err)

	var list loopbackWidgetList
	require.NoError(t, c.List(ctx, &list, kclient.InNamespace("default")))
	require.GreaterOrEqual(t, dialCount.Load(), int64(1), "DisableDirectLoopback: true must traverse real TCP/TLS")
}

func TestDirectLoopbackTransportCancellationAndUnconsumedBodyNoLeak(t *testing.T) {
	handlerExited := make(chan struct{}, 2)
	streamHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			handlerExited <- struct{}{}
		}()
		w.Header().Set("X-Query", r.URL.Query().Get("q"))
		w.WriteHeader(http.StatusOK)
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		// Keep writing chunks until client disconnects or cancels.
		for i := 0; ; i++ {
			if _, err := fmt.Fprintf(w, "chunk-%d\n", i); err != nil {
				return
			}
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			select {
			case <-r.Context().Done():
				return
			case <-time.After(5 * time.Millisecond):
			}
		}
	})

	rt := wrapDirectLoopback(streamHandler, nil)(http.DefaultTransport)

	t.Run("closing response body unblocks handler", func(t *testing.T) {
		req, err := http.NewRequest(http.MethodGet, "https://127.0.0.1:6443/stream?q=hello", nil)
		require.NoError(t, err)
		resp, err := rt.RoundTrip(req)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Equal(t, "hello", resp.Header.Get("X-Query"))

		// Close immediately without reading body; handler blocked on Write must exit.
		require.NoError(t, resp.Body.Close())

		select {
		case <-handlerExited:
		case <-time.After(2 * time.Second):
			t.Fatal("handler leaked when response body was closed without draining")
		}
	})

	t.Run("cancelling request context unblocks blocked writer", func(t *testing.T) {
		reqCtx, cancel := context.WithCancel(context.Background())
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, "https://127.0.0.1:6443/stream?q=cancel", nil)
		require.NoError(t, err)
		resp, err := rt.RoundTrip(req)
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()

		// Let handler block inside Write, then cancel context without reading.
		time.Sleep(20 * time.Millisecond)
		cancel()

		select {
		case <-handlerExited:
		case <-time.After(2 * time.Second):
			t.Fatal("handler leaked when request context was cancelled while blocked in Write")
		}
	})
}

func TestDirectLoopbackIsolatesCallerContextValues(t *testing.T) {
	type callerCtxKey struct{}

	var sawValue any
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawValue = r.Context().Value(callerCtxKey{})
		w.WriteHeader(http.StatusOK)
	})

	rt := wrapDirectLoopback(handler, nil)(http.DefaultTransport)
	ctx := context.WithValue(context.Background(), callerCtxKey{}, "secret-admission-lock")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://127.0.0.1:6443/check", nil)
	require.NoError(t, err)

	resp, err := rt.RoundTrip(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Nil(t, sawValue, "Direct Loopback must not leak caller context values across the HTTP boundary")
}
