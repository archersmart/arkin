package server

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"k8s.io/client-go/transport"
)

func wrapDirectLoopback(handler http.Handler, prev transport.WrapperFunc) transport.WrapperFunc {
	return func(rt http.RoundTripper) http.RoundTripper {
		fallback := rt
		if prev != nil {
			fallback = prev(rt)
		}
		return &directLoopbackTransport{
			handler:  handler,
			fallback: fallback,
		}
	}
}

// directLoopbackTransport implements http.RoundTripper by dispatching requests
// directly to the embedded apiserver http.Handler in-process, skipping TCP and
// TLS overhead while preserving streaming Watch semantics via io.Pipe.
type directLoopbackTransport struct {
	handler  http.Handler
	fallback http.RoundTripper
}

func (t *directLoopbackTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if isUpgradeRequest(req) && t.fallback != nil {
		return t.fallback.RoundTrip(req)
	}
	if err := req.Context().Err(); err != nil {
		return nil, err
	}

	// Isolate server handler context values from caller context values to match
	// real HTTP boundary semantics, while propagating cancellation and deadlines.
	handlerCtx, cancelHandler := context.WithCancel(context.Background())
	stopClientCancel := context.AfterFunc(req.Context(), cancelHandler)
	serverReq := prepareLoopbackRequest(req, handlerCtx)

	pr, pw := io.Pipe()
	// Ensure cancelling the request context immediately unblocks any handler
	// currently blocked in pw.Write waiting on a slow or abandoned reader.
	stopAfter := context.AfterFunc(handlerCtx, func() {
		_ = pw.CloseWithError(handlerCtx.Err())
	})
	cleanup := func() {
		stopClientCancel()
		stopAfter()
	}

	rw := newPipeResponseWriter(handlerCtx, pw)

	go func() {
		defer func() {
			cleanup()
			if r := recover(); r != nil {
				rw.abort(fmt.Errorf("panic in direct loopback handler: %v", r))
				return
			}
			rw.finish()
		}()
		defer func() {
			_ = serverReq.Body.Close()
		}()
		t.handler.ServeHTTP(rw, serverReq)
	}()

	select {
	case <-rw.headerReady:
		if rw.abortErr != nil {
			cleanup()
			cancelHandler()
			_ = pr.Close()
			return nil, rw.abortErr
		}
		resp := &http.Response{
			StatusCode:    rw.statusCode,
			Status:        fmt.Sprintf("%d %s", rw.statusCode, http.StatusText(rw.statusCode)),
			Proto:         "HTTP/1.1",
			ProtoMajor:    1,
			ProtoMinor:    1,
			Header:        rw.respHeader,
			Body:          &loopbackResponseBody{pr: pr, cleanup: cleanup, cancel: cancelHandler},
			ContentLength: parseContentLength(rw.respHeader),
			Request:       req,
		}
		return resp, nil
	case <-req.Context().Done():
		cleanup()
		cancelHandler()
		_ = pr.CloseWithError(req.Context().Err())
		return nil, req.Context().Err()
	}
}

func isUpgradeRequest(req *http.Request) bool {
	if req.Header.Get("Upgrade") != "" {
		return true
	}
	for _, v := range req.Header.Values("Connection") {
		for _, token := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(token), "upgrade") {
				return true
			}
		}
	}
	return false
}

func prepareLoopbackRequest(req *http.Request, ctx context.Context) *http.Request {
	serverReq := req.Clone(ctx)
	serverReq.RequestURI = req.URL.RequestURI()
	serverReq.RemoteAddr = "127.0.0.1:0"
	serverReq.Proto = "HTTP/1.1"
	serverReq.ProtoMajor = 1
	serverReq.ProtoMinor = 1
	if serverReq.Host == "" {
		serverReq.Host = serverReq.URL.Host
	}
	if serverReq.Body == nil {
		serverReq.Body = http.NoBody
	}
	return serverReq
}

func parseContentLength(h http.Header) int64 {
	raw := h.Get("Content-Length")
	if raw == "" {
		return -1
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n < 0 {
		return -1
	}
	return n
}

var (
	_ http.ResponseWriter = (*pipeResponseWriter)(nil)
	_ http.Flusher        = (*pipeResponseWriter)(nil)
	//nolint:staticcheck // SA1019: k8s responsewriter.WrapForHTTP1Or2 requires CloseNotifier to preserve Flusher.
	_ http.CloseNotifier = (*pipeResponseWriter)(nil)
)

type pipeResponseWriter struct {
	mu          sync.Mutex
	ctx         context.Context
	header      http.Header
	committed   bool
	statusCode  int
	respHeader  http.Header
	abortErr    error
	headerReady chan struct{}
	pw          *io.PipeWriter

	closeNotifyOnce sync.Once
	closeNotifyCh   chan bool
	stopCloseNotify func() bool
}

func newPipeResponseWriter(ctx context.Context, pw *io.PipeWriter) *pipeResponseWriter {
	return &pipeResponseWriter{
		ctx:         ctx,
		header:      make(http.Header),
		headerReady: make(chan struct{}),
		pw:          pw,
	}
}

// CloseNotify implements http.CloseNotifier so Kubernetes apiserver's
// responsewriter.WrapForHTTP1Or2 preserves http.Flusher for streaming Watch responses.
func (w *pipeResponseWriter) CloseNotify() <-chan bool {
	w.closeNotifyOnce.Do(func() {
		ch := make(chan bool, 1)
		stop := context.AfterFunc(w.ctx, func() {
			select {
			case ch <- true:
			default:
			}
		})
		w.mu.Lock()
		w.closeNotifyCh = ch
		w.stopCloseNotify = stop
		w.mu.Unlock()
	})
	return w.closeNotifyCh
}

func (w *pipeResponseWriter) Header() http.Header {
	return w.header
}

func (w *pipeResponseWriter) commitLocked(code int) {
	if w.committed {
		return
	}
	w.committed = true
	if code == 0 {
		code = http.StatusOK
	}
	w.statusCode = code
	w.respHeader = w.header.Clone()
	close(w.headerReady)
}

func (w *pipeResponseWriter) WriteHeader(code int) {
	if code >= 100 && code <= 199 && code != http.StatusSwitchingProtocols {
		return
	}
	w.mu.Lock()
	w.commitLocked(code)
	w.mu.Unlock()
}

func (w *pipeResponseWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	w.commitLocked(http.StatusOK)
	w.mu.Unlock()
	return w.pw.Write(p)
}

func (w *pipeResponseWriter) Flush() {
	w.mu.Lock()
	w.commitLocked(http.StatusOK)
	w.mu.Unlock()
}

func (w *pipeResponseWriter) finish() {
	w.mu.Lock()
	w.commitLocked(http.StatusOK)
	stop := w.stopCloseNotify
	w.stopCloseNotify = nil
	w.mu.Unlock()
	if stop != nil {
		stop()
	}
	_ = w.pw.Close()
}

func (w *pipeResponseWriter) abort(err error) {
	w.mu.Lock()
	if !w.committed {
		w.abortErr = err
		w.committed = true
		close(w.headerReady)
	}
	stop := w.stopCloseNotify
	w.stopCloseNotify = nil
	w.mu.Unlock()
	if stop != nil {
		stop()
	}
	_ = w.pw.CloseWithError(err)
}

type loopbackResponseBody struct {
	pr        *io.PipeReader
	cleanup   func()
	cancel    context.CancelFunc
	closeOnce sync.Once
}

func (b *loopbackResponseBody) Read(p []byte) (int, error) {
	return b.pr.Read(p)
}

func (b *loopbackResponseBody) Close() error {
	var err error
	b.closeOnce.Do(func() {
		b.cleanup()
		b.cancel()
		err = b.pr.Close()
	})
	return err
}
