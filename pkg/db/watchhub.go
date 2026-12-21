package db

import (
	"context"
	"iter"
	"strconv"
	"sync"
	"time"

	"github.com/archersmart/arkin/pkg/types"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/apiserver/pkg/storage"
)

// watchHubConfig wires the narrow callbacks that watchHub uses to interact with
// its owning tableEngine (or an in-process test double) without leaking ring,
// broadcast wakeup, or peer-sync invariants.
type watchHubConfig struct {
	tableName string
	capacity  int

	newObj            func() types.Object
	decodeRecord      func(record) (watch.Event, error)
	loadAfter         func(ctx context.Context, since int64) (tableMeta, []record, error)
	getTableMeta      func(ctx context.Context) (tableMeta, error)
	newFallbackLister func(ctx context.Context, namespace string, opts storage.ListOptions) (string, iter.Seq2[record, error], error)

	onPeerSyncInvalidate func()
	onPeerSyncApplied    func()
	onFanout             func(int64)
	onDBFallback         func()

	bookmarkInterval func() time.Duration
	pollDelay        func() time.Duration

	listener *Listener
}

// watchHub encapsulates a Resource table's Watch Stream fanout ring, wakeup
// broadcasts, single-flight peer sync, bookmark timers, and DB fallback loop.
type watchHub struct {
	cfg  watchHubConfig
	ring *watchRing

	broadcastLock sync.Mutex
	broadcast     chan struct{}

	syncMu     sync.Mutex
	unregister func()
	peerSyncCh chan struct{}
	peerCancel context.CancelFunc
	peerDone   chan struct{}
	stopOnce   sync.Once
}

func newWatchHub(cfg watchHubConfig) *watchHub {
	if cfg.bookmarkInterval == nil {
		cfg.bookmarkInterval = func() time.Duration { return watchBookmarkInterval }
	}
	if cfg.pollDelay == nil {
		cfg.pollDelay = func() time.Duration { return 0 }
	}

	h := &watchHub{
		cfg:       cfg,
		ring:      newWatchRing(cfg.capacity),
		broadcast: make(chan struct{}),
	}

	if cfg.listener != nil {
		peerCtx, peerCancel := context.WithCancel(context.Background())
		h.peerSyncCh = make(chan struct{}, 1)
		h.peerCancel = peerCancel
		h.peerDone = make(chan struct{})
		go h.runPeerSync(peerCtx)

		// A peer notification wakes a single per-table loader that populates the
		// ring buffer once and fans out to all local watches.
		h.unregister = cfg.listener.Register(cfg.tableName, h.TriggerPeerSync)
	}

	return h
}

// Publish records a locally committed Revision event and wakes all waiting watches.
func (h *watchHub) Publish(rev int64, namespace, name string, ev watch.Event) {
	if h == nil {
		return
	}
	h.ring.Push(ringEntry{
		rev:       rev,
		namespace: namespace,
		name:      name,
		event:     ev,
	})
	h.broadcastChange()
}

// ResetWatermark advances the ring watermark to rev and wakes waiting watches so
// lagged consumers immediately fall back to DB (and observe 410 Gone if purged).
func (h *watchHub) ResetWatermark(rev int64) {
	if h == nil {
		return
	}
	h.ring.Reset(rev)
	h.broadcastChange()
}

// TriggerPeerSync schedules a single-flight DB catch-up pass for peer commits.
func (h *watchHub) TriggerPeerSync() {
	if h == nil {
		return
	}
	if h.peerSyncCh == nil {
		h.broadcastChange()
		return
	}
	select {
	case h.peerSyncCh <- struct{}{}:
	default:
	}
}

// Close unregisters any peer listener and stops the peer-sync goroutine.
func (h *watchHub) Close() {
	if h == nil {
		return
	}
	h.stopOnce.Do(func() {
		if h.unregister != nil {
			h.unregister()
		}
		if h.peerCancel != nil {
			h.peerCancel()
			<-h.peerDone
		}
	})
}

// Subscribe seeds the ring with initialCursor and returns a buffered Watch
// Stream channel that drains initialLister and then streams subsequent changes.
func (h *watchHub) Subscribe(ctx context.Context, namespace string, opts storage.ListOptions, initialCursor int64, initialLister iter.Seq2[record, error]) <-chan watch.Event {
	h.ring.Seed(initialCursor)
	ch := make(chan watch.Event, watchChanBufferSize)
	go h.streamWatch(ctx, namespace, opts, initialCursor, initialLister, ch)
	return ch
}

func (h *watchHub) broadcastChange() {
	h.broadcastLock.Lock()
	close(h.broadcast)
	h.broadcast = make(chan struct{})
	h.broadcastLock.Unlock()
}

func (h *watchHub) waitChange() <-chan struct{} {
	h.broadcastLock.Lock()
	defer h.broadcastLock.Unlock()
	return h.broadcast
}

func (h *watchHub) runPeerSync(ctx context.Context) {
	defer close(h.peerDone)
	for {
		select {
		case <-ctx.Done():
			return
		case <-h.peerSyncCh:
			h.syncFromDB(ctx)
		}
	}
}

// syncFromDB executes a single per-table listafter load to pull peer-written
// revisions into the ring buffer, then wakes all local watchers.
func (h *watchHub) syncFromDB(ctx context.Context) {
	h.syncMu.Lock()
	defer h.syncMu.Unlock()

	if ctx.Err() != nil {
		return
	}

	since, initialized := h.ring.HeadRev()
	if !initialized || h.cfg.loadAfter == nil {
		h.broadcastChange()
		return
	}

	meta, records, err := h.cfg.loadAfter(ctx, since)
	if err != nil {
		if apierrors.IsResourceExpired(err) {
			h.notifyPeerInvalidate()
			if h.cfg.getTableMeta != nil {
				if latestMeta, metaErr := h.cfg.getTableMeta(ctx); metaErr == nil {
					h.ring.Reset(latestMeta.ListID)
				} else {
					h.ring.Reset(meta.ListID)
				}
			} else {
				h.ring.Reset(meta.ListID)
			}
		}
		h.broadcastChange()
		return
	}

	if len(records) == 0 {
		if meta.ListID > since {
			h.notifyPeerInvalidate()
			h.ring.PushSynced(since, nil, meta.ListID)
		}
		h.broadcastChange()
		return
	}

	entries := make([]ringEntry, 0, len(records))
	for _, rec := range records {
		ev, decErr := h.cfg.decodeRecord(rec)
		if decErr != nil {
			// Reset ring so watchers fall back to DB and observe the error directly.
			h.notifyPeerInvalidate()
			h.ring.Reset(meta.ListID)
			h.broadcastChange()
			return
		}
		entries = append(entries, ringEntry{
			rev:       rec.id,
			namespace: rec.namespace,
			name:      rec.name,
			event:     ev,
		})
	}

	h.notifyPeerInvalidate()
	h.ring.PushSynced(since, entries, meta.ListID)
	if h.cfg.onPeerSyncApplied != nil {
		h.cfg.onPeerSyncApplied()
	}
	h.broadcastChange()
}

func (h *watchHub) notifyPeerInvalidate() {
	if h.cfg.onPeerSyncInvalidate != nil {
		h.cfg.onPeerSyncInvalidate()
	}
}

func (h *watchHub) waitForWatchWakeup(ctx context.Context, ch chan<- watch.Event, cursor int64, changed <-chan struct{}, bookmarks <-chan time.Time) (ok bool, polled bool) {
	var pollC <-chan time.Time
	if delay := h.cfg.pollDelay(); delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		pollC = timer.C
	}

	select {
	case <-ctx.Done():
		return false, false
	case <-bookmarks:
		bookmarkObj := h.cfg.newObj()
		bookmarkObj.SetResourceVersion(strconv.FormatInt(cursor, 10))
		return sendWatchEvent(ctx, ch, watch.Event{
			Type:   watch.Bookmark,
			Object: bookmarkObj,
		}), false
	case <-changed:
		return true, false
	case <-pollC:
		return true, true
	}
}

func (h *watchHub) drainWatchLister(ctx context.Context, lister iter.Seq2[record, error], opts storage.ListOptions, ch chan<- watch.Event) bool {
	if lister == nil {
		return true
	}
	for rec, err := range lister {
		if err != nil {
			sendWatchEvent(ctx, ch, toWatchEventError(err))
			return false
		}
		event, err := h.cfg.decodeRecord(rec)
		if err != nil {
			sendWatchEvent(ctx, ch, toWatchEventError(err))
			return false
		}
		if ok, err := opts.Predicate.Matches(event.Object); err != nil {
			sendWatchEvent(ctx, ch, toWatchEventError(err))
			return false
		} else if ok {
			if !sendWatchEvent(ctx, ch, event) {
				return false
			}
		}
	}
	return true
}

func (h *watchHub) streamWatch(ctx context.Context, namespace string, opts storage.ListOptions, cursor int64, initialLister iter.Seq2[record, error], ch chan watch.Event) {
	defer close(ch)

	var bookmarks <-chan time.Time
	if opts.ProgressNotify || opts.Predicate.AllowWatchBookmarks {
		if iv := h.cfg.bookmarkInterval(); iv > 0 {
			ticker := time.NewTicker(iv)
			defer ticker.Stop()
			bookmarks = ticker.C
		}
	}

	if !h.drainWatchLister(ctx, initialLister, opts, ch) {
		return
	}

	forceDBSync := false
	for {
		if ctx.Err() != nil {
			return
		}

		// Capture wakeup channel before reading ring or DB so concurrent commits cannot be missed.
		changed := h.waitChange()

		if !forceDBSync {
			entries, headRev, ok := h.ring.ReadAfter(cursor)
			if ok {
				for _, entry := range entries {
					if namespace != "" && entry.namespace != namespace {
						continue
					}
					match, err := opts.Predicate.Matches(entry.event.Object)
					if err != nil {
						sendWatchEvent(ctx, ch, toWatchEventError(err))
						return
					}
					if !match {
						continue
					}
					ev := watch.Event{
						Type:   entry.event.Type,
						Object: entry.event.Object.DeepCopyObject(),
					}
					if !sendWatchEvent(ctx, ch, ev) {
						return
					}
					if h.cfg.onFanout != nil {
						h.cfg.onFanout(1)
					}
				}
				cursor = headRev
				if len(entries) > 0 {
					continue
				}
				okWake, polled := h.waitForWatchWakeup(ctx, ch, cursor, changed, bookmarks)
				if !okWake {
					return
				}
				if polled {
					h.syncFromDB(ctx)
				}
				continue
			}
		}
		forceDBSync = false

		if h.cfg.onDBFallback != nil {
			h.cfg.onDBFallback()
		}
		if h.cfg.newFallbackLister == nil {
			return
		}
		opts.ResourceVersion = strconv.FormatInt(cursor, 10)
		newResourceVersion, dbLister, err := h.cfg.newFallbackLister(ctx, namespace, opts)
		if err != nil {
			sendWatchEvent(ctx, ch, toWatchEventError(err))
			return
		}
		newCursor, err := strconv.ParseInt(newResourceVersion, 10, 64)
		if err != nil {
			sendWatchEvent(ctx, ch, toWatchEventError(err))
			return
		}

		if !h.drainWatchLister(ctx, dbLister, opts, ch) {
			return
		}

		if newCursor == cursor {
			okWake, polled := h.waitForWatchWakeup(ctx, ch, cursor, changed, bookmarks)
			if !okWake {
				return
			}
			if polled {
				forceDBSync = true
			}
		} else {
			cursor = newCursor
		}
	}
}
