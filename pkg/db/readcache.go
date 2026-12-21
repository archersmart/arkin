package db

import (
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/archersmart/arkin/pkg/types"
)

// ReadCacheOptions configures the opt-in per-Kind write-through Read Cache (ADR-0002).
// Read Cache is OFF by default to guarantee 100% safety for external direct-SQL writes.
type ReadCacheOptions struct {
	// Enabled turns on the opt-in Read Cache. Defaults to false.
	Enabled bool
	// IncludeKinds restricts caching to the listed Kind or table names
	// (case-insensitive). Empty means all Kinds except ExcludeKinds.
	IncludeKinds []string
	// ExcludeKinds disables caching for the listed Kind or table names
	// (case-insensitive). ExcludeKinds takes precedence over IncludeKinds.
	ExcludeKinds []string
	// MaxEntriesPerKind bounds the maximum number of live Resource entries
	// retained in memory per Kind. 0 means unlimited.
	MaxEntriesPerKind int
}

func normalizeKindName(s string) string {
	return strings.ToLower(strings.TrimSpace(s))
}

func (o ReadCacheOptions) enabledFor(tableName, gvkKind string) bool {
	if !o.Enabled {
		return false
	}
	normTable := normalizeKindName(tableName)
	normKind := normalizeKindName(gvkKind)

	for _, ex := range o.ExcludeKinds {
		n := normalizeKindName(ex)
		if n != "" && (n == normTable || n == normKind) {
			return false
		}
	}

	if len(o.IncludeKinds) == 0 {
		return true
	}
	for _, inc := range o.IncludeKinds {
		n := normalizeKindName(inc)
		if n != "" && (n == normTable || n == normKind) {
			return true
		}
	}
	return false
}

type cacheKey struct {
	namespace string
	name      string
}

type cacheEntry struct {
	rev       int64
	namespace string
	name      string
	obj       types.Object
}

// readCache is a per-table write-through current-state cache shared across all
// Strategy handles referencing the same tableState.
type readCache struct {
	mu          sync.RWMutex
	gen         atomic.Uint64
	loaded      bool
	complete    bool
	maxEntries  int
	latestRev   int64
	entries     map[cacheKey]cacheEntry
	byNamespace map[string]map[string]cacheEntry
}

func newReadCache(maxEntries int) *readCache {
	if maxEntries < 0 {
		maxEntries = 0
	}
	return &readCache{
		maxEntries:  maxEntries,
		entries:     make(map[cacheKey]cacheEntry),
		byNamespace: make(map[string]map[string]cacheEntry),
	}
}

func (c *readCache) isLoaded() bool {
	c.mu.RLock()
	loaded := c.loaded
	c.mu.RUnlock()
	return loaded
}

// Len returns the number of Resource objects currently held in the cache.
func (c *readCache) Len() int {
	c.mu.RLock()
	n := len(c.entries)
	c.mu.RUnlock()
	return n
}

// Invalidate clears all cached entries and advances the cache generation so any
// concurrent in-flight warm load or bounded miss cannot repopulate stale data.
func (c *readCache) Invalidate() {
	c.mu.Lock()
	c.gen.Add(1)
	c.loaded = false
	c.complete = false
	c.latestRev = 0
	clear(c.entries)
	clear(c.byNamespace)
	c.mu.Unlock()
}

// LoadCurrentState populates the cache from a full DB current-state view if no
// concurrent Invalidate advanced the generation since expectedGen was sampled.
func (c *readCache) LoadCurrentState(expectedGen uint64, latestRev int64, resources []cacheEntry) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.gen.Load() != expectedGen {
		return false
	}

	clear(c.entries)
	clear(c.byNamespace)
	c.latestRev = latestRev

	complete := c.maxEntries == 0 || len(resources) <= c.maxEntries
	limit := len(resources)
	if !complete {
		// Retain the newest MaxEntriesPerKind entries by Revision Number.
		limit = c.maxEntries
	}

	start := len(resources) - limit
	for i := start; i < len(resources); i++ {
		res := resources[i]
		c.putLocked(res)
	}

	c.loaded = true
	c.complete = complete
	return true
}

// ApplyWrite updates the cache immediately after a Create/Update/UpdateStatus
// DB commit so callers observe strict Read-Your-Own-Writes.
func (c *readCache) ApplyWrite(rev int64, obj types.Object) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.gen.Add(1)
	if !c.loaded {
		return
	}
	if rev > c.latestRev {
		c.latestRev = rev
	}

	entry := cacheEntry{
		rev:       rev,
		namespace: obj.GetNamespace(),
		name:      obj.GetName(),
		obj:       obj.DeepCopyObject().(types.Object),
	}

	key := cacheKey{namespace: entry.namespace, name: entry.name}
	if existing, exists := c.entries[key]; exists && existing.rev > rev {
		return
	} else if !exists && c.maxEntries > 0 && len(c.entries) >= c.maxEntries {
		c.evictOneLocked()
		c.complete = false
	}
	c.putLocked(entry)
}

// ApplyDelete removes a deleted Resource from the cache immediately after DB commit.
func (c *readCache) ApplyDelete(rev int64, namespace, name string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.gen.Add(1)
	if !c.loaded {
		return
	}
	if rev > c.latestRev {
		c.latestRev = rev
	}
	c.deleteLocked(cacheKey{namespace: namespace, name: name})
}

// PutBounded inserts an object fetched from DB after a miss when the cache is
// operating in bounded (non-complete) mode under MaxEntriesPerKind.
// It rejects the write if any concurrent Update/Delete/Invalidate advanced gen
// since expectedGen was captured before the DB read, or if a newer Revision is
// already cached for this Resource.
func (c *readCache) PutBounded(expectedGen uint64, rev int64, obj types.Object) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.loaded || c.complete || c.maxEntries <= 0 {
		return
	}
	if c.gen.Load() != expectedGen {
		return
	}

	key := cacheKey{namespace: obj.GetNamespace(), name: obj.GetName()}
	if existing, exists := c.entries[key]; exists && existing.rev >= rev {
		return
	}

	if rev > c.latestRev {
		c.latestRev = rev
	}

	entry := cacheEntry{
		rev:       rev,
		namespace: obj.GetNamespace(),
		name:      obj.GetName(),
		obj:       obj.DeepCopyObject().(types.Object),
	}
	if _, exists := c.entries[key]; !exists && len(c.entries) >= c.maxEntries {
		c.evictOneLocked()
	}
	c.putLocked(entry)
}

// Get returns a cached Resource (caller must DeepCopy before returning to user).
// authoritative is true when the cache holds the complete live set (so a miss
// guarantees the object does not exist in DB).
func (c *readCache) Get(namespace, name string, clusterScoped bool) (types.Object, bool, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if !c.loaded {
		return nil, false, false
	}

	if entry, ok := c.entries[cacheKey{namespace: namespace, name: name}]; ok {
		return entry.obj, true, c.complete
	}

	// Preserve cross-namespace lookup when callers pass empty namespace on a
	// namespaced table, matching db.get + GetByNameSQL() (highest Revision Number).
	if namespace == "" && !clusterScoped {
		var best *cacheEntry
		for _, bucket := range c.byNamespace {
			if entry, ok := bucket[name]; ok {
				if best == nil || entry.rev > best.rev {
					e := entry
					best = &e
				}
			}
		}
		if best != nil {
			return best.obj, true, c.complete
		}
	}

	return nil, false, c.complete
}

// ListCurrentState returns live cached entries matching namespace (and optional
// metadata.name filter) with rev > contAfter, sorted by Revision Number ASC.
// ok is false when the cache cannot authoritatively serve the requested view.
func (c *readCache) ListCurrentState(namespace string, nameFilter *string, contRev, contAfter int64) ([]cacheEntry, int64, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if !c.loaded || !c.complete {
		return nil, 0, false
	}
	if contRev > 0 && c.latestRev != contRev {
		// Cache has advanced past the continuation snapshot revision; bypass to DB
		// for exact point-in-time pagination semantics and 410 Gone checks.
		return nil, c.latestRev, false
	}

	var out []cacheEntry
	if nameFilter != nil {
		targetName := *nameFilter
		if namespace != "" {
			if entry, ok := c.entries[cacheKey{namespace: namespace, name: targetName}]; ok && entry.rev > contAfter {
				out = append(out, entry)
			}
		} else {
			for _, bucket := range c.byNamespace {
				if entry, ok := bucket[targetName]; ok && entry.rev > contAfter {
					out = append(out, entry)
				}
			}
		}
	} else if namespace != "" {
		bucket := c.byNamespace[namespace]
		out = make([]cacheEntry, 0, len(bucket))
		for _, entry := range bucket {
			if entry.rev > contAfter {
				out = append(out, entry)
			}
		}
	} else {
		out = make([]cacheEntry, 0, len(c.entries))
		for _, entry := range c.entries {
			if entry.rev > contAfter {
				out = append(out, entry)
			}
		}
	}

	if len(out) > 1 {
		sort.Slice(out, func(i, j int) bool {
			return out[i].rev < out[j].rev
		})
	}
	return out, c.latestRev, true
}

func (c *readCache) putLocked(entry cacheEntry) {
	key := cacheKey{namespace: entry.namespace, name: entry.name}
	c.entries[key] = entry
	bucket := c.byNamespace[entry.namespace]
	if bucket == nil {
		bucket = make(map[string]cacheEntry)
		c.byNamespace[entry.namespace] = bucket
	}
	bucket[entry.name] = entry
}

func (c *readCache) deleteLocked(key cacheKey) {
	delete(c.entries, key)
	if bucket := c.byNamespace[key.namespace]; bucket != nil {
		delete(bucket, key.name)
		if len(bucket) == 0 {
			delete(c.byNamespace, key.namespace)
		}
	}
}

func (c *readCache) evictOneLocked() {
	var (
		victimKey cacheKey
		victimRev int64
		hasVictim bool
	)
	for k, e := range c.entries {
		if !hasVictim || e.rev < victimRev {
			victimKey = k
			victimRev = e.rev
			hasVictim = true
		}
	}
	if hasVictim {
		c.deleteLocked(victimKey)
	}
}

func cloneReadCacheOptions(opts ReadCacheOptions) ReadCacheOptions {
	return ReadCacheOptions{
		Enabled:           opts.Enabled,
		IncludeKinds:      slices.Clone(opts.IncludeKinds),
		ExcludeKinds:      slices.Clone(opts.ExcludeKinds),
		MaxEntriesPerKind: opts.MaxEntriesPerKind,
	}
}
