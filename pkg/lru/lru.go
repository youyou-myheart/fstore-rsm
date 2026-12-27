package lru

import (
	"container/list"
	"sync"
	"sync/atomic"
)

// Stats reports cache hit/miss and occupancy telemetry.
type Stats struct {
	Items     int    `json:"items"`
	Bytes     int64  `json:"bytes"`
	Hits      uint64 `json:"hits"`
	Misses    uint64 `json:"misses"`
	Evictions uint64 `json:"evictions"`
}

type entry[K comparable, V any] struct {
	key   K
	value V
	size  int64
}

// Cache is a concurrency-safe O(1) LRU cache supporting both max item count
// and optional max byte budget eviction.
type Cache[K comparable, V any] struct {
	mu       sync.Mutex
	maxItems int
	maxBytes int64
	curBytes int64
	ll       *list.List
	items    map[K]*list.Element

	hits      atomic.Uint64
	misses    atomic.Uint64
	evictions atomic.Uint64
}

// New creates a new LRU cache. Pass maxBytes <= 0 to bound only by maxItems.
func New[K comparable, V any](maxItems int, maxBytes int64) *Cache[K, V] {
	if maxItems <= 0 {
		maxItems = 256
	}
	return &Cache[K, V]{
		maxItems: maxItems,
		maxBytes: maxBytes,
		ll:       list.New(),
		items:    make(map[K]*list.Element, maxItems),
	}
}

func (c *Cache[K, V]) Get(key K) (V, bool) {
	c.mu.Lock()
	el, ok := c.items[key]
	if !ok {
		c.mu.Unlock()
		c.misses.Add(1)
		var zero V
		return zero, false
	}
	c.ll.MoveToFront(el)
	val := el.Value.(*entry[K, V]).value
	c.mu.Unlock()
	c.hits.Add(1)
	return val, true
}

func (c *Cache[K, V]) Put(key K, value V, sizeBytes int64) {
	if sizeBytes < 0 {
		sizeBytes = 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.maxBytes > 0 && sizeBytes > c.maxBytes {
		// Single item exceeds total budget; do not evict entire cache for it.
		return
	}
	if el, ok := c.items[key]; ok {
		ent := el.Value.(*entry[K, V])
		c.curBytes -= ent.size
		ent.value = value
		ent.size = sizeBytes
		c.curBytes += sizeBytes
		c.ll.MoveToFront(el)
		c.evictLocked()
		return
	}
	ent := &entry[K, V]{key: key, value: value, size: sizeBytes}
	el := c.ll.PushFront(ent)
	c.items[key] = el
	c.curBytes += sizeBytes
	c.evictLocked()
}

func (c *Cache[K, V]) evictLocked() {
	for c.ll.Len() > c.maxItems || (c.maxBytes > 0 && c.curBytes > c.maxBytes && c.ll.Len() > 1) {
		back := c.ll.Back()
		if back == nil {
			break
		}
		ent := back.Value.(*entry[K, V])
		c.ll.Remove(back)
		delete(c.items, ent.key)
		c.curBytes -= ent.size
		c.evictions.Add(1)
	}
}

func (c *Cache[K, V]) Delete(key K) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		ent := el.Value.(*entry[K, V])
		c.ll.Remove(el)
		delete(c.items, key)
		c.curBytes -= ent.size
	}
}

func (c *Cache[K, V]) Clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ll.Init()
	clear(c.items)
	c.curBytes = 0
}

func (c *Cache[K, V]) Stats() Stats {
	c.mu.Lock()
	items := c.ll.Len()
	bytes := c.curBytes
	c.mu.Unlock()
	return Stats{
		Items:     items,
		Bytes:     bytes,
		Hits:      c.hits.Load(),
		Misses:    c.misses.Load(),
		Evictions: c.evictions.Load(),
	}
}
