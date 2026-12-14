package github

import (
	"container/list"
	"crypto/sha256"
	"encoding/hex"
	"net/url"
	"slices"
	"sync"
	"time"
)

type cacheEntry struct {
	ETag     string
	Link     string
	Body     []byte
	LastUsed time.Time
}

type cacheNode struct {
	key   string
	entry cacheEntry
	seq   uint64
}

type etagCache struct {
	mu       sync.Mutex
	capacity int
	now      func() time.Time
	order    *list.List
	items    map[string]*list.Element
	seq      uint64
}

// newETagCache returns a cache holding at most capacity entries. A zero or
// negative capacity caches nothing. Safe for concurrent use.
func newETagCache(capacity int, now func() time.Time) *etagCache {
	if now == nil {
		now = time.Now
	}
	return &etagCache{
		capacity: capacity,
		now:      now,
		order:    list.New(),
		items:    make(map[string]*list.Element),
	}
}

// get returns the entry for key and refreshes its last-used time.
func (c *etagCache) get(key string) (cacheEntry, bool) {
	if c == nil {
		return cacheEntry{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.items[key]
	if !ok {
		return cacheEntry{}, false
	}
	node := elem.Value.(*cacheNode)
	node.entry.LastUsed = c.now()
	return node.entry, true
}

// put inserts or replaces the entry for key and evicts the least recently used
// entry while the cache exceeds its capacity.
func (c *etagCache) put(key string, e cacheEntry) {
	if c == nil || c.capacity <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	e.LastUsed = c.now()
	if elem, ok := c.items[key]; ok {
		node := elem.Value.(*cacheNode)
		node.entry = e
		node.seq = c.seq
		c.order.MoveToBack(elem)
	} else {
		node := &cacheNode{key: key, entry: e, seq: c.seq}
		elem := c.order.PushBack(node)
		c.items[key] = elem
	}
	for c.order.Len() > c.capacity {
		c.evictLocked()
	}
}

func (c *etagCache) evictLocked() {
	var victim *list.Element
	var victimNode *cacheNode
	for elem := c.order.Front(); elem != nil; elem = elem.Next() {
		node := elem.Value.(*cacheNode)
		if victim == nil ||
			node.entry.LastUsed.Before(victimNode.entry.LastUsed) ||
			(node.entry.LastUsed.Equal(victimNode.entry.LastUsed) && node.seq < victimNode.seq) {
			victim = elem
			victimNode = node
		}
	}
	if victim == nil {
		return
	}
	c.order.Remove(victim)
	delete(c.items, victimNode.key)
}

func (c *etagCache) delete(key string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.items[key]
	if !ok {
		return
	}
	node := elem.Value.(*cacheNode)
	c.order.Remove(elem)
	delete(c.items, node.key)
}

// cacheKey builds the cache key for a request. The token is represented only
// by its SHA-256 digest.
func cacheKey(token, method, path string, query url.Values) string {
	sum := sha256.Sum256([]byte(token))
	return method + "\x00" + path + "\x00" + canonicalQuery(query) + "\x00" + hex.EncodeToString(sum[:])
}

func canonicalQuery(query url.Values) string {
	if len(query) == 0 {
		return ""
	}
	normalized := make(url.Values, len(query))
	for key, values := range query {
		copied := slices.Clone(values)
		slices.Sort(copied)
		normalized[key] = copied
	}
	return normalized.Encode()
}
