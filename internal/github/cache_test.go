package github

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

type etagCacheTestClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *etagCacheTestClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *etagCacheTestClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// TestETagCacheEvictsLeastRecentlyUsed checks capacity-2 eviction removes the
// entry not used most recently.
func TestETagCacheEvictsLeastRecentlyUsed(t *testing.T) {
	clock := &etagCacheTestClock{t: time.Unix(1000, 0)}
	cache := newETagCache(2, clock.now)

	cache.put("a", cacheEntry{ETag: "E-a", Link: "L-a", Body: []byte("body-a")})
	clock.advance(time.Second)
	cache.put("b", cacheEntry{ETag: "E-b", Link: "L-b", Body: []byte("body-b")})
	clock.advance(time.Second)
	if got, ok := cache.get("a"); !ok || got.ETag != "E-a" {
		t.Fatalf("get(a) = %+v, %v; want cached entry", got, ok)
	}
	clock.advance(time.Second)
	cache.put("c", cacheEntry{ETag: "E-c", Link: "L-c", Body: []byte("body-c")})

	if _, ok := cache.get("b"); ok {
		t.Fatal("get(b) hit after eviction; want miss")
	}
	if got, ok := cache.get("a"); !ok || got.ETag != "E-a" {
		t.Fatalf("get(a) = %+v, %v; want retained entry", got, ok)
	}
	if got, ok := cache.get("c"); !ok || got.ETag != "E-c" {
		t.Fatalf("get(c) = %+v, %v; want new entry", got, ok)
	}
}

// TestETagCacheGetRefreshesLastUsed checks a hit stamps the entry with the
// current injected time.
func TestETagCacheGetRefreshesLastUsed(t *testing.T) {
	clock := &etagCacheTestClock{t: time.Unix(2000, 0)}
	cache := newETagCache(2, clock.now)

	cache.put("a", cacheEntry{ETag: "E-a"})
	first, ok := cache.get("a")
	if !ok {
		t.Fatal("get(a) missed after put")
	}
	if want := time.Unix(2000, 0); !first.LastUsed.Equal(want) {
		t.Fatalf("first LastUsed = %v, want %v", first.LastUsed, want)
	}

	clock.advance(7 * time.Second)
	second, ok := cache.get("a")
	if !ok {
		t.Fatal("second get(a) missed")
	}
	if want := time.Unix(2007, 0); !second.LastUsed.Equal(want) {
		t.Fatalf("refreshed LastUsed = %v, want %v", second.LastUsed, want)
	}
}

// TestETagCacheTieBreaksByInsertionOrder checks entries with identical last-used
// times are evicted in insertion order.
func TestETagCacheTieBreaksByInsertionOrder(t *testing.T) {
	now := time.Unix(3000, 0)
	cache := newETagCache(2, func() time.Time { return now })

	cache.put("first", cacheEntry{ETag: "E-1"})
	cache.put("second", cacheEntry{ETag: "E-2"})
	cache.put("third", cacheEntry{ETag: "E-3"})

	if _, ok := cache.get("first"); ok {
		t.Fatal("get(first) hit; want oldest insertion evicted")
	}
	if _, ok := cache.get("second"); !ok {
		t.Fatal("get(second) missed; want retained")
	}
	if _, ok := cache.get("third"); !ok {
		t.Fatal("get(third) missed; want retained")
	}
}

// TestETagCachePutReplacesEntry checks putting an existing key replaces its
// value without consuming an extra capacity slot.
func TestETagCachePutReplacesEntry(t *testing.T) {
	clock := &etagCacheTestClock{t: time.Unix(4000, 0)}
	cache := newETagCache(2, clock.now)

	cache.put("a", cacheEntry{ETag: "old", Link: "old-link", Body: []byte("old")})
	clock.advance(time.Second)
	cache.put("a", cacheEntry{ETag: "new", Link: "new-link", Body: []byte("new")})
	clock.advance(time.Second)
	cache.put("b", cacheEntry{ETag: "E-b", Body: []byte("b")})

	got, ok := cache.get("a")
	if !ok {
		t.Fatal("get(a) missed after replacement")
	}
	if got.ETag != "new" || got.Link != "new-link" || !bytes.Equal(got.Body, []byte("new")) {
		t.Fatalf("get(a) = %+v, want replaced entry", got)
	}
	if _, ok := cache.get("b"); !ok {
		t.Fatal("get(b) missed; replacement consumed a second capacity slot")
	}
}

// TestETagCacheDeleteRemovesEntry checks deleting makes the key miss and
// releases its capacity.
func TestETagCacheDeleteRemovesEntry(t *testing.T) {
	clock := &etagCacheTestClock{t: time.Unix(5000, 0)}
	cache := newETagCache(1, clock.now)

	cache.put("a", cacheEntry{ETag: "E-a"})
	cache.delete("a")
	if _, ok := cache.get("a"); ok {
		t.Fatal("get(a) hit after delete; want miss")
	}

	cache.delete("missing")
	cache.put("b", cacheEntry{ETag: "E-b"})
	if got, ok := cache.get("b"); !ok || got.ETag != "E-b" {
		t.Fatalf("get(b) = %+v, %v; want retained entry after capacity freed", got, ok)
	}
}

// TestETagCacheZeroCapacity checks a non-positive capacity caches nothing.
func TestETagCacheZeroCapacity(t *testing.T) {
	now := time.Unix(6000, 0)
	cache := newETagCache(0, func() time.Time { return now })
	cache.put("a", cacheEntry{ETag: "E-a"})
	if _, ok := cache.get("a"); ok {
		t.Fatal("get(a) hit on zero-capacity cache; want miss")
	}
}

// TestETagCacheKeyNormalizesQuery checks parameter order, repeated-value order,
// and equivalent encodings produce the same key.
func TestETagCacheKeyNormalizesQuery(t *testing.T) {
	const token = "ghp_token-query"
	const method = "GET"
	const path = "/repos/o/r/commits/abc/check-runs"

	ordered := url.Values{"a": {"1"}, "b": {"2"}}
	reordered := url.Values{"b": {"2"}, "a": {"1"}}
	want := cacheKey(token, method, path, ordered)
	if got := cacheKey(token, method, path, reordered); got != want {
		t.Fatalf("key with reordered parameters = %q, want %q", got, want)
	}

	rawA, err := url.ParseQuery("b=2&a=1")
	if err != nil {
		t.Fatalf("ParseQuery: %v", err)
	}
	rawB, err := url.ParseQuery("a=1&b=2")
	if err != nil {
		t.Fatalf("ParseQuery: %v", err)
	}
	if cacheKey(token, method, path, rawA) != cacheKey(token, method, path, rawB) {
		t.Fatal("parsed queries differing only in order produced different keys")
	}

	spacePlus, err := url.ParseQuery("q=a+b")
	if err != nil {
		t.Fatalf("ParseQuery: %v", err)
	}
	spacePercent, err := url.ParseQuery("q=a%20b")
	if err != nil {
		t.Fatalf("ParseQuery: %v", err)
	}
	if cacheKey(token, method, path, spacePlus) != cacheKey(token, method, path, spacePercent) {
		t.Fatal("queries differing only in space encoding produced different keys")
	}

	valuesA := url.Values{"tag": {"x", "y"}, "a": {"1"}}
	valuesB := url.Values{"tag": {"y", "x"}, "a": {"1"}}
	if cacheKey(token, method, path, valuesA) != cacheKey(token, method, path, valuesB) {
		t.Fatal("repeated query values in different order produced different keys")
	}

	if cacheKey(token, method, path, url.Values{"a": {"1"}}) ==
		cacheKey(token, method, path, url.Values{"a": {"2"}}) {
		t.Fatal("different query values produced the same key")
	}
	if cacheKey(token, method, path, nil) != cacheKey(token, method, path, url.Values{}) {
		t.Fatal("nil and empty query produced different keys")
	}
}

// TestETagCacheKeyScopesRequest checks the key changes with token, method, path,
// and query while hiding the raw token behind its SHA-256 digest.
func TestETagCacheKeyScopesRequest(t *testing.T) {
	const tokenA = "ghp_very-secret-token-a"
	const tokenB = "ghp_other-secret-token-b"

	base := cacheKey(tokenA, "GET", "/repos/o/r/branches/main", nil)
	if base != cacheKey(tokenA, "GET", "/repos/o/r/branches/main", nil) {
		t.Fatal("identical inputs produced different keys")
	}
	if base == cacheKey(tokenB, "GET", "/repos/o/r/branches/main", nil) {
		t.Fatal("different tokens produced the same key")
	}
	if base == cacheKey(tokenA, "POST", "/repos/o/r/branches/main", nil) {
		t.Fatal("different methods produced the same key")
	}
	if base == cacheKey(tokenA, "GET", "/repos/o/r/branches/dev", nil) {
		t.Fatal("different paths produced the same key")
	}
	if base == cacheKey(tokenA, "GET", "/repos/o/r/branches/main", url.Values{"a": {"1"}}) {
		t.Fatal("query presence did not change the key")
	}

	for _, token := range []string{tokenA, tokenB} {
		key := cacheKey(token, "GET", "/repos/o/r/branches/main", url.Values{"a": {"1"}})
		if strings.Contains(key, token) {
			t.Fatalf("key %q contains raw token %q", key, token)
		}
		sum := sha256.Sum256([]byte(token))
		if !strings.Contains(key, hex.EncodeToString(sum[:])) {
			t.Fatalf("key %q does not contain SHA-256 digest of token", key)
		}
	}
}

// TestETagCachePreservesLinkAndBody checks Link, ETag, and body bytes round-trip
// unchanged.
func TestETagCachePreservesLinkAndBody(t *testing.T) {
	now := time.Unix(7000, 0)
	cache := newETagCache(4, func() time.Time { return now })
	body := []byte("{\n  \"total_count\": 1,\n  \"check_runs\": [{\"name\": \"unit\"}]\n}\n")
	link := `<https://api.github.com/repos/o/r/commits/abc/check-runs?page=2>; rel="next", ` +
		`<https://api.github.com/repos/o/r/commits/abc/check-runs?page=9>; rel="last"`
	const etag = `W/"abc123-etag"`

	key := cacheKey("tok", "GET", "/repos/o/r/commits/abc/check-runs", url.Values{"per_page": {"100"}})
	cache.put(key, cacheEntry{ETag: etag, Link: link, Body: body})

	got, ok := cache.get(key)
	if !ok {
		t.Fatal("get missed after put")
	}
	if got.ETag != etag {
		t.Fatalf("ETag = %q, want %q", got.ETag, etag)
	}
	if got.Link != link {
		t.Fatalf("Link = %q, want %q", got.Link, link)
	}
	if !bytes.Equal(got.Body, body) {
		t.Fatalf("Body = %q, want %q", got.Body, body)
	}
}

// TestETagCacheConcurrentAccess checks concurrent put, get, and delete calls
// preserve each worker's data without races or lost entries.
func TestETagCacheConcurrentAccess(t *testing.T) {
	const (
		workers       = 8
		keysPerWorker = 4
	)
	now := time.Unix(8000, 0)
	cache := newETagCache(workers*keysPerWorker*2, func() time.Time { return now })

	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < keysPerWorker; i++ {
				key := fmt.Sprintf("worker-%d-key-%d", id, i)
				entry := cacheEntry{
					ETag: fmt.Sprintf("E-%d-%d", id, i),
					Link: fmt.Sprintf("L-%d-%d", id, i),
					Body: []byte(fmt.Sprintf("body-%d-%d", id, i)),
				}
				cache.put(key, entry)
				got, ok := cache.get(key)
				if !ok {
					errs <- fmt.Errorf("worker %d: get(%s) missed after put", id, key)
					return
				}
				if got.ETag != entry.ETag || got.Link != entry.Link || !bytes.Equal(got.Body, entry.Body) {
					errs <- fmt.Errorf("worker %d: get(%s) = %+v, want %+v", id, key, got, entry)
					return
				}
			}
			for i := 0; i < keysPerWorker; i++ {
				key := fmt.Sprintf("worker-%d-key-%d", id, i)
				cache.delete(key)
				if _, ok := cache.get(key); ok {
					errs <- fmt.Errorf("worker %d: get(%s) hit after delete", id, key)
					return
				}
			}
			for i := 0; i < keysPerWorker; i++ {
				key := fmt.Sprintf("worker-%d-final-%d", id, i)
				cache.put(key, cacheEntry{ETag: fmt.Sprintf("F-%d-%d", id, i)})
			}
		}(worker)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}

	for worker := 0; worker < workers; worker++ {
		for i := 0; i < keysPerWorker; i++ {
			key := fmt.Sprintf("worker-%d-key-%d", worker, i)
			if _, ok := cache.get(key); ok {
				t.Errorf("get(%s) hit after concurrent delete", key)
			}
			finalKey := fmt.Sprintf("worker-%d-final-%d", worker, i)
			if _, ok := cache.get(finalKey); !ok {
				t.Errorf("get(%s) missed after concurrent put", finalKey)
			}
		}
	}
}
