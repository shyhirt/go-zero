package cache

import (
	"errors"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"github.com/zeromicro/go-zero/core/syncx"
)

func newTakesNode(t *testing.T) (Cache, *miniredis.Miniredis) {
	t.Helper()
	r := miniredis.RunT(t)
	cn := NewNode(redis.New(r.Addr()), syncx.NewSingleFlight(), NewStat("takes"), errTestNotFound,
		WithExpiry(time.Minute), WithNotFoundExpiry(time.Minute))
	return cn, r
}

// collector gathers the values handed to cacheF (cache hits).
type collector struct {
	mu   sync.Mutex
	hits map[string]string
}

func (c *collector) cacheF(k, v string) (any, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.hits == nil {
		c.hits = map[string]string{}
	}
	c.hits[k] = v
	return v, nil
}

func TestCacheNode_TakesMixedHitsAndMisses(t *testing.T) {
	cn, r := newTakesNode(t)
	require.NoError(t, r.Set("k1", `"cached-1"`))

	var queried []string
	var col collector
	err := cn.Takes(func(keys ...string) (map[string]any, error) {
		queried = append(queried, keys...)
		return map[string]any{"k2": "db-2", "k3": nil}, nil
	}, col.cacheF, "k1", "k2", "k3")
	require.NoError(t, err)

	sort.Strings(queried)
	assert.Equal(t, []string{"k2", "k3"}, queried, "only misses go to the db")
	assert.Equal(t, map[string]string{"k1": `"cached-1"`}, col.hits)

	v, err := r.Get("k2")
	require.NoError(t, err)
	assert.Equal(t, `"db-2"`, v, "db value is cached")
	v, err = r.Get("k3")
	require.NoError(t, err)
	assert.Equal(t, notFoundPlaceholder, v, "db miss is cached as not found")

	// second round: everything comes from the cache, the db is not asked
	var col2 collector
	err = cn.Takes(func(keys ...string) (map[string]any, error) {
		t.Fatalf("db queried for %v on a warm cache", keys)
		return nil, nil
	}, col2.cacheF, "k1", "k2", "k3")
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"k1": `"cached-1"`, "k2": `"db-2"`}, col2.hits)
}

func TestCacheNode_TakesQueryError(t *testing.T) {
	cn, r := newTakesNode(t)
	require.NoError(t, r.Set("hit", `"v"`))
	dbErr := errors.New("db down")

	var col collector
	err := cn.Takes(func(keys ...string) (map[string]any, error) {
		return nil, dbErr
	}, col.cacheF, "hit", "miss")
	assert.ErrorIs(t, err, dbErr, "a db failure must reach the caller")
	assert.False(t, r.Exists("miss"), "nothing is cached for a failed query")
}

func TestCacheNode_TakesInvalidCacheReloads(t *testing.T) {
	cn, r := newTakesNode(t)
	require.NoError(t, r.Set("bad", "garbage"))

	var queried []string
	err := cn.Takes(func(keys ...string) (map[string]any, error) {
		queried = append(queried, keys...)
		return map[string]any{"bad": "fresh"}, nil
	}, func(k, v string) (any, error) {
		return nil, errors.New("cannot decode")
	}, "bad")
	require.NoError(t, err)
	assert.Equal(t, []string{"bad"}, queried, "undecodable cache entry is reloaded from the db")
	v, err := r.Get("bad")
	require.NoError(t, err)
	assert.Equal(t, `"fresh"`, v)
}

func TestCacheCluster_TakesQueryError(t *testing.T) {
	r1 := miniredis.RunT(t)
	r2 := miniredis.RunT(t)
	c := New([]NodeConf{
		{RedisConf: redis.RedisConf{Host: r1.Addr(), Type: redis.NodeType}, Weight: 100},
		{RedisConf: redis.RedisConf{Host: r2.Addr(), Type: redis.NodeType}, Weight: 100},
	}, syncx.NewSingleFlight(), NewStat("takes-cluster"), errTestNotFound)

	dbErr := errors.New("db down")
	keys := []string{"a", "b", "c", "d", "e", "f", "g", "h"}
	var col collector
	err := c.Takes(func(keys ...string) (map[string]any, error) {
		return nil, dbErr
	}, col.cacheF, keys...)
	assert.ErrorIs(t, err, dbErr)
}
