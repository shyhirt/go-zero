package kv

import (
	"context"
	"fmt"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/stores/cache"
	"github.com/zeromicro/go-zero/core/stores/redis"
)

// newStoreOf builds a store over two redis servers of the given type, talking the real
// redis protocol (go-redis Client or ClusterClient) to miniredis.
func newStoreOf(t *testing.T, typ string) (Store, *miniredis.Miniredis, *miniredis.Miniredis) {
	t.Helper()
	a := miniredis.RunT(t)
	b := miniredis.RunT(t)
	store := NewStore([]cache.NodeConf{
		{RedisConf: redis.RedisConf{Host: a.Addr(), Type: typ}, Weight: 100},
		{RedisConf: redis.RedisConf{Host: b.Addr(), Type: typ}, Weight: 100},
	})
	return store, a, b
}

func TestStore_MgetAcrossNodes(t *testing.T) {
	for _, typ := range []string{redis.NodeType, redis.ClusterType} {
		t.Run(typ, func(t *testing.T) {
			store, a, b := newStoreOf(t, typ)

			const n = 64
			keys := make([]string, 0, n+2)
			want := make([]string, 0, n+2)
			for i := 0; i < n; i++ {
				k := fmt.Sprintf("mget:key:%d", i)
				require.NoError(t, store.Set(k, fmt.Sprintf("val-%d", i)))
				keys = append(keys, k)
				want = append(want, fmt.Sprintf("val-%d", i))
			}
			// the keys must really be spread over both servers, else the test proves nothing
			require.NotEmpty(t, a.Keys(), "no key on server a")
			require.NotEmpty(t, b.Keys(), "no key on server b")

			// missing keys in the middle and at the end read as "" without an error
			keys = append(keys[:n/2], append([]string{"mget:missing:1"}, keys[n/2:]...)...)
			want = append(want[:n/2], append([]string{""}, want[n/2:]...)...)
			keys = append(keys, "mget:missing:2")
			want = append(want, "")

			got, err := store.Mget(keys...)
			require.NoError(t, err)
			assert.Equal(t, want, got)
		})
	}
}

func TestStore_MgetSingleAndEmpty(t *testing.T) {
	for _, typ := range []string{redis.NodeType, redis.ClusterType} {
		t.Run(typ, func(t *testing.T) {
			store, _, _ := newStoreOf(t, typ)
			got, err := store.Mget()
			assert.NoError(t, err)
			assert.Nil(t, got)

			require.NoError(t, store.Set("one", "1"))
			got, err = store.Mget("one")
			assert.NoError(t, err)
			assert.Equal(t, []string{"1"}, got)

			got, err = store.Mget("absent")
			assert.NoError(t, err)
			assert.Equal(t, []string{""}, got)
		})
	}
}

func TestStore_MgetNodeError(t *testing.T) {
	for _, typ := range []string{redis.NodeType, redis.ClusterType} {
		t.Run(typ, func(t *testing.T) {
			store, a, b := newStoreOf(t, typ)
			keys := make([]string, 0, 32)
			for i := 0; i < 32; i++ {
				k := fmt.Sprintf("err:key:%d", i)
				require.NoError(t, store.Set(k, "v"))
				keys = append(keys, k)
			}
			require.NotEmpty(t, a.Keys())
			require.NotEmpty(t, b.Keys())

			a.SetError("mock failure")
			defer a.SetError("")
			got, err := store.Mget(keys...)
			assert.Error(t, err, "a failing node must surface as an error")
			// keys served by the healthy node are still returned at their own index
			for i, k := range keys {
				if b.Exists(k) {
					assert.Equal(t, "v", got[i], "key %s", k)
				}
			}
		})
	}
}

// GetPipeline writes through the node that owns the given key; keys owned by the same node read
// back through the store.
func TestStore_GetPipelineSameNode(t *testing.T) {
	for _, typ := range []string{redis.NodeType, redis.ClusterType} {
		t.Run(typ, func(t *testing.T) {
			store, _, _ := newStoreOf(t, typ)
			p, err := store.GetPipeline("pipe:key")
			require.NoError(t, err)
			require.NoError(t, p.Pipelined(func(pipe Pipeliner) error {
				pipe.Set(context.Background(), "pipe:key", "x", 0)
				pipe.Expire(context.Background(), "pipe:key", 60e9)
				return nil
			}))
			v, err := store.Get("pipe:key")
			require.NoError(t, err)
			assert.Equal(t, "x", v)
			ok, err := store.Expire("pipe:key", 30)
			require.NoError(t, err)
			assert.True(t, ok)
			ok, err = store.Expire("pipe:absent", 30)
			require.NoError(t, err)
			assert.False(t, ok, "Expire on a missing key reports false")
		})
	}
}
