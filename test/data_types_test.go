package test

import (
	"crypto/rand"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/gomodule/redigo/redigox"
	"github.com/stretchr/testify/require"
)

// TestDataTypes runs against a local Redis or Valkey instance.
func TestDataTypes(t *testing.T) {
	const addr = "127.0.0.1:6379"
	username := os.Getenv("REDIGOX_TEST_USERNAME")
	password := os.Getenv("REDIGOX_TEST_PASSWORD")
	if username == "" && password == "" {
		t.Skip("set REDIGOX_TEST_USERNAME and REDIGOX_TEST_PASSWORD to run the integration test")
	}
	require.NotEmpty(t, username, "REDIGOX_TEST_USERNAME")
	require.NotEmpty(t, password, "REDIGOX_TEST_PASSWORD")
	pool, err := redigox.DialPool("tcp", addr,
		redigox.DialUsername(username),
		redigox.DialPassword(password),
		redigox.DialConnectTimeout(3*time.Second),
		redigox.DialReadTimeout(3*time.Second),
		redigox.DialWriteTimeout(3*time.Second),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pool.Close()) })

	t.Run("concurrent queries", func(t *testing.T) {
		for i := range 8 {
			t.Run(strconv.Itoa(i), func(t *testing.T) {
				t.Parallel()
				conn := pool.Get()
				t.Cleanup(func() { require.NoError(t, conn.Close()) })
				value, present, err := conn.Cmd("ECHO", i).Get[int64]()
				require.NoError(t, err)
				require.True(t, present)
				require.Equal(t, int64(i), value)
			})
		}
	})
	stats := pool.Stats()
	require.Positive(t, stats.IdleCount)
	require.Equal(t, stats.IdleCount, stats.ActiveCount)

	conn := pool.Get()
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	raw := conn.Raw()

	prefix := "redigo:test:" + rand.Text() + ":"
	keys := make([]any, 0, 7)
	t.Cleanup(func() {
		if len(keys) == 0 {
			return
		}
		_, err := raw.Do("DEL", keys...)
		require.NoError(t, err)
		remaining, present, err := conn.Cmd("EXISTS", keys...).Get[int64]()
		require.NoError(t, err)
		require.True(t, present)
		require.Zero(t, remaining)
	})
	keyFor := func(kind string) string {
		key := prefix + kind
		keys = append(keys, key)
		return key
	}

	t.Run("string", func(t *testing.T) {
		key := keyFor("string")
		status, present, err := conn.Cmd("SET", key, "hello").Get[string]()
		require.NoError(t, err)
		require.True(t, present)
		require.Equal(t, "OK", status)

		value, present, err := conn.Cmd("GET", key).Get[string]()
		require.NoError(t, err)
		require.True(t, present)
		require.Equal(t, "hello", value)

		const want int64 = 1 << 62
		_, err = raw.Do("SET", key, want)
		require.NoError(t, err)

		number, present, err := conn.Cmd("GET", key).Get[int64]()
		require.NoError(t, err)
		require.True(t, present)
		require.Equal(t, want, number)
	})

	t.Run("hash", func(t *testing.T) {
		key := keyFor("hash")
		_, err := raw.Do("HSET", key, "name", "Ada", "role", "admin")
		require.NoError(t, err)

		fields, err := conn.Cmd("HGETALL", key).GetMap[string, string]()
		require.NoError(t, err)
		require.Equal(t, map[string]string{"name": "Ada", "role": "admin"}, fields)

		numericKey := keyFor("hash:int64")
		_, err = raw.Do("HSET", numericKey, "balance", int64(-42), "visits", int64(0))
		require.NoError(t, err)

		numbers, err := conn.Cmd("HGETALL", numericKey).GetMap[string, int64]()
		require.NoError(t, err)
		require.Equal(t, map[string]int64{"balance": -42, "visits": 0}, numbers)
	})

	t.Run("set", func(t *testing.T) {
		key := keyFor("set")
		_, err := raw.Do("SADD", key, "12", "-7", "12")
		require.NoError(t, err)

		members, present, err := conn.Cmd("SMEMBERS", key).GetSlice[string]()
		require.NoError(t, err)
		require.ElementsMatch(t, []string{"12", "-7"}, members)
		require.Equal(t, []bool{true, true}, present)

		numbers, present, err := conn.Cmd("SMEMBERS", key).GetSlice[int64]()
		require.NoError(t, err)
		require.ElementsMatch(t, []int64{12, -7}, numbers)
		require.Equal(t, []bool{true, true}, present)
	})

	t.Run("zset", func(t *testing.T) {
		key := keyFor("zset")
		_, err := raw.Do("ZADD", key, 2.5, "10", 1.25, "20")
		require.NoError(t, err)

		members, present, err := conn.Cmd("ZRANGE", key, 0, -1).GetSlice[string]()
		require.NoError(t, err)
		require.Equal(t, []string{"20", "10"}, members)
		require.Equal(t, []bool{true, true}, present)

		scores, err := conn.Cmd("ZRANGE", key, 0, -1, "WITHSCORES").GetMap[int64, float64]()
		require.NoError(t, err)
		require.Equal(t, map[int64]float64{20: 1.25, 10: 2.5}, scores)
	})

	t.Run("list", func(t *testing.T) {
		key := keyFor("list")
		_, err := raw.Do("RPUSH", key, "10", "0", "10")
		require.NoError(t, err)

		items, present, err := conn.Cmd("LRANGE", key, 0, -1).GetSlice[string]()
		require.NoError(t, err)
		require.Equal(t, []string{"10", "0", "10"}, items)
		require.Equal(t, []bool{true, true, true}, present)

		numbers, present, err := conn.Cmd("LRANGE", key, 0, -1).GetSlice[int64]()
		require.NoError(t, err)
		require.Equal(t, []int64{10, 0, 10}, numbers)
		require.Equal(t, []bool{true, true, true}, present)
	})

	t.Run("geo", func(t *testing.T) {
		key := keyFor("geo")
		const palermoLng, palermoLat = 13.361389, 38.115556
		const cataniaLng, cataniaLat = 15.087269, 37.502669
		_, err := raw.Do("GEOADD", key,
			palermoLng, palermoLat, "Palermo",
			cataniaLng, cataniaLat, "Catania",
		)
		require.NoError(t, err)

		positions, present, err := conn.Cmd("GEOPOS", key, "Palermo", "missing").GetSlice[redigox.GeoPos]()
		require.NoError(t, err)
		require.Len(t, positions, 2)
		require.Equal(t, []bool{true, false}, present)
		require.InDelta(t, palermoLng, positions[0].Lng, 0.00001)
		require.InDelta(t, palermoLat, positions[0].Lat, 0.00001)
		require.Zero(t, positions[1])

		results, err := conn.Cmd("GEOSEARCH", key, "FROMMEMBER", "Palermo",
			"BYRADIUS", 200, "km", "ASC", "WITHDIST", "WITHCOORD",
		).GetT3Slice[string, float64, redigox.GeoPos]()
		require.NoError(t, err)
		require.Len(t, results, 2)
		want := []struct {
			member     string
			distanceKM float64
			lng, lat   float64
		}{
			{"Palermo", 0, palermoLng, palermoLat},
			{"Catania", 166.2742, cataniaLng, cataniaLat},
		}
		for i, result := range results {
			row, present := result.D()
			member, distanceKM, pos := row.D()
			require.Equal(t, [3]bool{true, true, true}, present)
			require.Equal(t, want[i].member, member)
			require.InDelta(t, want[i].distanceKM, distanceKM, 0.01)
			require.InDelta(t, want[i].lng, pos.Lng, 0.00001)
			require.InDelta(t, want[i].lat, pos.Lat, 0.00001)
		}
	})
}
