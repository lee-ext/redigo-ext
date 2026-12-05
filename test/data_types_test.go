package test

import (
	"crypto/rand"
	"strconv"
	"testing"

	"github.com/gomodule/redigo/redigox"
	"github.com/stretchr/testify/require"
)

// TestDataTypes runs against a local Redis or Valkey instance.
func TestDataTypes(t *testing.T) {
	for _, protocol := range []redigox.Protocol{redigox.RESP2, redigox.RESP3} {
		t.Run("RESP"+strconv.Itoa(int(protocol)), func(t *testing.T) {
			testDataTypes(t, protocol)
		})
	}
}

func testDataTypes(t *testing.T, protocol redigox.Protocol) {
	pool := integrationPool(t, protocol)

	t.Run("concurrent queries", func(t *testing.T) {
		for i := range 8 {
			t.Run(strconv.Itoa(i), func(t *testing.T) {
				t.Parallel()
				conn := pool.GetQuery()
				t.Cleanup(conn.Close)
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

	conn := pool.GetQuery()
	t.Cleanup(conn.Close)

	prefix := "redigo:test:" + rand.Text() + ":"
	keys := make([]any, 0, 7)
	t.Cleanup(func() {
		if len(keys) == 0 {
			return
		}
		require.NoError(t, conn.Cmd("DEL", keys...).Err())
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
		err = conn.Cmd("SET", key, want).Err()
		require.NoError(t, err)

		number, present, err := conn.Cmd("GET", key).Get[int64]()
		require.NoError(t, err)
		require.True(t, present)
		require.Equal(t, want, number)
	})

	t.Run("hash", func(t *testing.T) {
		key := keyFor("hash")
		require.NoError(t, conn.Cmd("HSET", key, "name", "Ada", "role", "admin").Err())

		reply := conn.Cmd("HGETALL", key)
		getFields := reply.GetMapFlat[string, string]
		if protocol == redigox.RESP3 {
			getFields = reply.GetMap[string, string]
		}
		fields, err := getFields()
		require.NoError(t, err)
		require.Equal(t, map[string]string{"name": "Ada", "role": "admin"}, fields)

		numericKey := keyFor("hash:int64")
		err = conn.Cmd("HSET", numericKey, "balance", int64(-42), "visits", int64(0)).Err()
		require.NoError(t, err)

		reply = conn.Cmd("HGETALL", numericKey)
		getNumbers := reply.GetMapFlat[string, int64]
		if protocol == redigox.RESP3 {
			getNumbers = reply.GetMap[string, int64]
		}
		numbers, err := getNumbers()
		require.NoError(t, err)
		require.Equal(t, map[string]int64{"balance": -42, "visits": 0}, numbers)
	})

	t.Run("set", func(t *testing.T) {
		key := keyFor("set")
		require.NoError(t, conn.Cmd("SADD", key, "12", "-7", "12").Err())

		members, present, err := conn.Cmd("SMEMBERS", key).MGet[string]()
		require.NoError(t, err)
		require.ElementsMatch(t, []string{"12", "-7"}, members)
		require.Equal(t, []bool{true, true}, present)

		numbers, present, err := conn.Cmd("SMEMBERS", key).MGet[int64]()
		require.NoError(t, err)
		require.ElementsMatch(t, []int64{12, -7}, numbers)
		require.Equal(t, []bool{true, true}, present)
	})

	t.Run("zset", func(t *testing.T) {
		key := keyFor("zset")
		require.NoError(t, conn.Cmd("ZADD", key, 2.5, "10", 1.25, "20").Err())

		members, present, err := conn.Cmd("ZRANGE", key, 0, -1).MGet[string]()
		require.NoError(t, err)
		require.Equal(t, []string{"20", "10"}, members)
		require.Equal(t, []bool{true, true}, present)

		reply := conn.Cmd("ZRANGE", key, 0, -1, "WITHSCORES")
		getScores := reply.MGetT2Flat[int64, float64]
		if protocol == redigox.RESP3 {
			getScores = reply.MGetT2[int64, float64]
		}
		scores, err := getScores()
		require.NoError(t, err)
		require.Equal(t, []redigox.T2[redigox.T2[int64, float64], [2]bool]{
			{V0: redigox.T2[int64, float64]{V0: 20, V1: 1.25}, V1: [2]bool{true, true}},
			{V0: redigox.T2[int64, float64]{V0: 10, V1: 2.5}, V1: [2]bool{true, true}},
		}, scores)
	})

	t.Run("list", func(t *testing.T) {
		key := keyFor("list")
		require.NoError(t, conn.Cmd("RPUSH", key, "10", "0", "10").Err())

		items, present, err := conn.Cmd("LRANGE", key, 0, -1).MGet[string]()
		require.NoError(t, err)
		require.Equal(t, []string{"10", "0", "10"}, items)
		require.Equal(t, []bool{true, true, true}, present)

		numbers, present, err := conn.Cmd("LRANGE", key, 0, -1).MGet[int64]()
		require.NoError(t, err)
		require.Equal(t, []int64{10, 0, 10}, numbers)
		require.Equal(t, []bool{true, true, true}, present)
	})

	t.Run("geo", func(t *testing.T) {
		key := keyFor("geo")
		const palermoLng, palermoLat = 13.361389, 38.115556
		const cataniaLng, cataniaLat = 15.087269, 37.502669
		require.NoError(t, conn.Cmd("GEOADD", key,
			palermoLng, palermoLat, "Palermo",
			cataniaLng, cataniaLat, "Catania",
		).Err())

		positions, present, err := conn.Cmd("GEOPOS", key, "Palermo", "missing").MGet[redigox.GeoPos]()
		require.NoError(t, err)
		require.Len(t, positions, 2)
		require.Equal(t, []bool{true, false}, present)
		require.InDelta(t, palermoLng, positions[0].Lng, 0.00001)
		require.InDelta(t, palermoLat, positions[0].Lat, 0.00001)
		require.Zero(t, positions[1])

		results, err := conn.Cmd("GEOSEARCH", key, "FROMMEMBER", "Palermo",
			"BYRADIUS", 200, "km", "ASC", "WITHDIST", "WITHCOORD",
		).MGetT3[string, float64, redigox.GeoPos]()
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
