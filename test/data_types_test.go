package test

import (
	"strconv"
	"testing"

	"github.com/lee-ext/redigo-ext/redix"
	"github.com/stretchr/testify/require"
)

// TestDataTypes runs against a local Redis or Valkey instance.
func TestDataTypes(t *testing.T) {
	for _, protocol := range []redix.Protocol{redix.RESP2, redix.RESP3} {
		t.Run("RESP"+strconv.Itoa(int(protocol)), func(t *testing.T) {
			testDataTypes(t, protocol)
		})
	}
}

func testDataTypes(t *testing.T, protocol redix.Protocol) {
	pool := integrationPool(t, protocol)

	t.Run("concurrent queries", func(t *testing.T) {
		for i := range 8 {
			t.Run(strconv.Itoa(i), func(t *testing.T) {
				t.Parallel()
				conn := pool.GetCmd()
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

	conn := pool.GetCmd()
	t.Cleanup(conn.Close)

	prefix := integrationKey("types") + ":"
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
		conn, err := pool.GetCmdWithCtx(t.Context())
		require.NoError(t, err)
		defer conn.Close()
		status, present, err := conn.Set(key, "hello").NX().PX(10_000).Exec().Get[string]()
		require.NoError(t, err)
		require.True(t, present)
		require.Equal(t, "OK", status)

		status, present, err = conn.Set(key, "skip").NX().Exec().Get[string]()
		require.NoError(t, err)
		require.False(t, present)
		require.Empty(t, status)

		values, found, err := conn.MGet(key, prefix+"missing").Exec().MGet[string]()
		require.NoError(t, err)
		require.Equal(t, []string{"hello", ""}, values)
		require.Equal(t, []bool{true, false}, found)

		value, present, err := conn.Get(key).Exec().Get[string]()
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
		added, present, err := conn.HSet(key, "name", "Ada", "role", "admin").Exec().Get[int64]()
		require.NoError(t, err)
		require.True(t, present)
		require.EqualValues(t, 2, added)

		reply := conn.HGetAll(key).Exec()
		fields, err := reply.GetMap[string, string]()
		require.NoError(t, err)
		require.Equal(t, map[string]string{"name": "Ada", "role": "admin"}, fields)
		pairs, err := reply.MGetT2[string, string]()
		require.NoError(t, err)
		require.ElementsMatch(t, []redix.T2[redix.T2[string, string], [2]bool]{
			{V0: redix.T2[string, string]{V0: "name", V1: "Ada"}, V1: [2]bool{true, true}},
			{V0: redix.T2[string, string]{V0: "role", V1: "admin"}, V1: [2]bool{true, true}},
		}, pairs)

		numericKey := keyFor("hash:int64")
		err = conn.Cmd("HSET", numericKey, "balance", int64(-42), "visits", int64(0)).Err()
		require.NoError(t, err)

		numbers, err := conn.HGetAll(numericKey).Exec().GetMap[string, int64]()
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

		reply := conn.ZRange(key, 0, -1).WithScores().Exec()
		byMember, err := reply.GetMap[string, float64]()
		require.NoError(t, err)
		require.Equal(t, map[string]float64{"20": 1.25, "10": 2.5}, byMember)

		scores, err := reply.MGetT2[int64, float64]()
		require.NoError(t, err)
		require.Equal(t, []redix.T2[redix.T2[int64, float64], [2]bool]{
			{V0: redix.T2[int64, float64]{V0: 20, V1: 1.25}, V1: [2]bool{true, true}},
			{V0: redix.T2[int64, float64]{V0: 10, V1: 2.5}, V1: [2]bool{true, true}},
		}, scores)

		popped, err := conn.ZPopMin(key).Exec().GetMap[string, float64]()
		require.NoError(t, err)
		require.Equal(t, map[string]float64{"20": 1.25}, popped)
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

		positions, present, err := conn.GeoPos(key, "Palermo", "missing").Exec().MGet[redix.GeoPos]()
		require.NoError(t, err)
		require.Len(t, positions, 2)
		require.Equal(t, []bool{true, false}, present)
		require.InDelta(t, palermoLng, positions[0].Lng, 0.00001)
		require.InDelta(t, palermoLat, positions[0].Lat, 0.00001)
		require.Zero(t, positions[1])

		search := conn.GeoSearch(key, "FROMMEMBER", "Palermo", "BYRADIUS", 200, "km", "ASC").WithDist()
		distances, err := search.Exec().GetMap[string, float64]()
		require.NoError(t, err)
		require.Len(t, distances, 2)
		require.Contains(t, distances, "Palermo")
		require.InDelta(t, 166.2742, distances["Catania"], 0.01)

		results, err := search.WithCoord().Exec().MGetT3[string, float64, redix.GeoPos]()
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
