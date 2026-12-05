package test

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/lee-ext/redigo-ext/redix"
	"github.com/lee-ext/redigo-ext/test/redisfixture"
	"github.com/stretchr/testify/require"
)

func TestCommandBuilderWire(t *testing.T) {
	requests := make(chan []string, 8)
	server := redisfixture.StartMockServer(t, func(command string, args ...string) any {
		requests <- append([]string{command}, args...)
		return "OK"
	})
	t.Cleanup(server.Close)
	conn, err := redix.Dial("tcp", server.Addr, redix.DialReadTimeout(integrationTimeout))
	require.NoError(t, err)
	t.Cleanup(conn.Close)

	checkCommand(t, requests, conn.Ping("ready").Exec, "PING", "ready")
	checkCommand(t, requests, conn.Echo("message").Exec, "ECHO", "message")
	checkCommand(t, requests, conn.Select(2).Exec, "SELECT", "2")
	checkCommand(t, requests, conn.Info("server", "memory").Exec, "INFO", "server", "memory")
	checkCommand(t, requests, conn.DBSize().Exec, "DBSIZE")
	checkCommand(t, requests, conn.Del("a", "b").Exec, "DEL", "a", "b")
	checkCommand(t, requests, conn.Unlink("a", "b").Exec, "UNLINK", "a", "b")
	checkCommand(t, requests, conn.Exists("a", "b").Exec, "EXISTS", "a", "b")
	checkCommand(t, requests, conn.Touch("a", "b").Exec, "TOUCH", "a", "b")
	checkCommand(t, requests, conn.Type("a").Exec, "TYPE", "a")
	checkCommand(t, requests, conn.Expire("a", 9).Exec, "EXPIRE", "a", "9")
	checkCommand(t, requests, conn.PExpire("a", 90).Exec, "PEXPIRE", "a", "90")
	checkCommand(t, requests, conn.ExpireAt("a", 123).Exec, "EXPIREAT", "a", "123")
	checkCommand(t, requests, conn.PExpireAt("a", 123000).Exec, "PEXPIREAT", "a", "123000")
	checkCommand(t, requests, conn.TTL("a").Exec, "TTL", "a")
	checkCommand(t, requests, conn.PTTL("a").Exec, "PTTL", "a")
	checkCommand(t, requests, conn.Persist("a").Exec, "PERSIST", "a")
	checkCommand(t, requests, conn.Rename("a", "b").Exec, "RENAME", "a", "b")
	checkCommand(t, requests, conn.RenameNX("a", "b").Exec, "RENAMENX", "a", "b")
	checkCommand(t, requests, conn.Scan(42, "MATCH", "a*").Exec, "SCAN", "42", "MATCH", "a*")

	set := conn.Set("a", "value")
	checkCommand(t, requests, set.NX().PX(5000).Exec, "SET", "a", "value", "NX", "PX", "5000")
	checkCommand(t, requests, set.NX().XX().EX(1).KeepTTL().Get().Exec, "SET", "a", "value", "XX", "GET", "KEEPTTL")
	checkCommand(t, requests, set.EXAT(123).Exec, "SET", "a", "value", "EXAT", "123")
	checkCommand(t, requests, set.PXAT(123000).Exec, "SET", "a", "value", "PXAT", "123000")
	checkCommand(t, requests, set.EX(1).Exec, "SET", "a", "value", "EX", "1")
	checkCommand(t, requests, set.Exec, "SET", "a", "value")
	checkCommand(t, requests, conn.Get("a").Exec, "GET", "a")
	checkCommand(t, requests, conn.GetDel("a").Exec, "GETDEL", "a")
	checkCommand(t, requests, conn.GetEx("a", "PERSIST").Exec, "GETEX", "a", "PERSIST")
	keys := []string{"a", "b"}
	mget := conn.MGet(keys...)
	keys[0] = "changed"
	checkCommand(t, requests, mget.Exec, "MGET", "a", "b")
	checkCommand(t, requests, conn.MSet("a", "x", "b", "y").Exec, "MSET", "a", "x", "b", "y")
	checkCommand(t, requests, conn.MSetNX("a", "x", "b", "y").Exec, "MSETNX", "a", "x", "b", "y")
	checkCommand(t, requests, conn.Incr("a").Exec, "INCR", "a")
	checkCommand(t, requests, conn.IncrBy("a", 8).Exec, "INCRBY", "a", "8")
	checkCommand(t, requests, conn.IncrByFloat("a", 1.5).Exec, "INCRBYFLOAT", "a", "1.5")
	checkCommand(t, requests, conn.Decr("a").Exec, "DECR", "a")
	checkCommand(t, requests, conn.DecrBy("a", 3).Exec, "DECRBY", "a", "3")
	checkCommand(t, requests, conn.Append("a", "x").Exec, "APPEND", "a", "x")
	checkCommand(t, requests, conn.StrLen("a").Exec, "STRLEN", "a")
	checkCommand(t, requests, conn.GetRange("a", 1, -2).Exec, "GETRANGE", "a", "1", "-2")
	checkCommand(t, requests, conn.SetRange("a", 4, "x").Exec, "SETRANGE", "a", "4", "x")

	checkCommand(t, requests, conn.HSet("h", "a", "x", "b", "y").Exec, "HSET", "h", "a", "x", "b", "y")
	checkCommand(t, requests, conn.HSetNX("h", "a", "x").Exec, "HSETNX", "h", "a", "x")
	checkCommand(t, requests, conn.HGet("h", "a").Exec, "HGET", "h", "a")
	checkCommand(t, requests, conn.HMGet("h", "a", "b").Exec, "HMGET", "h", "a", "b")
	checkCommand(t, requests, conn.HGetAll("h").Exec, "HGETALL", "h")
	checkCommand(t, requests, conn.HDel("h", "a", "b").Exec, "HDEL", "h", "a", "b")
	checkCommand(t, requests, conn.HExists("h", "a").Exec, "HEXISTS", "h", "a")
	checkCommand(t, requests, conn.HLen("h").Exec, "HLEN", "h")
	checkCommand(t, requests, conn.HKeys("h").Exec, "HKEYS", "h")
	checkCommand(t, requests, conn.HVals("h").Exec, "HVALS", "h")
	checkCommand(t, requests, conn.HIncrBy("h", "a", -4).Exec, "HINCRBY", "h", "a", "-4")
	checkCommand(t, requests, conn.HIncrByFloat("h", "a", 0.25).Exec, "HINCRBYFLOAT", "h", "a", "0.25")
	checkCommand(t, requests, conn.HScan("h", 7, "COUNT", 10).Exec, "HSCAN", "h", "7", "COUNT", "10")
	expire := conn.HExpire("h", 60, "a", "b")
	checkCommand(t, requests, expire.NX().Exec, "HEXPIRE", "h", "60", "NX", "FIELDS", "2", "a", "b")
	checkCommand(t, requests, expire.Exec, "HEXPIRE", "h", "60", "FIELDS", "2", "a", "b")
	checkCommand(t, requests, conn.HPExpire("h", 4000, "a").XX().Exec, "HPEXPIRE", "h", "4000", "XX", "FIELDS", "1", "a")
	checkCommand(t, requests, conn.HExpireAt("h", 123, "a").GT().Exec, "HEXPIREAT", "h", "123", "GT", "FIELDS", "1", "a")
	checkCommand(t, requests, conn.HPExpireAt("h", 123000, "a").LT().Exec, "HPEXPIREAT", "h", "123000", "LT", "FIELDS", "1", "a")
	checkCommand(t, requests, conn.HTTL("h", "a", "b").Exec, "HTTL", "h", "FIELDS", "2", "a", "b")
	checkCommand(t, requests, conn.HPTTL("h", "a").Exec, "HPTTL", "h", "FIELDS", "1", "a")
	checkCommand(t, requests, conn.HExpireTime("h", "a").Exec, "HEXPIRETIME", "h", "FIELDS", "1", "a")
	checkCommand(t, requests, conn.HPExpireTime("h", "a").Exec, "HPEXPIRETIME", "h", "FIELDS", "1", "a")
	checkCommand(t, requests, conn.HPersist("h", "a").Exec, "HPERSIST", "h", "FIELDS", "1", "a")
	checkCommand(t, requests, conn.HGetEx("h", "a", "b").Persist().Exec, "HGETEX", "h", "PERSIST", "FIELDS", "2", "a", "b")
	checkCommand(t, requests, conn.HGetEx("h", "a").PX(2500).Exec, "HGETEX", "h", "PX", "2500", "FIELDS", "1", "a")
	checkCommand(t, requests, conn.HSetEx("h", "a", "x", "b", "y").FNX().EX(60).Exec,
		"HSETEX", "h", "FNX", "EX", "60", "FIELDS", "2", "a", "x", "b", "y")
	checkCommand(t, requests, conn.HSetEx("h", "a", "x").FXX().KeepTTL().Exec, "HSETEX", "h", "FXX", "KEEPTTL", "FIELDS", "1", "a", "x")

	checkCommand(t, requests, conn.GetBit("bits", 3).Exec, "GETBIT", "bits", "3")
	checkCommand(t, requests, conn.SetBit("bits", 3, 1).Exec, "SETBIT", "bits", "3", "1")
	checkCommand(t, requests, conn.BitCount("bits", 1, -1, "BIT").Exec, "BITCOUNT", "bits", "1", "-1", "BIT")
	checkCommand(t, requests, conn.BitPos("bits", 0, 1, 7, "BIT").Exec, "BITPOS", "bits", "0", "1", "7", "BIT")
	checkCommand(t, requests, conn.BitOp("XOR", "out", "a", "b").Exec, "BITOP", "XOR", "out", "a", "b")
	bitfield := conn.BitField("bits").Set("u8", 0, 255)
	checkCommand(t, requests, bitfield.Overflow("FAIL").IncrBy("u8", 0, 1).Get("i8", "#1").Exec,
		"BITFIELD", "bits", "SET", "u8", "0", "255", "OVERFLOW", "FAIL", "INCRBY", "u8", "0", "1", "GET", "i8", "#1")
	checkCommand(t, requests, bitfield.Get("u8", 0).Exec, "BITFIELD", "bits", "SET", "u8", "0", "255", "GET", "u8", "0")
	checkCommand(t, requests, conn.BitFieldRO("bits").Get("u8", 0).Get("i8", "#1").Exec,
		"BITFIELD_RO", "bits", "GET", "u8", "0", "GET", "i8", "#1")

	checkCommand(t, requests, conn.PFAdd("hll", "a", "b").Exec, "PFADD", "hll", "a", "b")
	checkCommand(t, requests, conn.PFCount("a", "b").Exec, "PFCOUNT", "a", "b")
	checkCommand(t, requests, conn.PFMerge("out", "a", "b").Exec, "PFMERGE", "out", "a", "b")

	checkCommand(t, requests, conn.LPush("l", "a", "b").Exec, "LPUSH", "l", "a", "b")
	checkCommand(t, requests, conn.RPush("l", "a", "b").Exec, "RPUSH", "l", "a", "b")
	checkCommand(t, requests, conn.LPop("l").Exec, "LPOP", "l")
	checkCommand(t, requests, conn.RPop("l", 2).Exec, "RPOP", "l", "2")
	checkCommand(t, requests, conn.BLPop(250*time.Millisecond, "l", "m").Exec, "BLPOP", "l", "m", "0.25")
	checkCommand(t, requests, conn.BRPop(0, "l", "m").Exec, "BRPOP", "l", "m", "0")
	lmpop := conn.LMPop("LEFT", "l", "m")
	checkCommand(t, requests, lmpop.Count(3).Exec, "LMPOP", "2", "l", "m", "LEFT", "COUNT", "3")
	checkCommand(t, requests, lmpop.Exec, "LMPOP", "2", "l", "m", "LEFT")
	checkCommand(t, requests, conn.LRange("l", 0, -1).Exec, "LRANGE", "l", "0", "-1")
	checkCommand(t, requests, conn.LLen("l").Exec, "LLEN", "l")
	checkCommand(t, requests, conn.LIndex("l", -1).Exec, "LINDEX", "l", "-1")
	checkCommand(t, requests, conn.LInsert("l", "BEFORE", "pivot", "value").Exec, "LINSERT", "l", "BEFORE", "pivot", "value")
	lpos := conn.LPos("l", "value")
	checkCommand(t, requests, lpos.Rank(-1).Count(0).MaxLen(4).Exec, "LPOS", "l", "value", "RANK", "-1", "COUNT", "0", "MAXLEN", "4")
	checkCommand(t, requests, lpos.Exec, "LPOS", "l", "value")
	checkCommand(t, requests, conn.LSet("l", 2, "x").Exec, "LSET", "l", "2", "x")
	checkCommand(t, requests, conn.LRem("l", -2, "x").Exec, "LREM", "l", "-2", "x")
	checkCommand(t, requests, conn.LTrim("l", 0, 1).Exec, "LTRIM", "l", "0", "1")
	checkCommand(t, requests, conn.LMove("l", "m", "RIGHT", "LEFT").Exec, "LMOVE", "l", "m", "RIGHT", "LEFT")
	checkCommand(t, requests, conn.BLMove("l", "m", "RIGHT", "LEFT", 125*time.Millisecond).Exec,
		"BLMOVE", "l", "m", "RIGHT", "LEFT", "0.125")

	checkCommand(t, requests, conn.SAdd("s", "a", "b").Exec, "SADD", "s", "a", "b")
	checkCommand(t, requests, conn.SRem("s", "a", "b").Exec, "SREM", "s", "a", "b")
	checkCommand(t, requests, conn.SIsMember("s", "a").Exec, "SISMEMBER", "s", "a")
	checkCommand(t, requests, conn.SMIsMember("s", "a", "b").Exec, "SMISMEMBER", "s", "a", "b")
	checkCommand(t, requests, conn.SMembers("s").Exec, "SMEMBERS", "s")
	checkCommand(t, requests, conn.SCard("s").Exec, "SCARD", "s")
	checkCommand(t, requests, conn.SPop("s", 2).Exec, "SPOP", "s", "2")
	checkCommand(t, requests, conn.SRandMember("s", -2).Exec, "SRANDMEMBER", "s", "-2")
	checkCommand(t, requests, conn.SMove("s", "t", "a").Exec, "SMOVE", "s", "t", "a")
	checkCommand(t, requests, conn.SDiff("s", "t").Exec, "SDIFF", "s", "t")
	checkCommand(t, requests, conn.SInter("s", "t").Exec, "SINTER", "s", "t")
	checkCommand(t, requests, conn.SUnion("s", "t").Exec, "SUNION", "s", "t")
	checkCommand(t, requests, conn.SScan("s", 9, "MATCH", "a*").Exec, "SSCAN", "s", "9", "MATCH", "a*")

	checkCommand(t, requests, conn.ZAdd("z", "NX", 1.5, "a", 2, "b").Exec, "ZADD", "z", "NX", "1.5", "a", "2", "b")
	checkCommand(t, requests, conn.ZRem("z", "a", "b").Exec, "ZREM", "z", "a", "b")
	checkCommand(t, requests, conn.ZScore("z", "a").Exec, "ZSCORE", "z", "a")
	checkCommand(t, requests, conn.ZMScore("z", "a", "b").Exec, "ZMSCORE", "z", "a", "b")
	zrange := conn.ZRange("z", "(1", "+inf", "BYSCORE", "LIMIT", 0, 4)
	checkCommand(t, requests, zrange.WithScores().Exec, "ZRANGE", "z", "(1", "+inf", "BYSCORE", "LIMIT", "0", "4", "WITHSCORES")
	checkCommand(t, requests, zrange.Exec, "ZRANGE", "z", "(1", "+inf", "BYSCORE", "LIMIT", "0", "4")
	checkCommand(t, requests, conn.ZRank("z", "a").Exec, "ZRANK", "z", "a")
	checkCommand(t, requests, conn.ZRevRank("z", "a").Exec, "ZREVRANK", "z", "a")
	checkCommand(t, requests, conn.ZCard("z").Exec, "ZCARD", "z")
	checkCommand(t, requests, conn.ZCount("z", "-inf", "(4").Exec, "ZCOUNT", "z", "-inf", "(4")
	checkCommand(t, requests, conn.ZIncrBy("z", 1.5, "a").Exec, "ZINCRBY", "z", "1.5", "a")
	checkCommand(t, requests, conn.ZPopMin("z", 2).Exec, "ZPOPMIN", "z", "2")
	checkCommand(t, requests, conn.ZPopMax("z").Exec, "ZPOPMAX", "z")
	checkCommand(t, requests, conn.ZRemRangeByRank("z", 0, -2).Exec, "ZREMRANGEBYRANK", "z", "0", "-2")
	checkCommand(t, requests, conn.ZRemRangeByScore("z", "-inf", 5).Exec, "ZREMRANGEBYSCORE", "z", "-inf", "5")
	checkCommand(t, requests, conn.ZScan("z", 7, "COUNT", 10).Exec, "ZSCAN", "z", "7", "COUNT", "10")

	checkCommand(t, requests, conn.GeoAdd("geo", "CH", 13.5, 38.5, "a").Exec, "GEOADD", "geo", "CH", "13.5", "38.5", "a")
	checkCommand(t, requests, conn.GeoPos("geo", "a", "b").Exec, "GEOPOS", "geo", "a", "b")
	checkCommand(t, requests, conn.GeoDist("geo", "a", "b", "km").Exec, "GEODIST", "geo", "a", "b", "km")
	checkCommand(t, requests, conn.GeoHash("geo", "a", "b").Exec, "GEOHASH", "geo", "a", "b")
	geo := conn.GeoSearch("geo", "FROMMEMBER", "a", "BYRADIUS", 20, "km")
	checkCommand(t, requests, geo.WithCoord().WithHash().WithDist().Exec, "GEOSEARCH", "geo", "FROMMEMBER", "a", "BYRADIUS", "20", "km", "WITHCOORD", "WITHHASH", "WITHDIST")
	checkCommand(t, requests, geo.Exec, "GEOSEARCH", "geo", "FROMMEMBER", "a", "BYRADIUS", "20", "km")
	checkCommand(t, requests, conn.GeoSearchStore("out", "geo", "FROMMEMBER", "a", "BYRADIUS", 20, "km", "STOREDIST").Exec,
		"GEOSEARCHSTORE", "out", "geo", "FROMMEMBER", "a", "BYRADIUS", "20", "km", "STOREDIST")

	checkCommand(t, requests, conn.XAdd("x", "*", "a", "b").Exec, "XADD", "x", "*", "a", "b")
	checkCommand(t, requests, conn.XLen("x").Exec, "XLEN", "x")
	checkCommand(t, requests, conn.XRange("x", "-", "+", "COUNT", 2).Exec, "XRANGE", "x", "-", "+", "COUNT", "2")
	checkCommand(t, requests, conn.XRevRange("x", "+", "-", "COUNT", 2).Exec, "XREVRANGE", "x", "+", "-", "COUNT", "2")
	checkCommand(t, requests, conn.XRead("COUNT", 2, "STREAMS", "x", "y", "0", "0").Exec, "XREAD", "COUNT", "2", "STREAMS", "x", "y", "0", "0")
	checkCommand(t, requests, conn.XReadGroup("g", "c", "STREAMS", "x", ">").Exec, "XREADGROUP", "GROUP", "g", "c", "STREAMS", "x", ">")
	checkCommand(t, requests, conn.XAck("x", "g", "1-0", "2-0").Exec, "XACK", "x", "g", "1-0", "2-0")
	checkCommand(t, requests, conn.XDel("x", "1-0", "2-0").Exec, "XDEL", "x", "1-0", "2-0")
	checkCommand(t, requests, conn.XTrim("x", "MAXLEN", "~", 10).Exec, "XTRIM", "x", "MAXLEN", "~", "10")
	checkCommand(t, requests, conn.XPending("x", "g", "-", "+", 2, "c").Exec, "XPENDING", "x", "g", "-", "+", "2", "c")
	checkCommand(t, requests, conn.XClaim("x", "g", "c", 15, "1-0", "JUSTID").Exec, "XCLAIM", "x", "g", "c", "15", "1-0", "JUSTID")
	checkCommand(t, requests, conn.XAutoClaim("x", "g", "c", 15, "0-0", "COUNT", 2).Exec, "XAUTOCLAIM", "x", "g", "c", "15", "0-0", "COUNT", "2")
	checkCommand(t, requests, conn.XGroup("CREATE", "x", "g", "0", "MKSTREAM").Exec, "XGROUP", "CREATE", "x", "g", "0", "MKSTREAM")
	checkCommand(t, requests, conn.XInfo("CONSUMERS", "x", "g").Exec, "XINFO", "CONSUMERS", "x", "g")

	checkCommand(t, requests, conn.Watch("a", "b").Exec, "WATCH", "a", "b")
	checkCommand(t, requests, conn.Unwatch().Exec, "UNWATCH")
	checkCommand(t, requests, conn.Multi().Exec, "MULTI")
	checkCommand(t, requests, conn.ExecTransaction().Exec, "EXEC")
	checkCommand(t, requests, conn.Discard().Exec, "DISCARD")
	checkCommand(t, requests, conn.EvalRaw("return #KEYS", 2, "a", "b", "x").Exec, "EVAL", "return #KEYS", "2", "a", "b", "x")
	checkCommand(t, requests, conn.EvalSHA("sha", 1, "a", "x").Exec, "EVALSHA", "sha", "1", "a", "x")
	checkCommand(t, requests, conn.Publish("channel", "message").Exec, "PUBLISH", "channel", "message")
	checkCommand(t, requests, conn.SPublish("channel", "message").Exec, "SPUBLISH", "channel", "message")
}

func checkCommand[R any](t *testing.T, requests <-chan []string, exec func() R, want ...string) {
	t.Helper()
	require.Empty(t, requests, "%s wrote before Exec", want[0])
	exec()
	select {
	case got := <-requests:
		require.Equal(t, want, got)
	default:
		t.Fatalf("command %q did not reach the server", want)
	}
}

func TestListCommandBuilders(t *testing.T) {
	for _, protocol := range []redix.Protocol{redix.RESP2, redix.RESP3} {
		t.Run("RESP"+strconv.Itoa(int(protocol)), func(t *testing.T) {
			pool := integrationPool(t, protocol)
			conn, err := pool.GetCmdWithCtx(t.Context())
			require.NoError(t, err)
			defer conn.Close()

			prefix := integrationKey("list-cmd")
			list, dest, missing := prefix+":list", prefix+":dest", prefix+":missing"
			t.Cleanup(func() {
				cleanup := pool.GetCmd()
				defer cleanup.Close()
				_, _, err := cleanup.Del(list, dest, missing).Exec().Get[int64]()
				require.NoError(t, err)
			})

			t.Run("insert and position", func(t *testing.T) {
				size, present, err := conn.LInsert(list, "BEFORE", "pivot", "value").Exec().Get[int64]()
				require.NoError(t, err)
				require.True(t, present)
				require.Zero(t, size)
				_, _, err = conn.RPush(list, "pivot", "other", "pivot").Exec().Get[int64]()
				require.NoError(t, err)
				size, _, err = conn.LInsert(list, "AFTER", "absent", "value").Exec().Get[int64]()
				require.NoError(t, err)
				require.EqualValues(t, -1, size)
				size, _, err = conn.LInsert(list, "BEFORE", "pivot", "value").Exec().Get[int64]()
				require.NoError(t, err)
				require.EqualValues(t, 4, size)

				pos, present, err := conn.LPos(list, "value").Exec().Get[int64]()
				require.NoError(t, err)
				require.True(t, present)
				require.Zero(t, pos)
				positions, found, err := conn.LPos(list, "pivot").Rank(-1).Count(0).Exec().MGet[int64]()
				require.NoError(t, err)
				require.Equal(t, []int64{3, 1}, positions)
				require.Equal(t, []bool{true, true}, found)
				_, present, err = conn.LPos(list, "pivot").MaxLen(1).Exec().Get[int64]()
				require.NoError(t, err)
				require.False(t, present)
			})

			t.Run("blocking pop and move", func(t *testing.T) {
				_, _, err := conn.RPush(dest, "10", "20", "30").Exec().Get[int64]()
				require.NoError(t, err)
				row, present, err := conn.BLPop(0, missing, dest).Exec().GetT2[string, int64]()
				require.NoError(t, err)
				require.Equal(t, redix.T2[string, int64]{V0: dest, V1: 10}, row)
				require.Equal(t, [2]bool{true, true}, present)
				row, present, err = conn.BRPop(0, missing, dest).Exec().GetT2[string, int64]()
				require.NoError(t, err)
				require.Equal(t, redix.T2[string, int64]{V0: dest, V1: 30}, row)
				require.Equal(t, [2]bool{true, true}, present)

				value, ok, err := conn.BLMove(dest, list, "LEFT", "RIGHT", 0).Exec().Get[int64]()
				require.NoError(t, err)
				require.True(t, ok)
				require.EqualValues(t, 20, value)
				tail, ok, err := conn.LIndex(list, -1).Exec().Get[int64]()
				require.NoError(t, err)
				require.True(t, ok)
				require.Equal(t, value, tail)

				_, present, err = conn.BLPop(20*time.Millisecond, dest).Exec().GetT2[string, int64]()
				require.NoError(t, err)
				require.Equal(t, [2]bool{}, present)
				_, ok, err = conn.BLMove(dest, list, "LEFT", "RIGHT", 20*time.Millisecond).Exec().Get[int64]()
				require.NoError(t, err)
				require.False(t, ok)
			})

			t.Run("multiple elements", func(t *testing.T) {
				_, _, err := conn.RPush(dest, "11", "12", "13").Exec().Get[int64]()
				require.NoError(t, err)
				pop := conn.LMPop("RIGHT", missing, dest)
				row, present, err := pop.Count(2).Exec().MGet[int64]()
				require.NoError(t, err)
				require.Equal(t, redix.T2[string, []int64]{V0: dest, V1: []int64{13, 12}}, row)
				require.Equal(t, []bool{true, true}, present)

				row, present, err = pop.Exec().MGet[int64]()
				require.NoError(t, err)
				require.Equal(t, redix.T2[string, []int64]{V0: dest, V1: []int64{11}}, row)
				require.Equal(t, []bool{true}, present)

				row, present, err = pop.Exec().MGet[int64]()
				require.NoError(t, err)
				require.Equal(t, redix.T2[string, []int64]{}, row)
				require.Nil(t, present)
			})

			t.Run("client cancellation", func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				blocked, err := pool.GetCmdWithCtx(ctx)
				require.NoError(t, err)
				defer blocked.Close()
				timer := time.AfterFunc(50*time.Millisecond, cancel)
				defer timer.Stop()

				_, _, err = blocked.BRPop(0, missing).Exec().GetT2[string, int64]()
				require.ErrorIs(t, err, context.Canceled)
			})
		})
	}
}

func TestCommandBuilderReplies(t *testing.T) {
	for _, protocol := range []redix.Protocol{redix.RESP2, redix.RESP3} {
		t.Run("RESP"+strconv.Itoa(int(protocol)), func(t *testing.T) {
			pool := integrationPool(t, protocol)
			conn, err := pool.GetCmdWithCtx(t.Context())
			require.NoError(t, err)
			defer conn.Close()

			prefix := integrationKey("cmd")
			list, hash, geo, stream, counter := prefix+":list", prefix+":hash", prefix+":geo", prefix+":stream", prefix+":counter"
			t.Cleanup(func() {
				cleanup := pool.GetCmd()
				defer cleanup.Close()
				_, _, err := cleanup.Del(list, hash, geo, stream, counter).Exec().Get[int64]()
				require.NoError(t, err)
				remaining, present, err := cleanup.Exists(list, hash, geo, stream, counter).Exec().Get[int64]()
				require.NoError(t, err)
				require.True(t, present)
				require.Zero(t, remaining)
			})

			t.Run("scalar, array and null", func(t *testing.T) {
				size, present, err := conn.RPush(list, "10", "20", "30").Exec().Get[int64]()
				require.NoError(t, err)
				require.True(t, present)
				require.EqualValues(t, 3, size)

				item, present, err := conn.LPop(list).Exec().Get[int64]()
				require.NoError(t, err)
				require.True(t, present)
				require.EqualValues(t, 10, item)

				items, found, err := conn.RPop(list, 2).Exec().MGet[int64]()
				require.NoError(t, err)
				require.Equal(t, []int64{30, 20}, items)
				require.Equal(t, []bool{true, true}, found)

				_, present, err = conn.LPop(list).Exec().Get[int64]()
				require.NoError(t, err)
				require.False(t, present)
			})

			t.Run("scan cursor and flat pairs", func(t *testing.T) {
				added, _, err := conn.HSet(hash, "included", int64(7), "other", int64(12)).Exec().Get[int64]()
				require.NoError(t, err)
				require.EqualValues(t, 2, added)

				var cursor uint64
				fields := make(map[string]int64)
				for {
					page, present, err := conn.HScan(hash, cursor, "MATCH", "inc*", "COUNT", 10).Exec().GetT2[string, redix.Value]()
					require.NoError(t, err)
					require.Equal(t, [2]bool{true, true}, present)
					items, err := page.V1.AsArray()
					require.NoError(t, err)
					require.Zero(t, items.Len()%2)
					for i := 0; i < items.Len(); i += 2 {
						field, _ := items.Get(i)
						value, _ := items.Get(i + 1)
						name, err := field.ToString()
						require.NoError(t, err)
						fields[name], err = value.ToInt64()
						require.NoError(t, err)
					}
					cursor, err = strconv.ParseUint(page.V0, 10, 64)
					require.NoError(t, err)
					if cursor == 0 {
						break
					}
				}
				require.Equal(t, map[string]int64{"included": 7}, fields)
			})

			t.Run("geo with hash, distance and coordinates", func(t *testing.T) {
				added, _, err := conn.GeoAdd(geo, 13.361389, 38.115556, "Palermo").Exec().Get[int64]()
				require.NoError(t, err)
				require.EqualValues(t, 1, added)
				rows, err := conn.GeoSearch(geo, "FROMMEMBER", "Palermo", "BYRADIUS", 1, "km").
					WithCoord().WithHash().WithDist().Exec().MGetT4[string, float64, int64, redix.GeoPos]()
				require.NoError(t, err)
				require.Len(t, rows, 1)
				require.Equal(t, [4]bool{true, true, true, true}, rows[0].V1)
				row := rows[0].V0
				require.Equal(t, "Palermo", row.V0)
				require.InDelta(t, 0, row.V1, 0.001)
				require.Positive(t, row.V2)
				require.InDelta(t, 13.361389, row.V3.Lng, 0.00001)
				require.InDelta(t, 38.115556, row.V3.Lat, 0.00001)
			})

			t.Run("stream batches", func(t *testing.T) {
				id, present, err := conn.XAdd(stream, "1-0", "name", "Ada").Exec().Get[string]()
				require.NoError(t, err)
				require.True(t, present)
				require.Equal(t, "1-0", id)

				batches, err := conn.XRead("STREAMS", stream, "0").Exec().GetMap[string, redix.Value]()
				require.NoError(t, err)
				require.Len(t, batches, 1)
				entries, err := batches[stream].AsArray()
				require.NoError(t, err)
				require.Equal(t, 1, entries.Len())
				entry, _ := entries.Get(0)
				fields, err := entry.AsArray()
				require.NoError(t, err)
				entryID, ok := fields.Get(0)
				require.True(t, ok)
				gotID, err := entryID.ToString()
				require.NoError(t, err)
				require.Equal(t, id, gotID)

				_, present, err = conn.XRead("STREAMS", stream, id).Exec().Get[redix.Value]()
				require.NoError(t, err)
				require.False(t, present)
			})

			t.Run("transaction and Lua", func(t *testing.T) {
				status, _, err := conn.Multi().Exec().Get[string]()
				require.NoError(t, err)
				require.Equal(t, "OK", status)
				queued, _, err := conn.IncrBy(counter, 4).Exec().Get[string]()
				require.NoError(t, err)
				require.Equal(t, "QUEUED", queued)
				queued, _, err = conn.Get(counter).Exec().Get[string]()
				require.NoError(t, err)
				require.Equal(t, "QUEUED", queued)
				values, present, err := conn.ExecTransaction().Exec().MGet[int64]()
				require.NoError(t, err)
				require.Equal(t, []int64{4, 4}, values)
				require.Equal(t, []bool{true, true}, present)

				value, found, err := conn.EvalRaw("return tonumber(redis.call('GET', KEYS[1])) + tonumber(ARGV[1])", 1, counter, 3).
					Exec().Get[int64]()
				require.NoError(t, err)
				require.True(t, found)
				require.EqualValues(t, 7, value)
			})
		})
	}
}

func TestHashExpiryBitmapAndHyperLogLogBuilders(t *testing.T) {
	for _, protocol := range []redix.Protocol{redix.RESP2, redix.RESP3} {
		t.Run("RESP"+strconv.Itoa(int(protocol)), func(t *testing.T) {
			pool := integrationPool(t, protocol)
			conn, err := pool.GetCmdWithCtx(t.Context())
			require.NoError(t, err)
			defer conn.Close()

			prefix := integrationKey("special-cmd")
			hash := prefix + ":hash"
			bits, mask, out := prefix+":bits", prefix+":mask", prefix+":out"
			left, right, merged := prefix+":left", prefix+":right", prefix+":merged"
			t.Cleanup(func() {
				cleanup := pool.GetCmd()
				defer cleanup.Close()
				_, _, err := cleanup.Del(hash, bits, mask, out, left, right, merged).Exec().Get[int64]()
				require.NoError(t, err)
			})

			t.Run("hash field expiry", func(t *testing.T) {
				wrote, present, err := conn.HSetEx(hash, "value", "old", "stable", "same").FNX().Exec().Get[bool]()
				require.NoError(t, err)
				require.True(t, present)
				require.True(t, wrote)
				wrote, _, err = conn.HSetEx(hash, "value", "skip", "new", "skip").FNX().Exec().Get[bool]()
				require.NoError(t, err)
				require.False(t, wrote)

				statuses, found, err := conn.HExpire(hash, 60, "value", "missing").NX().Exec().MGet[int64]()
				require.NoError(t, err)
				require.Equal(t, []int64{1, -2}, statuses)
				require.Equal(t, []bool{true, true}, found)
				statuses, _, err = conn.HExpire(hash, 60, "value").NX().Exec().MGet[int64]()
				require.NoError(t, err)
				require.Equal(t, []int64{0}, statuses)

				deadline := time.Now().Add(time.Minute).UnixMilli()
				statuses, _, err = conn.HPExpireAt(hash, deadline, "value").XX().Exec().MGet[int64]()
				require.NoError(t, err)
				require.Equal(t, []int64{1}, statuses)
				times, _, err := conn.HPExpireTime(hash, "value", "stable", "missing").Exec().MGet[int64]()
				require.NoError(t, err)
				require.Equal(t, []int64{deadline, -1, -2}, times)

				wrote, _, err = conn.HSetEx(hash, "value", "updated").FXX().KeepTTL().Exec().Get[bool]()
				require.NoError(t, err)
				require.True(t, wrote)
				times, _, err = conn.HPExpireTime(hash, "value").Exec().MGet[int64]()
				require.NoError(t, err)
				require.Equal(t, []int64{deadline}, times)

				fields, found, err := conn.HGetEx(hash, "value", "missing").Persist().Exec().MGet[string]()
				require.NoError(t, err)
				require.Equal(t, []string{"updated", ""}, fields)
				require.Equal(t, []bool{true, false}, found)
				ttls, _, err := conn.HTTL(hash, "value", "missing").Exec().MGet[int64]()
				require.NoError(t, err)
				require.Equal(t, []int64{-1, -2}, ttls)
			})

			t.Run("bitmap and bitfield", func(t *testing.T) {
				old, present, err := conn.SetBit(bits, 3, 1).Exec().Get[bool]()
				require.NoError(t, err)
				require.True(t, present)
				require.False(t, old)
				bit, _, err := conn.GetBit(bits, 3).Exec().Get[bool]()
				require.NoError(t, err)
				require.True(t, bit)
				first, _, err := conn.BitPos(bits, 1, 0, 7, "BIT").Exec().Get[int64]()
				require.NoError(t, err)
				require.EqualValues(t, 3, first)

				_, _, err = conn.SetBit(mask, 3, 1).Exec().Get[int64]()
				require.NoError(t, err)
				size, _, err := conn.BitOp("AND", out, bits, mask).Exec().Get[int64]()
				require.NoError(t, err)
				require.EqualValues(t, 1, size)
				count, _, err := conn.BitCount(out, 0, 7, "BIT").Exec().Get[int64]()
				require.NoError(t, err)
				require.EqualValues(t, 1, count)

				results, found, err := conn.BitField(out).Set("u8", 0, 255).Overflow("FAIL").
					IncrBy("u8", 0, 1).Get("u8", 0).Exec().MGet[int64]()
				require.NoError(t, err)
				require.Equal(t, []int64{16, 0, 255}, results)
				require.Equal(t, []bool{true, false, true}, found)
				results, found, err = conn.BitFieldRO(out).Get("u8", "#0").Get("i8", 0).Exec().MGet[int64]()
				require.NoError(t, err)
				require.Equal(t, []int64{255, -1}, results)
				require.Equal(t, []bool{true, true}, found)
			})

			t.Run("hyperloglog", func(t *testing.T) {
				changed, present, err := conn.PFAdd(left, "a", "b").Exec().Get[bool]()
				require.NoError(t, err)
				require.True(t, present)
				require.True(t, changed)
				changed, _, err = conn.PFAdd(left, "b").Exec().Get[bool]()
				require.NoError(t, err)
				require.False(t, changed)
				_, _, err = conn.PFAdd(right, "b", "c").Exec().Get[bool]()
				require.NoError(t, err)

				union, _, err := conn.PFCount(left, right).Exec().Get[int64]()
				require.NoError(t, err)
				require.EqualValues(t, 3, union)
				status, _, err := conn.PFMerge(merged, left, right).Exec().Get[string]()
				require.NoError(t, err)
				require.Equal(t, "OK", status)
				count, _, err := conn.PFCount(merged).Exec().Get[int64]()
				require.NoError(t, err)
				require.Equal(t, union, count)
			})
		})
	}
}
