# 后续功能优化

## 优先处理

- [ ] **统一集群命令的路由与重定向。** 当前只有尚未绑定的 `Cmd` 会自动跟随重定向，`CmdWithCtx` 和已绑定的 `Cmd` 走其他路径。明确普通查询与显式 `Bind` 的行为，为 `FCALL`、`FCALL_RO` 补充键位置规则。验证 `MOVED`、`ASK`、取消等待以及流水线和事务的节点绑定。[查询入口](redix/query.go) · [命令路由](redix/cluster_conn.go) · [重定向](redix/cluster_retry.go)
- [ ] **隔离普通命令回复和 Pub/Sub 事件。** 一条 `SUBSCRIBE a b` 会产生两条确认，普通命令路径的计数按发送命令数递增。优先确保两条确认都由订阅路径消费，后续 `GET` 能收到自己的回复。验证 RESP2 和 RESP3，以及普通、模式和分片订阅。另行处理 RESP3 异步 push 的交付与订阅断线后的恢复。[连接读写](redix/conn.go) · [RESP3](redix/resp3.go) · [Pub/Sub](redix/pubsub.go)

## 随使用场景补齐

- [ ] **集群全量扫描。** 增加遍历主节点的 `SCAN` 入口，分别保存每个节点的游标，并明确扫描期间拓扑变化的处理方式。当前 `Cmd("SCAN", ...)` 只扫描所连接的节点。[集群](redix/cluster.go)
- [ ] **Sentinel 连接入口。** 支持发现当前主节点，并在主节点切换后重新获取连接。验证故障切换后的连接池恢复。[连接池](redix/pool.go)
- [ ] **补齐 `Value` 对复杂 RESP3 回复的访问。** 当前 `Value.AsArray()` 可遍历数组与 Map，任意嵌套位置的 Set 和 Push 缺少同等的公开遍历入口。顶层 Attributes 会在读取时去除，嵌套 Attributes 也缺少公开的解包接口。补齐这些能力后，调用方可以遍历 Lua、模块和动态命令返回的混合结构。[Value](redix/value.go) · [RESP3](redix/resp3.go)

## 暂缓

- 跨槽批量命令由业务层按槽拆分并合并结果，可使用 `Slot` 和 `SplitBySlot`。
- `GetStruct` 保留为后续选项。当前通过 `GetMap`、元组或 `Value` 获取数据后，由业务层完成结构体映射。
