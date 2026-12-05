# 执行进度与验收记录

依据：Qoder 的 `/home/macro/.qoder/plans/rough-crest-gannet.md`，仓库快照见
[execution-plan.md](execution-plan.md)。记录日期：2026-12-05。

此前既定范围内的 M2 剩余能力、M3、M4 与 M5 工程项已完成；M5 扩展的
`CGO_ENABLED=0` native TCP SQL 已完成第一批端到端验收（两版本 DDL/DML 与 10k
行跨批次单表查询），通用 SQL planner 仍在扩展。

## 本次补齐的工作

| 阶段 | 交付 | 验证 |
|---|---|---|
| M2 剩余项 | `td.WriteRawBlock`；原生会话可不配置 adapter；缺少 SQL 路由时返回 `ErrSQLRequiresAdapter` | 两代服务器读块→原生写入→SQL 读回，覆盖中文和 NULL；保留 decimal 原始 mantissa |
| M3 | `tmq.Consumer` 的 subscribe/poll/commit/seek、心跳、epoch 分区刷新；poll 分派数据/数据+建表/元数据/批量元数据四种应答并推进位置；补齐数据、元数据、raw 与 legacy 协议编解码 | 两代服务器消费结果均与官方 `af/tmq` 对齐（同 topic 三行全量逐行比对）；元数据消息可提交且下一次 poll 从其位置续读；旧 epoch 提交被拒；Close 取消无限订阅等待；首帧/数据报头与真实服务端核对 |
| M4 | 原生 `CreateStable`、`CreateTagIndex`、`DropTable` | 两代服务器建超表及索引→原生写子表→WS SELECT→删子表及超表 |
| M5 | SCRAM-SHA-256、可配置出站 LZ4、模糊测试、三后端兼容性套件、文档与来源声明 | RFC 7677 向量与完整假服务器互认证；两代压缩首帧/后续帧；native/WS/CGO 数据交叉验证；三个 fuzz 各 10 分钟 |
| TMQ 元数据 JSON | `internal/cjson`（cJSON 打印器）与 `internal/metajson`（逐类型渲染），公开入口 `tmq.Message.JSONMeta()`；`proto` 侧补齐 create/alter/delete 元数据解码，alter table 渲染按 3.3/3.4 两代分别实现 | 两代实服上由本驱动写入的 9 语句 DDL 脚本，Go 消费者与 `tmq_get_json_meta` 各 8 条记录字节一致；`TestEncodeDropTableTail` 与两代渲染/错误用例固化差异；`FuzzPrint` 10 分钟 |

保留执行计划已明确的范围：SRow 行格式只在公开
`stbInterlaceMode/bindRowFormat` 时实现；当前列式写入不依赖该格式。

## 验证命令与结果

- `go test ./...`：通过。
- `go test -race ./...`：通过；生命周期精简后也重新检查了受影响包。
- `go vet ./...`：通过。
- `make lint`（`golangci-lint v2.7.2 run`）：0 issues。测试中的 best-effort Close/Exec
  清理和刻意传入 nil context 的既有断言有明确 lint 规则；生产错误路径保留关闭错误。
- `CGO_ENABLED=0 go test -coverpkg=./... -coverprofile=... ./...`：总语句覆盖率
  **81.2%**（跨包统计；只按各包自身测试统计为 74.8%）。
- `scripts/check-no-cgo.sh`：通过实际 CGO 依赖检查及 `CGO_ENABLED=0` 构建。
- `scripts/compat.sh`（`make compat`）：在 `td-go-td336` / `td-go-td344` 内运行完整原生
  live 套件及 TMQ 消费，再运行 `bench` 的三后端测试与官方消费者对比：两代全部通过。
- `make live`：proto / wsx / td / driver 的完整双版本实服回归全部通过。
- 独立 Python golden 生成器已重新生成并通过 Go 协议测试。

Fuzz 实测（每项 600 秒，12 worker —— 工具链按 GOMAXPROCS 选定）：

| 目标 | 执行次数 | 结果 |
|---|---:|---|
| `rawblock.FuzzRawBlockDecode` | 23,330,090 | PASS |
| `wire.FuzzDecoder` | 30,635,801 | PASS |
| `transport.FuzzDecodeFrame` | 19,851,265 | PASS |
| `cjson.FuzzPrint` | 28,330,186 | PASS |
| 合计 | **102,147,342** | 累计 40 分钟 |

## 发布边界

### 后续方向：纯 Go native SQL（进行中）

用户最新要求覆盖此前“SQL 和数据库创建继续由 adapter 提供”的边界：SQL parser/planner/
scheduler 需转换为 Go，在 `CGO_ENABLED=0` 下通过 native TCP 执行，不加载 `libtaos*.so`。
目前 `Exec` 已支持 literal `INSERT ... VALUES`、`CREATE DATABASE`、`DROP DATABASE` 和
`DROP TABLE`，并在 3.3.6.0/3.4.4.2 实服通过。本轮新增 native-only `SELECT` 的有限 SQL
解析、单表扫描计划编码、query/fetch 请求和公开 `Query` 接入。native-only `SELECT ts, sample`
在 3.3.6.0 与 3.4.4.2 容器中均读回 `sample=42`。根因是 3.3 旧版 scan `ColumnNode` 内层
`dataBlockId/slotId` 未按 C planner `addDataBlockSlots` 写入真实输出 slot；修复后两版返回值一致。
当前已验收简单单表直接列扫描/投影、timestamp 范围过滤、ORDER BY ts 和结果层 LIMIT（每版本 10,000 行，跨 4096 行 fetch 批次），通用 parser/planner/scheduler、聚合、
超级表跨 vgroup 时序查询尚未完成；不宣称完整 native SQL。完整范围与源码对照见
[native-client-go-port.md](native-client-go-port.md)。

时序 SQL 兼容性矩阵见 `td/native_timeseries_matrix_live_test.go`，已在 3.3.6.0 与
3.4.4.2 实服通过 taosadapter 验证聚合、时间窗口/分区、diff/derivative/irate/twa、
percentile/stddev/leastsquares、top/bottom、elapsed 与 last_row。该矩阵用于服务器
语法回归；native planner 仍仅覆盖上文列出的单表投影、时间范围、排序和 LIMIT。

- TMQ 公共消费者面向 `CREATE TOPIC ... AS SELECT ...` 数据主题，采用显式提交，
  并已公开元数据记录（`Message.Metas` 与 `Message.CreateTables`，即 DDL 与自动建表请求的
  编码原文与其 `msgtype`）。服务端 `tmq_get_json_meta` 的逐类型 JSON 渲染已移植到
  `internal/metajson`（打印器为 `internal/cjson`），公开入口为 `Message.JSONMeta()`；
  `bench` 的 `TestTMQJsonMetaMatchesCGO` 用同一条 9 语句 DDL 脚本（create stable/child、
  自动建表、两条 stable alter、set tag、delete、drop table、drop stable）在 3.3.6.0 与
  3.4.4.2 实服上逐条比对，两代各 8 条元数据记录与 CGO 输出字节一致。有意分歧（拒绝渲染
  action 20 的 WHERE、拒绝 DECIMAL/JSON 标签值等）见
  [native-client-go-port.md](native-client-go-port.md) 的边界一节。
  快照复制和 raw-data 消费尚未公开。
  连接或心跳失败后，应用重新打开消费者、订阅并从已提交位置恢复；没有承诺透明重连。
- SCRAM 要求服务端具备 `MND_AUTH_SASL` 扩展，并启用接受令牌的 `forceScram` 配置。标准向量和完整假服务端互认证已通过；
  当前两个 stock 镜像未作为 SASL-enabled 服务端验收环境，不能把其他 live 测试的成功
  表述成 SASL 实服认证通过。该部署检查仍需匹配的服务端构建。
- 基准与兼容性测试的 CGO 代码位于嵌套 `bench` 模块，不进入根模块的依赖图。
- 本地 release tag 与远端发布是两个操作；未执行远端 push 或外部发布。
