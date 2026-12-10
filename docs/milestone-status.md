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

P4 增加了可选 SRow 和 interlace，见下方 P4 记录。默认路径继续使用列式 submit。

## 验证命令与结果

### P4 进度（验收通过）

- `Stmt2.BindBatch` 原子校验整批绑定。`PrepareInsertWithOptions` 提供 `BindRowFormat` 和
  `Interlace`。行式 submit 按完整 schema 保留 NULL、NONE、空值和变长列，支持附加主键
  索引。同一 vgroup 的不同子表合并到一个 submit，可携带多个自动建表请求。
- `submit_rows_336.bin` 由 3.3.6.0 libtaos 的 `tBuildTSchema`、`tRowBuild` 和
  `tEncodeSubmitReq` 生成。Go 与金样逐字节一致，覆盖 tuple、稀疏索引、附加主键和空值。
- `TestLiveNativeStmt2RowFormats` 与 `TestLiveNativeStmt2InterlaceThroughput` 在
  3.3.6.0 和 3.4.4.2 通过。吞吐夹具每种模式写入 20 个子表、10,000 行，逐表读回
  500 行。本次两代实服行式单表提交约为 83 万和 98 万行/秒，interlace 约为 135 万和
  120 万行/秒。数据为同机器单次执行测量。
- 已取消的批量绑定在规划前退出。传输层在排队写入及写 socket 时响应 context，
  已发出但未确认的写请求保留原错误与已确认行数。

### P5 进度（验收通过）

- TDengine 2.6.0.12 在独立容器验收了 CM_SHOW/CM_RETRIEVE、提前 Close、重复 Close，
  以及普通表和超级表的时间范围 DELETE。2.6 单表/子表订阅按 timestamp 推进，
  新写入行在下一轮按序推送，取消回调后原连接保持可用。
- 两套 3.x 实服已通过 native SHOW、时间范围 DELETE、心跳 `KILL QUERY` 和重复 Close。
  DELETE 用 vnode scan/aggregate/deleter 计算受影响行数，验收覆盖重复删除返回 0
  以及剩余行逐条读回。普通查询取消时释放调度任务，同时保留主错误。
- 3.3.6.0 和 3.4.4.2 均在隔离三节点、三副本夹具上验收。强制结束原主节点 taosd 后，
  同一个 Go 会话经心跳重新 CONNECT，并向新的 vnode leader 写入。原节点重启后恢复为
  ready，三个副本进度一致，两条测试行均可读回。3.4 初次容器 DNS 失效的夹具已用固定
  测试端点重建并重跑通过。
- 两代 3.x 实服均通过密码轮换和 `ReauthenticateNative`，3.3 通过心跳的 USER_AUTH
  记录获取密码版本，3.4 采用服务端的失效通知。native TMQ 的 Subscribe/Poll/Commit
  在两代实服通过。驱动在派发前对死亡连接返回 `driver.ErrBadConn`，已派发而结果未知
  的写入保留原错误，避免 `database/sql` 自动重放。
- 最终回归通过 `CGO_ENABLED=0 go test ./...`、`go test -race ./...`、
  `go vet ./...` 和 `git diff --check`。2.6 的 P3 拓扑注入在重新建立的
  2010 子表、三 vgroup 夹具上复测，通过 query 和 FETCH 两条路径；2.6 SMemRow
  写入及自动建表也在隔离实例重跑通过。
- Bug 修复复核：补齐 2.6 `SRetrieveTableRsp.compressed` 的逐列 FETCH 解码（BOOL、整数、
  TIMESTAMP、FLOAT/DOUBLE、BINARY/NCHAR/JSON 的 LZ4/raw 编码），并修正响应 `compLen`
  只计压缩列体、不包含列长度表的解析校验。协议与畸形输入测试覆盖奇偶行数和 BOOL NULL；
  随后在一次性 2.6.0.12 容器启用 `compressColData=0` 做 native 冒烟时，真实单行 FLOAT 响应
  暴露奇数行尾部 dummy delta 未消费的问题，已按 C 编码规则修复。压缩模式下 CONNECT/heartbeat、
  单行多类型投影、stable 子表查询及 10,000 行多批 FETCH 均通过；SHOW/DELETE 与订阅取消 live
  回归也通过。全量 no-cgo/race、vet、gofmt、diff-check 通过。原有挂载持久卷的 2.6 容器未启动或改动。


### P2 进度（验收通过）

- 2026-12-10：P2 执行清单的协议编码、planner 元数据绑定、跨 vgroup typed-key partial 累加/排序、Rows2x 分页与句柄回收，以及 3-vgroup GROUP BY/FILL 对拍均已完成。STATE_WINDOW 在新建的隔离 2.6.0.12 容器上复验：COUNT/SUM/AVG、MIN/MAX、FIRST/LAST、STDDEV、SPREAD 的每段结果与 C CLI 一致；子表 FIRST/LAST 的 `LIMIT 1 OFFSET 1` 返回 `[8,10]`，`LIMIT 0` 不 FETCH，`LAST_ROW` 按 C client 规则以 `Err2xOutsideSubset` 拒绝。`CGO_ENABLED=0 go test ./...`、`go test -race ./...`、`go vet ./...` 与 `git diff --check` 全绿。PARTITION 在 2.6 C client 中本身返回 syntax error，故维持结构化拒绝，不作为未完成能力。

- 2026-12-10：新增可复建的 2010 子表 fixture，确认覆盖 3 个 vgroup。普通列 GROUP BY、stable TAG GROUP BY、隐藏分组键与跨 vgroup FILL NULL/VALUE 均与 2.6 C CLI 逐行一致；stable HYPERLOGLOG/RATE 分别为 1006/1011，跨 vgroup 结果也一致。普通/stable 单 vgroup GROUP BY 与排序、嵌套和负数常量算术表达式回归通过。stable MODE 与 PARTITION 另有下文记录。
- 同 fixture 继续验收 P3 stable fan-out：HYPERLOGLOG/RATE/STDDEV、TOP/BOTTOM 以及带 `ts` 投影的全局排序 LIMIT 均与 C CLI 逐列一致，FETCH 次数均为 2。INTERVAL 1s 的 FILL NULL/VALUE/PREV/NEXT/NONE 和 NULL 的全局 LIMIT 1 OFFSET 1 也逐行一致（1005/1005/NULL、504510/504510/7、PREV 末窗 1005、NEXT 末窗 NULL），均为 2 FETCH。查询夹具在 `scripts/td260agg` 的 `stable-agg-vgroup` 与 `stable-fill-vgroup` 模式。
- 2026-12-10：稳定表两轮 STDDEV 窗口路径在 2-vgroup `p3meters` fixture 上补齐实服对拍；两个 1s 窗口均为
  STDDEV `290.118366648`、COUNT 1005，`LIMIT 1`、`LIMIT 0`、`LIMIT 1 OFFSET 1`、越界 `OFFSET 9` 与 C CLI
  的行数、起点和值相同；LIMIT 0 为 0 FETCH，其余各为 2 FETCH。
- STATE_WINDOW 白名单复核确认 2.6 C CLI 拒绝 `last_row(v)`；Go 已将其从 STATE_WINDOW 子集移除，离线边界测试通过。
  随后用现有 `tdgo_state_window` fixture 发起原已通过的 `COUNT/SUM/AVG` live 查询时连接 EOF，容器退出 139；
  只读 Docker 状态确认服务已退出，近 5 分钟日志无可用崩溃细节。没有重启容器或再次发送该 SQL；后续 live 验收
  等待用户决定是否授权恢复服务，离线任务继续。

- 2026-12-09：单普通表数值投影新增 `+ - * /` scalar expression tree，右侧可为数值常量或数值列
  （`TSDB_FUNC_SCALAR_EXPR` + BINARY expr-tree 参数）。单运算符表达式已在 2.6.0.12 `tdgo_fan2.f1`
  实测；嵌套/多运算符表达式支持显式 `AS` 别名，解析优先级、括号、表达式树以及 schema 顺序读取列
  已有离线测试，并已加入 `scalar-arithmetic` 实服夹具用例 `(voltage + 2.5) * current as ratio`
  （期望值 2458.5、4903.5）与负数常量 `voltage + -1`；待 2.6 实服恢复后对拍。混合投影、stable
  和窗口组合明确拒绝；ORDER BY 只接受 ts。2026-12-10 容器恢复后完成嵌套表达式与负数常量的 2.6 实服对拍，结果为 `[2458.5,4903.5]` 与 `[220,230]`。
- 2026-12-09：WHERE 条件新增 `OR`，以扁平条件链记录连接符并按 AND 优先于 OR 构建 2.6 expr tree；
  时间范围与 OR 混用、stored-column 与 tag 条件跨域 OR 明确拒绝。优先级树 golden、解析边界和
  planner 单测通过；`tdgo_fan2.f1` 的 `voltage < 222 OR voltage > 230 AND voltage > 230`
  实服返回 `[221, 231]`，符合 SQL 优先级。
- 2026-12-09：普通列 `IN (literal, ...)` 已解析为单个分组条件，规划时展开成相等判断的 OR 子树，
  再与外层 AND/OR 保持正确分组；时间戳 IN 和空/畸形列表拒绝。`tdgo_fan2.f1` 的
  `voltage IN (221,231)` 与 C CLI 返回相同两行；编码结构单测通过。
- 2026-12-09：WHERE `LIKE` 映射到 2.6 `TSDB_RELATION_LIKE` 节点；stable TAG 过滤
  `location LIKE 'city1'` 在 `tdgo_fan2` 返回 `[221,231]`，与 C CLI 逐行一致。parser 和 planner
  定向测试通过。
- 2026-12-09：普通列 `BETWEEN low AND high` 编码为闭区间 `>= AND <=` 的分组子树，
  可正确嵌入外层 AND/OR 条件；时间戳 BETWEEN 与畸形边界拒绝。`tdgo_fan2.f1` 的
  `voltage BETWEEN 220 AND 230` 返回 `[221]`，与 C CLI 一致。
- 2026-12-09：stable/normal GROUP BY fan-out 改为 FETCH 到一行就按 typed key 累加，丢弃原始 partial
  行；byte-slice 分组键在保留时复制，避免保留整个 fetch block。增量合并、重复分组和键生命周期
  单测通过。此 refactor 需在 2.6 fixture 恢复后重跑 group-normal/stable-group 实服回归。
- 2026-12-09：分组键排序在调用排序器前先检查每列键类型一致，避免排序比较器遇到异构键时违反排序契约；
  NULL 仍可与同列任意单一非 NULL 类型并存。类型混杂错误和升/降序用例通过，全量 Go suite 通过。
- 2026-12-09：增量分组归并中的 FIRST/LAST 获胜值改为复制进 accumulator，避免保留或受 FETCH 原始缓冲区
  复用影响；分组 merger 对输入键和 `Rows()` 返回键都做所有权隔离；新增缓冲复用与返回值突变回归。
- 2026-12-09：分组 COUNT/SUM partial 累加现在拒绝非数值 wire cell 与有符号整数溢出，并用
  `Err2xWireFormat` 显式报告；COUNT 拒绝负值/浮点 partial，AVG 校验 count 非负及溢出，SUM 校验
  result flag；数值合并、AVG/MIN/MAX/SPREAD/FIRST/LAST 混合 partial、短分组行、未支持聚合函数、
  畸形 partial 与溢出回归通过。
  最近一次零 CGO 全量测试、`go vet ./...` 和 `git diff --check` 均通过。
- 2026-12-09：WHERE literal 编码增加列类型校验，避免数字常量用于 BINARY、字符串用于数值列、
  数字用于 BOOL 等组合被错误序列化后交给服务端；类型不匹配在发请求前返回子集错误，边界单测通过。
- 2026-12-09：核实 C CLI 接受 `!=`，但 Go 的关系节点试发后 native 连接返回 EOF；只读查看容器日志发现
  紧随探测的 `taosd` 崩溃栈为 `qFilter.c:2035 filterAddUnitRange` 的
  `type == TSDB_DATA_TYPE_BOOL` 断言失败，随后 SIGABRT、容器 exit 134。时间线高度相关，按该报文触发
  服务端崩溃处理：Go parser 继续在发送前拒绝 `!=`，并增加 `!=`/`<>` parser 回归，不再对容器重试。
- 同次只读检查确认 `/var/lib/taos` 使用 Docker 持久卷；但重启可能再次执行崩溃恢复流程。在用户明确授权前
  不启动容器、不操作数据目录。后续离线工作继续推进。

### P3 进度（已完成）

- 2026-12-09：排序 fan-out 的 `LIMIT + OFFSET` 加入 int64 wire 范围校验与边界单测；
  排序归并拒绝错误类型/索引的时间键；MIN/MAX、SPREAD 区分 NULL/无结果与畸形 partial，避免
  静默吞掉损坏数据；TOP/BOTTOM 拒绝负 partial 行数；Rows Close 缺少可释放连接时返回 `ErrClosed`，
  并保持重复 Close 幂等。
  相应单测、最新 `CGO_ENABLED=0 go test ./...` 与 `git diff --check` 均通过。
- 2026-12-09：`Rows2x` 句柄释放依赖收窄为 `QueryLegacy/FetchLegacy` 接口，并新增 fake FETCH
  覆盖跨 subs/seq/merge 结构的重复 `(vgroup,qhandle)` 去重、已完成句柄跳过，以及主 FETCH 错误与
  free 错误同时保留；定向 `go test ./td -run 'Rows2xReleaseActive|Rows2xFailJoins'` 通过。
- 2026-12-09：stable INTERVAL 全局 partial 合并后补窗已实现，支持 NULL/VALUE/PREV/NEXT/NONE，
  并在补窗后统一应用 OFFSET/LIMIT；新增空输入、NONE、窗口对齐与边界覆盖。针对本次新用例的
  `CGO_ENABLED=0 go test ./td -run 'TestLegacy2xFill'` 与 `git diff --check` 通过。未提权的全量测试
  因监听 `127.0.0.1:0` 受限而失败，随后获准在沙箱外重跑，`CGO_ENABLED=0 go test ./...` 全绿。
  此前 Docker 只读检查曾显示 2.6 容器在线，但无现成跨 vgroup fixture；该实现仍待 C client 金样和至少双
  vgroup native 实服验收；该缺口已于 2026-12-10 在 3-vgroup fixture 上补齐，涵盖 NULL/VALUE/PREV/NEXT/NONE 与分页。
- 2.6.0.12 实服 `tdgo_fan2` 上，STDDEV mixed 的三条查询返回值与 C CLI 基线一致。
  该库 `vgroups=1`，不能作为 P3 跨 vgroup 验收。
- C CLI 已确认 stable INTERVAL `FILL(NULL)` 合法；1 秒范围、200ms 窗口返回首窗 count=12、
  其余四窗 NULL。`TZ=UTC TD260AGG_CASE=stable-fill` 在 2.6 单 vgroup fixture 上通过
  NULL/VALUE/PREV/NEXT 及 LIMIT/OFFSET，与 C CLI 对拍；FILL(NONE) 当时只有离线覆盖。容器恢复后现已通过
  3-vgroup fixture 对拍 NULL/VALUE/PREV/NEXT/NONE 与 LIMIT/OFFSET（详见 2026-12-10 记录）。C 源码显示 Fill
  属于 global merge plan；stable vnode FILL 报文已有 `legacy_q_sw_fill_*.bin` C CLI 金样，3-vgroup 结果与分页也已逐行通过。
- 2026-12-09 曾无可用实服，导致跨 vgroup 验收搁置；2026-12-10 用户启动 `td-go-td260` 后已建立独立 fixture，
  不依赖临时 `VGROUPS` 参数或 `tdgo_fan6`。
- 2026-12-09：通过可访问的 2.6 C CLI 复核 stable 聚合边界：`tscMultiRoundQuery` 仅为
  `STDDEV_DST` 开启第二轮；`tdgo_fan2` 上 C CLI 接受 HYPERLOGLOG/MODE/RATE，拒绝 IRATE。
  Go 的 HYPERLOGLOG 已合并各 vnode 的 16,384 个寄存器并计算基数；本轮 `stable-hll` 在 2.6
  `tdgo_fan2` 实服返回 12，与 C CLI 基线一致；2010-child fixture 的 3-vgroup 结果为 1006，亦与 CLI 一致。本轮另接入 48B
  `SRateInfo` 解码和 RATE finalizer，单 vgroup 和 3-vgroup fixture 均与 C CLI 一致，后者为 1011。MODE 仍返回
  `Err2xOutsideSubset`，因为 CLI 的结果为 NULL 而 Go partial 原型会选出非空值；该差异在 2026-12-10 按源码继续调查并修复，见下文。
- 对 MODE 的 2.6 BINARY partial 已完成离线布局/计数合并原型和畸形输入测试；但 C CLI 在当前 fixture
  对 `mode(current)`（子表 `f1` 和超表 `meters`）均返回 NULL，而 Go 按 partial 频次合并得到 26。
  当时因无法与 C client 对齐，stable MODE 仍明确拒绝；此状态于 2026-12-10 修复并实服对拍，见下方记录。
- 2026-12-10：对比子表 `mode(current)`（值重复时返回 0）和 stable `mode(current)`（返回 NULL），并读取 2.6 源码确认 stable MODE 使用 `MAX_MODE_INNER_RESULT_SIZE` 上限的 BINARY partial。Go 现用 `legacy2xModePartialBytes` 编码 partial 宽度、验证频次结构，并复刻 2.6 generic stable merge 的 NULL 终值；3-vgroup stable MODE 与 CLI 一致。stable IRATE 按 CLI 行为结构化拒绝。
- P3 拓扑变化路径已新增端到端 fake native conn 故障注入：`Client2x.Query` 在 fan-out 第二条 leg 开启时收到
  `VND_INVALID_VGROUP_ID`，以及所有 legs 已开启后首次 FETCH 收到 `TDB_TABLE_RECONFIGURE`，均验证旧句柄释放、
  重取 TABLE_META/TABLES_META、重建两条查询 leg 并成功完成；回归名为
-  `TestClient2xQueryRetriesFanoutAfterTopologyChangeAndReleasesOldHandle`。可选 live 注入测试也连接真实 2.6，
  在解码连接边界注入上述错误，验证真实元数据/查询句柄清理与刷新后 5 行查询成功。
-  同 fixture 的 FIRST/LAST 窗口平局曾暴露 C/Go 差异；对照 2.6 `tLoserTree` 和 `first_dist_func_merge` /
  `last_dist_func_merge` 后，Go 窗口 partial 现在按相同的 loser-tree 行顺序归并，并保留空 vgroup leg。`p3meters`
  两窗结果与 CLI `[0,0]`、`[996,996]` 逐列一致。空腿、部分 FETCH 清理和 stable FILL 报文金样已有离线覆盖，P3 验收通过。
  stable 多 vgroup 窗口矩阵与分页已逐行验收。详见
  [P3 执行清单](native-client-go-port.md#p3超级表-fan-out-与全局归并)。
- 2026-12-09：新增 ordered fan-out FETCH 故障注入回归，验证首个 vgroup FETCH 失败后，仍会向所有
  未完成句柄发送释放请求并保留主错误；这补齐一条离线错误路径，不替代协议级重定向或多 vgroup 实服验收。
- 2026-12-10：新增 Query 编排级拓扑错误测试，覆盖 query fan-out 中途和首次 FETCH 两种注入点；并在真实
  2.6 session 的 decoded native-conn 边界注入同类 RPC 错误，两个场景均刷新后成功返回 5 行并完成旧句柄回收。
  对照 2.6 loser-tree/first/last merge 源码，按真实跨 leg partial 顺序合并后，窗口 FIRST/LAST tie 与 C CLI 一致。
  全量
  `CGO_ENABLED=0 go test ./...`、`go vet ./...`、`git diff --check` 通过。2.6 live 回归重跑 stable 聚合/排序、
  stable FILL、普通/stable GROUP BY 与普通 FILL，均与既有 C CLI 基线逐列一致且每查询 2 FETCH；仍需在线服务端
  自主拓扑变更可作为后续集群级压力场景，P3 的客户端重定向错误处理验收已通过。
- 2026-12-09：`tdgo_fan2` 上 `COUNT(*)` 的稳定表过滤条件无匹配行时，C CLI 返回 0 行；Go fan-out
  原先合成一行 NULL。现当所有腿均无 partial 时返回空 Rows，live `stable-empty` 与 C 基线一致（1 次 FETCH）。

最近一轮回归中发现测试仍引用缺失的 `legacyStateWindowAggregateSupported`，已补回
2.6 STATE_WINDOW 聚合白名单函数；修复后 `CGO_ENABLED=0 go test ./...`、`go vet ./...`
及 `git diff --check` 均通过。

P2 增量回归：GROUP/PARTITION parser 边界、复杂投影表达式拒绝、`SGroupbyExpr/SColIndex`
字段校验及非法 group order 均已覆盖，零 CGO 全量测试与 vet 通过；这些属于 planner 接入前的
协议防护，不代表 GROUP/PARTITION 已能在 native 2.6 服务端执行。

2026-12-09 P2：补充 stable GROUP BY 的 `GroupCols`、`GroupByColumn` 与
`GroupOrderType` 编码尝试及协议回归校验（stable/group 标志、分组列数、顺序类型和 query type）。
`CGO_ENABLED=0 go test ./proto ./td` 通过（沙箱内运行受本地 TCP 监听限制，授权后在沙箱外通过）。
此记录仅代表本地编码覆盖，服务端尚未接受该请求，P2 仍未完成。

进一步读取 C CLI 抓包后确认 stable tag GROUP BY 的 queryType 是 `0x56`，descriptor 包含
`group_id` 的列 ID、tag 相对索引、tag 标志及列名，输出表达式数为 3。编码和测试已恢复为此金样；
此外抓包确认 `groupOrderType=1`，group key 和隐藏 TAG 表达式都使用完整 tag schema 的相对索引 1；
`groupbyColumn` 位于 header byte 24（tag 分组为 0），byte 25 `hasTagResults=1`。这些字段已修正并加断言；
此前推导的 `0x14` 不符合实包。最初请求仍返回 `QryInvalidMsg`，后续将 C CLI pcap 与 Go 实际请求逐字段
对照，补齐 grouped tag 输出函数 `TAG`、COUNT(*) 的普通列读取依赖，以及 454 字节零填充的
`SGroupbyExpr` 尾部，并确认 stable scan order/orderCol 沿用 C 的默认值 `1/0`。修正后 2.6.0.12
`tdgo_fan2` 查询返回 6 行，逐行
key/count/tag-result 为 `[[1,2,1], ... , [6,2,6]]`，与 C CLI 一致；该单 vgroup fixture 仍不能满足跨
vgroup 标准。

2026-12-09 P2：普通表 GROUP BY 抓包/实服回归继续推进。`OP_Groupby=8` 修正后，
`select voltage, count(*) from f1 group by voltage` 已返回 `[[221 1] [231 1]]`，与 C CLI 一致；
省略分组键的 `select count(*) from f1 group by voltage` 在 wire 上仍含隐藏键，现由 `Rows2x.Next`
按隐藏键前缀剥离，实服结果为 `[[1] [1]]`，字段只有 `count(*)`。普通 GROUP BY 验收脚本通过，
`CGO_ENABLED=0 GOCACHE=/tmp/td-go-gocache go test ./...` 与 `git diff --check` 通过。
stable GROUP BY 当时的 `QryInvalidMsg` 已由后续抓包比对定位并修复；3-vgroup 覆盖见 2026-12-10 记录。
后续按 stable tag GROUP BY 抓包修正隐藏 `TAG` 表达式的 `colIndex`：此前误用查询投影 tag 列索引，
现改为完整 tag schema 相对索引并将测试设置为 planner 的真实输入（`GroupKey=false, Fn=TAG`）。
协议测试及后续 stable GROUP BY 实服通过；隐藏 TAG 表达式索引修正是完整 wire 对齐的一部分。

2026-12-09 P2：首次在 2.6.0.12 上运行已有 STATE_WINDOW 专用验收夹具。Go 对
`COUNT/SUM/AVG` 的三个状态段结果 `[[2,6,3],[2,18,9],[1,15,15]]`、FIRST/LAST 的
`LIMIT 1 OFFSET 1` 结果 `[8,10]` 及 `LIMIT 0` 零 FETCH 均与 C CLI 基线一致；更正此前文档中
“SQL 结果层尚未接入”的过期状态。GROUP BY 跨 vgroup 现已完成实服对拍；PARTITION 因 2.6 C CLI 对语法本身报错而保留拒绝行为。

同日 2.6 C CLI 对普通表和子表 `PARTITION BY` 查询均返回 syntax error（含与 INTERVAL 组合的形式），
确认该版本不应由 native parser 接受此语法；Go 继续返回结构化 `ErrOutsideNativeSubset`，与目标 C
client 行为一致。

同日继续补齐 GROUP BY 合并排序：全部 vgroup partial 合并后按 typed group key 升序稳定排序，
再应用全局 OFFSET/LIMIT；排序对 NULL、数值、字符串和字节键有显式规则，并拒绝不同类型键混杂。
新增升/降序及错误类型单测，定向 `CGO_ENABLED=0 go test ./proto ./td -run
'Legacy(Group|Grouped)|LegacyStableGroupPlan|SortLegacyGroupedRows' -count=1` 通过。随后补上普通表
`GROUP BY key ORDER BY key [ASC|DESC]` 的解析、wire groupOrderType（DESC=2）和最终排序；`f1`
单 vgroup 的 `ORDER BY voltage DESC` 与 2.6 C CLI 一致。随后将分组键排序扩展到 stable tag，
`meters GROUP BY group_id ORDER BY group_id DESC` 在单 vgroup 返回 6 到 1，与 C CLI 逐行一致；
当时 GROUP BY 跨 vgroup 对拍仍待 fixture，已于 2026-12-10 用 2010 子表、3-vgroup fixture 补齐。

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
