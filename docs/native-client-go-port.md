# Native SQL 到纯 Go 的移植计划

## TDengine 2.x REST

TDengine 2.x 的 HTTP SQL 入口已由 `rest.Client` 支持：使用 `POST /rest/sql`、Basic
Auth 和 `context.Context`，并解析 `code/desc/column_meta/data/rows` 响应。该路径不依赖
CGO，也不复用 3.x native frame；适用于需要 REST SQL 的 2.x 部署。

### TDengine 2.x compatibility

Version negotiation recognises TDengine 2.x explicitly (`Version.IsV2` and
`AtLeast33`). 2.x uses the legacy native frame seal. The 2.x native message
layer is now fully ported and validated against a live 2.6.0.12 server
(the detail is in "TDengine 2.6 native 复刻" below); the end-to-end native SQL
guarantee for arbitrary SQL remains TDengine 3.3+, with 2.x limited to the
statement subset the ported messages support.

The packed 2.x `SRpcHead` is available as `proto.LegacyRPCHeader`, with
byte-level encode/decode tests.
The fixed-layout `SConnectMsg` payload is available as
`proto.LegacyConnectReq`, including network-order PID encoding and bounded
fixed-string decoding.
`proto.LegacyConn` provides context-aware sequential TCP frame exchange
for this old RPC protocol, with the SRPC MD5 digest authentication the real
server requires; a local fake-server test covers request/response
lengths, message type pairing, and body transfer.
The fixed `SRetrieveTableMsg` and `SRetrieveTableRsp` prefixes are available as
`LegacyRetrieveReq`/`LegacyRetrieveRsp`, preserving raw result data for the
row/block decoder.
The 2.x request/response IDs for CONNECT, QUERY, FETCH, SUBMIT and HEARTBEAT are exposed
as legacy message constants, and `LegacyConn.Do` rejects mismatched
response types before handing data to a decoder.

## TDengine 2.6 native 复刻（已完成，2026-12-06）

参照 `~/Work/go/src/github.com/taosdata/TDengine/src/client`（ver-2.6.0.12，tsc* 源码）
复刻的 2.x native 协议栈，`CGO_ENABLED=0`，全部经本机 docker 容器
`td-go-td260`（tdengine/tdengine:2.6.0.12，宿主 6330→6030）实测：

| 消息 | Go 落点 | 验收 |
|---|---|---|
| SRpcHead + MD5 摘要认证 | `proto/legacy_rpc.go`、`legacy_conn.go` | 真实 taosd 握手、`-race` 通过 |
| CONNECT(43/44) | `proto/legacy_connect.go` | 实服 acctID/版本正确返回 |
| CREATE/DROP/USE DB、CREATE/DROP/ALTER TABLE、TABLE_META、SHOW/RETRIEVE | `proto/legacy_ddl.go`、`legacy_show.go` | `scripts/td260ddl/` 全步骤 |
| SUBMIT(1) SMemRow/块编码（含 NULL、BINARY、自动建子表 KV/TagData） | `proto/legacy_submit.go` | `scripts/td260insert/` 写后读回一致 |
| QUERY(3/4) SQueryTableMsg 规划器（含 colCond/tagCond 表达式树 blob：EXPR/COL/VALUE 节点、native-LE、tableCols 追加过滤列、numOfTags 段 + TSDB_FUNC_TAGPRJ 投影、count/sum/avg/stddev/spread/twa/percentile/apercentile/hyperloglog/mode/leastsquares/rate/irate/min/max/first/last/last_row/top/bottom 选择律函数 plan 与 diff/csum/mavg/elapsed/derivative/state_count/state_duration 行函数 plan（OP_RowDataScan@217=3、自动 TS_DUMMY(fn17) ts 前置表达式；state 族改为两条 TSDB_FUNC_PRJ(fn21) 前置表达式）：simpleAgg@30、interBytes@672、OP_Aggregate/OP_MultiTableAggregate、超级表 FIRST→FIRST_DST(25)/LAST→LAST_DST(26) 转换、last 的 DESC tVariant 参数、needReverseScan@33↔OP_DataBlocksOptScan、NCHAR tagCond 字面量 UCS-4） | `proto/legacy_query_msg.go`、`legacy_expr.go` | 对 tcpdump 金样**字节级一致**（ASC 投影 2609B、DESC+LIMIT 1878B、超级表 fan-out 含 tbname 伪列 2597B；5 组 colCond 报文金样：int/float/AND/BINARY/超级表 AND fan-out；5 组 tag 报文金样：子表 tag 投影/超级表 tbname+tag fan-out/tagCond ASCII/tagCond 中文/colCond+tagCond 混链；18 组聚合报文金样：子表 count/超级表 count fan-out/sum+count（派生 tableCols=[ts,cur]）/count+colCond；avg 子表 DOUBLE8 与 fan-out SAvgInfo BINARY16；min/max 子表原类型与 fan-out value+DATA_SET_FLAG(sizeof(',')==4)；first/last 子表 value+SFirstLastInfo 与 fan-out FIRST_DST/LAST_DST(BINARY, bytes+16)；last 单独 DESC 参数、first+last 混选、avg+min+max 混选；last_row 子表（FLOAT 终值、BINARY VARSTR 终值）与 fan-out（保持 fn10、BINARY bytes+16 SFirstLastInfo partial、双 last_row 混选）；top/bottom(fn11/12) 4 组金样：fan-out top、fan-out bottom、子表 top、fan-out top+tagCond（TSDB_FUNC_TS(fn16) 表达式置首且 resColId=0 不占 -5000 序号、BIGINT k tVariant param[0]、STopBotInfo BINARY partial=16+40k、@22 topBotQuery 字节）；4 组有序 fan-out 金样（ASC+LIMIT / DESC+LIMIT / DESC+LIMIT+OFFSET / ASC 无 LIMIT：OP_Order=25、queryType 0x56、limit+=offset 重写且 offset 清零）；
1 组子表 LIMIT+OFFSET 金样（双值原样透传、算子链 [7,9]）；2 组超级表 LIMIT+OFFSET 顺腿金样
（首腿 limit/offset 原样、次腿剩余 limit）；3 组 stddev 金样（单表 fn5、interBytes=32 即
sizeof(SStddevInfo){avg,num,res,stage}，含 count 混选与 ts<X 折为 X−1 的时间窗）；
4 组 spread 金样（fn13 子表/超级表同号、interBytes=24 即 SSpreadInfo{min,max,hasResult}、
fan-out partial BINARY24、spread(ts) 走 colId0 操作数、含 count 混选）；2 组 twa 金样（fn14 仅子表、interBytes=48 即 sizeof(STwaInfo)、@26 timeWindowInterpo 置位）；4 组行函数金样（diff/csum/mavg：queryType 0x08、simpleAgg 不置位、scanOp=3、TS_DUMMY 前置表达式 resColId=0/interBytes 8（mavg 0）、diff 带 BIGINT(0) 比率参数、mavg 带 BIGINT(3) 窗口参数、interBytes diff=16/csum=8/mavg=64；elapsed：selectivity 形态 fn37、interBytes=24、@26 置位）；4 组 percentile 金样（fn6/fn7 selectivity 单行形态、仅子表、结果 DOUBLE8、interBytes percentile=40 即 SPerctInfo / apercentile=9304 即含 1000 槽 reservoir、百分数按 DOUBLE tVariant param[0] 下发）；3 组 hyperloglog 金样（fn50 selectivity 单行形态、结果 UBIGINT(14)8、interBytes=16384 即 SHyperLogLogInfo 寄存器数组、操作数不限数值列，仅子表/普通表）；3 组 mode 金样（fn40 selectivity 单行、结果取操作数类型、interBytes=(sizeof(ModeUnit 8)+colBytes)×10000+sizeof(SModeFuncInfo 4) 封顶 1MiB、mode(ts) 客户端拒绝）；3 组 leastsquares 金样（fn15 selectivity 单行、仅子表/普通表（2.6 客户端拒绝超级表）、结果 BINARY128 即 "{slop:%f, intercept:%f}" VARSTR、interBytes=128 即 sizeof(SLeastsquaresInfo)、start/step 以两个 DOUBLE tVariant（步长 16B，@688/@704）下发）；5 组 rate/irate/derivative 金样（fn29/30 selectivity 单行 DOUBLE8、simpleAgg、interBytes=48 即 sizeof(SRateInfo)，rate 无参、irate 附 BIGINT(5) tVariant=库精度；fn32 derivative 为 diff 族行函数形态：TS_DUMMY 前置、结果 DOUBLE8、interBytes=40 即 sizeof(SDerivInfo)、µs delta 按库精度换算成 tick 后与 ignore 标志以两个 BIGINT tVariant（步长 16B）下发；含 rate+count 混选）；4 组 state_count/state_duration 金样（fn42/43 行函数形态、仅子表/普通表：两条 TSDB_FUNC_PRJ(fn21) 前置——ts 投影 resColId=0/interBytes=8、操作数投影占 -5000 中间序号；结果 BIGINT(5)8、interBytes=8 即 sizeof(SStateInfo)；操作符为 BINARY(8) tVariant（nLen=操作符长、union 全零），其字符串紧跟最后一个表达式块、STableIdInfo 段前追加且无 NUL；阈值按字面量种类取 BIGINT/DOUBLE tVariant，stateduration 另附 BIGINT 单位 tick=1 秒刻度（ms 库 1000）；stateduration 第四参数单位形态无金样按越界拒绝）；3 组 tbname 有序金样
（ASC+LIMIT / ASC 无 LIMIT / DESC+LIMIT：与无序 tbname 报文仅差算子数组、0x04 位与 limit）；3 组超级表 LIMIT-only 顺腿金样
（limit 3 单腿、limit 7 双腿：vg6 limit=7、vg7 剩余 limit=3，queryType 0x52 无 0x04 位）；
5 组 tbname 顺腿金样（limit 3 单腿 / limit 7 双腿 / limit 4 offset 3 双腿：与普通投影顺腿报文
仅差 tbname tag 侧表达式与 numOfTags 段）；2 组 NCHAR tag 金样：tagCond='北京'/tag 前置投影；
10 组 INTERVAL/SESSION 窗口金样（普通表 win10：count+interval(2s)/interval(3s,1s) offset 形态/interval(2s) sliding(1s)/interval+colCond/first+last+interval(3s)/first+last+sliding/六聚合混选+interval（含 twa）/session(ts,2s)/session(ts,500a) 等：窗口在场时 @30 simpleAgg 清零、SInterval 单位字符 @81..83 与 interval/sliding/offset @85..108 写入、session 仅写 gap@109 且整个 SInterval 侧清零、算子数组单 [11] OP_TimeWindow 或 [12] OP_SessionWindow（不再追加 OP_Order/OP_Limit）、STableIdInfo key 强制 INT64_MIN、fn16 TS 前置表达式自动附计划且 resColId=0、twa 入窗保留 @26 timeWindowInterpo）；
10 组超级表 INTERVAL 窗口 fan-out 金样（tdgo_sw：count/first+last+sum+count 四聚合/vol>25 colCond/city='a' tagCond/interval(2s,1s)/interval(4s) sliding(2s)/limit 3 双腿/min+max+avg/spread/tbname+first：qType 0x16（tbname 形态 |=0x40）、算子数组 [15] OP_MultiTableTimeInterval（+LIMIT 时 [15,9] 且 limit 每腿原样）、STableIdInfo tid=0+key=INT64_MIN、每腿 SQL 无前置空格、tbname 伪列在窗口计划走 TSDB_FUNC_TAG_DUMMY(fn18) 且表达式序为 [ts, tbname, aggs…]、first/last→fn25/26 BINARY(bytes+16)、sum→SSumInfo BINARY16、spread BINARY24、avg SAvgInfo BINARY16、min/max 终值宽 BINARY8）；
12 组窗口 ts 条件 + FILL 金样（普通表 win10：ts>=/>/</区间整型毫秒与带引号 datetime 字面量下推 window.skey@35/ekey@43（范围键 @51/@59 恒为 INT64_MIN、带引号串按库精度换算且严格不等取 ±1 tick）、STableIdInfo key 改写字面 skey（tscServer.c 双重 htobe64 原样写出）、fillType(u16)@171（NONE=0/NULL=1/VALUE=2/PREV=4/NEXT=5）、fillVal 段 8×numOfOutput 大端紧跟 STableIdInfo 之后（fill(NONE) 不写段）、算子数组 [11,13] OP_Fill、fillVal 槽复刻 setNullN 小端写入与 tVariantDump 宽度截断（排除各宽度 INT*_MIN） |
| RPC 层 LZ4 压缩（SRpcComp 信封 = int32 保留 0 + BE 原文长 + raw LZ4 块，byte0 高半字节 comp；客户端 content>tsCompressMsgSize 512KiB 且压得动才替换，解压在认证校验之后，对应 rpcMain.c rpcCompressRpcMsg/rpcDecompressRpcMsg） | `proto/legacy_conn.go`(`Do`)、`transport/compress.go` | 2 组 C CLI 金样字节级（SUBMIT 请求 type=1 comp=1 信封+7302B 原文、FETCH 响应 type=6 comp=1→31253B/240 行/Completed=1，`proto/legacy_compress_test.go`）；pierrec LZ4 位流与 C 不逐位一致，发送侧以信封形状 + mock 往返 + 实服接受验证：实服 compressMsgSize=1024 下驱动 901941B SUBMIT 压为 38337B 提交成功、comp=1 的 TABLE_META/FETCH 响应透明解压，4200 行线路抓包对账通过（`scripts/td260comp/`） |
| TABLES_META(87/88) 批量元数据 + 超级表 vgroup 清单（LZ4 one-stage 压缩响应、native-LE contLen/rawLen） | `proto/legacy_multimeta.go` | 金样解码字节闭合（fan6：vgroups 6/7/8 @ td260c1:6030），实服 `scripts/td260fan/` 端到端通过 |
| FETCH(5/6) SRetrieveTableRsp 结果块（LE 列存、VARSTR/NChar、NULL 哨兵、STableIdInfo 续扫键） | `proto/legacy_query.go`、`legacy_query_msg.go` | 实服多块、空值、BINARY、边界窗全部读回正确 |
| HEARTBEAT(103/104) | `proto/legacy_heartbeat.go` | 会话保活、HB 后继续出数 |
| 公开 API | `td.Client2x`（`td/legacy2x.go`）：Open2x/Ping/Use/Exec/Query+Rows2x、CreateTable | `scripts/td260api/` 全步骤通过 |

当前 2.x native 覆盖面（子集，超出即返回 `td.Err2xOutsideSubset` 而非误执行）：
单表直接列/`*` 投影 SELECT（时间窗、`ORDER BY ts [DESC]`、`LIMIT`/`OFFSET`——DESC
按 C client 交换窗口且算子链追加 `OP_Limit`；`LIMIT c OFFSET m` 双值经金样确认
limit/offset 原样透传、算子链仍为 [OP_Project, OP_Limit]、不带 OP_Order）、**超级表投影 fan-out**（`td.Client2x.Query`
检测到 stable 后经 TABLES_META 取 vgroup 清单，按 C client 逐 vgroup 发送同一
SQueryTableMsg（queryType=SUBQUERY|STABLE_QUERY|PROJECTION、tid=0、stableQuery 标志位，
hasTagResults 仅在投影 tbname/tag 列时置位），`tbname` 伪列仅允许作为首列投影；各 vgroup 结果在同一会话上顺序取回）、
**超级表 `ORDER BY ts [ASC|DESC]`（+`LIMIT`/`OFFSET`）的跨 vgroup 全局归并**：按 C
`tscCreateSTableSubquery` 有序计划形态，子报文 queryType 追加 0x04
TSDB_QUERY_TYPE_STABLE_SUBQUERY（0x52→0x56）、算子数组在 OP_Project 与 OP_Limit 之间插入
OP_Order=25（仅超级表非聚合有序计划携带，子表计划恒不含）、`LIMIT` 重写为
limit+offset 且 offset 清零、DESC 复用窗口交换；客户端对各 vgroup 结果块按投影 ts 列做
k 路归并（Rows2x 合并模式：每 leg 一条 FETCH 队列、全局取最早 ts、同值先到先得 leg），
合并后再应用全局 OFFSET/LIMIT；有序 fan-out 携带 tbname 伪列同形（tbname 走 tag 侧表达式
与 numOfTags 段、tableCols 仅存储列，3 组金样确认），归并键仍是投影 ts 列。**超级表 LIMIT 无 ORDER BY 的顺腿形态**按
tscBuildQueryMsg 金样复刻：C client 逐 vgroup 惰性发子查询（queryType 保持 0x52、无 0x04 位、
算子链 [7,9]），每条只带剩余所需行数（limit=SQL limit−已收行数，金样 off2g：limit 7 时
vg6 收 4 行后 vg7 的 limit 缩为 3），凑满即停；带 OFFSET 时首腿把 limit/offset 原样交给
vnode（log 金样 limit 4 offset 3：vg6 腿 4/3、vg7 腿 3/0），后续腿 offset 归零只剩补行；
顺腿携带 tbname 伪列同形（tblog 5 组金样：报文与普通投影顺腿仅差 tbname tag 侧表达式与
numOfTags 段）。无金样形态仍拒绝：排序列不在投影、超级表聚合+ORDER BY/LIMIT、
顺腿+tag 投影/tagCond）、
`INSERT ... VALUES`（含
`USING stable TAGS(...)` 自动建子表、`now`）、库表 DDL（`CREATE/DROP DATABASE`、
`DROP TABLE`，建表走结构化 `CreateTable`）、**列条件（colCond）下推**（
`WHERE col <op> 字面量` 的 AND 链——比较符 `< > = <= >=`，字面量整数→BIGINT、
小数→DOUBLE、字符串→BINARY（限 BINARY 列）、布尔→BOOL；与时间窗混用时 ts 条件仍走
skey/ekey；过滤列不在投影时自动追加进 tableCols；`!=` 等未取证形态返回
`Err2xOutsideSubset`）、**tag 投影与 tagCond 下推**（投影 tag 列走
TSDB_FUNC_TAGPRJ（funcId 22、SColIndex.flag=TSDB_COL_TAG、colIndex=tag 序号）并进入
numOfTags 段；`WHERE tag <op> 字面量` 单独链式序列化进 tagCond blob（位于 tableId 段后、
算子段前，tsBuf.tsOffset 随之推移）；tag 仅出现在条件中不置 hasTagResults，投影 tag
（或 tbname）才置位——均由金样固化；子表查询同样携带 tagCols 段；NCHAR tag 投影按 schema
全字节宽（nchar(n)→4n+2）进表达式段，NCHAR tagCond 字面量为 UCS-4 小端码点 +
i32 字节长，均经金样固化）、**count/sum/avg/stddev/spread/twa/percentile/apercentile/hyperloglog/mode/leastsquares/rate/irate/min/max/first/last/last_row/top/bottom 聚合与 diff/csum/mavg/elapsed/derivative/statecount/stateduration 行函数**（选择律函数 plan：queryType 去掉
PROJECTION 位（子表 0x08 / fan-out 0x16）、simpleAgg@30 置位、算子数组写
OP_Aggregate（子表）或 OP_MultiTableAggregate（fan-out）、needReverseScan@33（last/
FIRST 与 ORDER 组合按 C `tscNeedReverseScan`）置位时 tableScanOperator 改
OP_DataBlocksOptScan(2)、interBytes@672=count→8/sum,avg→16/min,max→bytes+4/
first,last→bytes+16、tableCols 按 C `tscInsertPrimaryTsSourceColumn` 恒含 ts；
last/lastDst 序列化 tVariant 参数 DESC(2)@numOfParams=1；count 结果 BIGINT、sum
有符号整型→BIGINT / 浮点→DOUBLE、avg 子表 DOUBLE；超级表 fan-out 下 avg→BINARY16
(SAvgInfo)、min/max→BINARY(bytes+4)、FIRST/LAST 转 FIRST_DST(25)/LAST_DST(26)→
BINARY(bytes+16)，last_row 保持 fn10 且 fan-out partial 同为 value+SFirstLastInfo
(BINARY, bytes+16)，各 vgroup 的单行 partial 由客户端按可加性/SAvgInfo/值+DATA_SET_
FLAG 逗号哨兵/SFirstLastInfo 时间戳极值合并（BINARY partial 单元为裸结构体字节，
解码走 LegacyQueryCol.Raw 而非 VARSTR）——2.6 语义下 colCond 滤空时 count 直接返回
0 行；min/max 仅数值列（非数值按 C client 拒绝），聚合与普通列混选、聚合 + tagCond
与 C client 行为不一致时按 `Err2xOutsideSubset` 拒绝；last_row 仅限无时间窗/列过滤
且不与其他选择律函数混选——2.6 解析器会把带窗口的 last_row 重写为 last(TD-14196)，
该转换未取证故直接拒绝）。
top/bottom(fn11/12) 计划额外置 @22 topBotQuery 字节、在任何聚合表达式前物化一条显式 TS 表达式
（fn16、resColId=0、不进 -5000 中间列序号），聚合表达式把行数 k 序列化为 BIGINT tVariant
param[0]；fan-out partial 为 STopBotInfo 结构（BINARY，16+40k = 头部 + k 个结果指针槽 +
k 条 32B tValuePair{tVariant,ts,pTags}，FLOAT 操作数在 union 中按 double 拓宽），客户端汇总各
vgroup 的 (ts,value) 对按值全局取前 k，最终按值升序逐行输出 (ts,value)，与 C finalizer 的
resDataAsc/resDataDescComparFn 行为一致（CLI 基线 top(vol,2)=80,90、bottom(vol,2)=10,20）；
fan-out top/bottom 可与 tagCond 同报文单阶段下推（tagCols 段 + 条件树、hasTagResults 保持 0，
q7 金样取证），其余聚合 + tagCond 的两阶段合并仍拒绝；
top/bottom 仅限数值列、且 2.6 服务端不允许与其他选择律函数（含彼此）混选，ORDER BY/LIMIT
组合未取证，均按 `Err2xOutsideSubset` 拒绝；子表 top/bottom 由 vnode 直接终态化，走流式解码。
2.6 C client 的 `tscMultiRoundQuery` 判定目前确认仅对超级表 `STDDEV_DST` 返回 true；其余
`MODE/HYPERLOGLOG/RATE/IRATE` 走各自的执行路径。超级表 `STDDEV` 先由 C client 查询全局均值，再由 vnode 的 `STDDEV_DST`
使用这些均值计算平方偏差并返回 `SStddevdstInfo`（见 2.6 `tscUtil.c` 和 `qAggMain.c`）。
Go 已接通无窗口的超级表 `STDDEV`，复用 fan-out `AVG` 取得各列全局均值，再下发均值并合并平方偏差。
超级表 `INTERVAL` 规划也已接入两轮路径。首轮按窗口起点收集均值，各源列的均值序列以窗口起点为键下发，
第二轮复用窗口归并，最后应用 `LIMIT/OFFSET`。2026-12-10 在 2.6 三 vgroup fixture 上与 C CLI 对拍：
`p3meters` 的两个 1s 窗口各返回总体标准差 `290.118366648`、计数 1005，均为 2 FETCH；
`LIMIT 1`、`LIMIT 0`、`LIMIT 1 OFFSET 1`、越界 `LIMIT 1 OFFSET 9` 的行数、窗口起点与结果均一致，
`LIMIT 0` 不发 FETCH。可复建的小型 `samples` fixture 仍保留在 `scripts/td260agg/stddev-window.sql`。
支持多列 `STDDEV` 与 `COUNT/SUM/AVG/MIN/MAX/SPREAD` 混选。实服五列表达式
`stddev(current), count(*), stddev(voltage), avg(current), sum(voltage)` 按列与 C Client 一致。
实服 `min(current), stddev(current), max(current), spread(voltage)` 的值也逐列一致。
两轮共用时间范围与普通列过滤条件。实服组合条件 `ts >= 1796600000050 and current > 15`
返回 `1.707825127659933`，与 C Client 显示值 `1.707825128` 一致。
两轮也共用标签过滤。实服 `group_id=1` 返回 5，与列条件 `current>15` 混用返回 0，
无匹配的 `group_id=99` 返回零行并跳过第二轮，三种结果均与 C Client 一致。
2.6.0.12 实服单 vgroup 的 `tdgo_fan2.meters` 查询与 C Client 显示精度一致。
隔离容器设置 `minTablesPerVnode=4`，将 12 张各含一行的子表分布到 3 个 vgroup，
写入整数 0、10、…、110 后查询 `stddev(v)`。Go 第二轮完成 3 次 FETCH，返回
`34.52052529534663`，与 C Client 显示值 `34.520525295` 一致。
无子表、有空子表、以及只有一行 NULL 的超级表也已在 2.6.0.12 实服对照。
三种情况下 C Client 和 Go 均返回零行，Go 跳过第二轮 FETCH。
`STATE_WINDOW` 已接入普通表和子表的聚合查询规划。Go 将状态列加入 vnode 读取集合，
下发 `OP_StateWindow`，并沿用现有 FETCH 路径读取 vnode 状态窗口结果。对照 2.6
`tscSQLParser.c` 的 `doFunctionsCompatibleCheck` 后，纯普通列/`*` 投影会被 C client 拒绝；Go
dispatch 现也拒绝该形态。协议编码器保留投影消息布局测试，但这不表示 SQL 层支持投影查询。
状态列限 BOOL/整数（含无符号整数）；timestamp、浮点和变长列按 C 端规则拒绝。
当前 Go 白名单为 `COUNT/SUM/AVG/STDDEV/MIN/MAX/FIRST/LAST/SPREAD/TWA/DIFF/DERIVATIVE/ELAPSED/RATE/IRATE/PERCENTILE/APERCENTILE/MODE/HYPERLOGLOG/LEASTSQUARES/TOP/BOTTOM`；
`LAST_ROW` 在普通/子表无窗口形态受支持，但 2.6 C CLI 在 `STATE_WINDOW` 中拒绝该函数，Go 现在在规划期以 `Err2xOutsideSubset` 拒绝。
`STDDEV/MIN/MAX/FIRST/LAST/SPREAD` 已加入 `state-window` 实服矩阵；其余新增函数仍按文档中列出的形态限制逐项验收。
`TOP/BOTTOM` 仍限单函数且不带 ORDER BY/LIMIT，沿用现有 2.6 约束。
`STDDEV` 行内累积复用单表实现。
`LAST_ROW` 仅接受没有时间范围或普通列过滤的形态；
C 会把带这些条件的 `LAST_ROW` 转成 `LAST`，Go 对该转换暂按子集外拒绝。状态窗口的 `LAST` 使用 C Client 的升序参数，
`LIMIT/OFFSET` 放在状态窗口算子之后，`LIMIT 0` 在客户端直接返回。
协议层现提供 `LegacyStateWindowIterator.PushRow/PushRows`，可跨 FETCH block 保留
`SStateWindowOperatorInfo` 的当前窗口、状态值和 repeat-scan 标志，并对窗口行数溢出做
显式拒绝。SQL 层通过 `OP_StateWindow` 让 2.6 vnode 输出完成后的聚合行；2026-12-09 在
`scripts/td260agg/state-window.sql` 专用 fixture 上，Go 与 2.6 C CLI 逐值一致：COUNT/SUM/AVG
返回 3 个状态段，FIRST/LAST 的 LIMIT 1 OFFSET 1 返回 `[8,10]`，LIMIT 0 返回零行且不发 FETCH。
`Rows2x.Close` 已接入 2.6 vnode `FETCH free=1` 提前释放，并立即丢弃预取的 fan-out 行；活动句柄按
vgroup/qhandle 去重，已完成的句柄跳过释放，
缺少底层连接时返回可判定的 `ErrClosed`，
查询终止回执按成功处理；创建 fan-out 子查询失败、行迭代 FETCH/解码失败，以及主动 Close
都会尝试释放仍活动的句柄。2.6 管理及订阅 live 用例和 query/FETCH 拓扑重试注入已实服验收；
列结果压缩 FETCH 尚缺隔离 2.6 实服验收。
顺序和有序 fan-out 达到全局 `LIMIT` 后停止 FETCH 并释放剩余句柄。
协议层提供 `FreeShow` 提前释放 mnode SHOW 句柄，取消中的 TCP 请求会丢弃已中断的连接，
避免迟到回执影响后续 RPC。
2.6 官方 client 源码未包含 `EVENT WINDOW` 语法；FETCH/SUBMIT 的
RPC 层 LZ4 压缩载荷已移植（见上表金样行，实服 compressMsgSize=1024 双向线路验证）；
INTERVAL/SESSION 已交付普通表/子表形态（含 ts 边界下推与单表 FILL none/null/value/prev/next）与超级表 INTERVAL 窗口 fan-out（共 32 组字节级金样 +
`scripts/td260sw/` 10 组 CLI 基线逐格 + 5 组越界拒绝：客户端按窗口起点分组两阶段合并 FIRST_DST/LAST_DST/
SSumInfo/SAvgInfo/SSpreadInfo partial，tbname 取窗口内胜出腿的部分值，LIMIT 在合并后截断，跨腿同 ts 平局
按 C 同为不确定序）；超级表 SESSION、窗口 + ORDER BY/ts 边界/offset 混用、列投影/非白名单函数
（percentile 等）、超级表/SESSION 入窗的 FILL 与 fill(linear) 按 `Err2xOutsideSubset` 拒绝；
FILL 按 C `checkQueryRangeForFill` 增加客户端护栏：缺 ts 两侧边界、时间跨度为零或窗数达 1e7 时拒绝。
INTERVAL/SESSION 固定时长后缀 `a/u/b` 分别按毫秒/微秒/纳秒换算到库精度 tick；换算放大时会拒绝 int64 溢出。
带引号 datetime ts 边界（`2026-12-06 08:15:53.000[.mmm]`）由解析器保留原文、td 层按库精度与本地时区换算并做严格 ±1 tick。
实服验收 `scripts/td260sw/`：超级表 sw（5 子表跨 vgroup 11/12，24+3 行）INTERVAL 窗口 10 组查询
（count/first+last+sum+count/vol>25 colCond/city='a' tagCond/interval(2s,1s)/interval(4s) sliding(2s)/
limit 3/min+max+avg/spread/tbname+first）与 taos CLI 基线逐格一致，另断言 5 组越界形态被拒
（超级表 SESSION、窗口 LIMIT+OFFSET、窗口 ORDER BY、last_row+窗口、percentile+窗口）；
实服验收 `scripts/td260wts/`（须与 CLI 容器同为 UTC 时区运行）：win10 的 12 组窗口 ts 条件/FILL 查询
（>=、<、区间、> 小数秒、session、offset 形态、colCond 混选与 fill(null/value/prev/none/next)）与 taos CLI 基线
逐格一致（fill(PREV) 空窗 avg 返回 NULL 驱动为 nil），另断言 5 组越界形态被拒
（超级表 FILL、SESSION FILL、fill(linear)、缺 ts 边界、单边界的 fill(null)）；
实服验收 `scripts/td260col/`：9 组 colCond 查询与 taos CLI 基线逐行一致（含 fan-out 6 行 3 fetch）；
`scripts/td260tag/`：5 组 tag 投影/过滤查询（子表 tag 投影、tbname+tag fan-out 9 行 3 fetch、
tagCond fan-out、colCond+tagCond 混链、子表 tag 条件）与 CLI 基线逐行一致；
`scripts/td260agg/`：73 组聚合、行函数、NCHAR tag 与 INTERVAL/SESSION 窗口查询（超级表 count fan-out 合并=9、
单表 stddev(cur)=0.287228128 与时间窗 0.141421356、spread(ts) 子表 9/超级表三腿合并 23 对 CLI 全精度逐位、
单表 twa(cur)=0.550000002（float32 操作数按 C 精度逐位）、行函数 diff/csum/mavg 全 9/10/8 行含 ts 列逐格、elapsed(ts)=9、percentile(cur,50)=0.550000012 / percentile(vol,50)=5.5 / apercentile(cur,50)=0.5 单行终值、hyperloglog(cur/vol/ts)=10 与 hyperloglog(note)=1（fetch 解码补齐无符号类型、最大值哨兵视 NULL；DOUBLE/FLOAT 按 taosdef 哨兵 0x7FFFFF0000000000/0x7FF00000 与 int64 槽 0x8000000000000000/0x80000000 判 NULL）、mode(cur) d1=1.1 / mode(note) d10=ab / mode(vol) off10=NULL、leastsquares(cur,0,1) off10={slop:0.100000, intercept:0.100000} 与 d1 单行 -nan、leastsquares(vol,1,2)={slop:0.500000, intercept:0.500000}（CLI 显示截断，按前缀断言）、rate(cur)=99.999999834 / irate(cur)=100.000023842 单行终值（float32 累加误差与 CLI 一致）、rate(cur)+count=[99.999999834,10]、derivative(cur,1e9,1)/derivative(vol,2e9,0) 各 9 行含 ts 列逐格（~100/~2000）、statecount(cur,ge,0.5)/statecount(vol,ge,5) 各 10 行三列逐格（-1×4 后 1..6）、stateduration(cur,ge,0.5)/stateduration(vol,ge,5) 同形态（ms 库亚秒时长按 1s 单位收敛为 0×6）、
sum+count 混合、count 空过滤 0 行、avg 子表=1.100000024 与 fan-out=5.499999960、
min/max 子表与 fan-out(10/90)、first/last 子表与 fan-out(10/90, note=ab)、
avg+min+max 混选、last_row 子表/fan-out(9.9/90/note=ab)与双
  last_row 混选、top/bottom fan-out(80,90/10,20/单行 10)与子表 top(cur,2)、city='h' tagCond 下推(80)、'北京' tagCond 往返；窗口 9 形态 interval(2s) 5×count2、interval(3s,1s) [49:2,52:3,55:3,58:2]、sliding(1s) 11 行、v>3+interval 4 行、first/last interval(3s) [48:1,1..57:8,10]、first/last+sliding 12 行、六聚合+twa(1.9995…9.5) 五窗、session(ts,2s)=10、session(ts,500a) 10×1）
  与 CLI 基线逐格一致（含 ts 列时间戳），另断言 41 组越界形态被拒（含超级表 stddev 多轮形态、超级表 twa/diff/csum/percentile/apercentile/hyperloglog/mode/leastsquares/rate/irate/derivative/statecount（0x16 多轮 BINARY partial 或客户端直接拒绝）、mode(ts)、spread 变长列、rate 非数值列、statecount 非数值列、derivative delta 不足一秒 tick（msg10）、行函数混选；窗口新增：offset 不短于 interval、100b 换算零刻度、自然月/年 interval、超级表 SESSION 入窗、窗口 LIMIT+OFFSET 混用、窗口+ORDER BY/列投影/top 混选、offset>=interval）
  （含 last_row+列过滤、last_row 混 count、top 非数值列、top/bottom 混选、top+ORDER BY）；
`scripts/td260fan/`：在无序 fan-out 基线（9 行 3 fetch）外另含 5 组跨 vgroup 有序归并查询
（ASC+LIMIT、DESC+LIMIT、DESC+LIMIT+OFFSET、无 LIMIT 全 9 行 ASC、时间窗+DESC+LIMIT）、
单表 LIMIT+OFFSET（off10 透传）、4 组超级表 LIMIT-only 顺腿（limit 3 单腿 1 fetch、
limit 7 双腿、limit 2/4 offset 3 双腿补行）与 6 组 tbname（3 组有序归并 d1..d9/d1..d4/
d9..d7 + 3 组顺腿 limit 3/limit 7/limit 4 offset 3）共 16 组的 ts/tbname 序列与 taos CLI
基线逐行一致，另断言 1 组无金样形态（排序列不在投影）被拒。
注意 2.6 的 tableType 枚举为 super=0/child=1/normal=2（taosdef.h），与 3.x 不同。
## 目标与约束

用户最新要求覆盖本机 TDengine client 源码：参考
`~/Work/go/src/github.com/taosdata/TDengine/source/client`，按原生逻辑实现 Go 版本，
以 `CGO_ENABLED=0` 构建，SQL 通过 taosd native TCP 执行。实现不能在运行时加载
`libtaos*.so`，也不能把 SQL 转发给 taosadapter。

`source/client` 不是完整的 SQL 客户端实现。`taosQueryImpl` 进入 `doAsyncQuery` 后，依赖
`source/libs/parser` 解析 SQL、翻译 DDL 和访问 catalog，再依赖
`source/libs/planner` 生成物理执行计划和 `source/libs/scheduler` 分发 vnode 子查询。
因此移植范围包含这些被调用模块中的必要部分；服务端仍负责执行计划，客户端负责生成并序列化计划。

## native 查询的原生链路

```text
Client.Query / Exec
  -> SQL scanner / parser
  -> metadata catalog lookup and refresh
  -> logical translation / physical plan
  -> SSubQueryMsg or native MND/VND request
  -> native transport, endpoint and vgroup routing
  -> result metadata and raw-block fetch
```

源码入口与当前 td-go 对应关系：

| 原生 C 逻辑 | Go 实现落点 | 状态 |
|---|---|---|
| `clientMain.c` / `clientSession.c` 连接和会话 | `transport/`、`proto/`、`td/native.go` | native CONNECT 与会话基础已实现 |
| `clientHb.c` endpoint / 心跳维护 | `td/hb.go`、`proto/heartbeat.go` | 已实现基础路径 |
| `clientRawBlockWrite.c` 提交行块 | `td/native.go`、`proto/submit.go` | `WriteRows` 已实现 |
| `clientStmt2.c` 绑定写入 | `td/stmt2.go`、`internal/par/` | `Stmt2` 已实现 |
| `clientImpl.c:taosQueryImpl/doAsyncQuery` | `td/native_sql_exec.go`、`td/native_query.go`、`td/native_fetch.go` | literal INSERT、常见 DB/TABLE DDL 和有限单表 SELECT 已接 native 路径；完整 SQL 未移植 |
| `parser.c:qParseSql` / `parTranslater.c` | `internal/par/`、`td/legacy2x.go`、`td/native_query.go` | 有限 SQL grammar 已实现；通用 SQL AST、完整 DDL 翻译、JOIN 和子查询仍未移植 |
| `planner.c:qCreateQueryPlan` / `planPhysiCreater.c` | `proto/`、`td/native_query.go`、`td/legacy2x.go` | 3.x 单表 scan/projection 计划及 2.6 已验收子集已实现；通用计划和完整 3.x 聚合/多表计划未实现 |
| `scheduler` 分发与取数 | `td/native_fetch.go`、`td/legacy2x.go`、`transport/` | 3.x 有限 SELECT 与 2.6 fan-out 的 query/fetch/drop/merge 已接通；完整 scheduler、通用多任务计划仍未移植 |
| `clientMsgHandler.c` 结果和错误处理 | `proto/`、`transport/`、`td/rows.go` | 已接入有限 native Rows、FETCH 与错误处理；完整结果类型/查询形态及 2.6 列压缩的实服验收仍有缺口 |

## 当前推进状态

- `Exec` 已将 literal `INSERT ... VALUES` 接入 Go parser、`Stmt2.plan` 和 native submit；含占位符时
  明确要求使用 `PrepareInsert`/`Stmt2`。
- `Exec` 已实现常见 `CREATE DATABASE` / `DROP DATABASE` 的 native mnode payload，识别 IF
  EXISTS、IF NOT EXISTS、FORCE 和 VGROUPS。
- `DROP TABLE [IF EXISTS] db.table[, ...]` 已转到已有 native DropTable 协议路径。
- 普通表创建已新增 `proto.CreateNormalTableReq`、`Client.CreateTable` 和 `Exec` 的窄 SQL 入口，支持
  `CREATE TABLE [IF NOT EXISTS] [db.]t (ts TIMESTAMP, ...)`、常见定长类型（含 UNSIGNED 整数）及带长度的 BINARY/VARCHAR/NCHAR/VARBINARY。
  协议编码器同时拒绝负 TTL、重复列名、非法字段宽度和超过 TDengine 单表列数上限的定义；
  调用方可通过 `errors.Is(err, proto.ErrBadNormalTable)` 区分本地定义错误与服务端拒绝。
  协议顺序按 `tEncodeSVCreateTbReq` 普通表分支实现；fake server 和两代实服验收仍未完成，暂不列为已验收能力。
- 有 native session 时 `Exec` 先按语句族分派（insert / database DDL / create table / drop table），任一 parser 在触达
  服务端之前判定语句超出可建模范围会返回 `par.ErrOutsideNativeSubset`，`Exec` 只在这种“未产生副作用”
  的拒绝上把语句交给 adapter；没有 adapter 时该错误原样返回。三条 parser 都不认领的语句同样走 adapter，
  不会被当作 native 成功而静默吞掉。
- native session 已缓存 heartbeat 返回的 query-node endpoint 集合；`proto.SubQueryReq` 已按 C 的
  `tSerializeSSubQueryMsg` 实现请求 envelope 编码，并已由有限单表 SELECT 路径发送；目前没有通用
  物理计划生成和完整 query/fetch 状态机。
- `proto.DecodeQueryTableRsp` 和 `SResFetchReq` 已接入 `td/native_query.go` 的 native query/fetch 链路。
- `internal/nodesmsg` 的 TLV primitive、physical subplan、table-scan root、column/slot descriptors
  均已组装进 native SELECT 请求；有限单表扫描计划已在 3.3.6.0 和 3.4.4.2 实服执行并逐行验收。
- `SRetrieveTableRsp` 已按 packed C header 拆分结果块，TDengine 标记字节及 LZ4 压缩块解码接入 live FETCH；
  仍需扩大到完整 C client 的结果节点/查询形态。
- 上述 INSERT 与 DDL 已在 TDengine 3.3.6.0 和 3.4.4.2 实服验收；INSERT 的值由 adapter SQL
  读回核对。
- `td.nativeFetchSource` 已接通 `SchFetch` 请求、多个结果块队列、完成状态和 `SchDropTask` 清理，
  并处理 qnode 返回的扩展错误；3.4 fetch 递进 `blockIdx`，3.3 保持 legacy 帧格式。
- `Query` 在只有 native route 时已接入有限 SELECT parser、单表扫描/投影计划、`SSubQueryMsg`、
  fetch 与 drop-task。native result block 的 native TCP 列长度按 C `blockEncode` 网络序转换后，
  3.3 旧版 scan `ColumnNode` 的 `dataBlockId/slotId` 与 legacy target 编码均按
  `addDataBlockSlots` 对齐。3.3.6.0 与 3.4.4.2 各插入 10,000 行并逐行读回
  `SELECT ts, sample`，跨 4096 行 fetch 批次验证通过；timestamp 范围条件已映射到 `TableScanAttrs`，ORDER BY ts 映射到 C planner 的 `scanSeq`，LIMIT 在 Rows 层截断并及时释放任务，两版实服均通过。该范围只覆盖当前 parser 支持的单表直接列扫描/投影、时间范围、排序和 LIMIT；
  表达式与完整 JOIN/子查询仍未实现；超级表跨 vgroup 时序合并在 3.x native 路径未实现。全量 SQL 与时序查询范围仍需
  按阶段移植，不能据此称为完整 native SQL client。

## 重新拆分的后续任务包（按 C client 模块聚合）

后续不再按单个函数或单个 opcode 零散推进，改为以下 6 个较大任务包。每个任务包都必须同时完成
Go 实现、协议金样、错误边界和 2.6.0.12 实服验收，完成后再进入下一包。

### P1：SQL 会话与写入闭环（`tscSql.c`、`tscAsync.c`、`tscServer.c`、`tscParseInsert.c`、`tscPrepare.c`）

统一 `Client2x.Exec/Query/PrepareInsert/Stmt2` 的会话状态、数据库上下文、异步请求生命周期和
错误映射；补齐多表 INSERT、自动建表、绑定参数、取消请求与连接断开后的句柄回收。验收标准是
普通表和超级表写入在列式路径下与 C client 逐行一致，失败请求不残留 query handle。

当前 P1 已完成的 Go 面：CONNECT/USE/PING、native INSERT/Stmt2、自动建子表、绑定参数、关闭与
取消时的句柄释放、nil/closed session 错误语义。行式 `SRow` 和 interlace/bindRowFormat
见 P4。多语句 INSERT 事务经目标版本复核，2.6.0.12 和 3.3.6.0 无对应 SQL，3.4.4.2
Community 的 C CLI 拒绝 `BEGIN/ROLLBACK`，企业版的事务策略也将 INSERT 归为非事务语句。
P4 写入语义以单次 submit 和已确认的部分计数为准。

### P2：查询计划与单表时序执行（`tscSQLParser.c`、`tscSubquery.c`、`tscLocal.c`）

把当前有限 SELECT 扩展为完整的单表计划族：投影、表达式、WHERE、ORDER/LIMIT/OFFSET、INTERVAL、
SESSION、FILL、STATE_WINDOW，以及选择律和行函数的统一计划校验。协议层需形成可复用的 scan、
filter、aggregate、window operator 构造器；验收覆盖普通表/子表全部脚本，不以 adapter 结果替代。

P2 当前已具备单表列投影、时间边界、AND/OR/IN/BETWEEN/LIKE 条件、排序、LIMIT/OFFSET、聚合、INTERVAL/SESSION/FILL、
普通表及超表聚合 GROUP BY 的分组键计划与 vgroup partial 归并代码；STATE_WINDOW 单表聚合 Rows 已通过实服验收。stable fan-out legs 已补齐 STABLE_SUBQUERY 和全量拉取语义，stable tag GROUP BY 报文已按 C CLI pcap 对齐并在 2.6 单 vgroup 实服通过；普通表/stable 隐藏分组键均由 `Rows2x` 在全局归并后剥离；普通表与稳定表 `GROUP BY key ORDER BY key [ASC|DESC]` 已通过 2.6 实服对拍。当前新建的 2010 子表 fixture 分布于 3 个 vgroup，普通表显式键、TAG 键、隐藏键以及 `ORDER BY` 结果均与 C CLI 对拍；跨 vgroup FILL NULL/VALUE 也逐行一致。普通表数值四则运算的单运算符、负数常量和嵌套表达式 `(voltage + 2.5) * current AS ratio` 已与 2.6 实服对拍，表达式排序只接受 `ts`。混合投影、stable 和窗口表达式仍拒绝。`PARTITION BY` 由 parser 结构化拒绝；对 2.6.0.12 C CLI 的复核显示该语法本身返回 syntax error（含 `PARTITION BY tbname` 与 `INTERVAL` 组合），因此不纳入该版本可执行子集。未支持形式返回结构化 `ErrOutsideNativeSubset`。

对照 `tscSubquery.c` 后，GROUP/PARTITION 的剩余实现已明确为本地归并状态机：每个 vnode 结果先按
group key 排序/落入临时缓冲，再由 loser-tree/disk merge 汇总，最后应用 group order、LIMIT/OFFSET
和释放所有子查询句柄。普通表及超表 GROUP BY 的 descriptor 编码、`Rows2x` 逐 vgroup FETCH、typed
key partial merge、全局 LIMIT/OFFSET 与句柄清理已有本地实现；stable tag GROUP BY 已按 C CLI pcap 对齐
并在 2.6.0.12 单 vgroup fixture 返回 6 组正确结果。2010 个子表构成的 3-vgroup fixture 已覆盖普通列分组、
stable TAG 分组、隐藏分组键与跨 vgroup FILL，CLI 与 Go 的值和列布局一致；PARTITION 因目标 C client 对该语法
返回 syntax error 而保持拒绝。复杂窗口/混合投影组合仍拒绝。

P2 执行清单：

1. `proto/legacy_query_msg.go`：补齐 group plan 的 query-type/operator 组合和 C golden。
2. `td/legacy2x.go`：将 `SelectStatement.GroupBy/PartitionBy` 解析结果绑定到表元数据和列索引。
3. `td/legacy_group_merge.go`：实现按 group key 的稳定排序、loser-tree 合并和 partial 聚合状态。
4. `td/legacy2x.go` 的 `Rows2x`：接入 group merge、LIMIT/OFFSET、取消和句柄释放。
5. `scripts/td260agg`：增加跨 vgroup GROUP BY 实服夹具，与 taos CLI 逐列对拍；PARTITION 以目标 C client 的语法拒绝为边界。

以上 1–4 项已实现并通过协议/实服验收；第 5 项的 3-vgroup GROUP BY、跨 vgroup FILL 与 C CLI 逐列对拍已完成。PARTITION 经 2.6 C client 确认是语法错误，Go 保持结构化拒绝。STATE_WINDOW 的 COUNT/SUM/AVG、MIN/MAX、FIRST/LAST、STDDEV、SPREAD 和子表分页已在隔离 2.6.0.12 实服逐项对拍，`LAST_ROW` 依 C client 规则拒绝。因此 P2 验收通过；适用语法子集与边界仍按上文列明。

### P3：超级表 fan-out 与全局归并（`tscSub.c`、`tscGlobalmerge.c`、`tscBatchMerge.c`）

完成 TABLES_META/vgroup 路由、多腿查询、窗口起点归并、排序归并、LIMIT/OFFSET 截断和多轮 partial
聚合。重点覆盖 STDDEV、HYPERLOGLOG、MODE、RATE/IRATE、FIRST/LAST、TOP/BOTTOM 及窗口 FILL，
并统一处理空腿、NULL partial、旧句柄和 vgroup 重定向。验收以跨 2 个以上 vgroup 的 C client
逐列结果和 fetch 次数为准。

P3 执行记录（2026-12-10）：TABLES_META/vgroup 路由、ordered fan-out k-way merge、全局
LIMIT/OFFSET、窗口起点归并、TOP/BOTTOM partial 合并和 STDDEV 两轮查询已接入代码。排序 fan-out
的 per-vgroup `LIMIT + OFFSET` 增加了有符号 wire 范围校验，避免溢出后传入负 LIMIT；排序归并
也会拒绝非 int64 的时间键，避免错误数据被当作时间戳 0 静默排序。MIN/MAX 和 SPREAD partial
现在区分合法的空/NULL 结果与截断/错误编码，TOP/BOTTOM 也拒绝负 partial 行数；错误 partial
不再被静默吞掉。目标源码 `tscMultiRoundQuery`（2.6.0.12）只为 `STDDEV_DST` 开启第二轮查询；
MODE/HYPERLOGLOG/RATE 的 stable BINARY 部分结果是另一条全局聚合路径，IRATE 则被 2.6 C client
直接拒绝。已在 `td-go-td260` 的 `tdgo_fan2` 上用 C CLI 确认 hyperloglog(current)、mode(current)、
rate(current) 返回结果，irate(current) 报 super table 不支持。后续已完成 3-vgroup fixture 对拍：HLL/RATE/
STDDEV、MODE（CLI 结果为 NULL）、TOP/BOTTOM、FIRST/LAST 窗口和排序 LIMIT 逐列一致；查询重定向与 FETCH
重配置错误均经过真实 2.6 session 的故障注入回归，P3 验收清单全部通过。
`CGO_ENABLED=0 go test ./...` 最新通过。

stable INTERVAL `FILL(NULL)` 的 C CLI 基线已补测：`tdgo_fan2.meters` 在 1 秒范围、200ms
窗口下返回 5 行（首窗 count=12，其余四窗 NULL）。Go `scripts/td260agg` 的 `stable-fill` 模式
在同一 2.6 单 vgroup fixture 上已逐项通过 NULL、LIMIT/OFFSET、VALUE、PREV、NEXT；执行需设置
`TZ=UTC` 以匹配 fixture 的 C CLI 时区。2.6 的 `createGlobalMergePlan` 在
`OP_GlobalAggregate` 后追加 `OP_Fill`，stable vnode leg 本身不运行 Fill；Go 已在全局 partial 合并后按窗口起点补齐，
支持 NULL/VALUE/PREV/NEXT/NONE、全局 OFFSET/LIMIT、窗口对齐与 1e7 窗口数上限；离线测试覆盖
空输入、缺失窗口及分页。单 vgroup 和 3-vgroup 2.6 实服结果及分页已与 C CLI 对拍；stable vnode FILL 的 C client 抓包金样见 `proto/testdata/legacy_q_sw_fill_*.bin`。

P3 执行清单：

| 能力 | 当前状态 | 验收边界 |
|---|---|---|
| TABLES_META/vgroup fan-out、排序 k-way merge、窗口起点归并、TOP/BOTTOM、STDDEV 两轮 | 已实现并验收 | 3-vgroup fixture 的 HLL/RATE/STDDEV（含窗口分页）、TOP/BOTTOM、FIRST/LAST 窗口及排序 LIMIT 与 C CLI 一致；各 live 查询 FETCH 次数与基线一致 |
| Stable INTERVAL FILL NULL/VALUE/PREV/NEXT/NONE 与全局分页 | 已实现，窗口结果矩阵已验收 | 3-vgroup fixture 的 NULL/VALUE/PREV/NEXT/NONE 及 NULL 的 LIMIT 1 OFFSET 1 均与 C CLI 逐行一致，均 2 FETCH |
| Stable HYPERLOGLOG partial 合并 | 已实现 | 16,384 寄存器按位最大值合并；单 vgroup 与 3-vgroup fixture 均和 C CLI 一致（跨 vgroup=1006） |
| Stable RATE partial 合并 | 已实现 | 解码 48B `SRateInfo` 并运行 2.6 finalizer；单 vgroup 与 3-vgroup fixture 均和 C CLI 一致（跨 vgroup=1011） |
| Stable MODE partial 合并 | 按 2.6 结果语义实现 | 使用源码规定的可变 BINARY partial 宽度并校验 partial；2.6 generic stable merge 的结果按 C CLI 返回 NULL，3-vgroup 对拍通过 |
| Stable IRATE | 按 2.6 行为拒绝 | C CLI 报 super table 不支持；Go 以 `Err2xOutsideSubset` 拒绝 |
| 空腿、部分 FETCH 错误清理、重定向/旧 qhandle | 已实现并验收 | 空 leg、部分 FETCH 清理、已完成句柄去重释放、stale qhandle 释放均有协议测试；完整 `Client2x.Query` fake 覆盖 fan-out 中途与首次 FETCH 拓扑错误。live test 真实连接 2.6、读取 TABLE_META/TABLES_META、实际开 query legs 并回收真实 qhandle，同时在解码连接边界注入拓扑 RPC 错误，刷新后真实查询返回 5 行。首行交付前限次重试，首行后清理并报错以避免重复输出 |

1. 已核对 2.6 `tscMultiRoundQuery` 仅为 STDDEV_DST 开启第二轮；C CLI 实服确认 stable MODE/
   HYPERLOGLOG/RATE 可用而 IRATE 被拒。HYPERLOGLOG 与 RATE 的 partial 合并已实现并在单/多 vgroup 通过；
   stable MODE 使用 2.6 的 BINARY partial 宽度并复刻 CLI 的 NULL 输出，3-vgroup 对拍通过；IRATE 保持与
   C client 一致的拒绝行为。
2. 已补 MIN/MAX、SPREAD 的 NULL/空结果与畸形 partial 边界，以及缺少底层连接时 Close 返回 ErrClosed；新增空 vgroup leg、部分 FETCH 失败后清理剩余 legs、跳过已完成句柄与 stale qhandle 释放测试。初始 query 和首行交付前的 `VND_INVALID_VGROUP_ID`/invalid table/reconfigure 会重取 metadata 并限次重试；首行交付后不重放已对外结果。`TestClient2xQueryRetriesFanoutAfterTopologyChangeAndReleasesOldHandle` 通过完整 Client2x fake 分别注入 fan-out query 与首个 FETCH 的拓扑错误；`TestClient2xLiveTopologyRetryInjection` 在真实 2.6 session 上覆盖相同错误点，验证旧 qhandle 释放、metadata 刷新及重试后真实结果成功。
3. stable INTERVAL FILL 已按 global merge 顺序实现（先全局聚合，再填窗），离线覆盖 NULL/VALUE/PREV/NEXT/NONE；3-vgroup native 行结果与分页已逐行对拍，协议报文金样见 `proto/testdata/legacy_q_sw_fill_*.bin`。
4. 3-vgroup fixture 已覆盖 HYPERLOGLOG/RATE/STDDEV、MODE、FIRST/LAST、TOP/BOTTOM、排序 LIMIT 与 FILL NULL/VALUE/PREV/NEXT/NONE 及窗口 LIMIT/OFFSET。窗口 FIRST/LAST 按 2.6 `tLoserTree` 的跨 leg 行顺序归并；空 vgroup leg 也保留在 merge tree 中，C CLI 的平局结果 `[0,0]`、`[996,996]` 逐列一致。query/FETCH 拓扑错误注入均在 fake 与真实 2.6 session 通过，验证释放旧句柄、刷新元数据和重试结果。P3 验收清单已全部通过。
5. 更新 P3 能力矩阵并记录各 live 基线；P3 现标记完成。

### P4：INSERT/预处理高级路径（已验收）

`PrepareInsert` 默认使用列式 submit。`PrepareInsertWithOptions` 可选择 `BindRowFormat`
或 `Interlace`，`Stmt2.BindBatch` 一次绑定多个表或多组参数。Interlace 使用 SRow，
按 vgroup 提交不同子表及其自动建表请求，对同一表的连续绑定保留写入顺序。

两种 SRow 布局均与 3.3.6.0 C 金样逐字节核对。3.3.6.0 和 3.4.4.2 实服各完成
行式 NULL/NONE、空字符串、NCHAR、多表自动建表和 10,000 行批量读回。
重复列及类型转换复用现有 schema 校验，取消写入保留已确认的受影响行数。

### P5：管理与长连接生命周期（已验收）

- 2.6 原生管理 SQL 覆盖 SHOW 诊断、普通表/超级表时间范围 DELETE。单表和子表的
  `Subscribe` 在 context 或行处理函数返回错误时停止，断点为最后成功处理的 timestamp。
- 3.x native-only SHOW 覆盖 DATABASES、DNODES、MNODES、USERS、VGROUPS、STABLES、
  CONNECTIONS、QUERIES 和 STREAMS。以 `ts` 为主键的普通表及子表支持时间范围
  DELETE，由 vnode 删除计划返回受影响行数。带 adapter 的客户端继续通过其完整 SQL 路径查询，包括其他 SHOW 形态。
- native 心跳记录调度请求，响应 `KILL QUERY` 并取消 FETCH。在成功、失败和提前
  Close 路径释放活动任务，重复 Close 只释放一次。密码轮换后使用
  `ReauthenticateNative` 更新原生连接。mnode 重连优先尝试服务端通告的端点，
  刷新失效的库和表路由。
- 实服记录、故障切换夹具和验证命令见 [执行进度与验收记录](milestone-status.md)。

### P6：协议兼容与发布收口（`tscUtil.c`、JNI/测试夹具及跨模块公共逻辑）

集中处理时间精度/时区、错误码、压缩、版本差异、内存上限、模糊输入和文档 API 一致性；重新生成
2.6 C 对拍金样，执行 CGO_ENABLED=0 全量测试、实服套件、竞态和 fuzz，最后更新能力矩阵与版本
发布说明。P6 未完成前不宣称“完整复刻 C client”。

依赖顺序：`P1 → P2 → P3` 为主链；`P4` 可在 P1 后并行，`P5` 依赖 P1/P3，`P6` 收拢全部任务。

## TMQ 元数据 JSON 渲染（已移植）

`tmq_get_json_meta` 属于 `source/client`，与 SQL 无关，因此单独记录在这里。落点：
`internal/cjson`（cJSON 打印器，决定键序、数字格式、NaN 的写法）+ `internal/metajson`
（逐类型渲染），公开入口 `tmq.Message.JSONMeta()`；对应 C 的 `clientRawBlockJson.c`（3.4）
与 `clientRawBlockWrite.c`（3.3 的 `processAlterTable`）。三个入口分别是 `Meta`（单条记录）、
`Batch`（批量 envelope，带 `tmq_meta_version`）与 `AutoCreate`（数据响应附带的自动建表请求）。

验收：`bench` 模块的 `TestTMQJsonMetaMatchesCGO` 用同一条 9 语句 DDL 脚本让本驱动写入，
再用 Go 消费者与 CGO 消费者分别读取同一批 WAL 记录，3.3.6.0 与 3.4.4.2 各 8 条元数据记录
与 `tmq_get_json_meta` 字节一致。

两代渲染差异已按版本门控，不是统一成一种：废弃的 `UPDATE_TAG_VAL`(4) 与
`UPDATE_MULTI_TAG_VAL`(15) 在 3.3 平铺渲染且 `tableType` 为 `child`，在 3.4 的 switch 里没有
case、只剩 envelope。解码器保留线上的 action 值不改写，所以 `alterType` 与 C 打印的一致。

与 C 的有意分歧——C 在这些情况返回残缺对象或 NULL，本驱动返回 error，因为回放 DDL 的消费者
无法把“被拒绝的记录”和“没有记录”区分开：

1. `UPDATE_CHILD_TABLE_TAG_VAL`(20) 带 WHERE 时返回 `metajson.ErrNoWhere`。渲染它需要
   `nodesMsgToNode` + `nodesNodeToSQL`，本驱动解码 poll 消息但不解码计划节点。
2. DECIMAL/DECIMAL64 标签值，以及声明为 JSON 但 blob 未带 `TD_TAG_JSON` 标志的值，返回
   `ErrBadValue`（对应 `dataConverToStr` 无分支与 `tTagIsJson` 失败）。
3. 标签值与标签名表长度不匹配返回 `ErrBadTagList`；C 会让 `taosArrayGet` 取到 NULL 并打印空名。
4. 未知 msgtype、或 create-table 批次首条既非 child 也非 normal：单条渲染返回
   `ErrNothingToRender`，批量渲染则该条从 `metas` 中掉落（与 C 一致）。

服务端 hazard（3.3.6.0）：`vnodePreProcessDropTbMsg` 解出 `SVDropTbBatchReq`、回填 uid 后
**原地**重编码，且不更新 `pMsg->contLen`（vnodeSvr.c:548-552）。因此客户端请求只要少写
`isVirtual`，落进 WAL 与 TMQ 元数据的记录就按差值被截断，消费者读到的是 scope 长度超出自身
字节的畸形消息。`proto.EncodeDropTable` 因此始终写 `isVirtual`，3.4+ 再补 `txnId`；
3.4.4.2 用 `vnodeRefillMsgBody` 修掉了服务端这一行为。`proto/ddl_test.go` 钉住帧长声明与
scope 的一致性，`TestEncodeDropTableTail` 同时验证 3.3 形态在 `wire` 的严格 scope 检查下可解码。

## C client 源码对照与剩余缺口（2026-12-10）

P2/P3 的查询子集、跨 vgroup 合并与错误恢复，及 P4/P5 的写入、管理和会话能力已按上文各自验收。当前实现仍不是完整 C client：2.6 `Client2x` 的 parser 仅覆盖文档列出的 SQL 形态；3.x native query 的 parser、物理计划和 scheduler 也只支持有限单表扫描/投影及已列出的管理操作，通用 JOIN、子查询、完整 DDL 和所有 C API 尚未移植。2.6 C client 本身没有 EVENT WINDOW 语法；PARTITION BY 经 2.6 客户端验证为语法错误，故 Go 不实现。

本次源码对照确认了 2.6 列结果压缩 FETCH 的缺口，并已补入 `proto.DecodeLegacyProjectionRows`：按响应中的逐列长度表解码 bool、整数、时间戳、float/double 与 LZ4/raw 变长列，再交给原有 NULL 和行解码逻辑。真实 2.6.0.12 一次性容器启用 `compressColData=0` 后，native API 的 CONNECT/heartbeat、单行多类型投影、stable 子表、10,000 行多批 FETCH、SHOW/DELETE 和订阅取消均通过。真实单行 FLOAT 响应还发现并修复 C 压缩器奇数行尾部 dummy delta 的解析问题。普通未压缩 FETCH 与 RPC `SRpcComp` 仍是两条独立路径；原有挂载持久卷的 2.6 容器未启动或改动。

另一个有意保留的行为差异：TDengine 2.6.0.12 Community 的 `tscSQLParser.c` 对 `DELETE_DATA` 在发包前返回 Enterprise-only 错误；Go 的 `Client2x.Exec` 直接构造 native DELETE 并在实服执行成功。因此该项是绕过 C 客户端授权门槛的协议扩展，不是 C client 行为等价。`Client2x.Subscribe` 也是基于 timestamp 轮询的 Go helper，不等同于 C `taos_subscribe` 的订阅状态机。

完整 native SQL、2.6 列结果压缩块解码及未列入已验收矩阵的 C API 仍属于 P6 范围；当前能力声明应理解为已验证子集，不应表述为完整复刻。
