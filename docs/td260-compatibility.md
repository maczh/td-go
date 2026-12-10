# TDengine 2.6 兼容性实测（td-go driver）

> 本文主体是 2026-12-05 的兼容性快照。其后新增的 P2/P3、管理 API 和跨 vgroup 验收，
> 以及 2.6 列压缩 FETCH 的实现/验收状态，以 [里程碑记录](milestone-status.md) 和
> [native client 移植状态](native-client-go-port.md) 为准。下文出现“未复刻/未完成”时，
> 表示该快照日期的状态，不代表当前代码状态。

实测对象：`tdengine/tdengine:2.6.0.12` Docker 容器（本机 `td-go-td260`，宿主端口
6330→6030 native / 6341→6041 adapter），2026-12-05。

## 三协议连接矩阵（`scripts/td260protocols/` 实测，含 3.3 阳性对照）

| 协议 | 2.6 结果 | 证据 |
|---|---|---|
| native（驱动 3.x 帧 `proto.DialConfig`） | ❌ 发帧后服务端直接 EOF 关闭 | 同一代码对 3.3.6.0 握手成功（acctID=1），证明测试有效 |
| native（驱动 2.x 栈 `td.Client2x` / `proto.LegacyConn`） | ✅ 全链路可用 | CONNECT/心跳/DDL/INSERT/SELECT 已在 2.6.0.12 实服逐项通过（`scripts/td260api/`，2026-12-06） |
| WebSocket（驱动 adapter 会话） | ❌ 握手能过、SQL 无响应 | `/rest/ws` 完成 upgrade 与 connect（2.x 时代自有 WS 桩协议），随后 `fetch_raw_block` 不回复，读超时；对本驱动的 3.x WS 协议不可用 |
| REST（`POST /rest/sql`） | ✅ 可用 | `server_version()=2.6.0.12` |

补充事实：运行时枚举确认 2.6 adapter 的 REST 端点只有 `/rest/sql` 与 `/rest/sqlt`；
`/rest/ws` 是 2.x 自有 WS 桩协议（upgrade/connect 应答，但驱动 3.x 协议的
`fetch_raw_block` 无响应直至超时）；无 influxdb/opentsdb/telegraf/prometheus schemaless
端点；2.6 仓库不包含 adapter 源码（2.x 时代 adapter 未随主仓库开源）。

驱动代码里与 2.x 相关的三处实现状态：
- `proto/version.go`：版本模型完整支持 2.x（`IsV2`、`ProtocolLegacyRPC`、pack 规则）
- `proto/legacy_*.go`：SRpcHead 帧、MD5 认证摘要、CONNECT/CREATE·DROP·USE DB/CREATE·DROP·ALTER
  TABLE/SHOW/SUBMIT/QUERY(SQueryTableMsg 含 colCond/tagCond 表达式树下推、TSDB_FUNC_TAGPRJ
  tag 投影与 count/sum/avg/stddev/spread/twa/percentile/apercentile/hyperloglog/mode/leastsquares/rate/irate/min/max/first/last/last_row/top/bottom 选择律函数 plan 与 diff/csum/mavg/elapsed/derivative 行函数 plan)/TABLES_META(SMultiTableInfoMsg/SMultiTableMeta 含
  LZ4 one-stage 解压)/FETCH(含结果块解码、RPC 层 LZ4 压缩/解压)/HEARTBEAT 编解码**已对 tcpdump
  金样字节级对齐并经真实服务端验证**；colCond/tagCond 金样取证要点：SBufferWriter 为 native-LE、
  节点=type+字段+子树+resultType/resultBytes 尾、VALUE 载荷恒 8B（BINARY 例外：i32 长度+原文、
  NCHAR 例外：i32 字节长 + UCS-4 小端码点）、
  整数→BIGINT/小数→DOUBLE、tagCols 段在 tableId 之后 tagCond 之前且 tsOffset 随两段推移、
  hasTagResults 仅在投影 tbname/tag 时置位、CLI 流量走 TCP:6030 而非 UDP；聚合 plan 取证要点：
  simpleAgg@30 置位、queryType 去 PROJECTION 位（子表 0x08/fan-out 0x16）、算子数组为
  OP_Aggregate(6)/OP_MultiTableAggregate(14)、interBytes=count→8/sum,avg→16
  (SSumInfo/SAvgInfo)/min,max→bytes+4(DATA_SET_FLAG=sizeof(',')==4 的 int32 逗号哨兵)/
  first,last→bytes+16(SFirstLastInfo)、tableCols 恒含 ts（tscInsertPrimaryTsSourceColumn）、
  超级表 fan-out 下 FIRST→FIRST_DST(25)/LAST→LAST_DST(26) 且 avg/min/max 结果转 BINARY、
  last_row 保持 fn10（子表终值、fan-out BINARY bytes+16 SFirstLastInfo partial，且
  带时间窗/列过滤时 C 解析器把 last_row 重写为 last，TD-14196）、
  last/lastDst 携带 tVariant 参数 DESC(2)（numOfParams@680、nType/nLen/i64@688）、
  needReverseScan@33（tscNeedReverseScan：first×ORDER=DESC 或 last×参数DESC≠ORDER）置位时
  tableScanOperator@217 由 OP_TableScan(1) 改 OP_DataBlocksOptScan(2)；fetch 结果块中
  fan-out partial 的 BINARY 单元为裸结构体字节（非 VARSTR），解码需 Raw 标记；
  服务端取证：min/max/top/bottom 仅数值列（min(note) 报 unsupported column types）、选择律函数
  不可作用于 tag（functions applied to tags are not allowed）、top/bottom 与其他选择律函数
  混选报 functions or others can not be mixed up、k 取值范围 [1,100]（msg12）；
  超级表 ORDER BY/LIMIT fan-out 取证要点（4 组金样：ASC+LIMIT、DESC+LIMIT、DESC+LIMIT+OFFSET、
  ASC 无 LIMIT）：queryType@165 追加 0x04 TSDB_QUERY_TYPE_STABLE_SUBQUERY（taosdef.h:391，
  tscCreateSTableSubquery@tscSubquery.c:3436 对超级表有序计划置位，0x52→0x56）、算子数组在
  OP_Project(7) 后插 OP_Order=25（qExecutor.h:343-369；仅超级表非聚合有序计划出现，子表
  DESC+LIMIT 金样算子链仍为 [7,9] 恒不含 OP_Order）、limit@149 重写为 SQL limit+offset 且
  offset@157 恒 0（全局 OFFSET 由客户端合并后应用，tscSubquery.c:3426-3441）、无 LIMIT 形态
  limit 写 -1 且不追加 OP_Limit、DESC 复用既有 @35/@43 窗口交换与续扫键；
  子表 LIMIT+OFFSET 金样：limit@149/offset@157 双值原样透传、算子链 [OP_Project, OP_Limit]；
  tbname 有序 fan-out 金样（ASC+LIMIT / ASC 无 LIMIT / DESC+LIMIT）：与无序 tbname 报文仅差
  算子数组（[7]→[7,25,9]）、queryType 0x04 位与 limit 值，tbname 走 tag 侧表达式+numOfTags 段、
  tableCols 仍仅存储列；
  单表 stddev(fn5) 金样（std/std2 3 组）：resType=DOUBLE、interBytes=32
  （sizeof(SStddevInfo){avg,num,res,stage}，qAggMain.c:111）、可与 count 同报文混选、
  `ts < X` 在解析层折为 ekey=X−1；超级表 stddev 计划为 tscMultiRoundQuery 多轮两阶段
  （首轮各 vnode 回 SStddevdstInfo partial 再二次执行，tscUtil.c:2758），超出本子集按越界拒绝；
  spread(fn13) 金样（sp 4 组）：子表与超级表同为 fn13（无 DST 转换）、结果恒
  DOUBLE、interBytes=24（sizeof(SSpreadInfo){min,max,hasResult}，qAggMain.c:90）、
  超级表 partial 为 BINARY24 客户端取全局 min/max 作差、仅数值/ts 操作数
  （BOOL/BINARY/NCHAR/JSON 报 not support column types）、腿间不依赖 vgroup 顺序
  （实测发腿序 6/8/7）、第三腿尾部带 20B 未初始化内存垃圾（不作为金样）；
  单表 twa(fn14) 金样（twa 2 组）：结果恒 DOUBLE、interBytes=48（sizeof
  (STwaInfo){hasResult,dOutput,SPoint1 p,STimeWindow win}，qAggMain.h:276），且
  @26 timeWindowInterpo 置位（timeWindowInterpoRequired@tscUtil.c:558：计划含
  TWA/INTERP/ELAPSED 时 vnode 需插值窗边界行）；超级表 twa 被 2.6 C client 直接拒绝
  （"TWA/Diff/… are not allowed to apply to super table directly"），按越界拒绝；
  行函数 diff(fn24)/csum(fn33)/mavg(fn34) 金样（row 4 组）：queryType 保持 0x08、simpleAgg 不置位、
  tableScanOperator=OP_RowDataScan(3)、结果多行且首列为 ts —— C client
  tscSQLParser.c:2999 为 diff/csum 自动前置 TS_DUMMY(fn17) ts 表达式（resColId=0、
  interBytes=TSDB_KEYSIZE=8，mavg 形态为 0），行函数本体占编号 resColId=-5000，
  interBytes diff=16（SDiffInfo{tval,compRatio}）、csum=8、mavg=64；diff 携 BIGINT 比率
  参数（默认 0）、mavg 携 BIGINT 窗口参数；csum 结果恒 BIGINT8、mavg 恒 DOUBLE8、
  diff 保持操作数类型；elapsed(fn37) 为 selectivity 单行形态（simpleAgg、interBytes=24
  即 SSingleKeyResInfo、@26 timeWindowInterpo 置位、仅作用主时间戳列）；
  percentile(fn6)/apercentile(fn7) 金样（perc 4 组，含与 count 混选）：selectivity 单行
  形态（simpleAgg 置位、queryType 0x08、仅子表——2.6 tscSelectChecker 以
  "functions not support for super table query" 直接拒绝二者上超级表）；结果 DOUBLE8、
  interBytes percentile=40（SPerctInfo）/apercentile=9304（含 1000 槽 reservoir），
  百分数以 DOUBLE(7) tVariant(nLen=8) 作 param[0] 下发；
  hyperloglog(fn50) 金样（hll 3 组，含与 count 混选）：子表/普通表 selectivity 单行
  形态（simpleAgg、queryType 0x08、结果 UBIGINT(14)8、interBytes=16384 即
  SHyperLogLogInfo 寄存器数组、无 tVariant 参数、操作数不限数值列——msg1 数值护栏
  显式豁免 elapsed/mode/hyperloglog，leastsquares 同受护栏约束）；
  leastsquares(fn15) 金样（lst 3 组，含与 count 混选）：子表/普通表 selectivity 单行
  形态（simpleAgg、queryType 0x08），结果 BINARY(8)128 承载 qAggMain.c:3534 的
  "{slop:%.6lf, intercept:%.6lf}" VARSTR，interBytes=128 即 sizeof(SLeastsquaresInfo)，
  start/step 以两个 DOUBLE(7) tVariant（16B 步长，expr+688/+704）下发；2.6 客户端
  报 "functions not support for super table query" 拒绝其上超级表；超级表走 tscSQLParser.c:4348 的 0x16
  （STABLE_SUBQUERY）多轮形态、partial 为 BINARY 摘要，客户端合并本子集未复刻故拒绝；
  mode(fn40) 金样（mode 3 组：子表 FLOAT/BINARY 与普通表 INT）：selectivity 单行形态
  （simpleAgg、queryType 0x08），结果取操作数类型与宽度（BINARY 含 VARSTR 头），
  interBytes=(sizeof(ModeUnit 8)+colBytes)×10000+sizeof(SModeFuncInfo 4)、封顶
  MAX_MODE_INNER_RESULT_SIZE 1MiB（qAggMain.c:568）；2.6 mode 仅接受单参数
  （第二参数报 invalid parameters，异于 3.x mode(col,'value')），mode(ts) 被 msg29
  客户端拒绝；超级表 mode 走 0x16 BINARY partial（res BINARY 54468）。本子集尚未实现其
  合并器，Go 返回 `Err2xOutsideSubset`；2.6 C CLI 在 tdgo_fan2 上接受 mode(current)；
  rate/irate(fn29/30) 金样（rate2g q0/q1 + rate3g 含与 count 混选）：子表/普通表
  selectivity 单行形态（simpleAgg、queryType 0x08），结果 DOUBLE(7)8、interBytes=48
  即 sizeof(SRateInfo)；rate 无 tVariant 参数，irate 按 tscSQLParser.c:3046 附单个
  BIGINT(5) nLen=8 参数=库精度（ms 库为 0）；超级表 rate 走 0x16 BINARY SRateInfo partial，
  Go 已按 48B 布局解码并按 `rate_func_copy`/`rate_finalizer` 复刻，`tdgo_fan2` 单 vgroup 结果
  1238.095238095 与 C CLI 一致；跨 vgroup 对拍未完成。2.6 C CLI 接受 rate(current)，但拒绝 irate(stable)。
  hyperloglog(fn50) 的 stable 形式使用 BINARY SHyperLogLogInfo partial；2.6 C CLI 接受
  hyperloglog(current)，Go 合并器未复刻故拒绝。以上实服确认库只有一个 vgroup，只证明语法/单腿路径；
  不能据此验收跨 vgroup merge。rate/irate/derivative 同受 msg1 数值护栏约束（rate(note) 报 unsupported column
  types）；derivative(fn32) 金样（rate2g q2/q3）：diff 族行函数形态（simpleAgg 不置位、
  TS_DUMMY(fn17) 前置 inter=8/resCol=0），结果 DOUBLE8、interBytes=40 即
  sizeof(SDerivInfo)，µs delta 经客户端换算为库 tick（ms 库 ÷1e6：1e9→0x3e8、
  2e9→0x7d0），换算后不足一秒 tick 被 tscSQLParser.c msg10 拒绝（"derivative duration
  should be greater than 1 Second"），ignore 标志仅 0/1，两参以两个 BIGINT tVariant
  （16B 步长 @688/@704）下发；aAggs[DERIVATIVE].stableFuncId=INVALID，2.6 客户端直接
  拒绝其上超级表；
  state_count/state_duration(fn42/43) 金样（stg6 q0..q3，cur FLOAT 与 vol INT 两种操作数、
  DOUBLE 与 BIGINT 两种阈值字面量）：行函数形态（simpleAgg 不置位、scanOp@217=3、算子数组
  [7] OP_Project、nOut=3），前置两条 TSDB_FUNC_PRJ(fn21) 表达式取代 diff 族的 TS_DUMMY——
  ts 投影 resColId=0/inter=8，操作数投影占 -5000 中间序号且 inter=0；state 表达式结果
  BIGINT(5)8、interBytes=8 即 sizeof(SStateInfo)、resColId=-5001；操作符为 BINARY(8)
  tVariant（nLen=操作符长、union 全零），其字符串附在最后一个表达式块之后、STableIdInfo
  段之前且无 NUL；阈值按字面量种类取 DOUBLE(7)8 或 BIGINT(5)8 tVariant（0.5→3fe0…、
  5→…0005），stateduration 另附第三个 BIGINT 参数=1 秒对应 tick 数（TSDB_TICK_PER_SECOND
  (NANO) ÷ 精度因子：ms 库 1000、µs 1e6、ns 1e9）；受 msg1 数值护栏（statecount(note) 报
  unsupported column types）；aAggs 的 stableFuncId=INVALID，2.6 客户端直接拒绝其上超级表；
  stateduration 第四参数单位形态无可破译金样，解析层按越界拒绝；
  超级表 LIMIT 无 ORDER BY 为顺腿惰性形态（off2g limit 7 实测两腿）：queryType 保持 0x52
  （无 0x04 位）、每腿 limit=SQL limit−已收行数（vg6 腿 7、vg7 腿 3）、凑满即停；
  带 OFFSET 时首腿 limit/offset 原样下发由 vnode 应用（log 金样 limit 4 offset 3：
  vg6 腿 4/3、vg7 腿 3/0），后续腿 offset 归零；顺腿携带 tbname 与普通投影报文仅差
  tbname tag 侧表达式与 numOfTags 段（tblog 5 组金样：limit 3/limit 7 双腿/limit 4 offset 3 双腿）
- `td/legacy2x.go`：公开 API `td.Client2x`（Open2x/Ping/Use/Exec/Query+Rows2x）已接线并以
  `scripts/td260api/` 实服验收；超级表投影 fan-out（逐 vgroup 一份 SQueryTableMsg + 顺序
  FETCH）以 `scripts/td260fan/` 在 3-vgroup 库 `tdgo_fan6` 上端到端验证；超级表
  `ORDER BY ts [ASC|DESC]`（+`LIMIT`/`OFFSET`）的跨 vgroup 全局归并以 Rows2x 合并模式为每
  leg 维护 FETCH 队列、按投影 ts 列取全局头的 k 路归并（同值先到先得 leg）、合并后再应用全局
  OFFSET/LIMIT，以 `scripts/td260fan/` 5 组有序查询（ASC+LIMIT、DESC+LIMIT、
  DESC+LIMIT+OFFSET、无 LIMIT 全 9 行、时间窗+DESC+LIMIT）对 CLI 基线逐行验证；子表
  LIMIT+OFFSET 透传（off10 单腿 1 fetch）与超级表 LIMIT 无 ORDER BY 的顺腿剩余-limit 形态
  （limit 3 单腿、limit 7 双腿、limit 4 offset 3 双腿补行）与 6 组 tbname（3 组有序归并
  全 9 行、ASC+LIMIT、DESC+LIMIT d9/d8/d7 + 3 组顺腿 limit 3/limit 7/limit 4 offset 3）
  同样对 CLI 基线逐行验证，而排序列不在投影仍按越界拒绝；列条件
  （`< > = <= >=` + AND 链 + 与时间窗混用 + BINARY 字面量）以 `scripts/td260col/`
  对 CLI 基线逐行验证；tag 投影/tagCond 下推（子表 tag 投影、tbname+tag fan-out、
  纯 tag 条件、colCond+tagCond 混链）以 `scripts/td260tag/` 对 CLI 基线逐行验证；count/sum/avg/min/max/first/last/last_row
  聚合与单表 stddev/spread/twa/percentile/apercentile/hyperloglog/mode/leastsquares/rate/irate/行函数 diff/csum/mavg/elapsed/derivative/statecount/stateduration（子表单行、超级表 fan-out 客户端两阶段合并、sum+count/avg+min+max/双 last_row 混合、count+colCond 空结果 0 行、
  NCHAR tag 投影与 '北京' tagCond 往返）以 `scripts/td260agg/` 对 CLI 基线逐格验证；avg/min/max/first/last（子表终值、超级表 fan-out 的 SAvgInfo 求和/
  计数、value+逗号哨兵取极值、SFirstLastInfo 时间戳定 first/last、avg+min+max 混选、
  last_row 带窗口/混 count 越界拒绝）、top/bottom（fn11/12：@22 topBotQuery 字节、TSDB_FUNC_TS(fn16)
  表达式置首且 resColId=0 不占 -5000 序号、BIGINT k tVariant param[0]、fan-out partial 为
  STopBotInfo BINARY=16+40k{num, k 指针槽, k×32B tValuePair}，FLOAT 在 tVariant union 中拓宽为
  double；客户端按值全局取前 k、按值升序输出 (ts,value) 多行，与 CLI 基线 top(vol,2)=80,90、
  bottom(vol,2)=10,20、子表 top(cur,2) 单行 1.1 逐格一致；top 非数值、top/bottom 混选、
  top+ORDER BY/LIMIT 越界拒绝；tagCond 与 top/bottom 可单阶段同报文下推（q7 金样，
  city='h' 实服基线=80），其余聚合 + tagCond 仍按两阶段越界拒绝）同样以 `scripts/td260agg/` 73 组查询对 CLI 基线
  逐格验证（fan-out 合并 avg=5.499999960、min/max(vol)=10/90、last(note)=ab、单表 twa(cur)=0.550000002、diff/csum/mavg 多行逐格、elapsed(ts)=9、percentile(cur,50)=0.550000012、apercentile(cur,50)=0.5、hyperloglog(cur/vol/ts)=10、hyperloglog(note)=1、mode(cur)=1.1、mode(note)=ab、mode(vol)=NULL、leastsquares(cur,0,1)={slop:0.100000, intercept:0.100000}、leastsquares(vol,1,2)={slop:0.500000, intercept:0.500000}、d1 单行 -nan、rate(cur)=99.999999834、irate(cur)=100.000023842、derivative(cur,1e9,1)/derivative(vol,2e9,0) 各 9 行 ~100/~2000、statecount(cur,ge,0.5)/statecount(vol,ge,5) 各 10 行 -1×4 后 1..6、stateduration 同形态尾 0×6、INTERVAL/SESSION 窗口 9 形态 interval(2s)/interval(3s,1s)/sliding(1s)/v>3 混 colCond/first+last interval(3s)/first+last sliding/六聚合含 twa 1.9995…9.5/session(ts,2s)=10/session(ts,500a) 10×1），窗口报文规则按 10 组金样取证：simpleAgg@30 清零、SInterval 三值+单位字符写入（session 仅 gap@109 且 SInterval 侧清零）、算子数组单 OP_TimeWindow(11)/OP_SessionWindow(12)、STableIdInfo key 取窗口报文 skey 字面值（无 ts 条件时 skey 即 INT64_MIN）、fn16 TS 前置表达式自动附计划、INTERVAL 第二参数是 offset 而非 sliding；FILL 报文规则按 12 组金样取证：fillType(u16)@171（NONE=0/NULL=1/VALUE=2/PREV=4/NEXT=5）、fillVal 段 8×numOfOutput 大端紧跟 STableIdInfo 之后且 fill(NONE) 不写段、算子数组追加 OP_Fill(13)（仅单表 INTERVAL 分支）、fillVal 槽为 setNullN 小端哨兵或 tVariantDump 宽度截断（排除各宽度 INT*_MIN）；客户端复刻 C 校验（offset>=interval、interval<=0 含 100b 零刻度、µs<tsMinInterval、sliding<10ms 换算 tick、sliding>interval、interval/sliding>100、n/y 单位、session 0 间距/非 ts 列）并拒绝超级表 SESSION 入窗、超级表窗口 + ORDER BY/LIMIT+OFFSET 混用与窗口 + 非白名单函数（last_row/percentile 等）；窗口 + 列投影仍按无金样拒绝。窗口 + ts 条件已按 12 组金样交付：整型毫秒与带引号 datetime 字面量（`YYYY-MM-DD HH:MM:SS[.mmm]`，本地时区、按库精度换算、严格不等 ±1 tick）都折叠进 window.skey@35/ekey@43，范围键 @51/@59 恒为 INT64_MIN；单表 INTERVAL 的 FILL 交付 none/null/value(整数)/prev/next 五模式（linear、超级表入窗 FILL、SESSION FILL 按无金样拒绝），并按 C checkQueryRangeForFill 增加客户端护栏：缺 ts 两侧边界或窗数达 1e7 拒绝。超级表 INTERVAL 窗口 fan-out 已另按 10 组金样交付：qType 0x16（tbname 形态 |=0x40）、算子数组 [15] OP_MultiTableTimeInterval（+LIMIT 时 [15,9]、limit 每腿原样）、STableIdInfo tid=0、每腿 SQL 无前置空格、tbname 走 TSDB_FUNC_TAG_DUMMY(fn18) 且表达式序 [ts, tbname, aggs…]；客户端按窗口起点分组两阶段合并 FIRST_DST/LAST_DST（SFirstLastInfo：value@0、hasResult=','@bytes、ts@bytes+8）/SSumInfo/SAvgInfo/SSpreadInfo/tbname 胜出腿，LIMIT 合并后截断，跨腿同 ts 平局两侧同为不确定序，验收数据集已消除该平局；2.6 的 tableType
  枚举 super=0/child=1/normal=2（taosdef.h，与 3.x 的 1/2/3 不同）。RPC 层 LZ4 压缩按 rpcMain.c 取证：
  content>tsCompressMsgSize(512KiB) 时以 SRpcComp 信封（int32 保留 0 + BE 原文长 + raw LZ4 块）替换正文、
  byte0 高半字节置 comp，解压发生在认证校验之后；C CLI 两组金样（SUBMIT 请求、FETCH 响应）信封与原文
  字节闭合，实服 compressMsgSize=1024 环境下驱动 901941B SUBMIT 压至 38337B 被服务端接受、comp=1 的
  TABLE_META/FETCH 响应透明解压，4200 行写入读取与线路抓包对账全部通过（`scripts/td260comp/` 可复跑）

## 结论一句话

**TDengine 2.6 可经由本驱动 2.x native 栈（`td.Client2x`）或 REST 通道连接**：native 路径
按 SRpcHead + MD5 摘要直连 taosd:6030，实测覆盖 CONNECT、心跳保活、库表 DDL、INSERT（含
`USING ... TAGS` 自动建子表）、单表投影 SELECT（时间窗、ORDER BY ts、LIMIT/OFFSET）与超级表投影
fan-out 的跨 vgroup `ORDER BY`/`LIMIT`/`OFFSET` 全局归并、超级表 LIMIT 顺腿（剩余-limit）形态、普通表/子表 `INTERVAL`/`SESSION` 窗口聚合（含 offset/SLIDING/colCond/ts 边界混选与单表 INTERVAL FILL null/value/prev/next/none）、超级表 `INTERVAL` 窗口 fan-out（跨 vgroup 按窗口起点两阶段合并，含 colCond/tagCond/sliding/limit/tbname/spread 混选）与 RPC 层 LZ4 压缩载荷双向验证；
2.6 的 taosadapter 仅有 2.x 自有 WS 桩（握手可过、查询不响应），3.x 帧也不被 2.6 taosd 接受。

## 部署

```bash
docker pull tdengine/tdengine:2.6.0.12        # hub 上没有裸 2.6 tag，2.6.0.12 是 2.6 线最后一个
docker run -d --name td-go-td260 --hostname td260 \
  -p 6330:6030 -p 6331-6335:6031-6035 -p 6341:6041 \
  tdengine/tdengine:2.6.0.12
```

连通性基线（宿主机）：

| 路由 | 结果 |
|---|---|
| REST `POST /rest/sql`（basic auth root/taosdata） | ✅ `server_version()=2.6.0.12` |
| native TCP 6030（宿主 6330） | ✅ 端口可达 |
| 容器内 `taos` CLI（libtaos native） | ✅ DDL/DML/查询全部正常 |
| 驱动 WS（3.x 协议） | ❌ upgrade/connect 可过，SQL 请求无响应（读超时） |
| 驱动 native（`td.Client2x`） | ✅ CONNECT/心跳/DDL/写入/查询全通过 |

## 2.6 与 3.x 的 SQL 差异（REST 实测）

### DDL

- `create database` **无 `PRECISION`** 参数（2.6 只有毫秒精度），`precision ms` 直接语法错误
- 变长类型长度**必须带括号**：`binary(32)` / `nchar(16)`；3.x 的 `binary 32` 写法被拒
- 子表 `ALTER TABLE t1 ADD COLUMN` 被拒（"column can only be modified by super table"），只能改超级表
- `ALTER TABLE t1 SET TAG region='north'`、`ALTER STABLE ... ADD TAG` 正常
- `DROP STABLE ... CASCADE` 不支持（语法错误），直接 `DROP STABLE` 即可
- `INSERT INTO child USING stable TAGS('gz',3) VALUES(...)` 自动建表**可用**，但 stable
  不存在或 tag 数量不匹配时报 `syntax error ... () expected`（易误读为空格问题）

### DML

- 多行 VALUES、一语句多表（`insert into t1 values ... t2 values ...`）正常
- **批量插入正常**（实测 100 行一条语句成功；更大量按 1MB 请求体拆分即可）
- 重复时间戳覆盖：建库带 `update 1` 后重插同 ts 生效（`top()` 能查到覆盖值）
- `insert into ... using ... tags(...) values` 正常（见上）；列清单形式
  `insert into t (ts, cur) values (...)` 正常
- **VALUES 里不允许算术表达式**（`220+0` 报 `syntax error () expected`），只能常量或 NULL
- NULL 直接可写，`count(col)` 正确跳过 NULL

### 查询

- **没有 `_wend`**（`invalid column name`），只有 `_wstart`；也没有 `_qtime`；3.x 起才有
- **没有 `PARTITION BY`**（语法错误），跨子表聚合用 `group by tbname`
- `INTERVAL(2m)` 纯时间窗正常；`SLIDING` 正常；**日历单位 `INTERVAL(1n)` / `INTERVAL(1y)` 支持**
- `FILL` 六种模式全可用，但**必须带显式 WHERE 时间范围**（同 3.3 的
  "start(end) time of query range required"）；WHERE 子句必须写在 INTERVAL 之前
- `SESSION(ts, 2m)`、`STATE_WINDOW(col)` **只支持子表**（超级表报
  "not support for super table query"）；state_window 不能用在 tag 列上
- `percentile` / `apercentile` 也**不支持超级表**；count/sum/avg/first/last/top/bottom 等无限制
- `MEDIAN` 不存在（3.x 才有）；`STATE_COUNT` / `STATE_DURATION` / `WINDOW_OFFSET` 也不存在
- `DERIVATIVE(col, interval, flag)` 三参数才合法，两参数报 "invalid parameters"（与 3.4 相同）
- `HYPERLOGLOG` 存在但不能作用在 tag 列；`LEASTSQUARES(col, 1, 1)`、`MODE(col)` 存在
- `INTERPOLATE` 既不能做函数也不能做子句（2.3 起被 FILL 取代）
- `stddev` / `spread` / `diff` / `elapsed` / `twa` / `csum` / `mavg` 正常
- `TOP` 与 `BOTTOM` 不能在同一个 select 里混用（"functions or others can not be mixed up"）
- **基础 JOIN（等值 ts 条件）与简单子查询可用**（`select * from (select ...)` 返回正常）
- LIMIT / OFFSET 正常；**`OFFSET` 必须与 `LIMIT` 同现**（裸 `offset N` 直接语法错误 534）

### DDL 补充

- `CREATE INDEX` / `SHOW INDEXES` **不存在**（2.6 无 tag 索引）
- `SHOW CREATE STABLE`、`SHOW DNODES`、`SHOW VGROUPS`、`SHOW CONNECTIONS` 正常
- `ALTER DATABASE ... VGROUPS N` **语法错误**（3.x 才有）；2.6 的 vgroup 只能在
  `CREATE DATABASE ... VGROUPS N` 时指定，且实际增长受
  `mnodeGetAvailableVgroup` 规则约束：**只有当现有全部 vgroup 的 idPool 耗尽才新建
  vgroup**，idPool 大小 = taos.cfg `minTablesPerVnode`（合法范围 [4, 10000000]，默认
  1000）。fan-out 实测容器 `td-go-td260c1` 用 `minTablesPerVnode 4` 建 `tdgo_fan6`，
  9 张子表即分布到 vgroup 6/7/8
- 抓包注意：本机 `tcpdump -i any` 写出的是 DLT_LINUX_SLL2（linktype 276，20B L2 头），
  不是 Ethernet；容器内无 tcpdump 时用 alpine sidecar `--net container:<c1>` 抓

### REST 通道

- 每个 `/rest/sql/{db}` 请求独立会话，`use db` 不跨请求生效，db 必须放 URL 或全限定表名
- 响应含 `column_meta`（类型码 + 长度），`affected_rows` 在 data 第一行

## 复测

- REST 全量走查：`scripts/td260rest_probe.py`（round 1 全貌）→ `scripts/td260r2_probe.py`（差异项定语法）→ `scripts/td260r3_probe.py`（批量插入/JOIN/子查询/索引/剩余函数）
- 三协议连接测试（含 3.3 阳性对照）：`go run ./scripts/td260protocols/`
- 2.x native 分步实测：`go run ./scripts/td260ddl/`（建库/建表/SHOW/删表删库）→
  `go run ./scripts/td260insert/`（SUBMIT，含自动建子表）→
  `go run ./scripts/td260query/ -table tdgo_ins.t1 -cols 0,2 [-desc] [-limit N] [-offset N]`
  （QUERY/FETCH 投影与空值/BINARY）→ `go run ./scripts/td260hb/`（心跳保活）→
  `go run ./scripts/td260api/ -bulk`（公开 API 全步骤，含 `USING ... TAGS` 与
  10000 行跨 4 个结果块的 FETCH 流式读回）→ `go run ./scripts/td260meta/`（子表 TABLE_META 线格式）→
  `go run ./scripts/td260fan/`（超级表 fan-out 投影与跨 vgroup ORDER BY/LIMIT/OFFSET 全局
  归并：5 组有序 + 单表 LIMIT+OFFSET + 4 组超级表 LIMIT 顺腿（含 LIMIT+OFFSET 补行）+
  6 组 tbname（有序归并 + 顺腿 LIMIT）对 CLI 基线逐行，另 1 组无金样形态越界拒绝）→
  `go run ./scripts/td260sw/`（超级表 sw 库 INTERVAL 窗口 fan-out：10 组查询对 CLI 基线逐格 +
  5 组越界拒绝（超级表 SESSION、窗口 LIMIT+OFFSET/ORDER BY、last_row/percentile 入窗））→
  `go run ./scripts/td260wts/`（须与 CLI 容器同为 UTC 时区：win10 窗口 ts 条件 + FILL 12 组查询对 CLI 基线逐格 +
  5 组越界拒绝（超级表 FILL、SESSION FILL、fill(linear)、缺 ts 边界、单边界））
- 驱动侧 WS 尝试：`go run ./scripts/td260probe/`（3.x 默认路径 `/ws` 直接 404；
  `/rest/ws` 桩握手行为见上方连接矩阵，由 `td260protocols` 覆盖）
- 容器清理：`docker rm -f td-go-td260`
