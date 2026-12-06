# td-go：纯 Go 重写 TDengine Go 驱动（零 CGO）

> 本文件保留 Qoder 执行计划。2026-12-05 的后续交付与验收见 [milestone-status.md](milestone-status.md)。
>
> **方向更新**：用户随后明确要求将 TDengine native C client 的 SQL 执行逻辑转换为 Go，
> 在 `CGO_ENABLED=0` 下直接通过 native TCP 支持 SQL 查询、DDL、DML。此要求覆盖下文
> 「SQL 走 taosadapter」的原决策；最新移植边界和分阶段验收见
> [native-client-go-port.md](native-client-go-port.md)。目标是不链接 `.so`、不转发 adapter。

## Context

目标：在空仓库 `/home/macro/Work/go/src/github.com/maczh/td-go/v3`（module `github.com/maczh/td-go/v3`）实现一个**完全不含 CGO** 的 TDengine 客户端，替代官方 `github.com/taosdata/driver-go` v3.9.0 中 `wrapper/` + `taosSql/` + `af/` 对 `libtaos.so` 的依赖。

调研（基于本地 TDengine 源码 `ver-3.4.4.2-21` + `git show ver-3.3.6.0`）得出一个决定项目形态的硬约束：

> **原生 TCP 协议的 `SELECT` 必须由客户端生成执行计划。** 客户端在进程内 `qParseSql`（parser 84K 行）+ `qCreateQueryPlan`（planner 65K + nodes 52K + catalog 25K），把物理计划节点序列化进 `SSubQueryMsg.msg`（[planner.c:2329](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/libs/planner/src/planner.c#L2329) → [schRemote.c:1443](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/libs/scheduler/src/schRemote.c#L1443)）；服务端只做 `qMsgToSubplan` 反序列化（[qworker.c:1629](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/libs/qworker/src/qworker.c#L1629)），`sql` 字段仅用于日志。服务端全树不存在 SQL 直传入口。移植量约 **24 万行 C**。
> 同理 DDL 也是客户端翻译的（[parTranslater.c:23668](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/libs/parser/src/parTranslater.c#L23668) `buildCmdMsg`，113 处调用），`SRetrieveTableReq` 携带 `showId` 而非 SQL 文本。

已与用户确认的 4 项决策：

1. **路线**：纯 Go 实现原生 TCP(6030) 协议，覆盖**不需要客户端计划**的能力（连接/认证、写入族中的 stmt2 与 raw block、TMQ 消费、心跳、拓扑重定向；schemaless 例外，见「写入载荷」节）；所有 SQL（SELECT/DDL/SHOW/INSERT VALUES）走 taosadapter WebSocket(6041) 兜底。**td-go 内部不写 SQL 解析器。**
2. **交付形态**：全新干净 API（`context.Context`、`io.Closer`、options），不复刻 `wrapper` 的 133 个 CGO 签名。
3. **许可**：直接翻译 AGPLv3 的 C 源码，td-go 采用 AGPLv3；对 driver-go（MIT）复用文件保留 SPDX 并登记 `THIRD-PARTY-NOTICES.md`。
4. **版本范围**：服务端 3.3.6.0+，以 3.4.4.2 为参考实现（不做 3.0 线）。

预期成果：一个可发布 v0.1.0 的纯 Go 驱动，能直连 taosd 做高吞吐写入与 TMQ 消费（无需 taosadapter），并在部署了 taosadapter 时提供完整 SQL 能力。

## 已核实的协议规格（可直接照此实现）

### 帧头 `STransMsgHead` = 62 字节，`pack(1)`
[source/libs/transport/inc/transComm.h:166-186](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/libs/transport/inc/transComm.h#L166)

| off | 字段 | 线上字节序 |
|---|---|---|
| 0 | `version:4 comp:2 noResp:2` | 原样 |
| 1 | `withUserInfo:2 isToken:2 spi:2 hasEpSet:2` | 原样 |
| 2 | `timestamp u64` | BE |
| 10 | `compatibilityVer i32` | BE |
| 14 | `magicNum u32` | BE |
| 18 | `traceId` 16B（两个 i64） | 原样 LE |
| 34 | `qid i64` | BE |
| 42 | `code u32` | BE（请求置 0） |
| 46 | `msgType u32` | **LE 原样，不交换** |
| 50 | `msgLen i32` | BE，**含 62 字节头** |
| 54 | `seqNum i64` | BE |
| 62 | `content[]` | — |

- **版本门控点 1（唯一的帧级分支）**：3.3.6.0 `TRANS_VER=2` + `magicNum = BE(0x5f375a86)` + **完全无 CRC**；3.4.4.2 `TRANS_VER=3` + `magicNum = BE(crc32c(整帧，magicNum 置 0))`，默认开启（`tsRpcCrcEnable=true`，[tglobal.c:411](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/common/src/tglobal.c#L411)）。CRC32C = 反射 poly `0x82f63b78`、init/xor `0xffffffff` ≡ Go `crc32.MakeTable(crc32.Castagnoli)`。3.4 收包只校验 `version`，不再比较 magic 常量（[transComm.c:488](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/libs/transport/src/transComm.c#L488)）。
- 连接是流水线复用：响应匹配键 = `seqNum` **且** `rspMsgType == reqMsgType + 1`（[transCli.c:716-740](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/libs/transport/src/transCli.c#L716)）。
- 每条连接的**首个请求**插入用户串：`[62B 头][24B user][body]`，`withUserInfo=1`、`msgLen += 24`（[transCli.c:1859-1916](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/libs/transport/src/transCli.c#L1859)）；**响应永不携带**，Go 不要裁。
- 传输层压缩（`comp=1`）：`[i32 reserved=0][i32 contLen BE][LZ4]`，默认关闭（`tsCompressMsgSize=-1`）。
- 载荷压缩（结果块）：`SRetrieveTableRsp.data[]` 前 8 字节 = `[i32 compLen][i32 rawLen]`（**LE**）；`compressed==1 && compLen<rawLen` 时块体是 **1 字节 flag（1=LZ4 block，0=裸）+ LZ4 block**，`tsDecompressString` 只剥这 1 字节（[tcompression.c:902-941](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/util/src/tcompression.c#L902)）。Go 依赖 `pierrec/lz4/v4` 的 `Block` API 即可。
- **块本身是明文列存**，无列级 codec：`blockEncode` 就是 memcpy null-bitmap + LE 值（[tdatablock.c:5499](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/common/src/tdatablock.c#L5499)），全树不存在 `source/libs/codec`。因此 driver-go 的 MIT 纯 Go 解码器可直接复用，**不需要移植 codec**。注意 `BLOCK_VERSION_2` 只是客户端 `changeByteEndian` 就地 htonl `colLength[]` 产生的大小写变体（[clientTmq.c:1398-1431](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/client/src/clientTmq.c#L1398)）。

### 载荷编解码 `tencode`（3.3 与 3.4 线上格式**完全一致**）
` tStartEncode` 预留 i32 LE 总长度并由 `tEndEncode` 回填；`I8/I32/I64` = 原生 LE memcpy；`U32v` = LEB128；`I32v/I64v` = zigzag+LEB128；`Binary` = `U32v(len)+bytes`；`CStr` = `U32v(len+1)+bytes+NUL`（`U32v(0)`=NULL）；`CStrWithLen(v,32)` 输出 **33** 字节。见 [tencode.c:73-121](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/util/src/tencode.c#L73)。

### CONNECT / 认证（`TDMT_MND_CONNECT = 0x0101`，响应 `0x0102`）
`tSerializeSConnectReq`（[tmsg.c:13954](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/common/src/msg/tmsg.c#L13954)）字段序：`I8 connType, I32 pid, CStr app, CStr db, CStr user, CStrWithLen(passwd,32), I64 startTime, CStr sVer, I32 totpCode, CStr token, I64 connectTime, Binary signature[20], CStr saslToken`。

- **版本门控点 2**：3.3 服务端读 8 个字段即停（不校验尾部）⇒ **Go 无条件发送 13 字段超集即可两版通吃**，不必分支。
- `passwd` = 明文口令的**小写十六进制 MD5**（32 字符），见 [tutil.h:206-220](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/include/util/tutil.h#L206)。TOTP/Token/SASL 为 3.4 新增且可选。
- `signature` = SHA1(`"%d|%d|%d|%s|%s|%s|%s|%lld|%lld|%s|%s"` over `connType|pid|totpCode|app|db|user|token|startTime|connectTime|sVer|salt`)，salt 是**构建期环境变量注入**，社区版为空串；服务端还拒绝 `|now-connectTime| > 10min`（[tmsg.c:14154-14179](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/common/src/msg/tmsg.c#L14154)）⇒ salt 必须做成可配置。空 salt 已在两个社区镜像上实测确认（`proto/live_test.go` 握手成功后还反证带 salt 的签名不等）。
- **版本门控点 3（最难约束，已对 3.3.6.0 / 3.4.4.2 实测）**：服务端 `taosCheckVersionCompatibleFromStr(connReq.sVer, td_version, 3)` 做两件事：① 两边版本号 **整除 100 后必须相等**；② **无条件**再比 `strcmp(strrchr(v,'.'))`，即最后一个点号后的文本（`tversion.c`）。因此：
  - 3.4 的 `td_version` 是 `3.4.4.2.community` ⇒ 报 `3.4.4.3.community` **可通过**（同 /100 桶且 edition 词相同，已实测建连成功）；报 `3.3.6.0` 被拒。
  - 3.3 的 `td_version` 是 `3.3.6.0`，第四段是纯数字却**同样参与 edition 文本比较** ⇒ 报 `3.3.6.1` 直接 `EDITION_NOT_COMPATIBLE`（已实测）。
  ⇒ 结论不变：**必须知道服务端精确版本串才能建连**，且 3.3 侧连 build 号都不能改。
- `SConnectRsp`：前缀 `acctId, clusterId, connId, dnodeNum, superUser, sysInfo, connType, SEpSet, svrTimestamp, sVer, sDetailVer, passVer, authVer`，其后字段在 3.4 全部 `if (!tDecodeIsEnd(...))` 可选 ⇒ **一个宽松解码器覆盖两版**。存 `passVer/authVer`，`passVer` 增长时重认证。

### 其余消息类型（3.3.6.0 与 3.4.4.2 **数值完全一致，无漂移**）
下列值由 `./gen/gen_msgtype.py` 从 `tmsgdef.h` 枚举复现，`msgtype/msgtype_test.go` 逐个钉死（初稿手抄的 4 个值有误，已按生成器更正）。
`MND_USE_DB 0x0137`、`MND_SERVER_VERSION 0x01A9`、`MND_TABLE_META 0x0151`、`VND_TABLE_META 0x020B`、`MND_SYSTABLE_RETRIEVE 0x0197`、`MND_HEARTBEAT 0x0191`、`VND_SUBMIT 0x0201`、`VND_CREATE_TABLE 0x0203`、`VND_CREATE_STB 0x0213`、`VND_ALTER_STB 0x0215`、`VND_DROP_TABLE 0x0207`、`VND_DELETE 0x0243`、`MND_TMQ_ASK_EP 0x0173`、`MND_TMQ_SUBSCRIBE 0x0171`、`MND_TMQ_HB 0x0177`、`VND_TMQ_CONSUME 0x080D`、`VND_TMQ_COMMIT_OFFSET 0x0805`、`VND_TMQ_SEEK 0x0807`、`VND_TMQ_DELETE_SUB 0x0803`。
- **版本门控点 4**：`SUBMIT_REQUEST_VERSION` 3.3=1 / 3.4=2（走 `flags | VER<<8`），但 3.4 解码器接受 0/1/2、3.3 **拒绝 2** ⇒ Go 侧**硬编码 version 1**，不要照抄 C 客户端。
- 写入不需要计划：`taos_write_raw_block`（[clientRawBlockWrite.c:1339](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/client/src/clientRawBlockWrite.c#L1339)）与 stmt2（[clientStmt2.c:1367-1443](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/client/src/clientStmt2.c#L1367)）本地构造 `SSubmitTbData`（`SUBMIT_REQ_AUTO_CREATE_TABLE=0x1`、`SUBMIT_REQ_COLUMN_DATA_FORMAT=0x2`）+ `SVCreateTbBatchReq`；schemaless（`clientSml.c`）完全不碰 `parseSql`。注意 `taos_stmt_prepare` 会调 `parseSql` 取表元数据 ⇒ Go 改用 `TDMT_MND_TABLE_META`/`VND_TABLE_META` 响应拿 schema。
- TMQ：`SMqRspHead{i8 mqMsgType, i32 code, i32 epoch, i64 consumerId, i64 walsver, i64 walever}` + `[i8 version=100][i32 offsetLen][tEncodeMqDataRsp]`，每块 = 18 字节 `SRetrieveTableRspForTmq{i64 version, i64 numOfRows, i8 compressed, i8 precision}` + 裸块；与 driver-go `common/parser/raw.go`（skipHead / varint / skip 17 / u8 precision）**逐字节吻合**。

### 写入载荷 `VND_SUBMIT`（M2a 规格，行号逐条自查过）
**列存编码器在 `source/common/src/tdataformat.c`，不在 `tmsg.c`。** 两轮调研都抄错了文件与行号，且凭空造过 `tEncodeColDataVersion2`、`tEncodeColDataWithVersion`、`tEncodeSVGroups`、`tEncodeSRowReq`、`BIT_SET_VAL`、`tbits.h` 这些名字（全树 0 命中），也造过一个不存在的 `colMode` 字段。以下每条都由 `Read`/`grep` 复核。

- 外层报文 = 16 字节大端头 + 小端 `tEncodeSubmitReq` 体。头由 `buildSubmitReq`（[parInsertUtil.c:1226-1241](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/libs/parser/src/parInsertUtil.c#L1226)）现算：`htonl(contLen)`、`htonl(vgId)`、`htobe64(version=1)`；`SMsgHead` 字段序是 **contLen 在前**（[tmsg.h:1268-1271](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/include/common/tmsg.h#L1268)），`SSubmitReq2Msg{SMsgHead; int64 version; char data[]}` = 16 字节（:8115）。服务端 `msgVersion==0` 走 legacy `SSubmitReq`，否则跳过 16 字节再 `tDecodeSubmitReq`。
- `tEncodeSubmitReq`（[tmsg.c:24254](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/common/src/msg/tmsg.c#L24254)）：`tStartEncode` → `u64v(表数)` → 逐表 `tEncodeSSubmitTbData` → `tEndEncode`。`SSubmitReq2` 的 `aSubmitBlobData`/`raw` 不上线。
- 单表帧（[tmsg.c:24087-24152](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/common/src/msg/tmsg.c#L24087)）：`tStartEncode`（LE i32 自长度，`tEndEncode` 回填）→ `i32v(flags | VER<<8)`（**线上现算**，解码端 `flags = v & 0xff`、`version = (v>>8) & 0xff`）→ 置 `SUBMIT_REQ_AUTO_CREATE_TABLE(0x1)` 时 `tEncodeSVCreateTbReq` → `i64 suid` → `i64 uid` → `i32v sver` → 列模式（`0x2`）`u64v(nCol)` + 每列 `tEncodeColData(VER,…)`，行模式 `u64v(nRow)` + 每行 `tEncodeRow` → **`i64 ctimeMs` 尾**。体内无 `htonl`，定宽一律原生 LE。
- `tEncodeColDataVersion0`（[tdataformat.c:6505-6547](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/common/src/tdataformat.c#L6505)）：`i16v cid` → `i8 type` → `i32v nVal` → `i8 flag` → 位图 → 值。位图按 `flag` 分派且**默认分支什么都不写**：`0x3/0x5/0x6`（`HAS_NONE|HAS_NULL`、`HAS_VALUE|HAS_NONE`、`HAS_NULL|HAS_VALUE`，常量在 [tdataformat.h:62-64](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/include/common/tdataformat.h#L62)）写 `BIT1_SIZE(nVal)` 字节，`0x7` 写 `BIT2_SIZE(nVal)`，**单 bit 的 0x1/0x2/0x4 不写位图**（合法，解码端 `flag<=0||flag>=8` 才拒）。`flag & HAS_VALUE` 时：变长列 `aOffset`（`nVal*4` 裸 int32 LE，无计数字段）+ **`i32v nData`** + `pData`；**定长列不写 nData**，解码端用 `TYPE_BYTES[type]*nVal` 反推（:6621）。
- 版本分支看**函数入参**而非结构体字段（[tdataformat.c:6648-6667](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/common/src/tdataformat.c#L6648)）：1 = 0 的布局 + 尾 `i8 cflag`（:6634）；2 = **前置 4 字节 `tEncodeI32`（定宽 LE，非 i32v）自长度**（含这 4 字节本身）+ 版本 1 体（:6654-6662）。⇒ 门控点 4 落地为：**Go 侧发 version 1**，`flags | (1<<8)`，每列无长度前缀。3.3.6.0 的 `tDecodeColData` 只认 0/1（tag 版 tdataformat.c:3810-3815 的 `else` 直接 `TSDB_CODE_INVALID_PARA`），3.4.4.2 认 0/1/2，v1 是唯一两版通吃的编码。
- 位图**只有一种位序**：`SET_BIT1/GET_BIT1`（[tdataformat.h:81-98](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/include/common/tdataformat.h#L81)）把第 i 个值放在字节 `i/8` 的 bit `i%8`，**LSB 是行 0**；2-bit 版在字节 `i/4` 偏移 `(i%4)*2`。读端语义（[tdataformat.c:4787-4806](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/common/src/tdataformat.c#L4787)）注意反直觉处：`HAS_VALUE|HAS_NULL` 单 bit 列 **bit=0 是 NULL、bit=1 是值**。
- schemaless 无原生报文可发：`grep -rn TDMT_SML include/` 为 0，`parInsertSml.c:411` 用的是 `TDMT_VND_SUBMIT`，建表走 `clientSml.c:959` 的 `TDMT_MND_CREATE_STB`。因此 line/telnet/json 的文本解析（`clientSml*.c` + `parInsertSml.c` 共 4030 行）属解析器工作量，按决策 1「td-go 内部不写解析器」交给 adapter。
- M2a 开工前的未知项，现已逐条读源码定案：
  - `aOffset[i]` 是**字节偏移**（第 i 行值在 `pData` 中的起点），且**恰好 nVal 项**：NULL/NONE 行也写，值等于后继行的起点，因此长度为 0（[tdataformat.c:6532](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/common/src/tdataformat.c#L6532) + `tColDataPutValue` :3621）。定长列 NULL 行同样占满 `TYPE_BYTES` 槽位并 0 填充（:3659-3664）。
  - `tPreCheckSubmitTbData`（[tmsg.c:24078](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/common/src/msg/tmsg.c#L24078)）只判 blob 集是否非空，**没有别的校验**。
  - 响应体是 `SSubmitRsp2`：服务端把 `tEncodeSSubmitRsp2` 的结果直接当 `pCont`（[vnodeSvr.c:4600](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/dnode/vnode/src/vnd/vnodeSvr.c#L4600)），体 = `i32v affectedRows` + `u64v n` + n 个 `SVCreateTbRsp`；后者字段序 `i32 code` → `i32 hasMeta` → 可选 `STableMetaRsp` → `i32 index`，code/index 是**定宽 i32 而非 varint**（[tmsg.c:22102](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/common/src/msg/tmsg.c#L22102)、:24438）。`SSubmitRsp`（tmsg.h:1596）的编解码在 C 里已注释掉，不用管。
  - 3.3.6.0 侧结论已用 `git show ver-3.3.6.0` 逐函数对拍：`tEncodeColDataVersion0`、`tEncodeSSubmitTbData`、`tEncodeSubmitReq`、`tDecodeSSubmitRsp2` 与 3.4 工作树**逐字段一致**，差异只有 `SUBMIT_REQUEST_VERSION`（1 vs 2）与 3.4 多出的 blob 分支。
- **M2a 已落地**：`proto/submit.go`（`Column`/`TableData`/`SubmitReq.Encode(vgID)` + `DecodeSubmitRsp`，硬编码 version 1，blob 列与行格式返回可判定错误）与 `proto/submit_test.go`。golden 帧不由 Go 代码生成，而是用 Python 把 C 编码器**第二次转写**后逐字段产出，另配一个从 `tDecodeColDataVersion0/1` 独立转写的测试解码器做往返对拍；位图跨字节边界（7/8/9、16/17 行、3/4/5/9 行的 2-bit）单独立表。仍待做：真实服务端端到端接收 td-go 帧（属 M2b live）、`tEncodeRow` 的 `SRow` 体（原属 M2d，现随 stbInterlaceMode/bindRowFormat 两个绑定模式一起后移，见下）。（`SVCreateTbReq` 尾部可选段已在 M2b 完成。）
- **M2b 已落地**：`proto/tablemeta.go` + `proto/tag.go` + `proto/createtb.go` 与对应测试，`make golden` 负责把 Python 转写的帧灌进测试文件（`gen/golden_create.py`、`gen/golden_submit.py`、`gen/golden_apply.py`；历史上两轮手抄 hex 各引入过一个 nibble 错误且测试没发现，故 golden 一律生成而非粘贴）。要点：
  - `DecodeTableMeta`（[tEncodeSTableMetaRsp tmsg.c:12766](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/common/src/msg/tmsg.c#L12766) / [tSerializeSTableMetaRsp :13303](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/common/src/msg/tmsg.c#L13303)）一份宽松解码器吃两代报文：3.4 比 3.3.6.0 多出的 13 字节（series 数、inheritor 标记、两个引用计数重复）不建模、不读，且「不读」不得改变已读字段；`MND_TABLE_META` 与 `VND_TABLE_META` 共用。虚拟子表是唯一带 `ColRef` 的形态，也是唯一能覆盖全部可选段的夹具。
  - 错误分类闭合：谎报过长的 scope 在 `tStartDecode` 就溢出 ⇒ `ErrBadTableMeta`；字段读到 scope 之外 ⇒ `ErrShortTableMeta`。`decodeSchema` 原本把 wire 错误原样抛出，导致「在某个列中间截断」既不属前者也不属后者，已改为走 `decodeTableMetaErr`。
  - `CreateTbReq`（[tEncodeSVCreateTbReq tmsg.c:21642](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/common/src/msg/tmsg.c#L21642)）与 `CreateTbBatchReq`（[:22054](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/common/src/msg/tmsg.c#L22054)）：3.4 相对 3.3.6.0 只在**尾部**多出 9 字节（`i64 txnId` + `i8 txnStatus`，都写 0），测试断言「3.4 体 == 3.3.6.0 体 + 9 个零字节」而不只是断言两代各自等于 golden——旧服务端读不懂的字段若在中间，前缀性质就会破。`flags` 不置 `TD_CREATE_IF_NOT_EXISTS`（[tmsg.h:6481](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/include/common/tmsg.h#L6481)）：该位只由显式 DDL 与 raw-block 建表 API 设置，插入触发的 `insBuildCreateTbReq`（[parInsertUtil.c:190-208](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/libs/parser/src/parInsertUtil.c#L190)）不设且把 `commentLen` 置 -1，二者都与 td-go 的选择一致。
  - **表名不带库前缀**（此前文档与夹具都写错为 `d.t1`）：`SVCreateTbReq.name`/`ctb.stbName`、`STableInfoReq.tbName` 存裸名，客户端在路由时自己拼 `toName(acctId, pDb, name)`（[clientRawBlockWrite.c:715](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/client/src/clientRawBlockWrite.c#L715)），全名格式由 `tNameExtractFullName`（[tname.c:34-51](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/common/src/tname.c#L34)）决定。
  - `SVCreateTbRsp`（[:22102](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/common/src/msg/tmsg.c#L22102)）= `i32 code` → `i32 hasMeta` → **内联无 scope 的** `STableMetaRsp` → `i32 index`，故解码元数据前先扣掉尾部 4 字节，同一份 Go 解码器对两代都成立；批量响应 [:20641](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/common/src/msg/tmsg.c#L20641)。响应侧编码器是 `tEncodeSSubmitRsp2`（[:24420](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/common/src/msg/tmsg.c#L24420)，tag 版 :12684），`SSubmitRsp` 的 C 编解码已注释掉、不参与。
  - submit 的 `SUBMIT_REQ_AUTO_CREATE_TABLE` 槽位：`flags = COLUMN_DATA | VERSION<<8` 现算（[:24097](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/common/src/msg/tmsg.c#L24097)），置位时在 flags 与 suid/uid/sver 之间内联 `SVCreateTbReq`（[:24110](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/common/src/msg/tmsg.c#L24110)）。`TableData.AutoCreate *CreateTbReq` 接通，标签值缺失在编码前即 `ErrNoTags`。
  - 仍待做：vgroup→dnode 路由（`SUseDbRsp` 的 vgroupInfo + `SDnodeListRsp`）、`td` 层把元数据/写入接成一次调用、真实服务端端到端接收 td-go 帧、`tEncodeRow` 的 `SRow` 体（属 M2d）。
- **M2d 已落地**：`internal/par`（扫描器 token 表由 C 生成 ⇒ `tokens_gen.go`、`tokenizer.go`、`template.go` 的 `ParseInsert`）+ `td/stmt2.go`（`PrepareInsert`/`Stmt2`/`Binding`）+ `td/stmt2_test.go`（假服务端）+ `td/stmt2_live_test.go`（两代真机读回）。绑定值原样交给 `WriteRows` 用的同一个 `valueEncoder`，模板字面量按落点列类型判定，元数据复用同一份缓存，因此 prepare 不额外产生一次往返，也不会出现"模板写入"与结构化写入两套语义。
  - **范围修正**：`qPureParseInsert`（[parser.c:69-229](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/libs/parser/src/parser.c#L69)）只数占位符、拒绝 `USING`，且只有 clientStmt2.c:5517 一处调用。所以"移植窄插入扫描器"不是抄约 160 行，而是**自行设计一套插入模板语法**（列清单、TAGS、tbname、字面量、now/today 偏移），以两代服务端的真实接受/拒绝为准。
  - **`tEncodeRow` 的 `SRow` 体移出 M2d**：C 的 stmt2 默认写列式（[parInsertUtil.c:318](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/libs/parser/src/parInsertUtil.c#L318) 的 `colMode`），只在 `stbInterlaceMode`（clientStmt2.c:4703 清掉 `SUBMIT_REQ_COLUMN_DATA_FORMAT`）与 `bindRowFormat` 两个显式开关下才走行格式。td-go 的干净 API 目前不暴露这两个模式，故行格式留到暴露时再做。
  - 实测语法/取值事实（已写进 README 与代码注释）：数字字面量落文本列保留原拼写（`7`→`"7"`、`0b101`→`"0b101"`），文本落数值列做转换；扫描器只认小写 `0x`/`0b`，前导零仍是十进制（`010`=10）；`now`/`today` 按编码时求值，同一模板两次 `Exec` 得两个时间戳；`now-1s` 是固定跨度而 `now-1y/1q/1n` 属日历跨度（`IS_CALENDAR_TIME_DURATION`，ttime.h:50），两代服务端都拒；裸非 ASCII 名扫成 `TK_NK_ALIAS` 被拒，关键字做列名在 DDL 要反引号、在 insert 不要；`trimString`（parUtil.c:540）取首字节做分隔符、折叠双分隔符、反斜杠分支**无条件**生效（反引号内也处理）；`insert into <stb> (tbname, ...)` 自动建子表时标签必须是全长 nil 列表；时间戳列的整数按**库自身精度**的 tick 原样透传，`1700000000000` 在 ms 库是 2023、在 us/ns 库是 1970，随后被 vnode 以 `TSDB_CODE_TDB_TIMESTAMP_OUT_OF_RANGE` 拒（vnodeSvr.c:365 `minKey = now - tsTickPerMin[precision]*keep`）。
  - 错误码对齐：语法类用 `errs.TscSqlSyntaxError`，列数/重复列用 `errs.ParInvalidColumnsNum`/`errs.ParDuplicatedColumn`，均以 `%w` 包裹 ⇒ `errors.Is` 可判；td 层哨兵 `ErrNull/ErrType/ErrRange/ErrClosed/ErrColumn/ErrRowLength/ErrValue/ErrTooLong` 与 C 的拒因一一对应。
  - live 夹具：`make live` 用 `'TestLive[^N]'` 排除只能在容器内跑的原生用例；`make live-native` 编译一次 `./td/` 测试二进制，拷进 `td-go-td336`/`td-go-td344` 各自跑本代子命令（taosd 用自己注册的 127.0.0.1:6030 回 EpSet，宿主机侧写是传输层失败而非编码失败）。`taosd` 的 dnode  vnode 总数受 `supportVnodes` 限制（默认为核数的小倍数，容器里 12 核 ⇒ 29），且 `drop database` 的 vnode 由 mnode 定时器异步回收 ⇒ `td/live_test.go` 新增 `createDatabase`：只在 `MND_NO_ENOUGH_VNODES` 时重试，两分钟后按环境问题 `t.Skipf` 并写明处置办法。



## 能力矩阵与路由

| 操作 | 路由 | 机制 |
|---|---|---|
| connect / auth | 原生 | `MND_CONNECT`，MD5（+可配 TOTP/token/salt） |
| USE | 原生（本地态） | 设 `Session.db`，用 `TABLE_META` 校验，不发 SQL |
| stmt2 / write_raw_block | **原生** | 本地构造 `SSubmitReq2Msg` → `VND_SUBMIT` |
| schemaless（line/telnet/json） | **仅 WS** | adapter `insert` 动作；原生无此报文，等价于移植 4030 行 SML 解析器（见下） |
| TMQ 消费（poll/commit/seek/rebalance） | **原生** | `MND_TMQ_ASK_EP/SUBSCRIBE/HB` + `VND_TMQ_CONSUME` |
| 心跳 / 拓扑重定向 | 原生 | `MND_HEARTBEAT` + `head.hasEpSet`/`SReqEpSet` |
| SELECT / SHOW / DDL SQL / INSERT VALUES | **仅 WS** | taosadapter JSON + 二进制帧（消息类型 6/7/9） |
| 结构化建表（`CreateStable(Schema)` 等） | 原生 | 手工构造 `SCreateStbReq`/`SVCreateTbBatchReq`，无解析器 |

路由按**操作种类**决定，不做 SQL 文本猜测。`database/sql` 层 `classify.go` 仅剥注释与字符串字面量后看首关键词，未知一律 WS（安全默认）。
无 adapter 且执行 SELECT 时返回可判定的 `ErrSQLRequiresAdapter`（支持 `errors.Is`），文档明确写出，绝不伪造成 `driver.ErrSkip`。

## 包结构（依赖单向：`driver → td → {proto,transport,wsx,tmq} → {wire,msgtype,rawblock,errs}`）

```
tdengine.go config.go stmt.go schemaless.go rows.go   package td    // 原生友好 API
driver/       database/sql 驱动（驱动名 "tdengine"，classify.go 路由）
transport/    frame.go crc.go mux.go conn.go pool.go topology.go epset.go   // Transport 接口，原生/WS 共用
wire/         encoder.go decoder.go varint.go + 生成物 msgs_*.go            // tencode 移植
msgtype/      生成 TDMT_*（tmsgdef.h，rsp = req+1）
proto/        proto.go + proto336.go proto344.go                          // 4 个门控点集中在此
rawblock/     block.go decode.go（MIT 复制，unsafe.Pointer → []byte 重写）
tmq/          consumer.go poll.go rebalance.go
wsx/          taosadapter 传输（JSON 信封 + 二进制帧），实现 transport.Transport
errs/         errors.go + codes_gen.go（脚本从 taoserror.h/terror.c 生成）
internal/faked/  进程内假 taosd（CI 无服务器跑 mux/auth/submit/TMQ）
gen/ testdata/golden/ testdata/pcap/ compat/
```

关键取舍：**复制而非依赖 driver-go**。虽然只 import `common/parser` 不会把 CGO 拉进构建（已验证 `CGO_ENABLED=0` 可编译 `common/`、`ws/`、`types/`），但那会把含 CGO 的模块写进 `go.mod`；且 `block.go` 以 `unsafe.Pointer` 索引 C 持有的内存，必须改成 `[]byte` 边界检查版本。真实依赖：`gorilla/websocket`、`pierrec/lz4/v4`、`google/uuid`、`stretchr/testify`。

版本发现顺序（解决门控点 3 的鸡生蛋问题）：① DSN `serverVersion=` 显式指定（无 adapter 部署的推荐做法）→ ② 按 `host:port` 的进程内缓存 → ③ WS `{"action":"version"}` 探针（复用 `common/tdversion` 思路）→ ④ 报 `ErrServerVersionUnknown` 并列出三种修复方式。`TRANS_VER` 2/3 采用「先按 v3+CRC 试，收不到合法帧降级 v2+magic」并按端点缓存。

## 里程碑

| | 内容 | 验收 |
|---|---|---|
| M0 (1–1.5w) | 脚手架、`wire`、`transport` 帧/CRC/mux、CONNECT（MD5）、心跳、epSet、`errs` 生成器、`internal/faked`、pcap 夹具 | `CGO_ENABLED=0 go test ./...` 对真实 3.4.4.2 **和** 3.3.6.0 均建连成功；发出的首帧与 tshark 抓取逐字节一致 |
| M1 (1w) | `wsx` + `td` + `driver` 覆盖全部 SQL（query/fetch raw block/DDL/SHOW/INSERT）、`database/sql` 语义 | 现有 taosWS 用例可在 td-go 上跑通 ⇒ 立即可发布的纯 Go 驱动 |
| M1.5 (0.5w) | 连接池、vgroup/拓扑缓存、`passVer/authVer` 重认证、TOTP+token、重试策略、BadConn 语义 | `-race` + goleak 全绿；kill mnode/切 ep 后自动恢复 |
| M2 (2w) | 原生写入：**M2a 已交付**（`tEncodeColDataVersion0/1`/`tEncodeSSubmitTbData`/`tEncodeSubmitReq`，**发 version 1**）；**M2b 已交付**（`STableMetaRsp` 解码 + `STag`/`SVCreateTbReq`/`SVCreateTbBatchReq` 编码 + submit 的自动建表槽位，两代报文对拍）；**M2c schemaless 已交付，但走 WS `insert`（原生等价于移植 4030 行 SML 解析器，见上）**；**M2d 已交付**（vgroup→dnode 路由 + `td` 层写入接线 + 两代真机端到端 + 自研窄插入语法与 `td.PrepareInsert`/`Stmt2`）；剩余为 `write_raw_block`，以及 `tEncodeRow` 的 `SRow` 行格式（仅在暴露 stbInterlaceMode/bindRowFormat 时才需要）与 M2e 吞吐基准：**M2e 已交付**（`bench/` 为嵌套模块，同机对比 CGO 驱动，门槛 `-min-ratio 0.8`；实测中位数 5 轮：默认 100×1000 为 116.5%、500×1000 为 106.7%、200×3000 为 102.7%）。为达标改了三处：`Stmt2.schema` 不再预探（缺失子表直接按超表建帧，省掉一次 mnode 往返，实测 45ms）；`frameScratch` 让 Cell 数组、ticks 与 arena 在会话内复用；`SubmitReq.AppendEncode` 复用报文缓冲。一次 3000 行提交的分配从 843KB/35 次降到 568B/4 次。两处测量口径同样是结论的一部分：数据集按轮现建即弃（否则 GC 在标记测试自己），且每轮内各路由的先后顺序轮换（固定顺序会把"排在第四"的路由从 231 万行/秒压到 170 万，而总是排第一的基线因此虚高 35%） | 同机器批量写吞吐 ≥ CGO 驱动的 80%（`bench/` 口径） |
| M3 (1.5w) | 原生 TMQ：ask_ep/subscribe/hb/poll/commit/seek、`SMqRspHead`+`[i8 100][i32 offsetLen]` 拆帧、裸块解码、epoch 变化触发 rebalance | 与 CGO `af/tmq` 对同一 topic 消费结果一致 |
| M4 (1w) | 原生结构化 DDL 构造器（`CreateStable`/`CreateTagIndex`/`DropTable`） | 建库表→写入→WS 侧 SELECT 验证数据落地 |
| M5 (1.5w) | SASL/SCRAM-SHA-256、传输层 LZ4 压缩、模糊测试 30min、文档与 `THIRD-PARTY-NOTICES.md`、tag v0.1.0 | 原工程项及三后端兼容性验证已完成；未执行外部 tag/push。native SQL 已实现 CREATE/DROP DATABASE、DROP TABLE、literal INSERT VALUES；有限简单 SELECT 已在 3.3.6.0/3.4.4.2 native-only 实服各插入并逐行读取 10,000 行，验证跨 4096 行 fetch 批次及时间范围、排序、LIMIT。新增 adapter 时序查询矩阵覆盖聚合、窗口/分区及常用时序函数，两版本实服通过；native 聚合、多表/超级表查询及广泛 SQL grammar 仍未完成，详见 [milestone-status.md](milestone-status.md) 与 [native-client-go-port.md](native-client-go-port.md) |

## 验证方式

1. **零 CGO 断言**：CI 步骤 `CGO_ENABLED=0 go build ./... && CGO_ENABLED=0 go test ./...`，加脚本 `go list -deps ./... | grep -q cgo && exit 1` 防回归。
2. **真实服务端**：`testdata/docker/compose.yaml` 起 `tdengine/tdengine:3.3.6.0` 与 `3.4.4.2`（原生组只跑 `taosd`，WS 组加 `taosadapter`），并按 driver-go CI 口径保留 tarball 安装路径做对齐。
3. **字节级三层夹具**：(a) 手工构造帧；(b) **oracle**：离线写一个约 120 行 C 程序，链接 libtaos 打印 `tSerializeSConnectReq`/`SMqPollReq`/submit 的 hex 存 `testdata/golden/`；(c) **抓包回放**：官方 CGO 驱动打本地 taosd，`tshark -Y tcp.port==6030 -T fields -e tcp.payload` 存 `testdata/pcap/`，由 `internal/faked` 回放并断言 Go 重编码结果一致。
4. **消除残留不确定性的最便宜实验**（M0/M2 内完成）：建带 `COMPRESS 'zstd'` / `'lz4,8'` 的稳定表，灌 1 万行强规律数据（单调时间戳、常量整型、重复字符串），`flush`，分别用 `taos_fetch_raw_block` 与 taosWS `fetch_raw_block` 取块，断言首 int32 ∈ {1,2}、`payloadLen == rawLen`、按明文 LE 读出的值与 `taos_print_row` 一致 ⇒ 坐实「无需移植 codec」。同时确认目标二进制 `td_edition_signature_salt` 是否为空（用发行 tarball 而非自编译验）。
5. **兼容性套件 `compat/`**：同一组用例正文分别跑 `native | ws | cgo` 三后端（后者 `//go:build cgo_compat`），逐操作暴露差异。
6. **模糊测试**：`FuzzDecodeFrame`、`FuzzWireDecoder`、`FuzzRawBlockDecode`，以 pcap 作种子语料，各跑 ≥10min。

## 关键待读文件

- [source/libs/transport/inc/transComm.h](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/libs/transport/inc/transComm.h)（帧头、`SReqEpSet`、`STransCompMsg`）
- [source/libs/transport/src/transCli.c](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/libs/transport/src/transCli.c)（seq 配对、user-info 注入、CRC）与 `transComm.c`（`transDoCrc`、`transDecompressMsg`、`transReadComplete`）
- [source/common/src/msg/tmsg.c](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/common/src/msg/tmsg.c)（`tSerializeSConnectReq/Rsp`、`tSerializeSMqPollReq`、submit/colData 编解码）与 [include/common/tmsg.h](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/include/common/tmsg.h)
- [source/client/src/clientImpl.c](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/client/src/clientImpl.c)（5630-5728 结果块拆帧）、`clientRawBlockWrite.c`、`clientSml.c`、`clientStmt2.c`、`clientTmq.c`
- [source/dnode/mnode/impl/src/mndProfile.c](file:///home/macro/Work/go/src/github.com/taosdata/TDengine/source/dnode/mnode/impl/src/mndProfile.c)（认证与版本校验的服务端真相）
- [common/parser/block.go](file:///home/macro/Work/go/src/github.com/taosdata/driver-go/common/parser/block.go)、[common/parser/raw.go](file:///home/macro/Work/go/src/github.com/taosdata/driver-go/common/parser/raw.go)、[common/serializer/block.go](file:///home/macro/Work/go/src/github.com/taosdata/driver-go/common/serializer/block.go)、[common/stmt/stmt2.go](file:///home/macro/Work/go/src/github.com/taosdata/driver-go/common/stmt/stmt2.go)（MIT 复制源）
- [ws/unified/](file:///home/macro/Work/go/src/github.com/taosdata/driver-go/ws/unified)（WS 动作与二进制帧，`wsx/` 的行为基线）

## 风险

| 风险 | 处置 |
|---|---|
| 服务端版本三段+四段严格相等才能建连 | **已实测**：3.3 侧第四段是数字但按 edition 文本比较，build 号都不能改；3.4 侧同 /100 桶 + edition 词相同即可。DSN 显式 `serverVersion=` 为主，缓存与 WS 探针为辅；文档写成硬性前置条件 |
| `td_edition_signature_salt` 非空导致 `INVALID_SIGNATURE` | **已实测关闭**：两个社区镜像均接受空 salt。仍保留 `signatureSalt=` 配置（企业版/自编译），失败时给出明确诊断（含"仅用 WS"退路） |
| 3.3 首包按 v3+CRC 被丢弃的可见行为（断连 vs 错误码） | **已实测关闭**：`transReadComplete` 只看 `head.version != TRANS_VER`，两个方向（v2→3.4 与 v3→3.3）都是**无响应直接 EOF**，拿不到任何错误码。⇒ M1.5 的降级探测状态机可确定：首帧 EOF ⇒ 换 seal 重连一次并按端点缓存 |
| 心跳 `SClientHbReq` 在 3.4 新增 per-KV `passVer`，未逐字段核对 | M1.5 前补一次专项核对；失败仅影响监控上报，不影响读写 |
| 无 adapter 的纯原生部署不能跑 SQL | 属已知且已确认的能力边界；`ErrSQLRequiresAdapter` + 文档 + `compat/` 断言 |
| AGPL 传染 | 已确认接受；保留来源头注释、`LICENSE(AGPLv3)`、逐文件溯源表 + `THIRD-PARTY-NOTICES.md`（MIT 部分） |
