# TDengine 2.6 兼容性实测（td-go driver）

实测对象：`tdengine/tdengine:2.6.0.12` Docker 容器（本机 `td-go-td260`，宿主端口
6330→6030 native / 6341→6041 adapter），2026-12-05。

## 三协议连接矩阵（`scripts/td260protocols/` 实测，含 3.3 阳性对照）

| 协议 | 2.6 结果 | 证据 |
|---|---|---|
| native（驱动 3.x 帧 `proto.DialConfig`） | ❌ 发帧后服务端直接 EOF 关闭 | 同一代码对 3.3.6.0 握手成功（acctID=1），证明测试有效 |
| native（驱动 2.x legacy 栈 `proto.DialLegacy`+SRpcHead） | ❌ CONNECT 后响应头读取 EOF | proto/ 的 legacy 栈尚未对齐真实 2.x 服务端（缺 SRPC 认证摘要等，目前只有 mock 测试） |
| WebSocket（驱动 adapter 会话） | ❌ 404，2.6 adapter 无 WS 端点 | `websocket: bad handshake (http 404 Not Found)` |
| REST（`POST /rest/sql`） | ✅ 唯一可用通道 | `server_version()=2.6.0.12` |

补充事实：运行时枚举确认 2.6 adapter 只有 `/rest/sql` 与 `/rest/sqlt` 两个端点，
`/rest/ws` 是空壳前缀（307→404），无 influxdb/opentsdb/telegraf/prometheus schemaless
端点；2.6 仓库不包含 adapter 源码（2.x 时代 adapter 未随主仓库开源）。

驱动代码里与 2.x 相关的三处实现状态：
- `proto/version.go`：版本模型完整支持 2.x（`IsV2`、`ProtocolLegacyRPC`、pack 规则）
- `proto/legacy_*.go`：SRpcHead 帧、legacy CONNECT/QUERY/FETCH 编解码**可用但未通过真实服务端验证**
- `td/legacy_session.go`：legacy 会话封装**无公开 API 调用方**（仅测试引用）

## 结论一句话

**TDengine 2.6 与本驱动不可连接**：2.6 的 taosadapter 没有 WebSocket 服务端（只有
REST），驱动唯一的 SQL 通道走 WS 升级，升级请求被 404 拒绝；纯 native 路径
（`Open` 空 Endpoints）对 2.6 的 3.x 帧被服务端拒收，2.x legacy 栈则尚未对齐真实
服务端。2.6 时代的客户端生态走 RESTful（`/rest/sql`）或容器内 libtaos。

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
| 驱动 WS（3.x 协议） | ❌ 404，无 WebSocket 端点 |
| 驱动 native | ❌ 无法独立建立（依赖 WS 会话取版本） |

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
- LIMIT / OFFSET 正常

### DDL 补充

- `CREATE INDEX` / `SHOW INDEXES` **不存在**（2.6 无 tag 索引）
- `SHOW CREATE STABLE`、`SHOW DNODES`、`SHOW VGROUPS`、`SHOW CONNECTIONS` 正常

### REST 通道

- 每个 `/rest/sql/{db}` 请求独立会话，`use db` 不跨请求生效，db 必须放 URL 或全限定表名
- 响应含 `column_meta`（类型码 + 长度），`affected_rows` 在 data 第一行

## 复测

- REST 全量走查：`scripts/td260rest_probe.py`（round 1 全貌）→ `scripts/td260r2_probe.py`（差异项定语法）→ `scripts/td260r3_probe.py`（批量插入/JOIN/子查询/索引/剩余函数）
- 三协议连接测试（含 3.3 阳性对照）：`go run ./scripts/td260protocols/`
- 驱动侧 WS 尝试：`go run ./scripts/td260probe/`（记录 WS 404 证据）
- 容器清理：`docker rm -f td-go-td260`
