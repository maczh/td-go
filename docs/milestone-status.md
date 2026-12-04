# 执行进度与验收记录

依据：Qoder 的 `/home/macro/.qoder/plans/rough-crest-gannet.md`，仓库快照见
[execution-plan.md](execution-plan.md)。记录日期：2026-12-05。

M2 剩余能力、M3、M4 已交付；M5 工程验收完成，按下述已声明边界制作本地 `v0.1.0`。

## 本次补齐的工作

| 阶段 | 交付 | 验证 |
|---|---|---|
| M2 剩余项 | `td.WriteRawBlock`；原生会话可不配置 adapter；缺少 SQL 路由时返回 `ErrSQLRequiresAdapter` | 两代服务器读块→原生写入→SQL 读回，覆盖中文和 NULL；保留 decimal 原始 mantissa |
| M3 | `tmq.Consumer` 的 subscribe/poll/commit/seek、心跳、epoch 分区刷新；补齐数据、元数据、raw 与 legacy 协议编解码 | 两代服务器消费结果均与官方 `af/tmq` 对齐；旧 epoch 提交被拒；Close 取消无限订阅等待；首帧/数据报头与真实服务端核对 |
| M4 | 原生 `CreateStable`、`CreateTagIndex`、`DropTable` | 两代服务器建超表及索引→原生写子表→WS SELECT→删子表及超表 |
| M5 | SCRAM-SHA-256、可配置出站 LZ4、模糊测试、三后端兼容性套件、文档与来源声明 | RFC 7677 向量与完整假服务器互认证；两代压缩首帧/后续帧；native/WS/CGO 数据交叉验证；三个 fuzz 各 10 分钟 |

保留执行计划已明确的范围：SRow 行格式只在公开
`stbInterlaceMode/bindRowFormat` 时实现；当前列式写入不依赖该格式。

## 验证命令与结果

- `go test ./...`：通过。
- `go test -race ./...`：通过；生命周期精简后也重新检查了受影响包。
- `go vet ./...`：通过。
- `golangci-lint v2.7.2 run`：0 issues。测试中的 best-effort Close/Exec
  清理和刻意传入 nil context 的既有断言有明确 lint 规则；生产错误路径保留关闭错误。
- `go test -coverprofile=... ./...`：总语句覆盖率 **81.4%**。
- `scripts/check-no-cgo.sh`：通过实际 CGO 依赖检查及 `CGO_ENABLED=0` 构建。
- `scripts/compat.sh`：在 `td-go-td336` / `td-go-td344` 内运行完整原生
  live 套件及 TMQ 消费，再运行 `bench` 的三后端测试与官方消费者对比：全部通过。
- `make live`：proto / wsx / td / driver 的完整双版本实服回归全部通过。
- 独立 Python golden 生成器已重新生成并通过 Go 协议测试。

Fuzz 实测（每项 600 秒，两个 worker）：

| 目标 | 执行次数 | 结果 |
|---|---:|---|
| `rawblock.FuzzRawBlockDecode` | 23,330,090 | PASS |
| `wire.FuzzDecoder` | 30,635,801 | PASS |
| `transport.FuzzDecodeFrame` | 19,851,265 | PASS |
| 合计 | **73,817,156** | 累计 30 分钟 |

## 发布边界

- SQL 和数据库创建继续由 adapter 提供；原生 DDL API 接受结构化输入。
- TMQ 公共消费者面向 `CREATE TOPIC ... AS SELECT ...` 数据主题，采用显式提交。
  元数据/快照复制和 raw-data 消费尚未公开。连接或心跳失败后，应用重新打开消费者、
  订阅并从已提交位置恢复；没有承诺透明重连。
- SCRAM 要求服务端具备 `MND_AUTH_SASL` 扩展，并启用接受令牌的 `forceScram` 配置。标准向量和完整假服务端互认证已通过；
  当前两个 stock 镜像未作为 SASL-enabled 服务端验收环境，不能把其他 live 测试的成功
  表述成 SASL 实服认证通过。该部署检查仍需匹配的服务端构建。
- 基准与兼容性测试的 CGO 代码位于嵌套 `bench` 模块，不进入根模块的依赖图。
- 本地 release tag 与远端发布是两个操作；未执行远端 push 或外部发布。
