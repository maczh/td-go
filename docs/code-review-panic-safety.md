# Panic-safety review

本轮全仓 review 重点覆盖网络帧、JSON/raw block 解码、协议版本分支、并发关闭和
endpoint 生命周期。

## 已修复

- `transport.Endpoints.Remove` 删除最后一个 endpoint 后，`Current` 曾可能索引空切片；
  现在安全返回空字符串，并有回归测试。
- WebSocket binary response 在 `Completed=false` 时曾只校验 9 字节尾部，随后读取
  block length 可能越界；现在要求完整 13 字节固定尾部，并覆盖截断帧回归测试。
- 2.x legacy RPC、REST 和 2.6 `/rest/ws` 新增了长度、空输入和响应类型校验。

## 保留的显式 panic

- `proto.MustParseVersion` 只用于代码中已知合法的编译期/测试常量；不接受外部输入。
- `driver.rows.field` 是 `database/sql/driver.RowsColumnType*` 的内部契约保护，越界表示
  driver 自身违反了列元数据契约。外部数据路径均在进入这里前完成边界检查。

## 验证

```bash
CGO_ENABLED=0 go test ./...
go test -race ./...
CGO_ENABLED=0 go vet ./...
git diff --check
```

以上检查均通过。
