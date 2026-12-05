# Third-party notices

td-go is derived from two upstream projects with different licenses. Each derived
file carries its own header pointing at the source; this table is the summary.

## TDengine — AGPL-3.0-or-later

Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>

Source: https://github.com/taosdata/TDengine at `ver-3.4.4.2` (`git describe`
reports `ver-3.4.4.2-21-gdc0b42b7fa9`), cross-checked against the `ver-3.3.6.0`
tag for the version gates. Translating these files into Go produces derivative
works, so the whole module is AGPL-3.0-or-later and `LICENSE` is the AGPL text.

| td-go file | Upstream |
|---|---|
| `wire/encoder.go` | `source/util/src/tencode.c` (encode side), `include/util/tencode.h` (`tEncode*` inline forms) |
| `wire/decoder.go` | `source/util/src/tencode.c` (decode side), `include/util/tencode.h` (`tDecode*`) |
| `transport/frame.go` | `source/libs/transport/inc/transComm.h` (`STransMsgHead`, `TRANS_MAGIC_NUM`, `TRANS_*_LIMIT`), `src/transComm.c` (`transDoCrc`, `transReadComplete`) |
| `transport/codec.go` | `src/transComm.c` (`transDumpToBuffer`, `transDumpFromBuffer`) |
| `transport/compress.go` | `src/transComm.c` (`transCompressMsg`, `transDecompressMsg`, `transValidateCompMsg`, `transValidateOriLen`, `STransCompMsg`) |
| `transport/epset.go` | `source/common/src/msg/tmsg.c` (`tEncodeSEpSet`, `tDecodeSEpSet`, `tSerializeSEpSet`) |
| `transport/conn.go` | `source/libs/transport/src/transCli.c` (`cliConnMayAddUserInfo`, seq pairing in `cliProcessMsg`, `cliTryUpdateEpset`) |

Sizes and constants, with their upstream definitions:

| name | value | defined in |
|---|---|---|
| `STransMsgHead` length | 62 | `inc/transComm.h` under `PACK_PUSH_MIN` |
| `TRANS_VER` | 3 (3.4), 2 (3.3) | `inc/transComm.h` |
| `TRANS_MAGIC_NUM` | `0x5f375a86` | `inc/transComm.h` |
| `TRANS_PACKET_LIMIT` | 512 MiB | `inc/transComm.h` |
| `TSDB_UNI_LEN` | 24 | `include/util/tdef.h` |
| `TSDB_FQDN_LEN` | 128 | `include/util/tdef.h` (`TD_FQDN_LEN`, `include/util/osDef.h`) |
| `TSDB_MAX_REPLICA` | 5 | `include/util/tdef.h` |
| CRC32C polynomial | reflected `0x82f63b78`, init/xorout `0xffffffff` | `source/util/src/tcrc32c.c` |
| version integer packing | `major*1e6 + minor*1e4 + patch*100 + edition` | `source/util/src/tversion.c` |

## taosdata/driver-go — MIT

Copyright (c) TAOS Data, Inc.

Source: https://github.com/taosdata/driver-go v3.9.0. The block decoder is reimplemented
rather than linked because that module's `wrapper` package requires CGO and the goal here is
a CGO-free build: the rules, offsets, and column walk follow `common/parser/block.go`, and
the code is retargeted from `unsafe.Pointer` indexing into C memory to bounds-checked
`[]byte`. No upstream line is reproduced verbatim, so there is no SPDX header to preserve;
each derived td-go file says which upstream file it derives from.

| td-go file | Upstream |
|---|---|
| `rawblock/rawblock.go` | `common/parser/block.go` (`BitmapLen`, `BitPos`, `BMIsNull`, `RawBlockGetDecimalInfo`, `rawGetBytes`, `rawConvertNchar`, the column walk in `ReadBlockWithTimeFormat`) |
| `td/rawblock.go` | Uses the existing block decoder and native submit encoder; no upstream block encoder copied |
| `tmq/consumer.go` | TMQ retrieve-block framing cross-checked with `common/parser/raw.go`; native flow translated from `clientTmq*.c` |

The rules `rawblock` encodes were additionally checked against the C encoder
(`blockEncodeImpl` in `source/common/src/tdatablock.c`) and against blocks captured from
3.3.6.0 and 3.4.4.2 servers, which `rawblock/testdata` holds.

## DaveGamble/cJSON — MIT

Copyright (c) 2009-2017 Dave Gamble and cJSON contributors

Source: https://github.com/DaveGamble/cJSON at v1.7.18, the version TDengine pins
(`conanfile.txt` requires `cjson/1.7.18`). `internal/cjson` is a behavioural port of
the printing subset `clientRawBlockJson.c` uses, written from that source rather than
translated line by line, because the goal is byte-identical output rather than shared
structure: member order, the escape table, and the three spellings a number can take.

`internal/cjson/testdata/cjson.golden` records that claim. Each line pairs an input
with what `cJSON_PrintUnformatted` returned for it, from a binary built against
upstream cJSON 1.7.18 and glibc's `printf`/`strtod`; the corpus is 47k doubles, 1.2k
byte strings, and 413 documents, of which a sample is committed. Regenerate it with
that harness when the renderer needs a shape the sample does not cover.

| td-go file | Upstream |
|---|---|
| `internal/cjson/value.go` | `cJSON.c` (`cJSON_Create*`, `cJSON_Add*ToObject`, `cJSON_AddItemTo*`) |
| `internal/cjson/number.go` | `cJSON.c` (`print_number`, `print_string_ptr`, `compare_double`, the `valueint` clamp) |
| `internal/cjson/print.go` | `cJSON.c` (`cJSON_PrintUnformatted`, `print_object`, `print_array`) |

## Go module dependencies

| module | license | used by |
|---|---|---|
| `github.com/pierrec/lz4/v4` | BSD-3-Clause | `transport` (the `comp == 1` LZ4 envelope) |

Test-only dependencies are recorded in `go.mod` and carry their own licenses in the
module cache.

## Additional native protocol translations

`proto/tmq*.go` and `wire/legacy.go` follow TDengine `tmsg.h`, `tmsg.c`,
`tcoding.h` and `clientTmq*.c`; `proto/ddl.go` follows the structured DDL encoders
in `tmsg.c`; `proto/scram.go` follows the SASL envelopes in `tmsg.c` and the
password/token flow in `clientImpl.c`. These translations are AGPL-3.0-or-later.
The SCRAM calculation is implemented from RFC 5802 / RFC 7677 using Go's standard
crypto library; its published exchange is used as a test vector. No libgsasl code
is copied or linked. `github.com/gorilla/websocket` (BSD-2-Clause) provides the WS
transport. The official driver-go dependency and libtaos remain isolated in the
nested `bench/` module for compatibility tests and benchmarks.
