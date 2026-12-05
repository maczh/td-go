GO ?= go

.PHONY: all build test race live live-native vet fmt lint no-cgo fuzz bench compat tidy gen golden \
        up down servers container-check bench-lib bench-cgo bench-run bench-server bench-server-down

all: no-cgo fmt vet test

build:
	CGO_ENABLED=0 $(GO) build ./...

test:
	CGO_ENABLED=0 $(GO) test ./...

# The race detector needs its own runtime, so this target is the one place that
# deliberately builds with cgo on.
race:
	CGO_ENABLED=1 $(GO) test -race -count=1 ./...

vet:
	$(GO) vet ./...

fmt:
	@unformatted=$$(gofmt -l .); \
	if [ -n "$$unformatted" ]; then echo "gofmt needed:"; echo "$$unformatted"; exit 1; fi

no-cgo:
	@./scripts/check-no-cgo.sh

# The gate the release record cites, so it needs a body rather than only the .PHONY name. The version is
# pinned because a new linter release reports issues the documented run did not.
lint:
	@command -v golangci-lint >/dev/null 2>&1 || { echo "golangci-lint v2.7.2 is required for make lint" >&2; exit 1; }
	golangci-lint run

# Each fuzz target is worth minutes, not seconds: the frame and codec decoders
# face bytes straight off a socket.
fuzz:
	CGO_ENABLED=0 $(GO) test -run=xxx -fuzz=FuzzDecodeFrame -fuzztime=60s ./transport/
	CGO_ENABLED=0 $(GO) test -run=xxx -fuzz=FuzzDecoder -fuzztime=60s ./wire/
	CGO_ENABLED=0 $(GO) test -run=xxx -fuzz=FuzzPrint -fuzztime=60s ./internal/cjson/

bench:
	$(GO) test -run=xxx -bench=. -benchmem ./...

# The throughput gate compares td-go's native writes against the official CGO driver on one machine, so
# it lives in bench/ -- a nested module. Anything that links libtaos has to stay out of the root module,
# where `make no-cgo` is the statement of the project's purpose; a directory with its own go.mod is
# excluded from ./... by construction rather than by a tag somebody can forget.
BENCH_IMAGE ?= tdengine/tdengine:3.3.6.0
BENCH_LIB ?= $(CURDIR)/bench/.lib
BENCH_LOG ?= /tmp/td-go-bench-log
BENCH_NATIVE ?= 127.0.0.1:6030
BENCH_WS ?= 127.0.0.1:6041
# Anything the command takes: -tables, -rows, -runs, -only, -min-ratio.
BENCH_ARGS ?=

# The image ships libtaos under its SONAME only and docker cp flattens the symlinks, so the names the
# linker and the loader ask for have to be made by hand. See scripts/bench-lib.sh.
bench-lib: container-check
	@./scripts/bench-lib.sh $(BENCH_IMAGE) $(BENCH_LIB)

bench-cgo: bench-lib
	cd bench && CGO_CFLAGS="-I$(BENCH_LIB)/include" CGO_LDFLAGS="-L$(BENCH_LIB)/lib" $(GO) build -o bench .

# libtaos.so is a wrapper that dlopens libtaosnative.so by name, and its own RPATH points at the build
# tree of whoever compiled it, so the search path has to come from the environment -- a RUNPATH on the Go
# binary does not apply to a dlopen made from another object. The client library also refuses to start
# without somewhere writable to log.
bench-run: bench-cgo
	@mkdir -p $(BENCH_LOG)
	LD_LIBRARY_PATH=$(BENCH_LIB)/lib TAOS_LOG_DIR=$(BENCH_LOG) TD_BENCH_LIBTAOS=$(BENCH_LIB)/lib \
		./bench/bench -native $(BENCH_NATIVE) -ws $(BENCH_WS) $(BENCH_ARGS)

# A taosd the host can reach at the address its own dnode registered. Published ports are not enough: a
# submit goes to the vnode endpoint the mnode has on record, which for a bridge-networked container is
# 127.0.0.1:6030 inside the container's namespace -- unreachable from here, and unreachable for the CGO
# driver too. --network host is what makes one server serve both routes.
bench-server: container-check
	docker run -d --name td-go-bench --hostname bench --network host \
		-e TAOS_FQDN=127.0.0.1 $(BENCH_IMAGE)
	docker exec td-go-bench taos -s 'select server_version()'

bench-server-down:
	docker rm -f td-go-bench >/dev/null 2>&1 || true

tidy:
	$(GO) mod tidy

# Regenerate the two code tables from the local TDengine checkout. Both scripts
# take --header/--src, so a second generation is a matter of pointing them at a
# different tag; msgtype's test pins the values that must not drift.
gen:
	./gen/gen_msgtype.py
	./gen/gen_errs.py
	$(GO) test ./msgtype/ ./errs/

# The golden frames are transcribed from the C encoders a second time in Python, so refreshing them
# is a generation step rather than a paste. The test suite is what notices a real drift: a fixture
# whose bytes no longer describe the message makes its own test fail.
golden:
	./gen/golden_apply.py proto/*_test.go
	gofmt -w proto/
	CGO_ENABLED=0 $(GO) test ./proto/

# The version gates, the block layout, the read path and the database/sql adapter are only
# real against actual servers. Run `make up` first; TD_LIVE is what the live tests wait for.
#
# The pattern excludes TestLiveNative*, which this target cannot pass from the host and which live-native
# runs where it works. An earlier -run TestLive matched both halves and reported a host-side dial failure as
# a suite failure.
live:
	TD_LIVE=1 CGO_ENABLED=0 $(GO) test -count=1 -run 'TestLive[^N]' ./proto/ ./wsx/ ./td/ ./driver/

# The native half of the live suite cannot run from the host. taosd answers the CONNECT handshake with
# the address it registered itself under -- 127.0.0.1:6030 inside its own netns -- so the vgroup endpoint
# a submit reply names is unreachable through the compose port mappings, and a host-side write fails in a
# way that says nothing about the encoder. Each half therefore runs inside its own server container, with
# the env overrides pointing at the in-container ports and -test.run selecting only that generation.
live-native: container-check
	CGO_ENABLED=0 $(GO) test -c -o /tmp/td-go-native-live.test ./td/
	docker cp /tmp/td-go-native-live.test td-go-td336:/tmp/td-go-native-live.test
	docker cp /tmp/td-go-native-live.test td-go-td344:/tmp/td-go-native-live.test
	docker exec -e TD_LIVE=1 -e TD336_WS_ADDR=127.0.0.1:6041 -e TD336_ADDR=127.0.0.1:6030 \
		td-go-td336 /tmp/td-go-native-live.test -test.run 'TestLiveNative.*/3\.3\.6\.0' -test.v
	docker exec -e TD_LIVE=1 -e TD344_WS_ADDR=127.0.0.1:6041 -e TD344_ADDR=127.0.0.1:6030 \
		td-go-td344 /tmp/td-go-native-live.test -test.run 'TestLiveNative.*/3\.4\.4\.2' -test.v
	@echo "cleaning the binaries out of the containers"
	docker exec td-go-td336 rm -f /tmp/td-go-native-live.test
	docker exec td-go-td344 rm -f /tmp/td-go-native-live.test

# A real taosd on both target versions, which is the only way to verify the four
# version gates rather than reason about them.
up: container-check
	docker compose -f testdata/docker/compose.yaml up -d

down:
	docker compose -f testdata/docker/compose.yaml down -v

container-check:
	@command -v docker >/dev/null 2>&1 || { echo "docker is required for the compatibility suite" >&2; exit 1; }

# All three backends on both versions; libtaos stays in the nested bench module.
.PHONY: compat fuzz-release
compat: bench-lib
	GO=$(GO) BENCH_LIB=$(BENCH_LIB) ./scripts/compat.sh

# Release fuzz budget: three independent parsers, ten minutes each.
fuzz-release:
	$(GO) test -run=xxx -fuzz=FuzzDecodeFrame -fuzztime=10m ./transport/
	$(GO) test -run=xxx -fuzz=FuzzDecoder -fuzztime=10m ./wire/
	$(GO) test -run=xxx -fuzz=FuzzRawBlockDecode -fuzztime=10m ./rawblock/
