GO ?= go

.PHONY: all build test race live live-native vet fmt lint no-cgo fuzz bench tidy gen golden \
        up down servers container-check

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

# Each fuzz target is worth minutes, not seconds: the frame and codec decoders
# face bytes straight off a socket.
fuzz:
	CGO_ENABLED=0 $(GO) test -run=xxx -fuzz=FuzzDecodeFrame -fuzztime=60s ./transport/
	CGO_ENABLED=0 $(GO) test -run=xxx -fuzz=FuzzDecoder -fuzztime=60s ./wire/

bench:
	$(GO) test -run=xxx -bench=. -benchmem ./...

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
live:
	TD_LIVE=1 CGO_ENABLED=0 $(GO) test -count=1 -run TestLive ./proto/ ./wsx/ ./td/ ./driver/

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
