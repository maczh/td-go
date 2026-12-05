#!/bin/sh
# Run both generations in their own network namespaces, using their own libtaos.
set -eu
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"
GO=${GO:-go}
lib=${BENCH_LIB:-$root/bench/.lib}
out=$(mktemp -d /tmp/td-go-compat.XXXXXX)
trap 'rm -rf "$out"' EXIT HUP INT TERM
CGO_ENABLED=0 "$GO" test -c -o "$out/native.test" ./td
CGO_ENABLED=0 "$GO" test -c -o "$out/tmq.test" ./tmq
(cd bench && CGO_CFLAGS="-I$lib/include" CGO_LDFLAGS="-L$lib/lib" "$GO" test -tags cgo_compat -c -o "$out/compat.test" .)
for generation in 336 344; do
    container=td-go-td$generation
    if [ "$generation" = 336 ]; then version='3\.3\.6\.0'; libs='/usr/lib'; else
        version='3\.4\.4\.2'; libs='/tmp:/usr/local/lib'
        docker exec "$container" sh -c 'test -e /tmp/libtaos.so.1 || ln -s /usr/local/lib/libtaos.so.3.4.4.2 /tmp/libtaos.so.1'
    fi
    for name in native tmq compat; do docker cp "$out/$name.test" "$container:/tmp/td-go-$name.test"; done
    docker exec -e TD_LIVE=1 -e TD336_WS_ADDR=127.0.0.1:6041 -e TD336_ADDR=127.0.0.1:6030 \
        -e TD344_WS_ADDR=127.0.0.1:6041 -e TD344_ADDR=127.0.0.1:6030 \
        "$container" /tmp/td-go-native.test -test.run "TestLiveNative.*/$version" -test.v
    docker exec -e TD_LIVE=1 -e TD336_WS_ADDR=127.0.0.1:6041 -e TD336_ADDR=127.0.0.1:6030 \
        -e TD344_WS_ADDR=127.0.0.1:6041 -e TD344_ADDR=127.0.0.1:6030 \
        "$container" /tmp/td-go-tmq.test -test.run "TestLiveNativeConsumer/$version" -test.v
    docker exec -e TD_COMPAT=1 -e LD_LIBRARY_PATH="$libs" -e TAOS_LOG_DIR=/tmp \
        -e TD336_WS_ADDR=127.0.0.1:6041 -e TD336_ADDR=127.0.0.1:6030 \
        -e TD344_WS_ADDR=127.0.0.1:6041 -e TD344_ADDR=127.0.0.1:6030 \
        "$container" /tmp/td-go-compat.test -test.run 'Test(ThreeBackendCompatibility|TMQMatchesCGO|TMQJsonMetaMatchesCGO)' -test.v
    docker exec "$container" rm -f /tmp/td-go-native.test /tmp/td-go-tmq.test /tmp/td-go-compat.test
done
