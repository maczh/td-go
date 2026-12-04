#!/bin/sh
# Fail if any package in this module needs cgo. The whole point of td-go is that
# it talks to taosd without libtaos.so, so a stray `import "C"` is a regression,
# not a detail.
#
# The check runs with CGO_ENABLED=1 on purpose: under CGO_ENABLED=0 the cgo
# pseudo-package can never appear in the dependency list, so the assertion would
# pass even if the source did use it.
set -eu

if [ "${1:-}" = "-v" ]; then
    set -x
fi

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"

offenders=$(CGO_ENABLED=1 go list -deps ./... 2>/dev/null | grep -x cgo || true)
if [ -n "$offenders" ]; then
    echo "FAIL: module depends on cgo; TDengine access must stay pure Go." >&2
    # bench/ is a nested module and the one place a cgo import belongs, so it is not a suspect here.
    grep -rln --include='*.go' --exclude-dir=bench '^[[:space:]]*import[[:space:]]*"C"' . >&2 || true
    exit 1
fi

# Building with cgo disabled is the user-visible guarantee: a host without a
# C toolchain must still compile the driver.
CGO_ENABLED=1 go build ./... >/dev/null
CGO_ENABLED=0 go build ./...

echo "ok: no cgo dependency, builds with CGO_ENABLED=0"
