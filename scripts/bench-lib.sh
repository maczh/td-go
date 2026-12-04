#!/bin/sh
# bench-lib.sh extracts the client library and headers a CGO build of driver-go needs out of a TDengine
# image, into a directory this repository owns.
#
# It exists because the image cannot simply be copied: /usr/lib64/libtaos.so.1 is a symlink into
# /usr/local/taos/driver, `docker cp` copies the symlink rather than its target, and the linker asks for
# -ltaos while libtaos.so itself dlopens libtaosnative.so *by name* at run time. So a naive copy yields a
# tree of dangling links and the build dies with "cannot find -ltaos"; a copy of only the SONAME dies
# later with TSDB_CODE_DLL_FUNC_NOT_LOAD. Hence readlink -f below, and the link pass after it.
#
# Usage: bench-lib.sh <image> <dest>
set -eu

image=${1:?usage: bench-lib.sh <image> <dest>}
dest=${2:?usage: bench-lib.sh <image> <dest>}

command -v docker >/dev/null 2>&1 || { echo "bench-lib: docker is required" >&2; exit 1; }

rm -rf "$dest"
mkdir -p "$dest/lib" "$dest/include"

# Discovery runs the image's shell rather than its entrypoint, which would start a server. Every name is
# resolved to the real object first, so what lands on disk is bytes rather than a link into a path that
# only exists inside the container.
libs=$(docker run --rm --entrypoint /bin/sh "$image" -c '
	for d in /usr/local/taos/driver /usr/lib64 /usr/lib /usr/local/lib; do
		for f in "$d"/libtaos*.so*; do
			[ -e "$f" ] || continue
			readlink -f "$f"
		done
	done' | sort -u)
inc=$(docker run --rm --entrypoint /bin/sh "$image" -c '
	for c in /usr/local/taos/include/taos.h /usr/include/taos/taos.h /usr/include/taos.h /usr/local/include/taos.h; do
		[ -e "$c" ] || continue
		readlink -f "$c" | xargs dirname
		break
	done')

[ -n "$libs" ] || { echo "bench-lib: no libtaos in $image" >&2; exit 1; }
[ -n "$inc" ] || { echo "bench-lib: $image ships no taos.h" >&2; exit 1; }

cid=$(docker create "$image" true)
cleanup() { docker rm -f "$cid" >/dev/null 2>&1 || true; }
trap cleanup EXIT

for p in $libs; do
	docker cp "$cid:$p" "$dest/lib/" >/dev/null
	echo "lib: $(basename "$p")"
done

# taos.h includes taosdef.h and taoserror.h from the same directory, so the tree travels together.
docker cp "$cid:$inc/." "$dest/include/" >/dev/null
echo "headers: $inc"

# The names the loader wants are the ones the image keeps as links: -ltaos resolves to libtaos.so at link
# time, and libtaos.so asks for libtaosnative.so by that exact spelling at run time.
cd "$dest/lib"
for real in *.so.*; do
	[ -f "$real" ] || continue
	base=${real%%.so.*}
	for name in "$base.so" "$base.so.1"; do
		if [ ! -e "$name" ]; then
			ln -s "$real" "$name"
			echo "link: $name -> $real"
		fi
	done
done
echo "bench-lib: ready under $dest"
