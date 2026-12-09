#!/bin/sh
# Build fully static programs (valkey-server, valkey-cli, mailbox-probe) with
# musl and jemalloc, for any Linux including old-glibc ones (e.g. Ubuntu 20.04,
# glibc 2.31), in an Alpine container, so that the result depends on nothing on
# the host but docker. Without docker, the same build on a host that has musl:
#   CC=musl-gcc cmake -S . -B build-static -DBUILD_STATIC=ON && cmake --build build-static
# The container builds the committed tree (git archive HEAD), so the result is
# reproducible from a commit and local build directories are not copied.
#
# Usage: server/utils/build-static.sh [build-directory]
# Result: <build-directory>/bin/, default build-static in the source tree.

set -eu

src_dir=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
build_name=${1:-build-static}

# A relative build directory is resolved against the source tree, so that a
# default invocation puts it where a normal `cmake -B build` would.
case "$build_name" in
    /*) build_dir=$build_name ;;
    *) build_dir=$src_dir/$build_name ;;
esac

mkdir -p "$build_dir"
uid=$(id -u)
gid=$(id -g)

# apk needs root; the build itself runs as the caller, so that the build
# directory is not left owned by root.
git -C "$src_dir" archive --format=tar HEAD | docker run --rm -i \
    -v "$build_dir:/build" \
    -e HOME=/tmp \
    -e "BUILD_UID=$uid" \
    -e "BUILD_GID=$gid" \
    alpine:3.21 sh -ec '
        apk add --no-cache build-base cmake linux-headers perl python3 su-exec >/dev/null
        mkdir /tmp/src
        tar -x -C /tmp/src
        chown -R "$BUILD_UID:$BUILD_GID" /tmp/src /build
        exec su-exec "$BUILD_UID:$BUILD_GID" sh -ec "
            cmake -S /tmp/src -B /build \
                -DCMAKE_BUILD_TYPE=Release \
                -DBUILD_STATIC=ON
            cmake --build /build -j\$(nproc)
        "
    '

echo "Built into $build_dir/bin"
