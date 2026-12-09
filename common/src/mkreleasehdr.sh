#!/bin/sh
# Usage: mkreleasehdr.sh <output release.h>
# Each build (server, client) writes its own release.h into its build directory;
# release.c is recompiled through the normal header dependency when it changes.
OUT=$1
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
GIT_SHA1=`(git -C "$ROOT" show-ref --head --hash=8 2> /dev/null || echo 00000000) | head -n1`
GIT_DIRTY=`git -C "$ROOT" diff --no-ext-diff -- common server client deps 2> /dev/null | wc -l`
BUILD_ID=`uname -n`"-"`date +%s`
if [ -n "$SOURCE_DATE_EPOCH" ]; then
  BUILD_ID=$(date -u -d "@$SOURCE_DATE_EPOCH" +%s 2>/dev/null || date -u -r "$SOURCE_DATE_EPOCH" +%s 2>/dev/null || date -u +%s)
fi
test -f "$OUT" || touch "$OUT"
(cat "$OUT" | grep SHA1 | grep $GIT_SHA1) && \
(cat "$OUT" | grep DIRTY | grep $GIT_DIRTY) && exit 0 # Already up-to-date
echo "#define REDIS_GIT_SHA1 \"$GIT_SHA1\"" > "$OUT"
echo "#define REDIS_GIT_DIRTY \"$GIT_DIRTY\"" >> "$OUT"
echo "#define REDIS_BUILD_ID \"$BUILD_ID\"" >> "$OUT"
echo "#include \"version.h\"" >> "$OUT"
echo "#define REDIS_BUILD_ID_RAW SERVER_NAME VALKEY_VERSION REDIS_BUILD_ID REDIS_GIT_DIRTY REDIS_GIT_SHA1" >> "$OUT"
