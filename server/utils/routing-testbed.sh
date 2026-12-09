#!/bin/sh
# A three-server routing test bed on one host: r (root), r/e and r/d below it,
# each a valkey-server with appendonly yes / appendfsync always and its own
# valkey-router, on 127.0.0.1 ports BASE, BASE+1, BASE+2 and data under DIR.
# Subscribers: r/bob on r, r/e/carol on r/e, r/d/alice on r/d.
#
# Usage: server/utils/routing-testbed.sh start|stop BIN_DIR BASE_PORT DIR
set -eu
cmd=$1 bin=$2 base=$3 dir=$4

ports="$base $((base + 1)) $((base + 2))"
case $cmd in
start)
    i=0
    for id in r r/e r/d; do
        port=$((base + i))
        d=$dir/$(echo "$id" | tr / _)
        mkdir -p "$d"
        "$bin/valkey-server" --port "$port" --bind 127.0.0.1 --unixsocket "" --dir "$d" \
            --appendonly yes --appendfsync always --save "" --daemonize yes --logfile "$d/server.log" \
            --pidfile "$d/server.pid"
        i=$((i + 1))
    done
    sleep 0.5
    "$bin/valkey-cli" -p "$base" set child:r/e 1 >/dev/null
    "$bin/valkey-cli" -p "$base" set child:r/d 1 >/dev/null
    "$bin/valkey-cli" -p "$base" set sub:r/bob 1 >/dev/null
    "$bin/valkey-cli" -p "$((base + 1))" set sub:r/e/carol 1 >/dev/null
    "$bin/valkey-cli" -p "$((base + 2))" set sub:r/d/alice 1 >/dev/null
    i=0
    for id in r r/e r/d; do
        port=$((base + i))
        d=$dir/$(echo "$id" | tr / _)
        up=""
        [ "$id" != r ] && up="--upstream-host 127.0.0.1 --upstream-port $base"
        # shellcheck disable=SC2086
        nohup "$bin/valkey-router" --id "$id" --port "$port" $up --block 1000 >>"$d/router.log" 2>&1 &
        echo $! >"$d/router.pid"
        i=$((i + 1))
    done
    sleep 0.5
    echo "started: r :$base, r/e :$((base + 1)), r/d :$((base + 2)) in $dir"
    ;;
stop)
    for id in r r/e r/d; do
        d=$dir/$(echo "$id" | tr / _)
        [ -f "$d/router.pid" ] && kill "$(cat "$d/router.pid")" 2>/dev/null || true
    done
    sleep 1.2
    for port in $ports; do "$bin/valkey-cli" -p "$port" shutdown nosave >/dev/null 2>&1 || true; done
    echo stopped
    ;;
esac
