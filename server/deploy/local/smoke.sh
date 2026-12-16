#!/bin/sh
# Smoke test of a local valkey-streams node installed by install-local.sh:
# PING, router-lock, the operator users and their ACL limits, then a lease
# and post between two agents through the router (mail-smoke.cpp, linked
# against the built vstreams library).
set -eu

machine=${VALKEY_NODE_MACHINE:-$(hostname)}
node=${VALKEY_NODE_ID:-r/$machine}
port=${VALKEY_PORT:-6390}
bind=${VALKEY_BIND:-127.0.0.1}
bin_dir=${VALKEY_BIN_DIR:-$HOME/.local/bin}
conf_dir=${VALKEY_CONF_DIR:-$HOME/.config/valkey-streams}
build_dir=${VALKEY_BUILD_DIR:-$HOME/forge/scratch/valkey-streams-build}
src_dir=$(CDPATH= cd -- "$(dirname -- "$0")/../../.." && pwd)
claim_user=vs-claim
waker_user=vs-waker-$machine

as_user() { # user password-file command...
    user=$1
    pass_file=$2
    shift 2
    REDISCLI_AUTH=$(cat "$pass_file") "$bin_dir/valkey-cli" -h "$bind" -p "$port" --user "$user" "$@"
}
admin() { as_user default "$conf_dir/admin.pass" "$@"; }
claim() { as_user "$claim_user" "$conf_dir/claim.pass" "$@"; }
waker() { as_user "$waker_user" "$conf_dir/waker.pass" "$@"; }
fail() { echo "FAIL  $*" >&2; exit 1; }
ok() { echo "ok    $*"; }

[ "$(admin PING)" = PONG ] || fail "valkey-server PING"
ok "valkey-server answers PING on $bind:$port"
[ "$(admin EXISTS router-lock)" = 1 ] || fail "router-lock missing"
ok "router-lock is held: $(admin GET router-lock | cut -c1-16)..."
admin ACL GETUSER "$claim_user" >/dev/null || fail "user $claim_user missing"
admin ACL GETUSER "$waker_user" >/dev/null || fail "user $waker_user missing"
ok "operator users present: $claim_user, $waker_user"

[ "$(claim PING)" = PONG ] || fail "$claim_user PING"
[ "$(waker PING)" = PONG ] || fail "$waker_user PING"
ok "claim and waker users authenticate"

admin XRANGE lease-req - + >/dev/null || fail "operator cannot read lease-req"
ok "claim stream lease-req is readable by the operator"
# valkey-cli exits 0 on an error reply; the refusals are recognised by NOPERM.
denied() {
    out=$("$@" 2>&1)
    printf '%s\n' "$out" | grep -q '^NOPERM'
}
denied claim XRANGE lease-req - + || fail "$claim_user can read lease-req"
ok "$claim_user cannot read lease-req (as designed)"
denied claim SET league-probe value || fail "$claim_user can write arbitrary keys"
ok "$claim_user is limited to its rules"
waker XRANGE "wake:$machine" - + >/dev/null || fail "$waker_user cannot read wake:$machine"
ok "$waker_user can read wake:$machine"

mkdir -p "$build_dir/bin"
g++ -std=c++17 -O2 \
    -I"$src_dir/client/cpp/include" -I"$src_dir/client/cpp/tests" \
    -I"$src_dir/third_party/monocypher" -I"$src_dir/common/src" \
    "$src_dir/server/deploy/local/mail-smoke.cpp" \
    "$build_dir"/client/CMakeFiles/valkey_common_client.dir/__/common/src/*.o \
    "$build_dir/lib/libvstreams.a" "$build_dir/client/libvalkey/libvalkey.a" \
    "$build_dir/lib/libmonocypher.a" -pthread -ldl -lm \
    -o "$build_dir/bin/valkey-mail-smoke"
"$build_dir/bin/valkey-mail-smoke" "$bind" "$port" "$node" "$claim_user" \
    "$conf_dir/claim.pass" "$machine"
echo "smoke: all checks passed"
