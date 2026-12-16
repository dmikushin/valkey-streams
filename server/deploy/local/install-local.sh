#!/bin/sh
# Local deployment of a valkey-streams node as systemd --user services.
#
# Does what server/deploy/debian/postinst does for the package, without root
# and in the user's own directories: builds valkey-server, valkey-router (and
# valkey-cli), installs them in ~/.local/bin, makes the operator users'
# passwords once (admin.pass, claim.pass, waker.pass; 0600) and writes
# users.acl (default, vs-claim, vs-waker-<machine>) from them, writes the
# server configuration and the two user units, enables and starts them, and
# waits until the server answers PING and the router holds router-lock.
#
# Environment (all optional):
#   VALKEY_NODE_MACHINE  host name of the node and its waker (default hostname)
#   VALKEY_NODE_ID       router locator (default r/<machine>)
#   VALKEY_PORT          server port on VALKEY_BIND (default 6390)
#   VALKEY_BIND          bind address (default 127.0.0.1)
#   VALKEY_BIN_DIR       binaries (default ~/.local/bin)
#   VALKEY_CONF_DIR      config, users.acl, passwords (~/.config/valkey-streams)
#   VALKEY_STATE_DIR     data dir and unix socket (~/.local/state/valkey-streams)
#   VALKEY_UNIT_DIR      systemd user units (~/.config/systemd/user)
#   VALKEY_BUILD_DIR     cmake build dir, also TMPDIR
#                        (default ~/forge/scratch/valkey-streams-build)
#   VALKEY_CMAKE_GENERATOR  cmake generator (default Ninja when installed,
#                        otherwise "Unix Makefiles")
#   VALKEY_SKIP_BUILD=1  do not build: install the binaries in VALKEY_BUILD_DIR/bin
set -eu

machine=${VALKEY_NODE_MACHINE:-$(hostname)}
node=${VALKEY_NODE_ID:-r/$machine}
port=${VALKEY_PORT:-6390}
bind=${VALKEY_BIND:-127.0.0.1}
bin_dir=${VALKEY_BIN_DIR:-$HOME/.local/bin}
conf_dir=${VALKEY_CONF_DIR:-$HOME/.config/valkey-streams}
state_dir=${VALKEY_STATE_DIR:-$HOME/.local/state/valkey-streams}
data_dir=$state_dir/data
unit_dir=${VALKEY_UNIT_DIR:-$HOME/.config/systemd/user}
build_dir=${VALKEY_BUILD_DIR:-$HOME/forge/scratch/valkey-streams-build}
if [ -z "${VALKEY_CMAKE_GENERATOR:-}" ]; then
    if command -v ninja >/dev/null 2>&1; then
        generator=Ninja
    else
        generator="Unix Makefiles"
    fi
else
    generator=$VALKEY_CMAKE_GENERATOR
fi
src_dir=$(CDPATH= cd -- "$(dirname -- "$0")/../../.." && pwd)
templates=$src_dir/server/deploy/local
claim_user=vs-claim
waker_user=vs-waker-$machine

if [ "${VALKEY_SKIP_BUILD:-0}" != 1 ]; then
    mkdir -p "$build_dir/tmp"
    export TMPDIR=$build_dir/tmp
    cmake -S "$src_dir" -B "$build_dir" -G "$generator" -DCMAKE_BUILD_TYPE=Release \
        -DBUILD_SERVER=ON -DBUILD_CLIENT=ON
    cmake --build "$build_dir" -j"$(nproc)" --target valkey-server valkey-router valkey-cli
fi

install_bin() { # source destination
    install -m 0755 "$1" "$2.new"
    mv -f "$2.new" "$2"
}

mkdir -p "$bin_dir" "$conf_dir" "$data_dir" "$unit_dir"
chmod 0700 "$conf_dir" # holds the passwords and the aclfile
install_bin "$build_dir/bin/valkey-server" "$bin_dir/valkey-server"
install_bin "$build_dir/bin/valkey-router" "$bin_dir/valkey-router"
install_bin "$build_dir/bin/valkey-cli" "$bin_dir/valkey-cli"

# The passwords are made once and kept (an rerun keeps the existing files).
newpass() { head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n'; }
for file in admin.pass claim.pass waker.pass; do
    if [ ! -s "$conf_dir/$file" ]; then
        (umask 077; newpass > "$conf_dir/$file.new")
        mv "$conf_dir/$file.new" "$conf_dir/$file"
    fi
    chmod 0600 "$conf_dir/$file"
done

# The ACL users as postinst writes them, from the passwords. The file is
# read-only (0400): ACL state is not in the AOF, and ACL SAVE must fail here
# as it does under the package's ProtectSystem=strict (the router makes the
# agent users in memory at every start and the server reloads the aclfile).
sha() { printf '%s' "$1" | sha256sum | cut -d' ' -f1; }
(
    umask 077
    {
        printf 'user default on #%s ~* +@all\n' "$(sha "$(cat "$conf_dir/admin.pass")")"
        printf 'user %s on #%s resetkeys %%W~lease-req %%W~lease-req:* %%R~ctl-claim:* -@all +xadd +xread +ping +hello +auth\n' \
            "$claim_user" "$(sha "$(cat "$conf_dir/claim.pass")")"
        printf 'user %s on #%s resetkeys ~wake:%s %%W~wake-outcome:%s %%R~agent-meta:* %%R~agent-key:* %%R~lease:* -@all +auth +hello +ping +get +exists +multi +exec +xadd +xrange +xreadgroup +xack +xpending +xautoclaim +xgroup|create\n' \
            "$waker_user" "$(sha "$(cat "$conf_dir/waker.pass")")" "$machine" "$machine"
    } > "$conf_dir/users.acl.new"
)
mv "$conf_dir/users.acl.new" "$conf_dir/users.acl"
chmod 0400 "$conf_dir/users.acl"

render() { # template destination
    sed -e "s|@PORT@|$port|g" -e "s|@BIND@|$bind|g" -e "s|@NODE_ID@|$node|g" \
        -e "s|@MACHINE@|$machine|g" -e "s|@BIN_DIR@|$bin_dir|g" \
        -e "s|@CONF_DIR@|$conf_dir|g" -e "s|@STATE_DIR@|$state_dir|g" \
        -e "s|@DATA_DIR@|$data_dir|g" -e "s|@CLAIM_USER@|$claim_user|g" \
        -e "s|@WAKER_USER@|$waker_user|g" "$1" > "$2.new"
    mv "$2.new" "$2"
}
render "$templates/valkey-streams.conf.in" "$conf_dir/valkey-streams.conf"
render "$templates/valkey-streams-server.service.in" "$unit_dir/valkey-streams-server.service"
render "$templates/valkey-streams-router.service.in" "$unit_dir/valkey-streams-router.service"

if [ -z "${XDG_RUNTIME_DIR:-}" ]; then
    XDG_RUNTIME_DIR=/run/user/$(id -u)
    export XDG_RUNTIME_DIR
fi
if [ -z "${DBUS_SESSION_BUS_ADDRESS:-}" ] && [ -S "$XDG_RUNTIME_DIR/bus" ]; then
    DBUS_SESSION_BUS_ADDRESS=unix:path=$XDG_RUNTIME_DIR/bus
    export DBUS_SESSION_BUS_ADDRESS
fi

admin_cli() { REDISCLI_AUTH=$(cat "$conf_dir/admin.pass") "$bin_dir/valkey-cli" -h "$bind" -p "$port" --user default "$@"; }
server_ready() { [ "$(admin_cli PING 2>/dev/null)" = PONG ]; }
router_ready() { [ "$(admin_cli EXISTS router-lock 2>/dev/null)" = 1 ]; }
wait_for() { # description command...
    what=$1
    shift
    n=0
    while ! "$@" >/dev/null 2>&1; do
        n=$((n + 1))
        if [ "$n" -ge 150 ]; then
            echo "valkey-streams: $what did not come up in 30 s; see: journalctl --user -u valkey-streams-server -u valkey-streams-router" >&2
            exit 1
        fi
        sleep 0.2
    done
}

systemctl --user daemon-reload
systemctl --user enable valkey-streams-server.service valkey-streams-router.service
systemctl --user restart valkey-streams-server.service
wait_for "valkey-server on $bind:$port" server_ready
systemctl --user restart valkey-streams-router.service
wait_for "valkey-router router-lock ($node)" router_ready

echo "valkey-streams node $node is up on $bind:$port"
echo "  config:    $conf_dir/valkey-streams.conf"
echo "  acl:       $conf_dir/users.acl"
echo "  passwords: $conf_dir/admin.pass $conf_dir/claim.pass $conf_dir/waker.pass"
echo "  data:      $data_dir"
echo "  units:     $unit_dir/valkey-streams-server.service $unit_dir/valkey-streams-router.service"
