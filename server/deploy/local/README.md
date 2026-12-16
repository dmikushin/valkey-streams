# Local valkey-streams node (systemd --user)

A single self-contained valkey-streams node running as the invoking user's
systemd services — no root, no system-wide directories. `install-local.sh`
does what `server/deploy/debian/postinst` does for the package: builds
`valkey-server`, `valkey-router` and `valkey-cli`, installs them, makes the
operator users and their passwords, writes the configuration and the units,
enables and starts them, and waits for `PING` and `router-lock`.

## What runs where

| thing | value |
|---|---|
| node locator (router `--id`) | `r/<machine>`, default machine = `hostname` (`r/corentin` on corentin) |
| server | `127.0.0.1:6390`, unix socket `$STATE/valkey.sock` |
| waker user | `vs-waker-<machine>` (`vs-waker-corentin`) |
| binaries | `~/.local/bin/valkey-server`, `~/.local/bin/valkey-router`, `~/.local/bin/valkey-cli` |
| config | `~/.config/valkey-streams/valkey-streams.conf` |
| ACL file | `~/.config/valkey-streams/users.acl` (0400; `default`, `vs-claim`, `vs-waker-<machine>`) |
| passwords (0600) | `~/.config/valkey-streams/admin.pass` (`default`), `claim.pass` (`vs-claim`), `waker.pass` (`vs-waker-<machine>`) |
| data (AOF) | `~/.local/state/valkey-streams/data` (`appendonly yes`, `appendfsync always`, `save ""`) |
| units | `~/.config/systemd/user/valkey-streams-server.service`, `~/.config/systemd/user/valkey-streams-router.service` |
| build dir / TMPDIR | `~/forge/scratch/valkey-streams-build` (override with `VALKEY_BUILD_DIR`) |

Passwords are generated once and kept across reruns; `users.acl` is rewritten
from them at every install, hashed (`#<sha256>`). ACL state is not in the AOF:
the router creates the leased agents' users in memory at start and after a
server restart.

## Install / update

    server/deploy/local/install-local.sh

Every `VALKEY_*` variable listed at the top of the script overrides a default
(`VALKEY_PORT`, `VALKEY_NODE_ID`, `VALKEY_NODE_MACHINE`, …).
`VALKEY_SKIP_BUILD=1` installs the binaries already in `$VALKEY_BUILD_DIR/bin`.
To enable without systemd available in the caller's environment, the script
falls back to `XDG_RUNTIME_DIR=/run/user/$(id -u)` and the user bus there.

### Hosts with an old glibc (oracle, glibc 2.31)

Binaries built on a current host need glibc 2.34/2.38 and do not run there.
Build static musl binaries on the target host in an Alpine container from a
checkout of this tree and then install those:

    docker run --rm \
        -v "$HOME/forge/valkey-streams-src:/src" \
        -v "$HOME/forge/scratch/valkey-streams-build-oracle:/build" \
        -w /build alpine:latest sh -c '
            apk add --no-cache cmake ninja g++ make python3 linux-headers &&
            cmake -S /src -B /build -G Ninja -DCMAKE_BUILD_TYPE=Release \
                  -DBUILD_STATIC=ON -DBUILD_CLIENT_CXX=OFF &&
            cmake --build /build -j"$(nproc)" \
                  --target valkey-server valkey-router valkey-cli'

Then run `install-local.sh` with `VALKEY_SKIP_BUILD=1` and
`VALKEY_BUILD_DIR=$HOME/forge/scratch/valkey-streams-build-oracle`, and the
node settings for that host (`VALKEY_NODE_MACHINE`, `VALKEY_NODE_ID`,
`VALKEY_PORT`). On hosts where 6390 is already taken by another service,
pick a free `VALKEY_PORT` (oracle uses 6391).

## Smoke test

    server/deploy/local/smoke.sh

Checks `PING`, `router-lock`, the operator users and their ACL limits, then
compiles `mail-smoke.cpp` against the built `vstreams` library and leases two
agents (`r/<machine>/smoke-sender`, `r/<machine>/smoke-receiver`) through the
router as `vs-claim`, posts one text message through `req:`/the router,
receives and acknowledges it, and releases both leases.

## Start / stop

    systemctl --user status valkey-streams-server valkey-streams-router
    systemctl --user stop valkey-streams-router valkey-streams-server
    systemctl --user start valkey-streams-server valkey-streams-router
    journalctl --user -u valkey-streams-server -u valkey-streams-router -f

The server is a root node (no upstream): mail for addresses outside `r/<machine>`
is dead-lettered and bounced. Unlike the packaged unit this user unit has no
`ProtectSystem`/`ProtectHome`/`MemoryMax` sandboxing (the node lives in the
user's home); `maxmemory 256mb` / `noeviction` are still set in the config.
