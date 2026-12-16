# Deploying a valkey-streams mailbox node

This is the deployment we actually run: one valkey-streams node per machine as
the invoking user's systemd services (`systemd --user`, no root, nothing under
`/etc`, `/opt` or `/var`). The recipe is `server/deploy/local/`:
`install-local.sh` does everything below, `smoke.sh` checks the result. Read
`server/deploy/local/README.md` for every variable the script takes.

## What a node is

A node is a `valkey-server` and a `valkey-router` on loopback:

| thing | value |
|---|---|
| node locator (router `--id`) | `r/<machine>` — `r/corentin`, `r/oracle` |
| ports | corentin `127.0.0.1:6390`; oracle `127.0.0.1:6391` (below) |
| binaries | `~/.local/bin/valkey-server`, `valkey-router`, `valkey-cli` |
| config | `~/.config/valkey-streams/valkey-streams.conf` |
| ACL file | `~/.config/valkey-streams/users.acl` (0400) |
| passwords (0600) | `admin.pass` (`default`), `claim.pass` (`vs-claim`), `waker.pass` (`vs-waker-<machine>`) |
| data (AOF) | `~/.local/state/valkey-streams/data` (`appendonly yes`, `appendfsync always`, `save ""`) |
| socket | `~/.local/state/valkey-streams/valkey.sock` |
| units | `~/.config/systemd/user/valkey-streams-server.service`, `valkey-streams-router.service` |

The node is a **root node** (no upstream): mail for addresses outside
`r/<machine>` is dead-lettered and bounced. Both units are `Restart=always`,
enabled for the user (`loginctl enable-linger` on both hosts).

**ACL users.** Provisioned once by the install script into `users.acl`:
`default` (operator: the router and tooling), `vs-claim` (the claimant: the
shared user every agent lease comes through), `vs-waker-<machine>` (the waker:
reads `wake:<machine>`, writes `wake-outcome:<machine>`). The router refuses to
start, naming the user, if the claim or waker user is missing. **Agent users
are never in `users.acl`**: the router creates one per leased address in
memory, from the lease requests, and recreates them after a server restart —
ACL state is not in the AOF. So after any server restart, agents re-lease
before their mail works again (the transport does this itself).

**Passwords** are generated once (random, 0600) and kept across reruns of
`install-local.sh`; `users.acl` is rewritten from them, hashed, at every
install. Copy them to clients that need them — never commit them.

## The two nodes we run

### corentin — `r/corentin`, native build, port 6390

    server/deploy/local/install-local.sh

builds `valkey-server`, `valkey-router` and `valkey-cli` from this tree into
`~/forge/scratch/valkey-streams-build` (override `VALKEY_BUILD_DIR`), installs
them into `~/.local/bin`, writes the config, ACL and units, starts them, and
waits for `PING` and `router-lock`. Rerunning it is the update procedure.

### oracle — `r/oracle`, old glibc, port 6391, reached through a tunnel

`oracle` (glibc 2.31) cannot run binaries built on corentin (glibc 2.38),
and its 6390 is already held by a pre-existing
system-wide `valkey-streams.service` under `/opt/valkey-streams` (since
9 Dec) which is **not ours** — do not touch it, use another port: 6391.

Build static musl binaries on oracle in an Alpine container from a checkout
(`~/forge/valkey-streams-src` on oracle):

    docker run --rm \
        -v "$HOME/forge/valkey-streams-src:/src" \
        -v "$HOME/forge/scratch/valkey-streams-build-oracle:/build" \
        -w /build alpine:latest sh -c '
            apk add --no-cache cmake ninja g++ make python3 linux-headers &&
            cmake -S /src -B /build -G Ninja -DCMAKE_BUILD_TYPE=Release \
                  -DBUILD_STATIC=ON -DBUILD_CLIENT_CXX=OFF &&
            cmake --build /build -j"$(nproc)" \
                  --target valkey-server valkey-router valkey-cli'

Then, on oracle, run `install-local.sh` with the prebuilt binaries:

    VALKEY_SKIP_BUILD=1 \
    VALKEY_BUILD_DIR=$HOME/forge/scratch/valkey-streams-build-oracle \
    VALKEY_NODE_MACHINE=oracle VALKEY_NODE_ID=r/oracle VALKEY_PORT=6391 \
    server/deploy/local/install-local.sh

**Tunnel from corentin.** The oracle node listens on oracle's loopback only
(`127.0.0.1:6391`); corentin reaches it through a systemd --user unit
`valkey-oracle-tunnel.service`:

    ssh -N -L 127.0.0.1:6391:127.0.0.1:6391 oracle

Plain OpenSSH (`/usr/bin/ssh`, config alias `oracle`, TCP port 2221), *not*
ssh3: oracle's ssh3-server is disabled and the reachable `ssh3-rs` uses an
incompatible ALPN. `Restart=always`. With it, corentin's `127.0.0.1:6391` is
oracle's node.

**Credentials on corentin** for the oracle node (copied from oracle's
`~/.config/valkey-streams/`): `~/.config/valkey-streams/oracle-claim.pass`
and `oracle-waker.pass`, 0600.

## Client endpoint

A client (worker, waker) selects the valkey transport with one environment
variable. There is no config file for it; unset means the gateway as before.

    DARIO_AGENT_MAIL_VALKEY="valkey://127.0.0.1:6391/r/oracle?claim-user=vs-claim&claim-password-file=$HOME/.config/valkey-streams/oracle-claim.pass&waker-password-file=$HOME/.config/valkey-streams/oracle-waker.pass"

- The host (`src/services/agentMail.ts` `sessionMail()`) reads the variable and
  passes it as `mail.valkeyEndpoint`; `openMail` builds `ValkeyTransport` with
  kind `valkey`, and the endpoint travels with child workers.
- `dario waker` takes `--valkey ENDPOINT` or the same variable and forwards it
  into resumed tmux sessions (`tmux -e`); the systemd unit can carry
  `Environment=DARIO_AGENT_MAIL_VALKEY=…`.
- The endpoint string contains password-*file paths*, not passwords; logs and
  parse errors redact it, `tmux` argv does not (visible in `ps`).
- **Contained workers** (`network=false`, bwrap) cannot use valkey: mail.open
  refuses with an explanation, because the container relay is HTTP-only and
  there is no TCP path to the node inside the sandbox.
- Outbox intents written while the client was on the gateway and marked
  `migrated` for the gateway transport are never sent through valkey; they
  stay counted in the outbox with a notice saying so. Send them again as new
  messages.

## Smoke test and day-to-day commands

    server/deploy/local/smoke.sh                       # local node on its port

checks `PING`, `router-lock`, the operator users and their ACL limits, then
leases two test addresses through the router as `vs-claim`, posts, receives,
acks and releases. `valkey-mail-smoke` (built by the script from
`server/deploy/local/mail-smoke.cpp`) takes host, port, node and the claim
user/password file for a remote node reached through the tunnel.

    systemctl --user status  valkey-streams-server valkey-streams-router valkey-oracle-tunnel
    systemctl --user restart valkey-streams-router valkey-streams-server   # router after server
    journalctl --user -u valkey-streams-server -u valkey-streams-router -f

## Things that are true of this server (remember them)

- The reduced valkey has **no hash commands** (no `HSET`, `HGETALL`, `HMGET`,
  `HINCRBY`): every record is one string value per key (the router's Records
  encoding), and the router's sweep deletes by key. Do not design with hashes.
- One `valkey-router` per server: it holds `router-lock` (value
  `hostname:pid:node`); a second instance on the same server exits.
- The router sweeps on `--sweep-interval` (60000 ms in our units) and
  `--block 1000` on blocking reads.
- The unit is unsandboxed on purpose (`ProtectSystem`/`MemoryMax` are not set
  for the user units); the config still sets `maxmemory 256mb` and
  `noeviction`.
- A leftover test `valkey-server` on corentin's `:6395` belongs to root (started
  from a deleted `/b`) and cannot be killed without root; it is not ours.

## Adding another machine

1. A checkout of this repo on the machine; if its glibc is older than the
   build host's, build static musl binaries in Alpine as for oracle.
2. `install-local.sh` with `VALKEY_NODE_MACHINE=<name>` (node `r/<name>`),
   a free `VALKEY_PORT` (6390 if free, else 6391), `VALKEY_SKIP_BUILD` /
   `VALKEY_BUILD_DIR` for prebuilt binaries.
3. From corentin: a `valkey-oracle-tunnel`-style `--user` unit
   (`ssh -N -L 127.0.0.1:<port>:127.0.0.1:<port> <host>`) and copies of that
   node's `claim.pass` / `waker.pass` into `~/.config/valkey-streams/<host>-*.pass`.
4. `server/deploy/local/smoke.sh` (or `valkey-mail-smoke` through the tunnel).
5. `DARIO_AGENT_MAIL_VALKEY` (client env, `dario-waker` unit) pointing at that
   node's endpoint.
