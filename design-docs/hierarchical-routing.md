# Hierarchical routing of mailbox messages

Status: up-routing implemented (`client/router/valkey-router.c`); down-routing
and the items under "Open questions" wait for a decision.

## Model

Servers form a tree. Each server has at most one upstream; a server without
one is a root. A server delivers the messages of its own subscribers and
forwards every other message to its upstream, which repeats the decision.

A server is a `valkey-server` plus one `valkey-router` process next to it. The
router is an ordinary client of two servers (its own and the upstream); the
server itself has no routing code. Everything the router does is a sequence of
stream and string commands that the server already persists to its AOF with
`appendfsync always`, so a crash of either process loses nothing that was
acknowledged.

## Keys on every server

| key | type | meaning |
|---|---|---|
| `sub:<addr>` | string | `<addr>` is a subscriber of this server (registration, no TTL) |
| `lease:<addr>` | string | the live owner of `<addr>`, SET NX PX / IFEQ / DELIFEQ |
| `mbox:<addr>` | stream | the mailbox of a local subscriber, one consumer group per reader |
| `wake` | stream | local addresses that got mail while unleased |
| `outbox` | stream | accepted messages for non-local addresses, consumed by the router (group `router`) |
| `inbox` | stream | messages forwarded here by downstream routers, consumed by the router (group `router`) |
| `dead` | stream | messages this server refused to route, with `reason` and `at` |
| `dedup:<mid>` | string | idempotency key of a send by a client of this server, PX = the dedup horizon |
| `fwd:<mid>` | string | idempotency key of a forwarded copy accepted into this server's `inbox`, PX = the dedup horizon |
| `router-lock` | string | lease held by the single router of this server |

All names take an optional common prefix. A message is a stream entry with the
fields `mid` (globally unique message id), `to`, `from`, `body`, and, once it
has been forwarded, `path` (the ids of the servers whose router forwarded it,
in order) and `hops`.

## 1. Addressing

An address is local if and only if `sub:<addr>` exists on this server; any
other address goes upstream. The server where a subscriber registered is
authoritative for it; nothing else needs to know about it for up-routing,
because the default route is always "upstream", like a default gateway. A
root that finds no local subscriber dead-letters the message (`reason
noroute`).

Down-routing (a message entering at the upstream for a subscriber of one of
its downstreams, including siblings) needs the upstream to know which
downstream holds an address. That is the main open question, see below.

## 2. Acknowledgement and delivery

Custody is transferred hop by hop; delivery is at-least-once on every link and
exactly-once into every stream through idempotency keys.

- Send (client to its server): `WATCH dedup:<mid> sub:<to> lease:<to>`;
  `GET dedup:<mid>` (present: duplicate, done); `EXISTS sub:<to>`,
  `EXISTS lease:<to>`; `MULTI`; `SET dedup:<mid> 1 NX PX <ttl>`; `XADD
  mbox:<to>` if local (plus `XADD wake` if unleased), else `XADD outbox`;
  `EXEC` (nil: retry). The `EXEC` reply is the client's acknowledgement: the
  message is fsynced on its first server. There is no end-to-end receipt.
- Uplink (router, outbox to upstream): reads `outbox` with `XREADGROUP`, sends
  each entry to the upstream's `inbox` with the same WATCH/GET/MULTI/SET
  `fwd:<mid>`/XADD/EXEC (path and hops extended by its own id), and only
  after the upstream's `EXEC` (or the upstream reporting a duplicate) does
  `MULTI; XACK outbox router <id>; XDEL outbox <id>; EXEC` locally. A crash
  in between resends; the upstream's `fwd:<mid>` suppresses the copy. The
  link uses `fwd:` rather than `dedup:` because a message that comes back to
  the server it was sent on (a loop) would otherwise be taken for a
  duplicate of its own send and silently dropped (found by the loop test).
- Inbox (router, inbox to a local mailbox or the outbox): one `MULTI` moves
  the entry and acknowledges it (`XADD` target, `XACK` + `XDEL inbox`), so
  this step is exactly once without needing a dedup key.
- Recipients consume `mbox:<to>` with their own consumer groups, `XACK` when
  processed; unacknowledged entries are reclaimed with `XAUTOCLAIM`, on the
  recipient's server only.
- PELs: the `outbox` PEL on the sending server (entries forwarded but not yet
  confirmed by the upstream), the `inbox` PEL on the receiving server (only
  between XREADGROUP and the MULTI that moves it), the mailbox PELs at the
  recipient's server. The router reads its own pending entries
  (`XREADGROUP ... 0`) on start and again whenever a read comes back empty,
  so entries a replaced predecessor left pending under the shared consumer
  name are picked up without a restart. One router per server, enforced
  by `router-lock` (SET NX PX, renewed with SET IFEQ) and fenced: the inbox
  step WATCHes `router-lock` and checks it still holds the router's token
  before its MULTI, so a router that stalled past its lease and was replaced
  cannot route an entry its successor routes too (the inbox step has no
  idempotency key of its own); it exits instead. The uplink needs no fence:
  `fwd:<mid>` makes a double forward harmless.
- A target of the wrong type (e.g. a string at `mbox:<to>`) is checked with
  `TYPE` before the MULTI and the entry goes to `dead` with `reason
  wrongtype`. If the type changes between the check and `EXEC` (the `XADD`
  fails while the `XACK` runs), a copy goes to `dead` with `reason
  write-failed`; on the uplink the `fwd:<mid>` that was set is deleted again
  so the resend is not mistaken for a duplicate.
- Guarantee: no loss of acknowledged messages; no duplicates as long as a
  retry happens within the dedup horizon (`--dedup-ttl`, default 7 days) — a
  copy resent after its `dedup:<mid>` expired would be accepted again.

## 3. Loops

The uplink appends its server id to `path`. A router that finds its own id in
the `path` of an inbox entry, or `hops` above `--max-hops` (default 16), moves
the entry to its `dead` stream with `reason loop` / `reason hops` instead of
routing it. In a correct tree this never fires; it catches a misconfigured
cycle (A's upstream is B and B's upstream is A) after one round trip, with the
message parked, not lost.

## 4. Upstream failure

The downstream keeps accepting sends; messages for non-local addresses
accumulate in `outbox`. The router reconnects with exponential backoff (100 ms
up to 5 s) for ever and sends the backlog in order when the upstream returns.
Clients see nothing: their sends were acknowledged by the downstream. When the
downstream reaches `maxmemory` (`noeviction`), writes fail with an OOM error:
that is the backpressure clients see. Messages never expire from `outbox`.

## 5. Security and operations

Each downstream authenticates to its upstream as its own ACL user, limited to
what the uplink does:

    ACL SETUSER link-<downstream> on >PASSWORD resetkeys ~inbox ~fwd:* \
        -@all +xadd +set +get +watch +unwatch +multi +exec +ping +hello +auth

The router reads passwords from files (`--pass-file`, `--upstream-pass-file`),
never from the command line. Links are plain TCP: the static build has no TLS,
so a link that leaves a host goes through an SSH tunnel or WireGuard.

    valkey-router --id <name> --socket /run/valkey-streams/valkey.sock \
        --pass-file /etc/valkey-streams/router.pass \
        --upstream-host <h> --upstream-port <p> \
        --upstream-user link-<name> --upstream-pass-file <f>

A test pair is two `valkey-server` processes on their own ports and data
directories plus two routers; `server/tests/integration/router.tcl` starts them
with the test harness.

## Open questions

1. Down-routing and the address namespace. Option A, flat ids: each router
   registers its subscribers upward (`route:<addr> = <downstream>` on every
   ancestor), and the upstream writes messages for them into a per-downstream
   stream `link:<downstream>` that the downstream router consumes as a
   subscriber of its upstream. Needs registration, deregistration and moves to
   propagate. Option B, hierarchical names (`root/site/agent`): a server named
   `root/site` owns `root/site/*`; routing is a prefix match, no route table to
   keep in sync, and up/down loops cannot form. Recommendation: B, if agent
   addresses can carry their home server.
2. The dedup horizon versus outages: is 7 days enough, or must an outbox entry
   older than the horizon be dead-lettered instead of resent?
3. Undeliverable messages: dead-letter only (current), or also a bounce message
   into the sender's mailbox?
4. Router placement: a separate process (current) or inside `valkey-server`
   (would need outbound connections in the server, which the replication
   removal took out).
5. Link transport: SSH tunnel/WireGuard (current), or TLS links, which needs a
   dynamically linked or OpenSSL-static build.
