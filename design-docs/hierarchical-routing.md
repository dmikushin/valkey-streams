# Hierarchical routing of mailbox messages

Status: up- and down-routing with bounces implemented
(`client/router/valkey-router.c`, `server/tests/integration/router.tcl`).
The decisions of the review panel (A1-A6 and the required fixes) are recorded
under "Decisions"; items still open are marked there.

## Model

Servers form a tree. Each server has at most one upstream; a server without
one is a root. Every server has a locator, the path of server names from the
root (`r`, `r/site`, `r/site/laptop`), and every agent address is a locator
below some server (`r/site/agent`). A server delivers the messages for its own
leaves, sends a message for a descendant down the link of the child that
leads to it, and sends everything else up.

A server is a `valkey-server` plus one `valkey-router` process next to it. The
router is an ordinary client of two servers (its own and the upstream); the
server itself has no routing code. Everything the router does is a sequence of
stream and string commands that the server persists to its AOF with
`appendfsync always`, so a crash of either process loses nothing that was
acknowledged.

## Keys on every server

| key | type | meaning |
|---|---|---|
| `sub:<addr>` | string | `<addr>` (a leaf of this server) is registered here |
| `lease:<addr>` | string | the live owner of `<addr>`, SET NX PX / IFEQ / DELIFEQ |
| `mbox:<addr>` | stream | the mailbox of a local leaf, one consumer group per reader |
| `wake` | stream | local addresses that got mail while unleased |
| `inbox` | stream | messages this server has to route: sent by its clients to non-local addresses, forwarded by its upstream or children, bounces; consumed by the router (group `router`) |
| `outbox` | stream | the link up: messages for the upstream, consumed by this server's router |
| `down:<child>` | stream | the link down: messages for the child server `<child>`, consumed by the child's router |
| `child:<child>` | string | `<child>` is a registered child server of this server |
| `dead` | stream | messages this server refused, with `reason` and `at` |
| `dedup:<to>:<mid>` | string | idempotency key of a send by a client of this server, PX = the dedup horizon |
| `fwd:<digest>` | string | idempotency key of a forwarded copy accepted into this server's `inbox`, PX = the dedup horizon; the digest is 16 bytes of SipHash-2-4 over `<to>` NUL `<mid>` (see "Memory budget") |
| `router-lock` | string | lease held by the single router of this server |

All names take an optional common prefix. A message is a stream entry with the
fields `mid` (message id, unique per sender), `to` and `from` (locators),
`body`, optionally `to_id` / `from_id` (the stable opaque agent ids, carried
unchanged: the identity in transcripts and files), and, once it has passed a
link, `path` (the ids of the routers that put it on a link, in order) and
`hops`. Idempotency keys name the recipient because a message fanned out to
several recipients shares its `mid`.

## 1. Addressing

For server `S` and address `to`:
- `to` = `S/<leaf>`: local. Delivered into `mbox:<to>` if `sub:<to>` exists,
  else dead-lettered with reason `unknown`.
- `to` = `S/<child>/...`: down, into `down:S/<child>` if `child:S/<child>`
  exists, else `noroute`.
- anything else: up, into `outbox`; a root has no up and answers `noroute`.
- not a well-formed locator (empty segment, leading or trailing `/`, a
  comma): `invalid`.

Routing is a prefix match on the locator; no route table is replicated. The
server where a leaf is registered is authoritative for it, a parent for which
children exist (`child:` keys, set when a child is provisioned together with
its link user).

## 2. Acknowledgement and delivery

Custody is transferred hop by hop; every link is at-least-once, and the
idempotency keys suppress the copies a retry produces as long as the retry
falls within the dedup horizon. Recipients deduplicate by `mid` as well: the
system as a whole is at-least-once (decision A2).

- Send (client to its server): `WATCH dedup:<to>:<mid> sub:<to> lease:<to>`;
  `GET dedup:<to>:<mid>` (present: duplicate, done); `EXISTS sub:<to>`,
  `EXISTS lease:<to>`; `MULTI`; `SET dedup:<to>:<mid> 1 NX PX <ttl>`; for a
  registered local leaf `XADD mbox:<to>` (plus `XADD wake` if unleased), else
  `XADD inbox`; `EXEC` (nil: retry). The `EXEC` reply is the client's
  acknowledgement: the message is fsynced on its first server. There is no
  end-to-end receipt; failures come back as bounces (A6).
- Routing (router, `inbox`): one `MULTI` moves the entry into `mbox:<to>`
  (+ `wake`), `down:<child>` or `outbox` (the latter two with this router's id
  appended to `path` and `hops` + 1), or into `dead` together with its bounce,
  and acknowledges it (`XACK` + `XDEL inbox`).
- Links (router): the uplink reads this server's `outbox` and the downlink
  reads `down:<own id>` on the upstream; both copy each entry into the inbox
  of the other side with `WATCH`/`GET fwd:<digest>`/`MULTI SET NX PX` +
  `XADD inbox`/`EXEC`, and only after that `EXEC` (or a duplicate) do
  `MULTI; XACK; XDEL; EXEC` on the side they read from. A crash in between
  resends; the `fwd:` key suppresses the copy. The link uses `fwd:` rather
  than `dedup:` because a message that comes back to the server it was sent
  on (a loop) would otherwise be taken for a duplicate of its own send and
  silently dropped.
- Recipients consume `mbox:<to>` with their own consumer groups, `XACK` when
  processed; unacknowledged entries are reclaimed with `XAUTOCLAIM`, on the
  recipient's server only.
- PELs: `inbox` on every server (between XREADGROUP and the MULTI that moves
  the entry), `outbox` and `down:<child>` on the server that holds them
  (entries copied but not yet confirmed), mailbox PELs at the recipient's
  server. The router reads its own pending entries (`XREADGROUP ... 0`) on
  start and again whenever a read comes back empty, so entries a replaced
  predecessor left pending under the shared consumer name are picked up.
- One router per server, enforced by `router-lock` (SET NX PX, renewed with
  SET IFEQ, re-taken with NX after it expired while the server was down) and
  fenced: the routing step WATCHes `router-lock` and requires the router's
  token before its MULTI, so a router that stalled past its lease and was
  replaced cannot route an entry its successor routes too; it exits instead.
  The links need no fence: `fwd:` makes a double copy harmless.
- A target of the wrong type (e.g. a string at `mbox:<to>`) is checked with
  `TYPE` before the MULTI and the message goes to `dead` with reason
  `wrongtype`. If the type changes between the check and `EXEC` (the `XADD`
  fails while the `XACK` runs), a copy goes to `dead` with reason
  `write-failed`; on a link, the `fwd:` key just set is deleted again so the
  resend is not mistaken for a duplicate.

## 3. Loops

A router that finds its own id in the `path` of an inbox entry, or `hops`
above `--max-hops` (default 16), dead-letters it with reason `loop` / `hops`
(and bounces it). With prefix routing a message only climbs towards the
lowest common ancestor and then descends, so this fires only on a
misconfiguration (a server's upstream or name that does not match its place
in the tree); it catches the cycle after one round trip, with the message
parked and its sender told.

## 4. Bounces

Every message that is dead-lettered for a reason other than `malformed` is
answered, in the same MULTI, with a bounce: a new message in the local
`inbox` with `kind bounce`, `mid bounce:<orig_to>:<orig_mid>`, `to` = the
original `from` (and `to_id` = its `from_id`), `from` = the server's locator,
`reason`, `orig_mid`, `orig_to`, `orig_body`. It is routed like any message.
A bounce is never bounced: a bounce that cannot be delivered only goes to
`dead` (decision A3).

## 5. Upstream or child failure

The server keeps accepting sends; messages for an unreachable side accumulate
in `outbox` / `down:<child>`. The routers reconnect with exponential backoff
(100 ms up to 5 s) and send the backlog in order when the link returns.
Clients see nothing: their sends were acknowledged.

A link stream is capped (`--link-max-len`, default 20 000 entries): a message
that would go onto a full link is dead-lettered with reason `linkfull` and
bounced, so an unreachable neighbour cannot fill the server under
`noeviction` and block local service (lease renewals are writes). A link
refuses copies into an `inbox` that has reached the same cap; they stay
pending at the sending side.

## 6. The sweep

Every `--sweep-interval` (default 60 s) the router that holds `router-lock`:
- expires link entries (`outbox`, every `down:<child>`) older than the dedup
  horizon minus `--expire-margin` (default 1 h): they go to `dead` with
  reason `expired` and are bounced, because a resend after the far side's
  `fwd:` key has expired could no longer be recognised as a duplicate. A
  sweep can expire an entry that the link is copying at that same moment;
  the message is then delivered and bounced (at the horizon boundary only);
- logs `ALERT <stream>: oldest entry is N s old` when the oldest link entry
  is older than `--alert-age` (default 1 h), and `ALERT used_memory ...`
  when `used_memory` reaches `--mem-alert-pct` (default 80) % of
  `maxmemory`; each at most every 10 minutes;
- wakes every registered, unleased address whose mailbox has entries no
  group has read, or pending entries, or no group at all (`XADD wake * addr
  <addr> reason sweep`): the wake decided at routing time is repeated until
  someone takes the lease (decision A6);
- trims `mbox:*`, `dead` and `wake` to `--retention` (default 7 days,
  `XTRIM MINID`), and deletes a mailbox that is empty and whose address is
  no longer registered.

Registrations expire with their lease: a client registers with `SET
sub:<addr> <agent id> PX <retention>` and refreshes the TTL with every lease
renewal (`PEXPIRE sub:<addr> <retention>` in the same MULTI as the `SET
lease:<addr> ... IFEQ`). An agent that does not come back within the
retention loses its registration; mail for it bounces with `unknown`, and
its mailbox is removed once retention has emptied it.

## 7. Memory budget

Measured with `valkey-server` (static musl build, jemalloc), bytes of
`used_memory` per idempotency key with `PX`, value `1`:
- readable `dedup:r/site-01/agent-0001234:<36-char uuid>`: 122.7 B;
- `fwd:` + 32 hex characters: 106.8 B;
- `fwd:` + 16 binary bytes (what the router uses): 74.7 B (53.4 B without
  `PX`).

At 300 messages per minute over a 7-day horizon one kind of key reaches
3.02 million keys: 354 MiB readable, 216 MiB compact. A server that both
accepts client sends and receives link copies holds both kinds. That does
not fit `maxmemory 256mb`; see "Open questions".

## 8. Measured latency

`server/utils/routing-testbed.sh` starts r, r/e and r/d (each with
`appendfsync always` and its router) on one host;
`server/utils/measure-hop-latency.py` sends 300 messages one at a time with
the client protocol and times them to a consumer blocked in XREADGROUP.
Latency in ms, p50 / p95 / p99:

| path | this workstation (NVMe) | oracle (static build) |
|---|---|---|
| r/d -> r/d, through the router | 0.52 / 2.3 / 3.0 | 4.4 / 60 / 79 |
| r/d -> r (one hop up) | 1.0 / 3.2 / 4.5 | 9.0 / 70 / 82 |
| r -> r/d (one hop down) | 1.0 / 4.4 / 7.4 | 9.6 / 70 / 77 |
| r/d -> r/e (up and down) | 1.9 / 7.3 / 12.6 | 15.0 / 89 / 108 |

PING was 42-55 us on oracle, so the time is fsync: every step is an EXEC
that the server fsyncs before replying (oracle's disk: `fdatasync` p50 1.6
ms, p99 27 ms, measured earlier), and a hop is the send, the routing step,
the copy into the far inbox, its acknowledgement and the routing step there.
No message was lost or duplicated in any run. A router's RSS on oracle was
284-328 KiB.

## 9. Security and operations

Each child authenticates to its parent as its own ACL user, limited to what
its links do:

    ACL SETUSER link-<child> on >PASSWORD resetkeys ~inbox ~fwd:* ~down:<child> \
        -@all +xadd +set +get +del +type +xlen +watch +unwatch +multi +exec \
        +xreadgroup +xack +xdel +xgroup|create +ping +hello +auth

This exact rule set is exercised by `router.tcl` ("ACL link user"): both link
directions work with it, and the user gets NOPERM for mailboxes, `sub:`
keys, another child's `down:` stream and FLUSHALL. A `/` in the user name is
fine.

The router reads passwords from files (`--pass-file`, `--upstream-pass-file`),
never from the command line.

Transport (decision A5): a link is a plain TCP connection through an SSH
local forward from the site to the root host, supervised by systemd like the
operator's other forwards (an OpenSSH `-N -L` unit, or autossh). The link's
confidentiality and the protection of the ACL password, which RESP sends in
cleartext, are SSH's; the per-link ACL user is the authentication on top of
it. There is no TLS in valkey (the static build has none) and no other
network configuration. Topology for now is flat: the root runs on the host
that is reachable (oracle), every other machine is a direct site under it;
a deeper level needs an intermediate server that its children can reach.

    # on the site, e.g. a unit running:
    ssh -N -o ExitOnForwardFailure=yes -L 127.0.0.1:16390:127.0.0.1:6390 oracle
    valkey-router --id r/site --socket /run/valkey-streams/valkey.sock \
        --pass-file /etc/valkey-streams/router.pass \
        --upstream-host 127.0.0.1 --upstream-port 16390 \
        --upstream-user link-r/site --upstream-pass-file <f>

Tested over such a forward from this workstation to a throwaway root on
oracle (port 26811, not the deployed instance) with the restricted user
`link-r/laptop`: 200 messages up and 200 down, 0 lost, 0 duplicated;
p50 / p95 / p99 70 / 96 / 189 ms up and 77 / 89 / 130 ms down at a PING
round trip of 7.6 ms through the forward (a message costs a few round trips
on the link plus the fsyncs on both sides); NOPERM for XRANGE on a mailbox,
GET of `sub:`, another child's `down:` stream, FLUSHALL and ACL WHOAMI over
the forward; with the forward killed, 50 messages were accepted locally,
waited in `outbox`, and all 50 arrived once within seconds after the forward
was restarted.

## Decisions (review panel)

- A1: hierarchical locators route; the opaque agent id travels in `to_id` /
  `from_id`. Implemented.
- A2: dedup horizon 7 days; at-least-once with recipient-side dedup by `mid`;
  outbox entries older than the horizon minus a margin go to `dead` with
  reason `expired`; alert on outbox age (about an hour). Implemented (the
  sweep).
- A3: bounces into the sender's mailbox, built with down-routing, never
  bounced. Implemented.
- A4: the router stays a separate process. A5: links over an SSH local
  forward supervised by systemd; no WireGuard, no multiplexing on another
  port, no TLS in valkey. Tested (section 9).
- A6: no end-to-end receipt, given bounces and a periodic wake sweep of
  unleased mailboxes with pending entries. Implemented (the sweep).
- Required before more is deployed: retention (done), garbage collection of
  `sub:` tied to lease and wake state (done: registration TTL renewed with
  the lease, orphaned mailboxes removed), per-recipient keys for fan-out
  (done), a per-link cap (done), a memory budget check (done, does not fit:
  see below), the restricted link user over an SSH forward (done),
  ASan/valgrind (ASan and UBSan done; valgrind does not run on the build
  host), a run on oracle (done: three servers on separate ports, not the
  deployed instance), hop latency (done, section 8).

## Open questions

1. Memory budget. 3 million keys per kind at 300 messages/min over 7 days is
   216 MiB with compact keys, twice that on a server holding both kinds,
   against `maxmemory 256mb`. Options: (a) give client `dedup:` keys a short
   TTL (they only have to cover a client's own retry window, e.g. 1 hour)
   and keep 7 days for `fwd:`; (b) raise `maxmemory` (oracle has 952 MB of
   RAM and already swaps); (c) a shorter horizon for `fwd:` with link expiry
   following it. Recommendation: (a), plus compact client keys by the same
   digest in the client library.
