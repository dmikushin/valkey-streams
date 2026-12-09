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
| `fwd:<to>:<mid>` | string | idempotency key of a forwarded copy accepted into this server's `inbox`, PX = the dedup horizon |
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
  of the other side with `WATCH`/`GET fwd:<to>:<mid>`/`MULTI SET NX PX` +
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

## 6. Security and operations

Each child authenticates to its parent as its own ACL user, limited to what
its links do:

    ACL SETUSER link-<child> on >PASSWORD resetkeys ~inbox ~fwd:* ~down:<child> \
        -@all +xadd +set +get +del +type +xlen +watch +unwatch +multi +exec \
        +xreadgroup +xack +xdel +xgroup|create +ping +hello +auth

The router reads passwords from files (`--pass-file`, `--upstream-pass-file`),
never from the command line. Links run over WireGuard (decision A5): the
static build has no TLS.

    valkey-router --id r/site --socket /run/valkey-streams/valkey.sock \
        --pass-file /etc/valkey-streams/router.pass \
        --upstream-host <parent wg address> --upstream-port 6390 \
        --upstream-user link-r/site --upstream-pass-file <f>

## Decisions (review panel)

- A1: hierarchical locators route; the opaque agent id travels in `to_id` /
  `from_id`. Implemented.
- A2: dedup horizon 7 days; at-least-once with recipient-side dedup by `mid`;
  outbox entries older than the horizon minus a margin go to `dead` with
  reason `expired`; alert on outbox age (about an hour). Open: expiry and the
  age alert.
- A3: bounces into the sender's mailbox, built with down-routing, never
  bounced. Implemented.
- A4: the router stays a separate process. A5: links over WireGuard (not yet
  set up between hosts).
- A6: no end-to-end receipt, given bounces and a periodic wake sweep of
  unleased mailboxes with pending entries. Open: the sweep.
- Required before more is deployed: retention (MINID trim to 7 days on
  `mbox:`, `dead`, `wake`), garbage collection of `sub:` tied to lease and
  wake state, per-recipient keys for fan-out (done), a per-link cap (done),
  a memory budget check (about 3 million dedup keys at 300 messages/min over
  7 days against `maxmemory 256mb`), the restricted link user and WireGuard
  links tested, ASan/valgrind, a run on oracle, hop latency. Open unless
  marked done.
