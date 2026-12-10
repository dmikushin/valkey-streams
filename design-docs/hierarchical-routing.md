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
| `lease:<addr>` | string | the live lease of `<addr>`: H(token) (section 12), written by the router |
| `mbox:<addr>` | stream | the mailbox of a local leaf, one consumer group per reader |
| `wake` | stream | local addresses that got mail while unleased |
| `inbox` | stream | messages this server has to route: sent by its clients to non-local addresses, forwarded by its upstream or children, bounces; consumed by the router (group `router`) |
| `outbox` | stream | the link up: messages for the upstream, consumed by this server's router |
| `down:<child>` | stream | the link down: messages for the child server `<child>`, consumed by the child's router |
| `child:<child>` | string | `<child>` is a registered child server of this server |
| `dead` | stream | messages this server refused, with `reason` and `at` |
| `dedup:<digest>` | string | idempotency key of a send by a client of this server, PX 1 hour |
| `fwd:<digest>` | string | idempotency key of a forwarded copy accepted into this server's `inbox`, PX 1 hour (`--dedup-ttl`) |
| `router-lock` | string | lease held by the single router of this server |
| `agent-key:<addr>` | string | the Ed25519 public key bound to `<addr>`, 64 lowercase hex digits (section 12) |
| `lease-nonce:<nonce>` | string | an unused lease challenge for the address it holds, PX 60000 (section 12) |
| `lease-req` | stream | lease requests of this node's clients, consumed by the router (group `router`); agents may write it, not read it (section 12) |
| `lease-gen:<addr>`, `agent-meta:<addr>` | string | lease generation and agent identity (section 11) |

All names take an optional common prefix. A message is a stream entry with the
fields `mid` (message id, unique per sender), `to` and `from` (locators),
`body`, optionally `to_id` / `from_id` (the stable opaque agent ids, carried
unchanged: the identity in transcripts and files), and, once it has passed a
link, `path` (the ids of the routers that put it on a link, in order) and
`hops`. Idempotency keys cover the recipient because a message fanned out to
several recipients shares its `mid`: `<digest>` is 16 bytes of SipHash-2-4
over `<to>` NUL `<mid>` (keys `valkey-streams-1` and `-2`, see
`client/tools/mailbox-probe.c` and the router), which costs 74.8 instead
of 122.8 bytes per key ("Memory budget").

## 1. Addressing

For server `S` and address `to`:
- `to` = `S/<leaf>`: local. Delivered into `mbox:<to>` if `sub:<to>` exists,
  else dead-lettered with reason `unknown`.
- `to` = `S/<child>/...`: down, into `down:S/<child>` if `child:S/<child>`
  exists, else `noroute`.
- anything else: up, into `outbox`; a root has no up and answers `noroute`.
- not a well-formed locator (empty segment, leading or trailing `/`, a
  comma, a control character): `invalid`.

Reserved characters. In a locator (a server id or an address):
- `/` separates segments; no segment is empty (no leading, trailing or
  doubled `/`). Routing compares segments, so `/` cannot be part of a name.
- `,` separates the router ids in a message's `path`, so it cannot appear in
  a server id; it is reserved in addresses too, so that `bounce:<to>,<mid>`
  (the mid of a bounce) is unambiguous.
- NUL separates `<to>` from `<mid>` in the input of the idempotency digest,
  and the router handles addresses as C strings; an address with a NUL byte
  would be cut short there and could reach another address.
- control characters (below 0x20, and 0x7f) are refused: the signed lease
  texts (section 12) join fields with `\n`, and an address with one would
  make them ambiguous (review of C2, 2026-12-10).
A message whose `to` breaks these rules is dead-lettered with reason
`invalid` and bounced; the router refuses to start with such an `--id`; the
clients (`vstreams`, `mailbox-probe`) refuse it before sending. A `mid` must
be non-empty and free of NUL (it is part of the digest and of a bounce's
mid); a message without one is `malformed`.

`:` is not reserved: keys are built as `<kind>:<address>` (`mbox:`, `sub:`,
`lease:`, `down:`) and never split again; the router strips a known prefix
of fixed length when it scans keys. An address may contain `:`.

Routing is a prefix match on the locator; no route table is replicated. The
server where a leaf is registered is authoritative for it, a parent for which
children exist (`child:` keys, set when a child is provisioned together with
its link user).

## 2. Acknowledgement and delivery

Custody is transferred hop by hop; every link is at-least-once, and the
idempotency keys suppress the copies a retry produces as long as the retry
falls within their one-hour window, which covers the router's retries (backoff
up to 5 s), link flaps and restarts. Beyond that a resend can arrive twice;
recipients deduplicate by `mid`: the system as a whole is at-least-once
(decision A2).

- Send (client to its server): `WATCH dedup:<digest> sub:<to> lease:<to>`;
  `GET dedup:<digest>` (present: duplicate, done); `EXISTS sub:<to>`,
  `EXISTS lease:<to>`; `MULTI`; `SET dedup:<digest> 1 NX PX 3600000`; for a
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
`inbox` with `kind bounce`, `mid bounce:<orig_to>,<orig_mid>`, `to` = the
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
- expires link entries (`outbox`, every `down:<child>`) older than the
  retention minus `--expire-margin` (default 1 h): a message that has waited
  that long on an unreachable link would not be kept by the mailbox it is
  going to anyway; it goes to `dead` with reason `expired` and is bounced. A
  sweep can expire an entry that the link is copying at that same moment;
  the message is then delivered and bounced (at that boundary only);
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
`used_memory` (`server/utils/measure-key-memory.py`,
`server/utils/measure-message-memory.py`):

| what | bytes |
|---|---|
| idempotency key, readable `dedup:r/site-01/agent-0001234:<uuid>`, PX | 122.8 |
| idempotency key, `fwd:` + 32 hex characters, PX | 106.7 |
| idempotency key, prefix + 16 binary bytes, PX (used) | 74.8 |
| routed message (mid, to, from, path, hops), 100-byte body | 251 |
| routed message, 1000-byte body | 1243 |

Decision: the idempotency keys live one hour (they only cover transport
retries; recipients deduplicate by `mid`), so at 300 messages per minute a
kind of key holds 18 000 keys, about 1.3 MiB. The messages themselves are the
budget: 7 days of retention at 300 messages per minute is 3.02 million
messages, 723 MiB with 100-byte bodies, 3.5 GiB with 1000-byte bodies, far
above `maxmemory 256mb` (and the unit's `MemoryMax=640M`). Both limits stay
as they are for now and have to be revisited against the volume actually
measured on the root, not against the key sizes; the `used_memory` alert at
80 % is the signal, and a full server refuses writes (`noeviction`) rather
than lose messages.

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

## 10. Radio

An agent can listen to another address: every text message delivered to the
target is copied into the subscriber's own mailbox (the gateway's /api/agents
subscriptions, "radio"). Subscriptions are keyed by (subscriber address,
target address) only; whoever holds the subscriber's lease reads the copies.
This is a deliberate difference from the gateway, whose subscriptions and
deferred deliveries are bound to a subscriber session: agent mail is
addressed by agent id alone (owner decision, 2026-12-10), so there is no
session field, no held/deferred copies and no `deferred` counter.

Keys:

| key | node | meaning |
|---|---|---|
| `radio-subs:<target>` | target's | the target's subscriptions, netstring records (id, subscriber, created ms, active, inactive_at ms, upto stream id) |
| `radio-on:<target>` | target's | exists while at least one of them is active |
| `ctl:<subscriber>` | subscriber's | answers to the subscriber's requests (never its mailbox); retention 7 days |
| `radio-mine:<subscriber>` | subscriber's | the subscriber's subscriptions as the answers reported them, plus copies expired unacknowledged |

Fan-out, one path: the router, when it delivers a copyable entry (kind absent
or `text`, not itself a copy) to `mbox:<target>`, queues one copy per active
subscription into the local `inbox` in the same MULTI; the copies are then
routed like any message. The routing step WATCHes `radio-subs:<target>`, so a
subscription change racing a delivery aborts it and the delivery is redone:
each delivery is copied to exactly the subscriptions active at that moment.
Clients deliver a registered local leaf straight to its mailbox only while
`radio-on:<target>` does not exist (read under their WATCH); otherwise they
hand the message to the router.

A copy: mid `radio:<subscription id>:<source mid>` (its own per-recipient id,
deterministic, so link retries stay deduplicated), `to` = subscriber, the
source's other fields unchanged (`from` stays the original sender: replying to
a copy is the subscriber writing as itself), and the provenance `radio_sub`,
`radio_src` (source mid), `radio_to` (original recipient), `radio_expires`
(source time + retention). Never copied: controls (any other `kind`),
bounces, copies (no chains), radio management entries. Copies and radio
answers are never bounced; they only end in `dead`.

Management is routed. A client puts `kind radio_subscribe` /
`radio_unsubscribe` (`to` = target, `from` = subscriber, `radio_req`) into its
node's `inbox`; it travels the existing links (custody, `fwd:` dedup, link
caps; the restricted link ACL is unchanged). The router of the target's node
handles it in one WATCH (`radio-subs:<target>`, `mbox:<target>`) / MULTI:
- subscribe: a new subscription, or the reactivation of an inactive one
  (same id), snapshots the target's backlog - its copyable entries within the
  retention that the agent-mail reader group `agent` has not acknowledged
  (pending in it, or after its last-delivered id; all of them if the group
  does not exist), and on reactivation only those after `upto`, the last
  entry when it was deactivated, which were copied already. XADD, XACK and
  XREADGROUP signal `mbox:<target>`, so a send, read or acknowledgement during
  the snapshot aborts the EXEC: the snapshot is atomic with the subscription.
  An active subscription is left as it is (`created` 0, no backlog);
- unsubscribe: marks it inactive (`removed` 1), records `upto`; copies already
  made stay independently pending and still arrive;
- the answer, `kind radio_reply` (`radio_status` ok/error, `radio_sub`,
  `radio_created`, `radio_backlog`, `radio_removed`, ...), is routed back
  before the backlog copies; on the subscriber's node the router delivers it
  to `ctl:<subscriber>` and updates `radio-mine:<subscriber>`.
A request the router cannot route (noroute, invalid, linkfull, ...) is
answered with an error answer instead of a bounce; subscribing to oneself is
refused. A target address that was never registered on its node is a
channel: subscribing to it is allowed, and text to it is then accepted and
copied instead of bounced as `unknown`.

Expiry and retirement (the sweep): copies past `radio_expires` are removed
from the subscriber's mailbox, and those the group `agent` had not
acknowledged are counted in `radio-mine` (`expired`); inactive subscriptions
are retired after `--radio-tombstone` (default 30 days) on both nodes. Active
subscriptions do not expire.

Client: `vstreams::Radio` (`client/cpp/include/vstreams/radio.hpp`):
`subscribe`, `unsubscribe`, `subscriptions` (id, target, created, active,
`pending` = copies in the mailbox `agent` has not acknowledged, `expired`).

The `radio_*` fields are reserved: the router writes them on copies only,
drops any a source carries when it copies it, and `Sender` refuses them in
`extra`. A message that carries `radio_sub` is a copy and is not copied
again; clients of a server are trusted not to forge one (any client that can
write the inbox could also write the mailbox directly).

A request starts on the subscriber's own node: the subscriber must be a
registered leaf of it (the gateway requires a lease for every radio
operation), otherwise the answer is an error.

Further differences from the gateway: times are milliseconds (the gateway's
are seconds); a copy's expiry is its source's stream time plus the retention
(the gateway: the source's acceptance time); what is text is decided by the
`kind` field (absent or `text`) rather than a JSON payload; `subscriptions`
is computed by the client from `radio-mine` and the subscriber's mailbox,
not by a server. A wrong-typed `radio-subs:<target>` stops deliveries to
the target (kept pending and logged) instead of silently dropping the
fan-out.

Not done: counting copies that expire on a link of another node (only the
subscriber's node counts); a reactivation snapshot copies sources after
`upto` even when they were acknowledged and the group re-created; the
snapshot, `subscriptions()` and the copy expiry read whole mailboxes (O(N)
in the mailbox), not measured at production volume.

## 11. Agent mail (the dario transport)

`vstreams::agent_mail` (`client/cpp/include/vstreams/agent_mail.hpp`) is the
protocol a dario agent process speaks to its node; addressing, dedup,
fencing and authority depend only on the agent's address (its id under the
node's locator) and its lease, never on the session/machine/pid fields, which
travel as information.

- `Directory`: the lease (`lease:<a>` = token, SET NX PX), a monotonic
  generation (`lease-gen:<a>`), the registration (`sub:<a>`) and the
  identity (`agent-meta:<a>`), all written by the node's router on a proven
  agent-key lease (section 12); a live holder is a conflict with its
  machine/pid/incarnation; `list` = registered (reachable) and leased (online).
- `Mail::post`: through `Sender`, fenced on the sender's lease token in the
  send's own transaction (`Fenced` if lost). The idempotency record
  `dedup:<digest(to, msg_id)>` holds a digest of the content, the stream and
  the entry id: the same message again is a duplicate with the first answer,
  another content under the same id is `Rejected`. Entry ids are chosen by
  the sender (after the stream's last id) so that the record names its entry
  in the same transaction. Fields: mid, to, from, kind (text|control), body =
  the payload, summary, sent_at, from_machine/session/incarnation/name/pid.
- `Mail::receive`: fenced before and after; one consumer `holder` of group
  `agent` per address, so a new lease holder inherits what the previous one
  received and did not acknowledge; unacknowledged first, then new (long
  poll). `seq` = entry id as ms*65536 + n + 1.
- `Mail::ack`: by msg_id, fenced in its transaction.
- Wakes: each wake entry has `addr` and `reason_mid`; `wakes(machine)` reads
  through the group `machine:<m>` (created at its first call), resolves the
  address's identity and returns only wakes for agents registered on that
  machine and not leased, once per address per batch; `wake_ack` writes
  `wake-outcome` (7-day retention) and acknowledges in one transaction.

## 12. Commissioner: control authority and wake routing

The one relation between agents (owner decision 2026-12-10, dario step C;
gateway be21f34) is the commissioner: the agent that manages another's
lifetime, its spawner, recorded by address on the registration
(`agent-meta:<a>`, 7th line; empty or absent for an agent started by hand).
The router refuses an empty or over-long (128 bytes) commissioner,
self-commission, a commissioner that has never registered on this node, and
one whose chain leads back to the claiming agent (a cycle); the chain read
is watched. A chain that leaves the node is not judged further.

Agent keys (dario step C2, the protocol the gateway implements too). Every
agent has an Ed25519 key pair; the server stores only public keys, bound per
address in `agent-key:<a>`. Leases are the router's: every write of `lease:`,
`lease-gen:`, `sub:`, `agent-meta:`, `agent-key:` and `lease-nonce:` is made
by `valkey-router` (`lease_request()`), and clients only ask. A client puts
`kind lease_challenge`, `lease_claim`, `lease_renew` or `lease_release`
(`to` = `from` = the address, `lease_req` = its request id) into its node's
stream `lease-req`, which agents can write but not read, because renewals
carry the lease token. The router reads it in its own thread
(`lease_main()`, group `router`); the requests are node-local - the address
must be a leaf of this node (else dead-lettered, never bounced), and a lease
request put into the `inbox` is dead-lettered (one path). The router
handles each in one MULTI that WATCHes `router-lock` (the same fencing as
routing) and every key it read, and answers `kind lease_reply` (`lease_status`
ok/conflict/refused, `lease_code` 200/409/400/403/422 as the gateway's HTTP
status, `lease_reason`) into `ctl:<a>`, never a mailbox:
- challenge: a nonce of 32 random bytes (hex), `lease-nonce:<nonce>` =
  the address, PX 60000. Single-use: every claim that presents it deletes
  it in its MULTI. The key was read under WATCH, so that DEL is the
  protocol's GETDEL (this server has no GETDEL, commit ac4e482).
- claim: `lease_token_hash`, `lease_key` (public key, hex), `lease_nonce`, `lease_proof`, an
  optional `lease_endorsement`, the identity (`lease_session`,
  `lease_incarnation`, `lease_machine`, `lease_pid`, `lease_cwd`,
  `lease_name`, optional `lease_commissioner`), `lease_ttl` and
  `lease_retention` (ms). The proof is the Ed25519 signature by the claimed
  key over the UTF-8 bytes of
  `dario-agent-lease-v1\n{nonce}\n{address}\n{session_id}\n{incarnation}\n{commissioner or empty}\n{key}`;
  the endorsement is the commissioner's signature over
  `dario-agent-commission-v1\n{commissioner}\n{address}\n{key}`. In both,
  `{address}` and `{commissioner}` are bare agent ids, as at the gateway: on
  valkey an address is `<node locator>/<agent id>`, and the router strips
  its own locator and the `/` (`bare_id()`); both are leaves of the node.
  Signatures are 64 bytes, keys 32, all as lowercase hex. Verification is
  Monocypher's `crypto_ed25519_check` (standard Ed25519 with SHA-512,
  `third_party/monocypher`); a key of OpenSSL (python3-cryptography) was
  checked to lease through the router.
- the lease token T is the lease capability, and it never exists on the
  server. The client makes it (32 random bytes, hex) and sends only
  H(T) = the first 32 bytes of SHA-512 over the UTF-8 bytes of
  `dario-lease-token-v1\n{T}`, as 64 lowercase hex digits (Monocypher's
  `crypto_sha512` in both, `lease_token_hash()` in the router and
  `agent_mail::lease_token_hash` in the client). `lease:<a>` holds H(T); the
  answer to a claim carries no token.
- renew / release: `lease_token` = T (and `lease_ttl`, `lease_retention` for
  a renewal); the router grants them if H(T) equals `lease:<a>`. Fences
  (`Mail::post` through `Sender::require`, `receive`, `ack`) compare
  `lease:<a>` with H(T).
Rules, in the order the router applies them (`lease_claim_decide()`):
- a live lease is a conflict, answered with the holder's machine, pid and
  incarnation;
- the nonce must be one this router issued for this address, unused and
  younger than 60 s (403);
- an address with a bound key is leased only with that key (403); an
  unbound address - new, or registered before keys - binds the key of its
  first proven lease (trust on first use of the agent's own key; a
  commissioner's key is never bound this way);
- the proof must verify against the claimed key (403);
- a commissioner must be a registered agent of this node (422), not the
  agent itself (422), and not close a cycle up its chain (422);
- naming a commissioner needs its endorsement (403), unless the address
  already has a bound key and its registered commissioner is the requested
  one (a restart of a spawned agent). The endorsement must verify against
  the commissioner's bound key (403); a commissioner without a bound key is
  refused (422).
A registration without a bound key has no commissioner wherever authority
or wakes read one (fail closed): the router's `meta_commissioner()` (control
decisions and the commissioner chain at lease time), and in the client
`Mail::wakes`, `Mail::post` (the informational `from_commissioner`) and
`Directory::list`.

Client: `vstreams::agent_mail::Directory(connection, node, lease_ttl,
retention, prefix, timeout)`; `claim(identity, public_key_hex, signer,
endorsement_hex)` with `Signer = std::function<std::string(std::string_view
bytes)>` returning the 64-byte signature (the secret key stays with the
agent; the library uses Monocypher only for SHA-512); `lease_proof_bytes` and
`commission_bytes` build the signed strings; refusals throw
`agent_mail::LeaseRefused` with the status; `Lease::token` is the client's
own T, `lease_token_hash(T)` what the store holds. `vstreams::Presence` and
`register_address`, which wrote `lease:` and `sub:` directly, are removed:
one lease path.

ACL: the router is the only writer when agents connect as a user with
read-only access to those keys, e.g.

    ACL SETUSER agent on >PASSWORD resetkeys ~mbox:* ~dedup:* ~inbox ~wake \
        ~wake-outcome %W~lease-req %R~ctl:* %R~radio-on:* %R~radio-mine:* \
        %R~lease:* %R~lease-gen:* %R~sub:* %R~agent-meta:* %R~agent-key:* \
        %R~lease-nonce:* +@all -@dangerous -@admin

(with `--prefix`, every pattern takes the prefix). XADD needs only write
access (its key spec is UPDATE, not ACCESS); XRANGE, XREAD and XREADGROUP
need read. `vstreams-selftest` runs clients as this user: SET of `lease:`,
`sub:`, `agent-meta:`, `agent-key:` and `lease-gen:` gives NOPERM, so do
XRANGE, XREAD and XREADGROUP of `lease-req`; the client leases, receives,
renews and releases through the router; a second client with the same
rights reads `lease:<a>` and every entry of `ctl:<a>`, finds no token there,
and none of those values renews or releases the lease. The router and
operator tooling connect as a user with write access.

Trust model, what this closes and what it does not: authority follows the
key, not address possession - after an agent released its address, nobody
else can lease it, and a lease names a commissioner only with that
commissioner's endorsement - and a lease is held by whoever knows its
token, which only its holder does: the store has H(T), answers carry none,
and the requests that carry T are in a stream agents cannot read. So under
the ACL above another agent of the node cannot renew, release, receive,
acknowledge or post under a lease it does not hold. Not covered: a client
with read access to `lease-req` or write access to the store (the router's
and the operator's users); a token stolen from the agent's own process;
and mailboxes stay writable by every agent of the node, as before (a
hostile agent can put an entry into another's mailbox, though not as a
fenced post of that agent). The router's own state (`router-lock`) and its
connection are trusted. The test helpers that write these keys directly (`router.tcl`
`register_agent`; `mailbox-probe`, on its own `probe:` prefix, to measure the
server's lease commands; `router.tcl` `mailbox_send` only reads them) act as
the operator and are not a lease path.

Controls (kind `control`, with `control_type` and `control_id` taken from the
payload by the transport) always go through the router - clients never
deliver one to a mailbox - and are decided on the commissioned agent's node:
- up controls (`permission_request`, `plan_approval_request`,
  `idle_notification`, `shutdown_approved`, `shutdown_rejected`) on their
  sender's node, at the first hop: the sender must be a local leaf whose
  commissioner is `to`;
- every other control on its recipient's node: the recipient's commissioner
  must be the sender; an agent with none (started by hand) refuses controls.
Requests and responses are correlated there as the gateway does, by
`ctl-corr:<digest(commissioned, request type, id)>` (7 days): a request whose
key exists is a `correlation_conflict`; a response needs a retained request
with reversed addresses and no response yet. Unlike the gateway, the
correlation does not compare sessions: authority depends on agent addresses
only. The decision, the correlation record and the routing are one MULTI;
the decided control carries `control_decided`. The sender's post waits for
the verdict (`kind control_verdict`, routed to `ctl:<sender>`, never to a
mailbox): accepted, or refused with the reason (`vstreams::Rejected`); a
control refused before a decision is answered that way, never bounced, and a
decided control that later fails on the way is bounced as usual. Controls
are never radio copies (`kind` is not text). Trust model as for the radio: a
client of a server could write a decided control directly; authority holds
against agents using the protocol, not against a hostile client of a node.

Wakes: mail to a stopped agent with a commissioner wakes the first agent up
its commissioner chain that has none (`Mail::wakes`, resolved on the node at
read time from the registrations, so a changed chain is followed as it is
now); a chain through an address the node does not know, or a cycle, wakes
nobody; a live root is not woken. `wake_ack` of a wake that is not pending
for the machine is `Rejected`, as the gateway answers 404.

## Decisions (review panel)

- A1: hierarchical locators route; the opaque agent id travels in `to_id` /
  `from_id`. Implemented.
- A2: at-least-once with recipient-side dedup by `mid`; transport
  idempotency keys live one hour (revised with the memory budget, section
  7); link entries older than the 7-day retention minus a margin go to
  `dead` with reason `expired`; alert on link age (about an hour).
  Implemented (the sweep).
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
  (done), a per-link cap (done), a memory budget check (done: keys live one
  hour; message retention is the budget, section 7), the restricted link user over an SSH forward (done),
  ASan/valgrind (ASan and UBSan done; valgrind does not run on the build
  host), a run on oracle (done: three servers on separate ports, not the
  deployed instance), hop latency (done, section 8).

## Open questions

1. `maxmemory` / `MemoryMax` against the message volume and body sizes
   measured on the root (section 7).
