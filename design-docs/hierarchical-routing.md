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
| `lease:<addr>` | string | the live lease of `<addr>`: SHA-256 of its token, written by the router (section 12) |
| `mbox:<addr>` | stream | the mailbox of a local leaf, one consumer group per reader |
| `wake:<machine>` | stream | agents of `<machine>` to start: mail arrived for a local address nobody leases, and this is the agent the router decided to wake (`addr`, `for`, `reason_mid`); written by the router, read by that machine's waker (group `waker`) |
| `wake-outcome:<machine>` | stream | outcomes of `<machine>`'s wakes, written by its waker, and of the wake notices answered by its agents, written by the router (`kind notice_outcome`, or its legacy field shape) (7 days) |
| `wake-notice:<R>,<C>` | string | the hold of a wake notice to the live root agent `<R>` of a session for its stopped agent `<C>`: the wake id, PX 60 s, deleted by nobody (a comma is in no locator) |
| `wake-id:<id>` | string | a wake notice handed out: `<R>\n<C>`, PX 60 s; what its ack is checked against |
| `inbox` | stream | messages this server has to route: posts of its agents for non-local addresses (through the router), forwarded by its upstream or children, bounces; consumed by the router (group `router`) |
| `outbox` | stream | the link up: messages for the upstream, consumed by this server's router |
| `down:<child>` | stream | the link down: messages for the child server `<child>`, consumed by the child's router |
| `child:<child>` | string | `<child>` is a registered child server of this server |
| `dead` | stream | messages this server refused, with `reason` and `at` |
| `dedup:<digest>` | string | idempotency record of a post of an agent of this server, by (from, to, mid), written by the router, PX 1 hour |
| `fwd:<digest>` | string | idempotency key of a forwarded copy accepted into this server's `inbox`, PX 1 hour (`--dedup-ttl`) |
| `router-lock` | string | lease held by the single router of this server |
| `agent-key:<addr>` | string | the Ed25519 public key bound to `<addr>`, 64 lowercase hex digits (section 12) |
| `agent-reserved-by:<addr>` | string | the commissioner that reserved `<addr>` for its bound key (section 12) |
| `lease-nonces:<addr>` | string | the live challenges of `<addr>`, at most 4, each 60 s (section 12) |
| `lease-req:<addr>` | stream | claims (challenge, claim) for `<addr>` through the shared claim user, consumed by the router and deleted when empty, at most 16 entries; claimants may write it, not read it (section 12) |
| `lease-req` | stream | hints of claims (`to` = the address), consumed by the router (section 12) |
| `ctl-claim:<random>` | stream | the answer to one claim request, PX 60 s (section 12) |
| `req:<addr>` | stream | every request of the leased agent `<addr>` (posts, radio, renew, release, challenge, reserve); only its own ACL user writes it (section 12) |
| `node-id` | string | the node's stable identity (32 hex digits, made once): the server_id of challenges and reservations |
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
  registered local leaf `XADD mbox:<to>` (plus `XADD wake:<machine>` if unleased), else
  `XADD inbox`; `EXEC` (nil: retry). The `EXEC` reply is the client's
  acknowledgement: the message is fsynced on its first server. There is no
  end-to-end receipt; failures come back as bounces (A6).
- Routing (router, `inbox`): one `MULTI` moves the entry into `mbox:<to>`
  (+ `wake:<machine>`), `down:<child>` or `outbox` (the latter two with this router's id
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
  group has read, or pending entries, or no group at all, resolved and held
  as a mail's wake (section 12): a notice to the live root of its session
  (`reason_msg_id` empty) once its 60 s hold has run out, else `XADD
  wake:<machine> * addr <agent to start> for <addr> reason sweep`: the wake
  decided at routing time is repeated until someone takes the lease
  (decision A6), and a router restart loses none (the holds and the mail are
  in the store);
- trims `mbox:*`, `dead`, `wake:*` and `wake-outcome:*` to `--retention` (default 7 days,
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
again; agents cannot forge one: their posts are requests whose radio_*
fields the router drops, and only the router writes the inbox and the
mailboxes (section 12).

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
- `Mail::post`: through `Sender`, a request into `req:<sender>` that the
  router carries out (`post_request()`): fenced on the sender's live lease
  (`Fenced` if lost); the idempotency record `dedup:<digest(from, to,
  msg_id)>` holds a digest of the content, the stream and the entry id: the
  same message again is a duplicate with the first answer, another content
  under the same id is `Rejected`. The router chooses the entry id (after the
  stream's last id) so that the record names its entry in the same
  transaction, delivers a registered local leaf without listeners itself
  (with a wake when unleased) and hands everything else (controls too) to
  routing, and answers `post_reply` in `ctl:<sender>`. Fields: mid, to, kind
  (text|control), body = the payload, summary, sent_at, control_type,
  control_id, to_id from the client; from, from_id (the bare id) and
  from_machine/session/incarnation/name/pid/commissioner from the
  registration, set by the router; any other field is dropped.
- `Mail::receive`: fenced before and after; one consumer `holder` of group
  `agent` per address, so a new lease holder inherits what the previous one
  received and did not acknowledge; unacknowledged first, then new (long
  poll). `seq` = entry id as ms*65536 + n + 1; an id beyond what 64 bits encode (ms above 2^48 - 2) is refused, not wrapped.
- `Mail::ack`: by msg_id, fenced in its transaction.
- Wake notices (section 12): `receive` returns them next to the records
  (`Received{records, notices}`, `WakeNotice{wake_id, agent_id,
  reason_msg_id}`), read from `ctl:<a>` with XREAD by a cursor of the `Mail`
  object: never through the mailbox's group, and without touching the
  answers in `ctl:` (every answer wait reads `ctl:` by its own cursor and
  matches its request id, so neither consumes the other). A `Mail` starts
  its cursor 60 s before the last entry of `ctl:` (the router's clock): a new
  process sees again the notices it can still answer. The wait ends at the
  first mail or notice: one `XREAD BLOCK` over `mbox:<a>` and `ctl:<a>`
  (after a non-blocking group read; the mailbox's last id is taken before
  it, so nothing slips between). `wake_notice_ack(lease, wake_id, started,
  detail)` asks the router (`wake_ack`, answered `wake_reply`);
  `WakeAckRefused` carries 403, 404, 422 or 400.
- Wakes: the router writes each wake into `wake:<machine>` of the agent it
  means to start (`addr`), with the recipient (`for`) and `reason_mid`;
  `wakes(machine)` reads that stream through the group `waker` (created at
  its first call, from the start of the stream) and returns the wakes whose
  agent is still registered on that machine and not leased, once per address
  per batch; `wake_ack` writes `wake-outcome:<machine>` (7-day retention) and
  acknowledges in one transaction.

## 12. Commissioner: control authority and wake routing

The one relation between agents (owner decision 2026-12-10, dario step C;
gateway be21f34) is the commissioner: the agent that manages another's
lifetime, its spawner, recorded by address on the registration
(`agent-meta:<a>`, 7th line; empty or absent for an agent started by hand).
A commissioner is recorded only by a reservation (below): the router
refuses self-commission and a reservation whose chain leads back to the
reserved agent (a cycle); the chain read is watched. A chain that leaves the
node is not judged further.

Agent keys (dario step C2, and its review of 2026-12-10; the protocol the
gateway implements too, contract free-code `contracts/agent-mail-v2.json`
at 2246c7d3, copied to `design-docs/contracts/`). Every agent has an Ed25519 key pair;
the server stores only public keys, bound per address in `agent-key:<a>`.
The router is the only writer of `lease:`, `lease-gen:`, `sub:`,
`agent-meta:`, `agent-key:`, `agent-reserved-by:`, `lease-nonces:`, of every
mailbox, the inbox, the dedup records and the wake stream: agents only ask,
and the router knows who asks.

Who asks. A leased agent connects as its own ACL user,
`vs-agent:<hex of the key prefix>:<hex of the address>` (hex: user names
cannot contain spaces, and no operator user starts with `vs-agent:`). Its
password is the lease token T, which only the agent knows: the client makes
T (32 random bytes, hex) and sends SHA-256(T) with its claim; the router
stores that in `lease:<a>` and sets the user with `#<SHA-256(T)>` (Valkey's
ACL password hash). On every successful claim the router deletes the user
and makes it anew (ACL DELUSER closes every connection of a previous
holder) and empties `req:<a>`; on release it deletes the user after the
answer (closing the agent's connections, the releasing one too); every
500 ms, whatever `--sweep-interval` is, the request thread deletes (ACL
DELUSER, which closes their connections; a reset would leave them
authenticated) the users whose lease expired, so an expired token reads
nothing and authenticates nobody within a second (re-review of 6f89634: up
to the 60 s sweep before). ACL state is not in the AOF: the
router's request thread makes every leased agent's user again from
`lease:<a>` whenever it (re)connects - at its start and after the server
restarted - and once per sweep period. The agent's every request goes into
`req:<a>`, which only that user can write, so the router takes the
requester from the stream's name, never from a field:
- posts (kind text or control): see `Mail::post` in section 11; from,
  from_id and the identity fields are the router's, anything else a client
  writes (path, hops, control_decided, radio_*, from_*, ...) is dropped;
- radio requests (`radio_subscribe`, `radio_unsubscribe`): put into the
  inbox with from = the requester, then handled as in section 10;
- `lease_renew`, `lease_release`, `lease_challenge`, `lease_reserve`;
- `directory_list`; `wake_ack`, the answer to a wake notice (below);
- any other kind is refused.
Answers go to `ctl:<a>` (`post_reply`, `lease_reply`, `radio_reply`,
`control_verdict`, `list_reply`, `wake_reply`; and the router's wake
notices `wake_request`), which the agent can read and nobody else can. Every
request is fenced on `router-lock` and, but for a challenge, needs the
agent's live lease.

Claims. A claimant has no lease yet: it connects as the node's shared
claim user, puts `lease_challenge` and `lease_claim` (`lease_req` = its
id, `lease_answer` = 32 random bytes hex) into the address's own stream
`lease-req:<address>` (the address is the stream's), then a hint (`to` =
the address) into `lease-req`; it can write both, read neither, and reads
the answer in
`ctl-claim:<lease_answer>`, a stream made for that one answer, PX 60 s. The
answer names are not secret and need not be: any agent can SCAN them, and
they carry no secret (a nonce, a status, a generation), only the claim user
may read them, and only the router writes them.
- the router answers at most 200 claim requests a second (a token bucket in
  its request thread): an answer stream lives 60 s, so at most 12000 exist
  (about 2.5 MB), and a flood of claims waits instead of growing the store;
  an aborted request is retried after a pause doubling up to 100 ms, not in
  a spin;
- the router reads the hints, and every claim stream it learnt of, with its
  group `router`; a claim stream is trimmed to 16 entries when found and
  deleted once drained. A hint can be lost - XADD's own MAXLEN/MINID option
  trims the stream it appends to, and an ACL cannot forbid an option - so
  the router also walks the keyspace with `SCAN MATCH lease-req:*` (COUNT
  100 per round of its request loop) and finds every claim stream by
  itself; a claim whose hint was trimmed is answered all the same, later by
  at most one walk over the keyspace. A claimant's MAXLEN on a claim stream
  hurts only that address (re-review of 6f89634: one `XADD lease-req MAXLEN
  0` dropped every claim of the node). A claim stream of something that is
  no leaf of this node (or with a NUL in its name) is deleted.
- challenge: a nonce of 32 random bytes (hex), kept in `lease-nonces:<a>`
  for 60 s, at most 4 live per address: a fifth evicts the oldest. Either
  rule lets a continuous flood of challenges for one address lock that
  address out (evicting: the victim's nonce is gone before its claim;
  refusing: the victim gets no nonce); eviction was kept, as at the
  gateway, because it bounds memory the same way; the answer carries the nonce and `lease_server_id`, the
  node's `node-id` (32 hex digits, made at the first start, kept by the
  AOF). A nonce is consumed by the claim or reservation that succeeds with
  it; a failed one leaves it.
- claim: `lease_token_hash` (SHA-256(T), hex), `lease_key` (public key),
  `lease_nonce`, `lease_proof`, the identity (`lease_session`,
  `lease_incarnation`, `lease_machine`, `lease_pid`, `lease_cwd`,
  `lease_name`, optional `lease_commissioner`), `lease_ttl` and
  `lease_retention` (ms). The proof is the Ed25519 signature by the claimed
  key over the UTF-8 bytes of
  `dario-agent-lease-v1\n{nonce}\n{address}\n{session_id}\n{incarnation}\n{commissioner or empty}\n{key}`.
- reservation (through the commissioner's own `req:<commissioner>`, after a
  challenge for its own address there): `to` = the child's address,
  `lease_key` = the child's key, `lease_nonce`, `lease_signature` = the
  commissioner's signature over
  `dario-agent-reserve-v1\n{server_id}\n{nonce}\n{commissioner}\n{address}\n{key}`;
  the answer carries `lease_address` and `lease_commissioner`.
In both texts `{address}` and `{commissioner}` are bare agent ids, as at the
gateway: on valkey an address is `<node locator>/<agent id>`, and the router
strips its own locator and the `/` (`bare_id()`); both are leaves of the
node. Signatures are 64 bytes, keys 32, all as lowercase hex; verification
is Monocypher's `crypto_ed25519_check` (`third_party/monocypher`), and a key
of small order (libsodium 1.0.18's list, `client/router/ed25519-small-order.h`)
is never bound: the all-zero key with the all-zero signature verifies every
message; nor is a 32-byte string that is no point of the curve
(`ed25519_key_usable()`: Monocypher's `crypto_eddsa_check_equation` decodes
the key first, and with R the identity and S = h = 0 the equation holds for
every point). The router refuses to start if any `agent-key:` in the store is
malformed or of small order, naming it. `vstreams-selftest` checks the
contract's `reserve_vector` byte for byte, and a key of OpenSSL
(python3-cryptography) was checked to lease through the router.

Rules (`lease_claim_decide()`, `lease_request()`), with the gateway's
status codes:
- claim: the nonce must be one the router issued for this address, unused
  and younger than 60 s (401); an address with a bound key is leased only
  with that key (403); the proof must verify (401; a key of small order:
  401); an address neither bound nor reserved (an agent started by hand, or
  registered before keys) binds the key of its first proven lease (trust on
  first use of the agent's own key); the lease's commissioner must be the
  recorded one - the reservation's, or the one the address was bound under -
  named exactly: it is inside the signed proof, the agent's consent, and
  naming none is no consent (403; else a reservation of a fresh root
  agent's address for its public key would adopt it); naming one for an
  address nobody reserved: 422 if that commissioner is unregistered or
  keyless, else 403;
- then a live lease is a conflict (409), answered with the holder's machine,
  pid and incarnation - so a claim with another key or a bad proof is
  refused above (403/401) before any live holder is named. A claim that
  repeats the live registration's session and incarnation is a retry of a
  lease whose reply was lost: it recovers the lease with the caller's fresh
  token and the same generation (as the gateway's registration retry);
- every successful claim and renewal writes `agent-seen:<a>` (Unix seconds),
  the age at which the sweep archives stale keyless registrations;
- reservation, in the order agreed with the gateway: the commissioner holds
  its live lease (409, as the gateway's `Conflict`), then has a bound key
  (422), the signature verifies (401), the nonce was issued for
  the commissioner's address (401, consumed on success), the request came
  through the commissioner's own `req:` (by construction), no cycle (422),
  self (422), at most 16 reservations of the commissioner waiting for their
  first lease (`reservations:<commissioner>`, pruned of the claimed; 403
  beyond: a leased agent cannot buy up the node's names), and the address
  has no lease history at all - no `lease:`,
  `lease-gen:`, `sub:`, `agent-meta:`, `agent-key:` or reservation, keyed or
  not, else 403 (its agent would be locked out) - unless it is this same
  reservation again (200, before and after the child's first lease; it
  changes nothing, not even the expiry). A reservation waits for its
  child's first lease at most `--reservation-ttl` (default 24 h, the
  contract's): `agent-key:` and `agent-reserved-by:` are written with that
  expiry, so an unclaimed reservation counts as absent afterwards - the
  address is free again and the commissioner may reserve again, and it no
  longer counts under the cap. The child's first lease consumes it: the
  key and the commissioner become the address's own record and no longer
  expire. Signature before nonce: the claim and the reservation verify the
  proof first, and remove the nonce only in the transaction of their
  success. A reserved address can be leased by the reserved
  key only, naming the reserving commissioner - nobody can squat a child's
  address before its first lease (review finding 7) - and needs no
  endorsement: there is none any more. A never-used address reserved by
  someone else stays unusable for an agent started by hand (it would have
  to name the reserver); the gateway has the same rule;
- renew and release: the requester's live lease (403 if gone).
A registration without a bound key has no commissioner wherever authority
or wakes read one (fail closed): the router's `meta_commissioner()` (control
decisions and the chains at reservation), and in the client `Mail::wakes`
and `Directory::list`.

Client: `vstreams::agent_mail::Directory(claims, node, lease_ttl,
retention, prefix, timeout)`; `claim(identity, public_key_hex, signer)` with
`Signer = std::function<std::string(std::string_view bytes)>` returning the
64-byte signature (the secret key stays with the agent; the library signs
nothing and uses Valkey's sha256.c for the token hash); `agent_options(base,
lease)` is how the agent connects afterwards; `renew(agent, lease)`,
`release(agent, lease)` (closes `agent`), `reserve(agent, commissioner_lease,
address, child_key_hex, commissioner_signer)` and `list(reader)` take the
agent's connection; `lease_proof_bytes` and `reserve_bytes` build the signed
texts; refusals throw `agent_mail::LeaseRefused` with the status.
`vstreams::Sender(connection, server, from, prefix, timeout)` posts through
`req:<from>`; `Radio` asks through `req:<address>`.

ACL (with `--prefix`, every key pattern takes the prefix):
- each leased agent, made by the router (`append_agent_user()`), exactly:

      ACL SETUSER vs-agent:<hex P>:<hex A> reset on #<SHA-256(T)>
          -@all +auth +hello +ping +multi +exec +discard +unwatch
          "(~<P>mbox:<A> +xreadgroup +xack +xpending +xautoclaim +xinfo|groups
            +xinfo|stream +xrange +xlen +xgroup|create)"
          "(%W~<P>req:<A> +xadd)"
          "(%R~<P>ctl:<A> %R~<P>radio-mine:<A> %R~<P>lease:<A> +get +exists
            +watch +xread +xrange +xrevrange +xlen)"

  (each parenthesised selector one argument; glob characters of the
  address escaped; an address with a space, parenthesis, quote or backslash
  is refused at claim and reservation, 400): its mailbox for receive and
  ack (group `agent`) but no XADD - only the router writes mailboxes (the
  re-review of 6f89634: an agent wrote entries, and ids in the future, into
  its own mailbox) - its requests (XADD only), its answers, its radio mirror
  and its own lease (the fence). A command runs if one selector allows it on
  its keys. No DEL, XDEL, XTRIM, XSETID, XGROUP
  DESTROY/SETID/DELCONSUMER, SET or ACL, on anything; no SCAN, which no key
  pattern restricts (it listed every key name of the node, re-review of
  6f89634): `Directory::list` is a request (`directory_list` on `req:<a>`,
  answered `list_reply` in `ctl:<a>` with every registration as netstring
  records of address, agent-meta, keyed, online; `list_request()`).
- the node's shared claim user, provisioned by the operator:

      ACL SETUSER vs-claim on >PASSWORD resetkeys %W~lease-req
          %W~lease-req:* %R~ctl-claim:* -@all +xadd +xread +ping +hello +auth

  It cannot read, trim (XTRIM), delete (XDEL), acknowledge or regroup
  `lease-req` or a claim stream, read nonces, SCAN or KEYS (all checked by
  `vstreams-selftest`).
- one waker per machine (the supervisor that starts agents), provisioned by
  the operator:

      ACL SETUSER vs-waker-<machine> on >PASSWORD resetkeys ~wake:<machine>
          %W~wake-outcome:<machine> %R~agent-meta:* %R~agent-key:* %R~lease:*
          -@all +auth +hello +ping +get +exists +multi +exec +xadd +xrange
          +xreadgroup +xack +xpending +xautoclaim +xgroup|create

  (glob characters of the machine name escaped). Each machine has its own
  streams, because a consumer group's name is no key and an ACL cannot
  restrict it (re-review of 6f89634: a waker of one machine acknowledged,
  read and forged another's wakes on the shared `wake` stream). A waker
  reaches only its own machine's wakes; agents reach none.
- the router and the operator's tooling: a user with full access.
Provisioning: ACL state is not in the AOF, so the operator users come from
the server's `aclfile`. The deployment (`server/deploy/local`) writes
`~/.config/valkey-streams/users.acl` with `default`, `vs-claim` and
`vs-waker-<hostname>` (rules as above) from passwords it makes once
(`admin.pass`, `claim.pass`, `waker.pass`, readable by the group
`valkey-streams`, which claimants and the supervisor need for the socket
anyway); with an aclfile `requirepass` would be ignored, so there is none.
The router refuses to start, naming the user, if one named by
`--claim-user` or `--waker-user` is missing. Agent users are never in the
aclfile: the router makes them from the leases at every start; the file and
its directory are root's and the unit has `ProtectSystem=strict`, so ACL
SAVE cannot write them there (ACL SAVE writes a temporary file and renames
it into the directory). Had an older file kept one, it would be gone 0.5 s
after the router starts (no lease) or made anew (a lease).
`vstreams-selftest` runs as these users: the agent cannot read, join,
acknowledge, delete or trim another's mailbox (nor delete or trim its
own), write the inbox, any answer stream, another's `req:`, `wake:*`,
`wake-outcome:*`, `dedup:`, `lease-req`; a waker of one machine can neither
read, acknowledge, forge nor answer another machine's wakes; a forged `from`, `from_*`, `path`,
`radio_*` or `control_decided` is dropped; a radio request subscribes the
requester; dedup is per sender; another agent cannot renew or release; the
claim user is limited as above; a lost agent user is made again when the
router reconnects.

Trust model: authority follows the key - a lease needs the address's bound
(or reserved) key, a child's address is bound by its commissioner's
reservation, and every act of a leased agent is its own user's - against
agents and claimants under the ACL above. Not covered: the router's and the
operator's users (full access), a waker against its own machine, a key
or token stolen from the agent's own process, and the lockout of one
address by a continuous flood of its challenges or claims (above). The router's state (`router-lock`, `node-id`)
and its connection are trusted. Test helpers that write registrations
directly (`router.tcl` `register_agent`, `mailbox_send`; `mailbox-probe` on
its own `probe:` prefix) act as the operator.

Measured (one node, appendfsync always, 300 messages each, three rounds,
host load 16-20): local delivery as the client did it before (MULTI of the
dedup record and the XADD into the mailbox) p50 3.7-4.2 ms, p95 8.4-10.4
ms; through the router's inbox p50 4.8-5.4 ms; as a request through
`req:<a>` now p50 4.7-6.0 ms, p95 8.5-10.6 ms
(`server/utils/measure-hop-latency.py`, now posting through `req:FROM`).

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
are never radio copies (`kind` is not text). Agents cannot write
the inbox or a mailbox (their posts are requests the router carries out,
with the requester as `from` and `control_decided` dropped), so authority
holds against every agent of a node under the ACL of the agent keys above;
only the router and the operator, trusted, could write a decided control.

Wakes: an agent runs in the process of its session, whatever agent of that
session spawned it, so mail to a stopped agent goes to the session and names
the agent. `Wakes::resolve()` (by the router when the mail arrives - at a post
and at routing - and at every sweep, from the registrations as they are then)
finds the session through the commissioner chain, at most 64 steps: its root R
is the first agent without a commissioner. If R holds its lease (`lease:<R>`
exists), it gets a notice in its own `ctl:<R>`, which only R's user reads:

    XADD ctl:<R> * kind wake_request wake_id <32 hex> agent_id <C> reason_msg_id <mid>

C is the recipient itself, at any depth. The agents between R and C, live or
stopped, are not asked, told or started: none of them handles another's mail.
(Until 2026-12-25 the nearest live ancestor was told of its own stopped child
on the way, 34ba96a, and mail to a grandchild had to pass through it. A client
from then on understands only this form: update the router first, a client
from before starts the named agent as well.) A notice is not mail: no mailbox,
no radio copy, no sender. It is
held 60 s from when it is written (`wake-notice:<R>,<C>` = the id and
`wake-id:<id>` = `R\nC`, PX 60000, in the MULTI of the delivery): while
held, further mail for C adds none; nobody deletes the hold, an
ack included - "started" comes before C leases, and clearing the hold then
would start C twice. After it the next mail, or the sweep while unread mail
waits, notices again. A notice whose R lost its lease is not moved: the
next mail resolves anew. With R not live, R is woken in `wake:<machine of the
root>` as before; a chain through an address the node does not know, or a
cycle, wakes nobody. The registration has no "wakeable" flag (the gateway's
has one): every stopped agent is woken.

R answers through `req:<R>`: `kind wake_ack wake_req <id> wake_id <id>
outcome started|failed detail <text>`. The router checks at that time: an
outcome other than started or failed is 422, R's lease gone is 403, an
unknown or expired (60 s) id is 404, a notice issued to another agent is
403. The 403 codes keep the legacy notice wire (400/403/404/422): a client
transport maps the lease-gone 403 to `Gone` (the gateway answers 410 for the
same condition; the transport's contract calls a superseded or expired lease
Gone), while the 403 of a notice issued to another agent stays `Rejected`;
then, in one transaction, `XADD wake-outcome:<R's machine (agent-meta
line 3)> * kind notice_outcome wake <id> outcome <o> detail <d> addr <R>
for <C>` (every field the router's) and the answer `kind wake_reply wake_req
<id> wake_status ok|refused [wake_code <status> wake_reason <why>]` in
`ctl:<R>`. Notice outcomes share the stream with machine wake outcomes:
the machine outcome consumer recognizes `kind notice_outcome` (and the
legacy shape without `kind`, which the C router wrote) by their fields and
notice vocabulary, XACKs them for its own group only, and never XDELs or
validates them as machine outcomes. An agent's
user reads `mbox:<A>` also in the selector of `ctl:<A>`, so that one
XREAD BLOCK waits for both. `wake_ack` of a machine wake that is not
pending for the machine is `Rejected`, as the gateway answers 404.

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
