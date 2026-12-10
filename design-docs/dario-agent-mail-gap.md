# Dario agent-mail transport gap analysis

Status: implementation input for task #47, 2026-12-10. The required contract is `dario_agent::mail::Transport` at dario commit `f65f67ca`; existing behavior is from this repository through `abf52f4` and the owner panel decisions recorded in `design-docs/hierarchical-routing.md`.

## Existing guarantees to reuse

- **Durable acceptance:** `Sender::send` commits the dedup key and stream entry in one transaction. With the required server setting `appendonly yes` / `appendfsync always`, its successful EXEC is the durability point. Routing retains hop-by-hop custody.
- **Mailbox delivery and crash recovery:** `Mailbox` uses consumer groups, XACK and XAUTOCLAIM. A record remains pending until acked and can be reclaimed by a replacement consumer.
- **Routing, retention and bounded failure:** the router owns hierarchical routing, bounces (which are never bounced), 7-day `XTRIM MINID` of `mbox:*`, `dead` and `wake`, wake sweep, and per-link outbox/downlink caps. These must not be duplicated in a dario client.
- **Lease-only online presence:** `Presence` owns `lease:<address>` and refreshes `sub:<address>` in the same transaction. Registration GC is tied to lease renewal/retention.
- **Wake creation:** sends and the router sweep append to the per-node `wake` stream for registered, unleased mailboxes.
- **Transport retry dedup:** `Sender` has per-recipient one-hour dedup keys; links have per-recipient forwarding keys. Recipient dedup by `mid` remains required after that retry horizon.

## Contract gaps and placement

| Transport operation / guarantee | Existing | Gap | Implementation placement |
|---|---|---|---|
| `lease` | Exclusive expiring key and `Presence::claim` | No generation, holder metadata, takeover result, identity metadata, or stable lease handle after client reconstruction | **vstreams client protocol:** atomically claim a JSON identity/token record, allocate a monotonic generation, and register the address. Return the current holder on conflict. |
| `renew`, `release` | Token-fenced IFEQ / DELIFEQ | Dario needs `Gone` rather than a bool, and lease generation validation | **vstreams client protocol**, exposed as typed outcomes; do not alter server commands. |
| `post` durable + dedup | Transactional `Sender::send` | Existing duplicate key stores only `1`, so the same `mid` with different content is incorrectly accepted as Duplicate; one-hour key alone does not meet transport idempotency for a 7-day mailbox | **vstreams client protocol:** store a content digest in the dedup record, reject a differing body, and keep a 7-day recipient tombstone. Router/link retry keys stay one hour. |
| `receive` ordered/unacked | Consumer groups and stream order | No dario envelope/sender schema, lease generation fence, mapping from `mid` to positive `seq`, or automatic reclaim before new delivery | **vstreams agent-mail client:** encode canonical fields, validate them, XAUTOCLAIM pending entries before `>` reads, return stream sequence as `seq`, fence every read against the lease token/generation. |
| `ack` | XACK | API addresses mail by `msg_id`, while XACK needs stream ids | **vstreams agent-mail client:** retain/recover the `msg_id`→stream-id mapping from pending mailbox entries and atomically validate the lease before XACK. |
| subscriptions / fan-out | Consumer groups fan out a whole mailbox to independent groups | Dario subscription means copying text sent to another agent into the subscriber's own inbox with a per-recipient message id and provenance; consumer groups do not do that. No backlog, counters, unsubscribe tombstone or lease-tied GC | **server-side protocol executed transactionally by the vstreams client plus router support for remote sources:** subscription records tied to subscriber lease; post fan-out creates distinct copy ids and provenance; backlog copied once; GC/tombstones use 7-day retention. Control payloads are never fanned out. |
| `subscriptions` | None | Active/pending/deferred/expired accounting | **vstreams agent-mail client**, reading subscription records and mailbox/PEL state. |
| `list` reachable/online | `sub:*` registration and `lease:*` live key | No identity metadata and no single listing API; SCAN alone can race | **vstreams agent-mail client:** registration value carries public identity; scan registrations, pipeline lease reads, report `live` only for a matching unexpired lease, otherwise `stopped`. Reachable means retained registration. |
| `wakes` | Wake stream and sweep | Queue is per node, not explicitly per machine; entries lack session/cwd/reason ids; no claimant/outcome schema | **vstreams agent-mail client:** node endpoint is the machine-local wake scope; canonical wake fields come from registered identity and triggering message. Consumer group supplies claim/redelivery. |
| `wakeAck` | XACK available | No outcome/detail persistence | **vstreams agent-mail client:** atomically append a 7-day wake outcome record and XACK the wake. |
| typed faults | Exceptions, nil/bool results | No `Gone`, holder-bearing `Conflict`, `Retryable`, `Rejected`, `Protocol`, `Cancelled` mapping | **dario `ValkeyTransport`:** translate vstreams typed agent-mail results/exceptions. Connection loss → `Unreachable`; fenced lease → `Gone`; live holder → `Conflict`; capacity/OOM with an explicit retry delay → `Retryable`; validation → `Rejected`; malformed stored records → `Protocol`; cancellation of bounded polling → `Cancelled`. |

## Addressing/configuration boundary

Dario exposes and accepts only opaque agent ids. Hierarchical locators are a vstreams routing detail. The endpoint configuration must therefore identify both the Valkey connection and the local node locator; `ValkeyTransport` derives the internal locator `<node>/<agent-id>` and strips/verifies that prefix at its boundary. No runtime transport flag or second policy path is introduced.

## Non-goals

The dario worker policy (lease cadence, outbox, transcript-fsync-before-ack, wake execution) and default gateway selection are not changed. Existing router custody, sweeps, bounces, link caps and retention are reused rather than reimplemented.
