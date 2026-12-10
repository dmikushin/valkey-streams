# vstreams - the C++ interface of valkey-streams

A small C++17 library on libvalkey (`include/vstreams/vstreams.hpp`, built as
the static library `vstreams` with `BUILD_CLIENT_CXX=ON`, the default except
in the static preset). Three headers:

- `connection.hpp` - `Connection` (one per thread), `call()` / `command()`
  with arguments as strings, string views or numbers, `Reply` (shared,
  navigable: `str()`, `integer()`, `[i]`, range-for), `pipeline()`, and
  `transaction()`: WATCH, read, decide, MULTI/EXEC, retried while a watched
  key changes. Errors are exceptions: `vstreams::Error` for the connection,
  `vstreams::ReplyError` for an error reply.
- `lease.hpp` - `Lease::acquire / renew / release` (SET NX PX, SET PX IFEQ,
  DELIFEQ), released by its destructor.
- `mailbox.hpp` - the mailbox protocol of
  `design-docs/hierarchical-routing.md`: `Sender::send` (idempotency key per
  recipient, local delivery or the router's inbox, wake entry for an
  unleased address; throws if the server could not store the message, and
  then removes its dedup key so the retry goes through), `Mailbox` (`join`,
  `receive` with long poll, `ack`, `unacknowledged` - entries deleted
  meanwhile come back as `gone`, to acknowledge - `reclaim` after a crash,
  the wake queue), `Presence` (what an agent holds while it serves an
  address: the lease and the registration, renewed in one transaction) and
  `register_address`.

- `radio.hpp` - `Radio`: subscribe to another address and get copies of
  its incoming text mail (`subscribe`, `unsubscribe`, `subscriptions`); needs
  the router on every node involved (design-docs/hierarchical-routing.md,
  section 10).

Lease, Mailbox, Sender, Presence and Radio keep a reference to their `Connection`,
which must outlive them.

The examples in `client/examples/cpp` go from simple to complete; each one
checks what it shows and exits non-zero otherwise
(`server/tests/integration/cpp-examples.tcl` runs them):

| example | shows |
|---|---|
| 01-hello | connect, commands, replies, nil, error replies |
| 02-stream | XADD, XRANGE, XTRIM: a stream as a log |
| 03-consumer-group | reading a mailbox through a group, ack, fan-out to two groups |
| 04-long-poll | waiting in the server for the next message |
| 05-lease | exclusive ownership: refusal, renewal, expiry, release by scope |
| 06-idempotent-send | retried sends stored once, per-recipient keys, wake queue, routed mail |
| 07-redelivery | a consumer dies before acking: it resumes after a restart (a deleted entry comes back as gone), or another consumer reclaims |
| 08-agent | an agent started on demand from the wake queue, answering requests while it holds its Presence |

`client/cpp/tests/vstreams-selftest.cpp` checks the edge cases the examples
do not show (a send that is not stored, protocol fields in `extra`, a failed
AUTH, `reclaim` through the whole pending list, deleted pending entries,
`receive(0)`, `Presence` losing its lease).

Run one against a server: `build/bin/vstreams-example-01-hello -p 6379`
(`-h host`, `-s unix-socket`, `-a password`, `--user name`).

Programs link `vstreams` together with `valkey::valkey` and
`valkey_common_client` (`VSTREAMS_LIBS` in `client/cpp/CMakeLists.txt`):
libvalkey is built against Valkey's common sds, as for valkey-cli, and that
sds has to come after libvalkey on the link line too.
