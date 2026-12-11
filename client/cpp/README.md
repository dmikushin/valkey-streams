# vstreams - the C++ interface of valkey-streams

A small C++17 library on libvalkey (`include/vstreams/vstreams.hpp`, built as
the static library `vstreams` with `BUILD_CLIENT_CXX=ON`, the default except
in the static preset). The headers:

- `connection.hpp` - `Connection` (one per thread), `call()` / `command()`
  with arguments as strings, string views or numbers, `Reply` (shared,
  navigable: `str()`, `integer()`, `[i]`, range-for), `pipeline()`, and
  `transaction()`: WATCH, read, decide, MULTI/EXEC, retried while a watched
  key changes. Errors are exceptions: `vstreams::Error` for the connection,
  `vstreams::ReplyError` for an error reply.
- `lease.hpp` - `Lease::acquire / renew / release` (SET NX PX, SET PX IFEQ,
  DELIFEQ), released by its destructor.
- `mailbox.hpp` - the mailbox protocol of
  `design-docs/hierarchical-routing.md`: `Sender::send` (a request of the
  leased sender into req:<from>, which the router carries out: idempotent per
  sender, recipient and mid, local delivery or routing, wake entry for an
  unleased address; a refusal throws, and nothing was stored), `Mailbox` (`join`,
  `receive` with long poll, `ack`, `unacknowledged` - entries deleted
  meanwhile come back as `gone`, to acknowledge - `reclaim` after a crash,
  the wake queue).
- `agent_mail.hpp` - the dario transport: `Directory` (agent-key leases,
  every write made by the node's router: `claim` with the agent's public key
  and a signer, `renew` / `release` by the router's token, `list`), `Mail`
  (post, receive, ack, wakes); design-docs/hierarchical-routing.md sections
  11 and 12. The library never signs (the agent's signer does) and uses
  Monocypher only for the SHA-512 of the lease token hash; the tests and
  examples sign with Monocypher (`tests/agent-key.hpp`).

- `radio.hpp` - `Radio`: subscribe to another address and get copies of
  its incoming text mail (`subscribe`, `unsubscribe`, `subscriptions`); needs
  the router on every node involved (design-docs/hierarchical-routing.md,
  section 10).

Lease, Mailbox, Sender, Radio, Directory and Mail keep a reference to their `Connection`,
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
| 08-agent | an agent started on demand from the wake queue, answering requests while it holds its lease (through the router) |

`client/cpp/tests/vstreams-selftest.cpp` checks the edge cases the examples
do not show (a send that is not stored, protocol fields in `extra`, a failed
AUTH, `reclaim` through the whole pending list, deleted pending entries,
`receive(0)`) and the agent-key leases (run with a router by
`cpp-examples.tcl`, which also runs the router of the examples 06 and 08).

Run one against a server: `build/bin/vstreams-example-01-hello -p 6379`
(`-h host`, `-s unix-socket`, `-a password`, `--user name`).

Programs link `vstreams` together with `valkey::valkey` and
`valkey_common_client` (`VSTREAMS_LIBS` in `client/cpp/CMakeLists.txt`):
libvalkey is built against Valkey's common sds, as for valkey-cli, and that
sds has to come after libvalkey on the link line too.
