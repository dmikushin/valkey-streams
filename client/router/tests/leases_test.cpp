#include <gtest/gtest.h>

#include "leases.hpp"

extern "C" int mock_valkeyAppendCommand(valkeyContext *, const char *, ...);
extern "C" int mock_valkeyAppendCommandArgv(valkeyContext *, int, const char **,
                                            const size_t *);
extern "C" void *mock_valkeyCommandArgv(valkeyContext *, int, const char **,
                                        const size_t *);
extern "C" int mock_valkeyGetReply(valkeyContext *, void **);
extern "C" void mock_freeReplyObject(void *);

#define valkeyAppendCommand mock_valkeyAppendCommand
#define valkeyAppendCommandArgv mock_valkeyAppendCommandArgv
#define valkeyCommandArgv mock_valkeyCommandArgv
#define valkeyGetReply mock_valkeyGetReply
#define freeReplyObject mock_freeReplyObject
#include "../leases.cpp"
#include "../stream.cpp"
#undef freeReplyObject
#undef valkeyGetReply
#undef valkeyCommandArgv
#undef valkeyAppendCommandArgv
#undef valkeyAppendCommand

#include "agent_requests.hpp"
#include "crypto.hpp"
#include "routing.hpp"
#include "stream.hpp"
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <functional>
#include <iostream>
#include <map>
#include <string>
#include <valkey/valkey.h>
#include <vector>

using namespace vstreams::router;

// ---------- scripted valkey ----------
static std::deque<valkeyContext> contexts; // storage only; never dereferenced
static std::function<valkeyReply *(const std::vector<std::string> &)> handler;
static std::deque<valkeyReply *> pending;
static std::vector<std::string> loglines;
static valkeyReply *next_exec_reply = nullptr;
static bool runtime_stopping = false;
static valkeyContext scripted_context{};
static int connect_count = 0;
static bool print_unwatch = false;

static valkeyReply *r_str(const std::string &s) {
  auto *r = new valkeyReply{};
  r->type = VALKEY_REPLY_STRING;
  r->str = strdup(s.c_str());
  r->len = s.size();
  return r;
}
static valkeyReply *r_nil() {
  auto *r = new valkeyReply{};
  r->type = VALKEY_REPLY_NIL;
  return r;
}
static valkeyReply *r_ok() { return r_str("OK"); }
static valkeyReply *r_array(std::vector<valkeyReply *> elements) {
  auto *reply = new valkeyReply{};
  reply->type = VALKEY_REPLY_ARRAY;
  reply->elements = elements.size();
  reply->element = static_cast<valkeyReply **>(
      std::calloc(elements.size(), sizeof(valkeyReply *)));
  std::copy(elements.begin(), elements.end(), reply->element);
  return reply;
}
static valkeyReply *r_int(long long n) {
  auto *r = new valkeyReply{};
  r->type = VALKEY_REPLY_INTEGER;
  r->integer = n;
  return r;
}
static valkeyReply *r_err(const std::string &s) {
  auto *r = r_str(s);
  r->type = VALKEY_REPLY_ERROR;
  return r;
}
extern "C" int mock_valkeyAppendCommand(valkeyContext *, const char *format,
                                        ...) {
  if (std::string_view(format) == "EXEC") {
    pending.push_back(next_exec_reply ? next_exec_reply : r_array({}));
    next_exec_reply = nullptr;
  } else
    pending.push_back(r_ok());
  return VALKEY_OK;
}
extern "C" void mock_freeReplyObject(void *p) {
  auto *r = static_cast<valkeyReply *>(p);
  if (!r)
    return;
  if (r->element) {
    for (size_t i = 0; i < r->elements; ++i)
      mock_freeReplyObject(r->element[i]);
    free(r->element);
  }
  free(r->str);
  delete r;
}
static std::vector<std::string> collect(int argc, const char **argv,
                                        const size_t *len) {
  std::vector<std::string> a;
  for (int i = 0; i < argc; ++i)
    a.emplace_back(argv[i], len[i]);
  return a;
}
static void record(const std::vector<std::string> &a) {
  std::string l;
  for (size_t i = 0; i < a.size(); ++i) {
    if (i)
      l += ' ';
    l += a[i];
  }
  loglines.push_back(l);
}
extern "C" void *mock_valkeyCommandArgv(valkeyContext *, int argc,
                                        const char **argv, const size_t *len) {
  auto a = collect(argc, argv, len);
  record(a);
  if (a.size() == 1 && a[0] == "UNWATCH" && print_unwatch)
    std::fputs("WIRED_UNWATCH\n", stderr);
  return handler ? handler(a) : r_ok();
}
extern "C" int mock_valkeyAppendCommandArgv(valkeyContext *, int argc,
                                            const char **argv,
                                            const size_t *len) {
  auto a = collect(argc, argv, len);
  record(a);
  pending.push_back(handler ? handler(a) : r_ok());
  return 0;
}
extern "C" int mock_valkeyGetReply(valkeyContext *, void **reply) {
  if (pending.empty()) {
    *reply = nullptr;
    return -1;
  }
  *reply = pending.front();
  pending.pop_front();
  return 0;
}

// ---------- vstreams::router stubs ----------
namespace vstreams::router {
Reply::Reply(valkeyReply *r) noexcept : reply_(r) {}
Reply::~Reply() {
  if (reply_)
    mock_freeReplyObject(reply_);
}
Reply::Reply(Reply &&o) noexcept : reply_(o.reply_) { o.reply_ = nullptr; }
Reply &Reply::operator=(Reply &&o) noexcept {
  if (this != &o) {
    if (reply_)
      mock_freeReplyObject(reply_);
    reply_ = o.reply_;
    o.reply_ = nullptr;
  }
  return *this;
}
valkeyReply *Reply::get() const noexcept { return reply_; }
valkeyReply *Reply::release() noexcept {
  auto *r = reply_;
  reply_ = nullptr;
  return r;
}

Connection::Connection(valkeyContext *c) noexcept : context_(c) {}
Connection::~Connection() {}
Connection::Connection(Connection &&o) noexcept : context_(o.context_) {
  o.context_ = nullptr;
}
Connection &Connection::operator=(Connection &&o) noexcept {
  context_ = o.context_;
  o.context_ = nullptr;
  return *this;
}
valkeyContext *Connection::get() const noexcept { return context_; }
Connection::operator bool() const noexcept { return context_ != nullptr; }
Connection Runtime::connect_retry(const Endpoint &, std::string_view) const {
  ++connect_count;
  scripted_context.err = 0;
  return Connection(&scripted_context);
}

Runtime::Runtime(Config c) : config_(std::move(c)) {}
Runtime::~Runtime() {}
int Runtime::run() { return 0; }
void Runtime::stop() noexcept { runtime_stopping = true; }
bool Runtime::stopping() const noexcept { return runtime_stopping; }
const Config &Runtime::config() const noexcept { return config_; }
std::string_view Runtime::lock_token() const noexcept { return lock_token_; }
std::string_view Runtime::node_id() const noexcept { return node_id_; }
void Runtime::set_lock_state(std::string t, std::string n, Connection c) {
  lock_token_ = std::move(t);
  node_id_ = std::move(n);
  lock_connection_ = std::move(c);
}
std::string Runtime::key(std::string_view kind, std::string_view suffix) const {
  return config_.prefix + std::string(kind) + std::string(suffix);
}
void Runtime::log(std::string_view m) const {
  std::fprintf(stderr, "LOG %.*s\n", (int)m.size(), m.data());
}

std::optional<std::string_view>
Entry::get(std::string_view name) const noexcept {
  for (const auto &f : fields)
    if (f.name == name)
      return f.value;
  return std::nullopt;
}
std::optional<std::string_view>
Entry::text(std::string_view name) const noexcept {
  return get(name);
}

std::optional<PublicKey> decode_public_key(std::string_view value) noexcept {
  return value.size() == 64 ? std::optional<PublicKey>(PublicKey{})
                            : std::nullopt;
}
std::optional<Signature> decode_signature(std::string_view value) noexcept {
  return value.size() == 128 ? std::optional<Signature>(Signature{})
                             : std::nullopt;
}
bool usable_ed25519_key(const PublicKey &) noexcept { return true; }
bool verify_ed25519(const Signature &, const PublicKey &,
                    std::string_view) noexcept {
  return true;
}
std::optional<std::string>
lease_proof_message(std::string_view, std::string_view, std::string_view,
                    std::string_view, std::string_view,
                    std::optional<std::string_view>, std::string_view) {
  return std::string("proof");
}
std::optional<std::string> reserve_message(std::string_view, std::string_view,
                                           std::string_view, std::string_view,
                                           std::string_view, std::string_view) {
  return std::string("reservation");
}

bool valid_locator(std::string_view s) noexcept { return !s.empty(); }
Route classify(const Config &, std::string_view address) {
  if (address.starts_with("self/"))
    return Route{RouteKind::local, {}};
  return Route{RouteKind::invalid, {}};
}
bool path_contains(std::string_view, std::string_view) noexcept {
  return false;
}
bool dead_letter(Runtime &, valkeyContext &, std::string_view stream,
                 const Entry &entry, std::string_view reason) {
  loglines.push_back("DEAD " + std::string(stream) + " " + entry.id + " " +
                     std::string(reason));
  return true;
}

AgentRequests::AgentRequests(Runtime &r) : runtime_(&r) {}
int AgentRequests::dispatch(valkeyContext &, std::string_view, const Entry &,
                            std::string_view) {
  return 1;
}
int AgentRequests::post(valkeyContext &, std::string_view, const Entry &,
                        std::string_view) {
  return 1;
}
int AgentRequests::radio(valkeyContext &, std::string_view, const Entry &,
                         std::string_view) {
  return 1;
}
int AgentRequests::list_directory(valkeyContext &, std::string_view,
                                  const Entry &, std::string_view) {
  return 1;
}
int AgentRequests::acknowledge_wake_notice(valkeyContext &, std::string_view,
                                           const Entry &, std::string_view) {
  return 1;
}
} // namespace vstreams::router

static const std::string H64(64, 'a');
static const std::string H128(128, 'b');

struct DispatchResult {
  int result;
  std::string reply;
};

DispatchResult reserve(bool with_stale_reservations, bool self_target = false,
                       bool cycle = true, bool lease_present = true) {
  pending.clear();
  loglines.clear();
  std::map<std::string, std::string> values;
  values["router-lock"] = "tok";
  if (lease_present)
    values["lease:self/a"] = "deadbeef";
  values["lease-nonces:self/a"] = encode_records({{H64, "9999999999999"}});
  values["agent-meta:self/a"] =
      cycle ? "s\ninc\nm\n1\ncwd\nname\nself/b" : "s\ninc\nm\n1\ncwd\nname\n";
  values["agent-key:self/a"] = H64;
  values["agent-meta:self/b"] =
      cycle ? "s\ninc\nm\n1\ncwd\nname\nself/a" : "s\ninc\nm\n1\ncwd\nname\n";
  values["agent-key:self/b"] = H64;
  if (with_stale_reservations) {
    Records records;
    for (int index = 0; index < 16; ++index)
      records.push_back({"self/x" + std::to_string(index)});
    values["reservations:self/a"] = encode_records(records);
  }
  handler = [&](const std::vector<std::string> &arguments) -> valkeyReply * {
    if (arguments.empty())
      return r_nil();
    if (arguments[0] == "GET" && arguments.size() > 1) {
      const auto found = values.find(arguments[1]);
      return found == values.end() ? r_nil() : r_str(found->second);
    }
    if (arguments[0] == "EXISTS")
      return r_int(0);
    return r_ok();
  };
  Config config;
  config.id = "node1";
  Runtime runtime(config);
  runtime.set_lock_state("tok", "node1", Connection{});
  valkeyContext connection{};
  LeaseService service(runtime);
  Entry entry;
  entry.id = "1-0";
  entry.fields = {{"kind", "lease_reserve"},
                  {"lease_req", "m1"},
                  {"to", self_target ? "self/a" : "self/b"},
                  {"lease_key", H64},
                  {"lease_signature", H128},
                  {"lease_nonce", H64}};
  const int result = service.dispatch(connection, "req:self/a", entry,
                                      std::string_view("self/a"), std::nullopt);
  std::string reply;
  for (const auto &line : loglines)
    if (line.starts_with("XADD"))
      reply = line;
  return {result, reply};
}

TEST(Leases, RejectsCommissionerCycle) {
  const DispatchResult result = reserve(false);
  EXPECT_EQ(result.result, 1);
  EXPECT_NE(result.reply.find("lease_status refused"), std::string::npos);
}

TEST(Leases, PrunesStaleReservationsBeforeApplyingCap) {
  const DispatchResult result = reserve(true, false, false);
  EXPECT_EQ(result.result, 1);
  EXPECT_NE(result.reply.find("lease_status ok"), std::string::npos);
  EXPECT_EQ(result.reply.find("16 reservations waiting"), std::string::npos);
}

// The gateway answers 409 Conflict when a registered commissioner holds no
// live lease; renewal/release use 403 for the same gone lease. The contract
// reports the reservation case as Conflict.
TEST(Leases, ReserveWithoutALiveLeaseIsAConflict) {
  const DispatchResult result = reserve(false, false, false, false);
  EXPECT_EQ(result.result, 1);
  EXPECT_NE(result.reply.find("lease_status refused"), std::string::npos);
  EXPECT_NE(result.reply.find("lease_code 409"), std::string::npos)
      << result.reply;
  EXPECT_NE(result.reply.find("commissioner holds no live lease"),
            std::string::npos)
      << result.reply;
}

TEST(Leases, MalformedRequestIsDeadLettered) {
  pending.clear();
  loglines.clear();
  handler = [](const std::vector<std::string> &) { return r_ok(); };
  Config config;
  config.id = "node1";
  Runtime runtime(config);
  valkeyContext connection{};
  LeaseService service(runtime);
  Entry entry;
  entry.id = "1-0";
  entry.fields = {{"kind", "lease_claim"}};
  EXPECT_EQ(service.dispatch(connection, "lease-req:self/a", entry,
                             std::nullopt, std::string_view("self/a")),
            1);
  ASSERT_FALSE(loglines.empty());
  EXPECT_EQ(loglines.back(), "DEAD lease-req:self/a 1-0 malformed");
}

TEST(Leases, ClaimBudgetLimitsAnswersToTwoHundredPerSecond) {
  const auto started = std::chrono::steady_clock::now();
  ClaimBudget budget;
  for (int index = 0; index < 300; ++index)
    budget.consume();
  EXPECT_GE(std::chrono::steady_clock::now() - started,
            std::chrono::milliseconds(450));
}

TEST(Leases, ExecElementErrorIsLoggedButCompletes) {
  pending.clear();
  loglines.clear();
  std::map<std::string, std::string> values{{"router-lock", "tok"},
                                            {"lease:self/a", "hash"}};
  handler = [&](const std::vector<std::string> &arguments) -> valkeyReply * {
    if (arguments[0] == "GET" && arguments.size() > 1) {
      const auto found = values.find(arguments[1]);
      return found == values.end() ? r_nil() : r_str(found->second);
    }
    return r_ok();
  };
  Config config;
  config.id = "node1";
  Runtime runtime(config);
  runtime.set_lock_state("tok", "node1", Connection{});
  valkeyContext connection{};
  LeaseService service(runtime);
  Entry entry;
  entry.id = "2-0";
  entry.fields = {{"kind", "lease_renew"},
                  {"lease_req", "m2"},
                  {"lease_ttl", "1000"},
                  {"lease_retention", "1000"}};
  next_exec_reply = r_array({r_ok(), r_err("NOPROTO"), r_ok()});
  const auto started = std::chrono::steady_clock::now();
  EXPECT_EQ(service.dispatch(connection, "req:self/a", entry,
                             std::string_view("self/a"), std::nullopt),
            1);
  EXPECT_LT(std::chrono::steady_clock::now() - started,
            std::chrono::milliseconds(500));
}

TEST(Leases, RefusesUnregisteredCommissionerChain) {
  pending.clear();
  loglines.clear();
  std::map<std::string, std::string> values{
      {"router-lock", "tok"},
      {"lease:self/a", "hash"},
      {"lease-nonces:self/a", encode_records({{H64, "9999999999999"}})},
      {"agent-key:self/a", H64}};
  handler = [&](const std::vector<std::string> &arguments) -> valkeyReply * {
    if (arguments[0] == "GET" && arguments.size() > 1) {
      const auto found = values.find(arguments[1]);
      return found == values.end() ? r_nil() : r_str(found->second);
    }
    if (arguments[0] == "EXISTS")
      return r_int(0);
    return r_ok();
  };
  Config config;
  config.id = "node1";
  Runtime runtime(config);
  runtime.set_lock_state("tok", "node1", Connection{});
  valkeyContext connection{};
  LeaseService service(runtime);
  Entry entry;
  entry.id = "3-0";
  entry.fields = {{"kind", "lease_reserve"}, {"lease_req", "m3"},
                  {"to", "self/b"},          {"lease_key", H64},
                  {"lease_signature", H128}, {"lease_nonce", H64}};
  EXPECT_EQ(service.dispatch(connection, "req:self/a", entry,
                             std::string_view("self/a"), std::nullopt),
            1);
  const auto reply =
      std::find_if(loglines.begin(), loglines.end(),
                   [](const auto &line) { return line.starts_with("XADD"); });
  ASSERT_NE(reply, loglines.end());
  EXPECT_NE(reply->find("has never registered on this node"),
            std::string::npos);
}

TEST(LeaseServiceLoop, ClaimStreamsAreThrottledByWiredBudget) {
  pending.clear();
  loglines.clear();
  runtime_stopping = false;
  bool supplied_claims = false;
  handler = [&](const std::vector<std::string> &arguments) -> valkeyReply * {
    if (arguments[0] == "SCAN") {
      const auto pattern =
          std::find(arguments.begin(), arguments.end(), "MATCH");
      if (pattern != arguments.end() && std::next(pattern) != arguments.end() &&
          *std::next(pattern) == "lease-req:*")
        return r_array({r_str("0"), r_array({r_str("lease-req:self/a")})});
      return r_array({r_str("0"), r_array({})});
    }
    if (arguments[0] == "ACL" && arguments.size() > 1 &&
        arguments[1] == "USERS")
      return r_array({});
    if (arguments[0] == "XLEN")
      return r_int(1);
    if (arguments[0] == "XREADGROUP" && !supplied_claims) {
      supplied_claims = true;
      std::vector<valkeyReply *> entries;
      for (int index = 0; index < 300; ++index)
        entries.push_back(
            r_array({r_str(std::to_string(index + 1) + "-0"),
                     r_array({r_str("kind"), r_str("lease_claim")})}));
      runtime_stopping = true;
      return r_array(
          {r_array({r_str("lease-req:self/a"), r_array(std::move(entries))})});
    }
    return r_ok();
  };
  Config config;
  config.id = "node1";
  Runtime runtime(config);
  LeaseService service(runtime);
  const auto started = std::chrono::steady_clock::now();
  service();
  EXPECT_GE(std::chrono::steady_clock::now() - started,
            std::chrono::milliseconds(450));
}

TEST(LeaseServiceLoop, ConnectionLossForcesRebuildOnReconnect) {
  pending.clear();
  loglines.clear();
  runtime_stopping = false;
  connect_count = 0;
  int request_groups = 0;
  int reads = 0;
  handler = [&](const std::vector<std::string> &arguments) -> valkeyReply * {
    if (arguments[0] == "SCAN") {
      const auto pattern =
          std::find(arguments.begin(), arguments.end(), "MATCH");
      if (pattern != arguments.end() && std::next(pattern) != arguments.end() &&
          *std::next(pattern) == "lease:*")
        return r_array({r_str("0"), r_array({r_str("lease:self/a")})});
      return r_array({r_str("0"), r_array({})});
    }
    if (arguments[0] == "GET" && arguments.size() > 1 &&
        arguments[1] == "lease:self/a")
      return r_str(H64);
    if (arguments[0] == "ACL" && arguments.size() > 1 &&
        arguments[1] == "USERS")
      return r_array({});
    if (arguments[0] == "XGROUP" && arguments.size() > 2 &&
        arguments[2] == "req:self/a")
      ++request_groups;
    if (arguments[0] == "XREADGROUP") {
      ++reads;
      if (reads == 1)
        return nullptr;
      runtime_stopping = true;
      return r_nil();
    }
    return r_ok();
  };
  Config config;
  config.id = "node1";
  config.sweep_interval = std::chrono::hours(1);
  Runtime runtime(config);
  LeaseService service(runtime);
  service();
  EXPECT_EQ(connect_count, 2);
  EXPECT_EQ(request_groups, 2);
}

TEST(LeaseServiceLoop, ReconnectForcesRebuildAndRetriesXgroupLoading) {
  pending.clear();
  loglines.clear();
  runtime_stopping = false;
  connect_count = 0;
  int scans = 0;
  int reads = 0;
  int request_groups = 0;
  handler = [&](const std::vector<std::string> &arguments) -> valkeyReply * {
    if (arguments[0] == "SCAN") {
      ++scans;
      const auto pattern =
          std::find(arguments.begin(), arguments.end(), "MATCH");
      if (pattern != arguments.end() && std::next(pattern) != arguments.end() &&
          *std::next(pattern) == "lease:*")
        return r_array({r_str("0"), r_array({r_str("lease:self/a")})});
      return r_array({r_str("0"), r_array({})});
    }
    if (arguments[0] == "GET" && arguments.size() > 1 &&
        arguments[1] == "lease:self/a")
      return r_str(H64);
    if (arguments[0] == "ACL" && arguments.size() > 1 &&
        arguments[1] == "USERS")
      return r_array({});
    if (arguments[0] == "XGROUP" && arguments.size() > 2 &&
        arguments[2] == "req:self/a") {
      ++request_groups;
      if (request_groups == 1)
        return r_err("LOADING dataset");
    }
    if (arguments[0] == "XREADGROUP") {
      ++reads;
      runtime_stopping = true;
      return r_nil();
    }
    return r_ok();
  };
  Config config;
  config.id = "node1";
  config.sweep_interval = std::chrono::hours(1);
  Runtime runtime(config);
  LeaseService service(runtime);
  service();
  EXPECT_EQ(connect_count, 1);
  EXPECT_GE(scans, 2);
  EXPECT_GE(request_groups, 2);
  EXPECT_TRUE(
      std::any_of(loglines.begin(), loglines.end(), [](const auto &line) {
        return line.starts_with("XGROUP CREATE req:self/a");
      }));
}

TEST(LeaseServiceLoop, FencedDispatchUnwatchesBeforeOneSecondRetry) {
  pending.clear();
  loglines.clear();
  runtime_stopping = false;
  print_unwatch = true;
  handler = [&](const std::vector<std::string> &arguments) -> valkeyReply * {
    if (arguments[0] == "GET" && arguments.size() > 1 &&
        arguments[1] == "router-lock")
      return r_str("other");
    return r_nil();
  };
  Config config;
  config.id = "node1";
  Runtime runtime(config);
  runtime.set_lock_state("ours", "node", Connection{});
  LeaseService service(runtime);
  valkeyContext connection{};
  Entry entry;
  entry.id = "4-0";
  entry.fields = {{"kind", "lease_renew"},
                  {"lease_req", "m4"},
                  {"lease_ttl", "1000"},
                  {"lease_retention", "1000"}};
  EXPECT_EXIT(
      {
        const auto started = std::chrono::steady_clock::now();
        const int result =
            service.dispatch(connection, "req:self/a", entry,
                             std::string_view("self/a"), std::nullopt);
        const auto elapsed = std::chrono::steady_clock::now() - started;
        std::fputs("WIRED_DELAY\n", stderr);
        std::_Exit(
            result == -2 && elapsed >= std::chrono::milliseconds(900) ? 0 : 1);
      },
      ::testing::ExitedWithCode(0), "WIRED_UNWATCH.*WIRED_DELAY");
  print_unwatch = false;
}

TEST(Leases, ReconnectForcesImmediateUserRebuild) {
  RebuildSchedule schedule;
  const auto now = std::chrono::steady_clock::now();
  schedule.completed(now);
  EXPECT_FALSE(schedule.due(now, std::chrono::hours(1)));
  schedule.reconnect();
  EXPECT_TRUE(schedule.due(now, std::chrono::hours(1)));
}

TEST(AgentUsers, LoadingRebuildRetriesAndThenSucceeds) {
  pending.clear();
  loglines.clear();
  int scans = 0;
  handler = [&](const std::vector<std::string> &arguments) -> valkeyReply * {
    if (arguments[0] == "SCAN") {
      ++scans;
      if (scans == 1)
        return r_err("LOADING dataset");
      return r_array({r_str("0"), r_array({})});
    }
    return r_ok();
  };
  Config config;
  Runtime runtime(config);
  valkeyContext connection{};
  AgentUsers users(runtime);
  EXPECT_EQ(users.rebuild(connection), 0);
  EXPECT_EQ(users.rebuild(connection), 1);
  EXPECT_EQ(scans, 2);
}

TEST(AgentUsers, RequestSetChangesOnlyWhenExplicitlyCommitted) {
  Config config;
  Runtime runtime(config);
  AgentUsers users(runtime);
  users.add_request_address("self/a");
  EXPECT_TRUE(users.request_addresses().contains("self/a"));
  users.remove_request_address("self/a");
  EXPECT_FALSE(users.request_addresses().contains("self/a"));
}
