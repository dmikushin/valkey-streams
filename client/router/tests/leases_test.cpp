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
  if (std::string_view(format) == "EXEC")
    pending.push_back(r_array({}));
  else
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
  return {};
}

Runtime::Runtime(Config c) : config_(std::move(c)) {}
Runtime::~Runtime() {}
int Runtime::run() { return 0; }
void Runtime::stop() noexcept {}
bool Runtime::stopping() const noexcept { return false; }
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

bool valid_locator(std::string_view s) noexcept { return !s.empty(); }
Route classify(const Config &, std::string_view address) {
  if (address.starts_with("self/"))
    return Route{RouteKind::local, {}};
  return Route{RouteKind::invalid, {}};
}
bool path_contains(std::string_view, std::string_view) noexcept {
  return false;
}
bool dead_letter(Runtime &, valkeyContext &, std::string_view, const Entry &,
                 std::string_view) {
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

DispatchResult reserve(bool with_stale_reservations, bool self_target = false) {
  pending.clear();
  loglines.clear();
  std::map<std::string, std::string> values;
  values["router-lock"] = "tok";
  values["lease:self/a"] = "deadbeef";
  values["lease-nonces:self/a"] = encode_records({{H64, "2000000"}});
  values["agent-meta:self/a"] = "s\ninc\nm\n1\ncwd\nname\nself/b";
  values["agent-key:self/a"] = H64;
  values["agent-meta:self/b"] = "s\ninc\nm\n1\ncwd\nname\nself/a";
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
  const DispatchResult result = reserve(true);
  EXPECT_EQ(result.result, 1);
  EXPECT_NE(result.reply.find("lease_status refused"), std::string::npos);
  EXPECT_EQ(result.reply.find("16 reservations waiting"), std::string::npos);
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
