/* mailbox-probe: exercise the agent-mailbox usage of a valkey-streams server
 * through libvalkey and print measured numbers.
 *
 * Built by the client CMake project as bin/mailbox-probe. By hand, against a
 * standalone build of third_party/libvalkey installed into <prefix>, plus
 * common/src/siphash.c:
 *   cc -O2 -Wall -Wextra -std=c11 -D_GNU_SOURCE mailbox-probe.c siphash.c \
 *      -I<prefix>/include <prefix>/lib/libvalkey.a -lpthread -o mailbox-probe
 *
 * Usage: mailbox-probe [-h host -p port | -s socket] [-a password] ...
 * Deletes every key with the prefix before and after the run.
 *
 * Data model (prefix P, default "probe:"):
 *   P mbox:<addr>   stream, one per address; fields mid, from, body, sent_us
 *   P dedup:<digest> idempotency key per recipient, SET NX PX 1 hour; the
 *                   digest is 16 bytes of SipHash-2-4 over to NUL mid
 *                   (design-docs/hierarchical-routing.md: a mid fanned out to
 *                   several recipients must reach each of them; 74.8 instead
 *                   of 122.8 bytes of memory per key)
 *   P lease:<addr>  owner token, SET NX PX / renew SET PX IFEQ / DELIFEQ
 *   P wake          stream of addresses that got mail while unleased
 *
 * Send = WATCH dedup lease; GET dedup; EXISTS lease  (one round trip)
 *        MULTI; SET dedup NX PX; XADD mbox; [XADD wake]; EXEC (one round trip)
 *        nil EXEC -> retry.
 */
#include <errno.h>
#include <inttypes.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include <valkey/valkey.h>

static const char *opt_host = "127.0.0.1";
static int opt_port = 6379;
static const char *opt_sock = NULL;
static const char *opt_pass = NULL;
static const char *P = "probe:";
static int opt_n = 2000, opt_m = 200, opt_k = 50, opt_w = 100, opt_r = 200;
static int failures = 0;

static int64_t now_us(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (int64_t)ts.tv_sec * 1000000 + ts.tv_nsec / 1000;
}

static void die(const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    fprintf(stderr, "FATAL: ");
    vfprintf(stderr, fmt, ap);
    fprintf(stderr, "\n");
    va_end(ap);
    exit(2);
}

static valkeyContext *conn(void) {
    valkeyContext *c = opt_sock ? valkeyConnectUnix(opt_sock) : valkeyConnect(opt_host, opt_port);
    if (!c || c->err) die("connect: %s", c ? c->errstr : "alloc");
    if (opt_pass) {
        valkeyReply *r = valkeyCommand(c, "AUTH %s", opt_pass);
        if (!r || r->type == VALKEY_REPLY_ERROR) die("AUTH: %s", r ? r->str : c->errstr);
        freeReplyObject(r);
    }
    return c;
}

/* Run a command; a NULL reply (I/O error) is fatal, error replies are returned. */
static valkeyReply *cmd(valkeyContext *c, const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    valkeyReply *r = valkeyvCommand(c, fmt, ap);
    va_end(ap);
    if (!r) die("command '%s': %s", fmt, c->errstr);
    return r;
}

static void append(valkeyContext *c, const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    if (valkeyvAppendCommand(c, fmt, ap) != VALKEY_OK) die("append '%s': %s", fmt, c->errstr);
    va_end(ap);
}

static valkeyReply *getreply(valkeyContext *c) {
    void *r = NULL;
    if (valkeyGetReply(c, &r) != VALKEY_OK || !r) die("getreply: %s", c->errstr);
    return r;
}

static void expect_ok(valkeyReply *r, const char *what) {
    if (r->type == VALKEY_REPLY_ERROR) die("%s: %s", what, r->str);
    freeReplyObject(r);
}

static void check(int cond, const char *name) {
    printf("  [%s] %s\n", cond ? "PASS" : "FAIL", name);
    if (!cond) failures++;
}

static int cmp_i64(const void *a, const void *b) {
    int64_t x = *(const int64_t *)a, y = *(const int64_t *)b;
    return (x > y) - (x < y);
}

typedef struct {
    int64_t p50, p95, p99, max;
} pct_t;

static pct_t percentiles(int64_t *v, int n) {
    pct_t p = {0, 0, 0, 0};
    if (n <= 0) return p;
    qsort(v, n, sizeof(*v), cmp_i64);
    p.p50 = v[(n - 1) * 50 / 100];
    p.p95 = v[(n - 1) * 95 / 100];
    p.p99 = v[(n - 1) * 99 / 100];
    p.max = v[n - 1];
    return p;
}

static void print_pct(const char *name, pct_t p) {
    printf("  %s: p50=%" PRId64 "us p95=%" PRId64 "us p99=%" PRId64 "us max=%" PRId64 "us\n", name, p.p50, p.p95,
           p.p99, p.max);
}

/* Field value of a stream entry reply [id, [f1, v1, ...]]. */
static const char *entry_field(valkeyReply *entry, const char *field) {
    valkeyReply *kv = entry->element[1];
    for (size_t i = 0; i + 1 < kv->elements; i += 2)
        if (!strcmp(kv->element[i]->str, field)) return kv->element[i + 1]->str;
    return NULL;
}

static void cleanup(valkeyContext *c) {
    char cursor[32] = "0";
    char pattern[256];
    snprintf(pattern, sizeof(pattern), "%s*", P);
    do {
        valkeyReply *r = cmd(c, "SCAN %s MATCH %s COUNT 1000", cursor, pattern);
        snprintf(cursor, sizeof(cursor), "%s", r->element[0]->str);
        valkeyReply *keys = r->element[1];
        for (size_t i = 0; i < keys->elements; i++) /* binary-safe: dedup keys hold a digest */
            freeReplyObject(cmd(c, "UNLINK %b", keys->element[i]->str, keys->element[i]->len));
        freeReplyObject(r);
    } while (strcmp(cursor, "0"));
}

static void group_create(valkeyContext *c, const char *key, const char *group, const char *from) {
    expect_ok(cmd(c, "XGROUP CREATE %s %s %s MKSTREAM", key, group, from), "XGROUP CREATE");
}

/* ---- idempotent send ---- */
enum { SENT, DUPLICATE };
static long send_retries = 0;

/* SipHash-2-4, from common/src/siphash.c (compiled into this program). */
uint64_t siphash(const uint8_t *in, const size_t inlen, const uint8_t *k);

/* P "dedup:" + 16-byte digest of addr NUL mid; returns the key length. */
static size_t dedup_key(char *out, size_t cap, const char *addr, const char *mid) {
    static const uint8_t k1[16] = {'v', 'a', 'l', 'k', 'e', 'y', '-', 's', 't', 'r', 'e', 'a', 'm', 's', '-', '1'};
    static const uint8_t k2[16] = {'v', 'a', 'l', 'k', 'e', 'y', '-', 's', 't', 'r', 'e', 'a', 'm', 's', '-', '2'};
    uint8_t in[512];
    size_t al = strlen(addr), ml = strlen(mid), pl = strlen(P);
    if (al + 1 + ml > sizeof(in) || pl + 6 + 16 > cap) die("address or mid too long");
    memcpy(in, addr, al);
    in[al] = 0;
    memcpy(in + al + 1, mid, ml);
    uint64_t h[2] = {siphash(in, al + 1 + ml, k1), siphash(in, al + 1 + ml, k2)};
    memcpy(out, P, pl);
    memcpy(out + pl, "dedup:", 6);
    memcpy(out + pl + 6, h, 16);
    return pl + 6 + 16;
}

/* Addresses (design-docs/hierarchical-routing.md, "Addressing"): non-empty
 * segments separated by '/', no ','. A C string cannot hold the reserved NUL. */
static int locator_valid(const char *s) {
    size_t n = strlen(s);
    for (size_t i = 0; i < n; i++)
        if ((unsigned char)s[i] < 0x20 || s[i] == 0x7f) return 0;
    return n > 0 && !strchr(s, ',') && s[0] != '/' && s[n - 1] != '/' && !strstr(s, "//");
}

static int mail_send(valkeyContext *c, const char *addr, const char *mid, int64_t *sent_at, int *woke) {
    char mbox[256], dedup[256], lease[256], wake[256], radio_on[256], inbox[256];
    if (!locator_valid(addr)) die("not a valid address: '%s'", addr);
    if (!*mid) die("empty mid");
    snprintf(mbox, sizeof(mbox), "%smbox:%s", P, addr);
    size_t dlen = dedup_key(dedup, sizeof(dedup), addr, mid);
    snprintf(lease, sizeof(lease), "%slease:%s", P, addr);
    snprintf(wake, sizeof(wake), "%swake", P);
    snprintf(radio_on, sizeof(radio_on), "%sradio-on:%s", P, addr);
    snprintf(inbox, sizeof(inbox), "%sinbox", P);
    for (;;) {
        append(c, "WATCH %b %s %s", dedup, dlen, lease, radio_on);
        append(c, "GET %b", dedup, dlen);
        append(c, "EXISTS %s", lease);
        append(c, "EXISTS %s", radio_on);
        expect_ok(getreply(c), "WATCH");
        valkeyReply *g = getreply(c);
        valkeyReply *e = getreply(c);
        valkeyReply *o = getreply(c);
        int dup = g->type != VALKEY_REPLY_NIL;
        int leased = e->integer == 1;
        /* Somebody listens to addr (radio): the router delivers it and makes
         * the copies (design-docs/hierarchical-routing.md, "Radio"). */
        int via_router = o->integer == 1;
        freeReplyObject(g);
        freeReplyObject(e);
        freeReplyObject(o);
        if (dup) {
            freeReplyObject(cmd(c, "UNWATCH"));
            return DUPLICATE;
        }
        char ts[32];
        int64_t t = now_us();
        snprintf(ts, sizeof(ts), "%" PRId64, t);
        append(c, "MULTI");
        append(c, "SET %b 1 NX PX 3600000", dedup, dlen);
        int queued = 2;
        if (via_router) {
            append(c, "XADD %s * mid %s to %s from probe body hello-%s sent_us %s", inbox, mid, addr, mid, ts);
        } else {
            append(c, "XADD %s * mid %s from probe body hello-%s sent_us %s", mbox, mid, mid, ts);
            if (!leased) {
                append(c, "XADD %s * addr %s", wake, addr);
                queued++;
            }
        }
        append(c, "EXEC");
        expect_ok(getreply(c), "MULTI");
        for (int i = 0; i < queued; i++) expect_ok(getreply(c), "QUEUED");
        valkeyReply *x = getreply(c);
        int aborted = x->type == VALKEY_REPLY_NIL;
        if (x->type == VALKEY_REPLY_ERROR) die("EXEC: %s", x->str);
        freeReplyObject(x);
        if (aborted) {
            __atomic_add_fetch(&send_retries, 1, __ATOMIC_RELAXED);
            continue;
        }
        if (sent_at) *sent_at = t;
        if (woke) *woke = !leased && !via_router;
        return SENT;
    }
}

/* ---- blocked-client barrier ---- */
static void wait_blocked(valkeyContext *c, int n) {
    for (int i = 0; i < 20000; i++) {
        valkeyReply *r = cmd(c, "INFO clients");
        const char *p = strstr(r->str, "blocked_clients:");
        int b = p ? atoi(p + 16) : 0;
        freeReplyObject(r);
        if (b >= n) return;
        usleep(200);
    }
    die("no client got blocked");
}

/* ---- scenario 1: throughput / correctness ---- */
typedef struct {
    const char *key;
    int expect;
    unsigned char *seen; /* receive count per message index */
    int64_t *lat;
    int nlat;
    volatile int sender_done;
} s1_t;

static void *s1_consumer(void *arg) {
    s1_t *s = arg;
    valkeyContext *c = conn();
    int unique = 0, idle = 0;
    while (unique < s->expect && idle < 3) {
        valkeyReply *r = cmd(c, "XREADGROUP GROUP g c1 COUNT 100 BLOCK 2000 STREAMS %s >", s->key);
        if (r->type == VALKEY_REPLY_NIL) {
            if (s->sender_done) idle++;
            freeReplyObject(r);
            continue;
        }
        int64_t t = now_us();
        valkeyReply *entries = r->element[0]->element[1];
        for (size_t i = 0; i < entries->elements; i++) {
            valkeyReply *en = entries->element[i];
            int idx = atoi(entry_field(en, "mid") + 1);
            if (s->seen[idx]++ == 0) unique++;
            s->lat[s->nlat++] = t - strtoll(entry_field(en, "sent_us"), NULL, 10);
            append(c, "XACK %s g %s", s->key, en->element[0]->str);
        }
        for (size_t i = 0; i < entries->elements; i++) expect_ok(getreply(c), "XACK");
        freeReplyObject(r);
    }
    valkeyFree(c);
    return NULL;
}

static void scenario_throughput(valkeyContext *c, char *json, size_t jsonlen) {
    printf("1. idempotent send + group read + XACK, n=%d (+%d resends)\n", opt_n, opt_n / 10);
    char key[256];
    snprintf(key, sizeof(key), "%smbox:A", P);
    group_create(c, key, "g", "$");
    freeReplyObject(cmd(c, "SET %slease:A owner-a PX 600000", P)); /* leased: no wake traffic */
    s1_t s = {key, opt_n, calloc(opt_n, 1), calloc(opt_n * 2, sizeof(int64_t)), 0, 0};
    pthread_t th;
    pthread_create(&th, NULL, s1_consumer, &s);
    int sent = 0, suppressed = 0, resend_sent = 0;
    int64_t t0 = now_us();
    for (int i = 0; i < opt_n; i++) {
        char mid[32];
        snprintf(mid, sizeof(mid), "m%d", i);
        if (mail_send(c, "A", mid, NULL, NULL) == SENT) sent++;
    }
    for (int i = 0; i < opt_n; i += 10) {
        char mid[32];
        snprintf(mid, sizeof(mid), "m%d", i);
        if (mail_send(c, "A", mid, NULL, NULL) == DUPLICATE)
            suppressed++;
        else
            resend_sent++;
    }
    int64_t t1 = now_us();
    s.sender_done = 1;
    pthread_join(th, NULL);
    int received = 0, lost = 0, dups = 0;
    for (int i = 0; i < opt_n; i++) {
        if (s.seen[i]) received++;
        else lost++;
        if (s.seen[i] > 1) dups += s.seen[i] - 1;
    }
    valkeyReply *pend = cmd(c, "XPENDING %s g", key);
    long long pending = pend->element[0]->integer;
    freeReplyObject(pend);
    printf("  sent=%d resends=%d suppressed=%d resend-leaks=%d received=%d lost=%d duplicated=%d pending=%lld "
           "watch-retries=%ld\n",
           sent, opt_n / 10, suppressed, resend_sent, received, lost, dups, pending, send_retries);
    printf("  send rate: %.0f sends/s over %.2fs\n", (sent + opt_n / 10) / ((t1 - t0) / 1e6), (t1 - t0) / 1e6);
    pct_t p = percentiles(s.lat, s.nlat);
    print_pct("send->receive latency", p);
    check(sent == opt_n && received == opt_n && lost == 0 && dups == 0, "every message delivered exactly once");
    check(suppressed == opt_n / 10 && resend_sent == 0, "every resend suppressed by its idempotency key");
    check(pending == 0, "nothing left pending after XACK");
    snprintf(json, jsonlen,
             "\"n\":%d,\"received\":%d,\"lost\":%d,\"duplicated\":%d,\"suppressed\":%d,\"send_recv_p50_us\":%" PRId64
             ",\"send_recv_p99_us\":%" PRId64,
             opt_n, received, lost, dups, suppressed, p.p50, p.p99);
    free(s.seen);
    free(s.lat);
}

/* ---- scenario 2: fan-out ---- */
static int drain_group(valkeyContext *c, const char *key, const char *group, int n) {
    unsigned char *seen = calloc(n, 1);
    int unique = 0;
    for (;;) {
        valkeyReply *r = cmd(c, "XREADGROUP GROUP %s c COUNT 1000 STREAMS %s >", group, key);
        if (r->type == VALKEY_REPLY_NIL) {
            freeReplyObject(r);
            break;
        }
        valkeyReply *entries = r->element[0]->element[1];
        for (size_t i = 0; i < entries->elements; i++) {
            int idx = atoi(entry_field(entries->element[i], "mid") + 1);
            if (idx >= 0 && idx < n && !seen[idx]++) unique++;
            freeReplyObject(cmd(c, "XACK %s %s %s", key, group, entries->element[i]->element[0]->str));
        }
        freeReplyObject(r);
    }
    free(seen);
    return unique;
}

static void scenario_fanout(valkeyContext *c, char *json, size_t jsonlen) {
    printf("2. fan-out to two consumer groups, m=%d\n", opt_m);
    char key[256];
    snprintf(key, sizeof(key), "%smbox:B", P);
    group_create(c, key, "g1", "$");
    group_create(c, key, "g2", "$");
    freeReplyObject(cmd(c, "SET %slease:B owner-b PX 600000", P));
    for (int i = 0; i < opt_m; i++) {
        char mid[32];
        snprintf(mid, sizeof(mid), "f%d", i);
        mail_send(c, "B", mid, NULL, NULL);
    }
    int u1 = drain_group(c, key, "g1", opt_m), u2 = drain_group(c, key, "g2", opt_m);
    printf("  g1 received %d, g2 received %d\n", u1, u2);
    check(u1 == opt_m && u2 == opt_m, "both groups receive every message");
    snprintf(json, jsonlen, "\"fanout_g1\":%d,\"fanout_g2\":%d", u1, u2);
}

/* ---- scenario 3: redelivery after kill -9 ---- */
static void scenario_redelivery(valkeyContext *c, char *json, size_t jsonlen) {
    printf("3. redelivery after kill -9 of a consumer, k=%d\n", opt_k);
    char key[256];
    snprintf(key, sizeof(key), "%smbox:R", P);
    group_create(c, key, "g", "$");
    for (int i = 0; i < opt_k; i++) freeReplyObject(cmd(c, "XADD %s * mid r%d", key, i));
    int pfd[2];
    if (pipe(pfd)) die("pipe: %s", strerror(errno));
    fflush(stdout);
    pid_t pid = fork();
    if (pid == 0) {
        valkeyContext *cc = conn();
        valkeyReply *r = cmd(cc, "XREADGROUP GROUP g c1 COUNT %d STREAMS %s >", opt_k, key);
        char n = (char)(r->type == VALKEY_REPLY_ARRAY ? r->element[0]->element[1]->elements : 0);
        if (write(pfd[1], &n, 1) != 1) _exit(1);
        for (;;) pause(); /* never acks */
    }
    char got = 0;
    if (read(pfd[0], &got, 1) != 1) die("child did not report");
    kill(pid, SIGKILL);
    waitpid(pid, NULL, 0);
    valkeyReply *pend = cmd(c, "XPENDING %s g", key);
    long long before = pend->element[0]->integer;
    freeReplyObject(pend);
    valkeyReply *cl = cmd(c, "XAUTOCLAIM %s g c2 0 0-0 COUNT %d", key, opt_k);
    valkeyReply *claimed = cl->element[1];
    int nclaimed = (int)claimed->elements;
    for (int i = 0; i < nclaimed; i++)
        freeReplyObject(cmd(c, "XACK %s g %s", key, claimed->element[i]->element[0]->str));
    freeReplyObject(cl);
    pend = cmd(c, "XPENDING %s g", key);
    long long after = pend->element[0]->integer;
    freeReplyObject(pend);
    printf("  child read %d and was killed; pending=%lld; XAUTOCLAIM to c2 claimed %d; pending after ack=%lld\n",
           (int)got, before, nclaimed, after);
    check(got == opt_k && before == opt_k, "unacked entries of the killed consumer stay pending");
    check(nclaimed == opt_k && after == 0, "all of them are redelivered to another consumer and acked");
    snprintf(json, jsonlen, "\"redelivered\":%d,\"pending_after\":%lld", nclaimed, after);
}

/* ---- scenario 4: lease ---- */
static void scenario_lease(valkeyContext *c, char *json, size_t jsonlen) {
    printf("4. lease acquire / renew / compare-and-delete / expiry\n");
    char lease[256];
    snprintf(lease, sizeof(lease), "%slease:L", P);
    valkeyReply *r = cmd(c, "SET %s tok1 NX PX 10000", lease);
    check(r->type == VALKEY_REPLY_STATUS, "acquire with SET NX PX");
    freeReplyObject(r);
    r = cmd(c, "SET %s tok2 NX PX 10000", lease);
    check(r->type == VALKEY_REPLY_NIL, "second owner cannot acquire");
    freeReplyObject(r);
    /* renew: only the owner may extend the TTL */
    const char *renew_form = "SET %s %s XX PX 60000 IFEQ %s";
    r = cmd(c, renew_form, lease, "tok1", "tok1");
    if (r->type == VALKEY_REPLY_ERROR) {
        printf("  note: XX+IFEQ rejected (%s); renewing with IFEQ alone\n", r->str);
        renew_form = "SET %s %s PX 60000 IFEQ %s";
        freeReplyObject(r);
        r = cmd(c, renew_form, lease, "tok1", "tok1");
    }
    check(r->type == VALKEY_REPLY_STATUS, "owner renews (SET ... IFEQ owner)");
    freeReplyObject(r);
    r = cmd(c, "PTTL %s", lease);
    check(r->integer > 10000, "renew extended the TTL");
    long long pttl = r->integer;
    freeReplyObject(r);
    r = cmd(c, renew_form, lease, "tok2", "tok2");
    check(r->type == VALKEY_REPLY_NIL, "non-owner cannot renew");
    freeReplyObject(r);
    r = cmd(c, "DELIFEQ %s tok2", lease);
    check(r->integer == 0, "DELIFEQ by non-owner deletes nothing");
    freeReplyObject(r);
    r = cmd(c, "DELIFEQ %s tok1", lease);
    check(r->integer == 1, "DELIFEQ by owner releases");
    freeReplyObject(r);
    expect_ok(cmd(c, "SET %s tok3 NX PX 300", lease), "SET PX 300");
    usleep(500000);
    r = cmd(c, "EXISTS %s", lease);
    check(r->integer == 0, "lease expires by its TTL");
    freeReplyObject(r);
    printf("  renewed PTTL=%lldms; renew form: %s\n", pttl, renew_form);
    snprintf(json, jsonlen, "\"lease\":\"%s\"", "checked");
}

/* ---- shared single-entry blocking consumer for scenarios 5 and 6 ---- */
typedef struct {
    const char *key, *group;
    int rounds;
    int64_t *recv_at;
    int done;
    pthread_mutex_t mu;
    pthread_cond_t cv;
} blk_t;

static void *blk_consumer(void *arg) {
    blk_t *b = arg;
    valkeyContext *c = conn();
    for (int i = 0; i < b->rounds; i++) {
        valkeyReply *r = cmd(c, "XREADGROUP GROUP %s c COUNT 1 BLOCK 10000 STREAMS %s >", b->group, b->key);
        int64_t t = now_us();
        if (r->type != VALKEY_REPLY_ARRAY) die("blocked read %d timed out", i);
        freeReplyObject(cmd(c, "XACK %s %s %s", b->key, b->group, r->element[0]->element[1]->element[0]->element[0]->str));
        freeReplyObject(r);
        pthread_mutex_lock(&b->mu);
        b->recv_at[i] = t;
        b->done = i + 1;
        pthread_cond_signal(&b->cv);
        pthread_mutex_unlock(&b->mu);
    }
    valkeyFree(c);
    return NULL;
}

static void blk_wait(blk_t *b, int n) {
    pthread_mutex_lock(&b->mu);
    while (b->done < n) pthread_cond_wait(&b->cv, &b->mu);
    pthread_mutex_unlock(&b->mu);
}

static void scenario_wake(valkeyContext *c, char *json, size_t jsonlen) {
    printf("5. wake queue for an unleased address, rounds=%d\n", opt_w);
    char wake[256], lease[256];
    snprintf(wake, sizeof(wake), "%swake", P);
    snprintf(lease, sizeof(lease), "%slease:C", P);
    freeReplyObject(cmd(c, "DEL %s", wake));
    group_create(c, wake, "sup", "$");
    blk_t b = {wake, "sup", opt_w, calloc(opt_w, sizeof(int64_t)), 0, PTHREAD_MUTEX_INITIALIZER,
               PTHREAD_COND_INITIALIZER};
    int64_t *lat = calloc(opt_w, sizeof(int64_t));
    pthread_t th;
    pthread_create(&th, NULL, blk_consumer, &b);
    int woke_all = 1;
    for (int i = 0; i < opt_w; i++) {
        char mid[32];
        snprintf(mid, sizeof(mid), "w%d", i);
        wait_blocked(c, 1);
        int64_t t0 = now_us();
        int woke = 0;
        mail_send(c, "C", mid, NULL, &woke);
        woke_all &= woke;
        blk_wait(&b, i + 1);
        lat[i] = b.recv_at[i] - t0;
    }
    pthread_join(th, NULL);
    pct_t p = percentiles(lat, opt_w);
    print_pct("send->supervisor wake latency", p);
    check(woke_all, "every send to the unleased address produced a wake entry");
    /* leased address: no wake entry */
    valkeyReply *r = cmd(c, "XLEN %s", wake);
    long long before = r->integer;
    freeReplyObject(r);
    expect_ok(cmd(c, "SET %s agent-c NX PX 60000", lease), "lease C");
    int woke = 1;
    mail_send(c, "C", "w-leased", NULL, &woke);
    r = cmd(c, "XLEN %s", wake);
    long long after = r->integer;
    freeReplyObject(r);
    check(!woke && after == before, "send to a leased address produces no wake entry");
    snprintf(json, jsonlen, "\"wake_p50_us\":%" PRId64 ",\"wake_p99_us\":%" PRId64, p.p50, p.p99);
    free(lat);
    free(b.recv_at);
}

static void scenario_longpoll(valkeyContext *c, char *json, size_t jsonlen) {
    printf("6. long-poll wake latency (XADD -> blocked XREADGROUP reply), rounds=%d\n", opt_r);
    char key[256];
    snprintf(key, sizeof(key), "%smbox:LP", P);
    group_create(c, key, "g", "$");
    blk_t b = {key, "g", opt_r, calloc(opt_r, sizeof(int64_t)), 0, PTHREAD_MUTEX_INITIALIZER,
               PTHREAD_COND_INITIALIZER};
    int64_t *lat = calloc(opt_r, sizeof(int64_t));
    pthread_t th;
    pthread_create(&th, NULL, blk_consumer, &b);
    for (int i = 0; i < opt_r; i++) {
        wait_blocked(c, 1);
        int64_t t0 = now_us();
        freeReplyObject(cmd(c, "XADD %s * mid lp%d", key, i));
        blk_wait(&b, i + 1);
        lat[i] = b.recv_at[i] - t0;
    }
    pthread_join(th, NULL);
    pct_t p = percentiles(lat, opt_r);
    print_pct("long-poll wake latency", p);
    check(b.done == opt_r, "every blocked read was woken by its XADD");
    snprintf(json, jsonlen, "\"longpoll_p50_us\":%" PRId64 ",\"longpoll_p99_us\":%" PRId64, p.p50, p.p99);
    free(lat);
    free(b.recv_at);
}

/* ---- scenario 7: two senders race with the same idempotency keys ---- */
typedef struct {
    int n, sent, dup;
} race_t;

static void *race_sender(void *arg) {
    race_t *r = arg;
    valkeyContext *c = conn();
    for (int i = 0; i < r->n; i++) {
        char mid[32];
        snprintf(mid, sizeof(mid), "d%d", i);
        if (mail_send(c, "D", mid, NULL, NULL) == SENT) r->sent++;
        else r->dup++;
    }
    valkeyFree(c);
    return NULL;
}

static void scenario_race(valkeyContext *c, char *json, size_t jsonlen) {
    int n = opt_n / 4 > 0 ? opt_n / 4 : 1;
    printf("7. two concurrent senders, same %d idempotency keys\n", n);
    freeReplyObject(cmd(c, "SET %slease:D owner-d PX 600000", P));
    long retries0 = send_retries;
    race_t a = {n, 0, 0}, b = {n, 0, 0};
    pthread_t ta, tb;
    pthread_create(&ta, NULL, race_sender, &a);
    pthread_create(&tb, NULL, race_sender, &b);
    pthread_join(ta, NULL);
    pthread_join(tb, NULL);
    valkeyReply *r = cmd(c, "XLEN %smbox:D", P);
    long long len = r->integer;
    freeReplyObject(r);
    printf("  sender A sent %d suppressed %d; sender B sent %d suppressed %d; stream length %lld; "
           "WATCH aborts retried %ld\n",
           a.sent, a.dup, b.sent, b.dup, len, send_retries - retries0);
    check(a.sent + b.sent == n && len == n, "each key produced exactly one message across both senders");
    snprintf(json, jsonlen, "\"race_keys\":%d,\"race_len\":%lld,\"race_retries\":%ld", n, len,
             send_retries - retries0);
}

static void baseline_ping(valkeyContext *c, char *json, size_t jsonlen) {
    printf("0. round-trip baseline, 200 x PING\n");
    int64_t lat[200];
    for (int i = 0; i < 200; i++) {
        int64_t t0 = now_us();
        freeReplyObject(cmd(c, "PING"));
        lat[i] = now_us() - t0;
    }
    pct_t p = percentiles(lat, 200);
    print_pct("PING round trip", p);
    snprintf(json, jsonlen, "\"ping_p50_us\":%" PRId64 ",\"ping_p99_us\":%" PRId64, p.p50, p.p99);
}

static void usage(void) {
    fprintf(stderr,
            "usage: mailbox-probe [-h host] [-p port] [-s unix_socket] [-a password] [-k prefix]\n"
            "                     [-n messages] [-m fanout] [-K redelivery] [-W wake_rounds] [-R longpoll_rounds]\n");
    exit(2);
}

int main(int argc, char **argv) {
    int o;
    while ((o = getopt(argc, argv, "h:p:s:a:k:n:m:K:W:R:")) != -1) {
        switch (o) {
        case 'h': opt_host = optarg; break;
        case 'p': opt_port = atoi(optarg); break;
        case 's': opt_sock = optarg; break;
        case 'a': opt_pass = optarg; break;
        case 'k': P = optarg; break;
        case 'n': opt_n = atoi(optarg); break;
        case 'm': opt_m = atoi(optarg); break;
        case 'K': opt_k = atoi(optarg); break;
        case 'W': opt_w = atoi(optarg); break;
        case 'R': opt_r = atoi(optarg); break;
        default: usage();
        }
    }
    if (opt_n <= 0 || opt_m <= 0 || opt_k <= 0 || opt_k > 127 || opt_w <= 0 || opt_r <= 0) usage();
    setvbuf(stdout, NULL, _IOLBF, 0);
    valkeyContext *c = conn();
    cleanup(c);
    char j0[256], j1[512], j2[128], j3[128], j4[64], j5[128], j6[128], j7[128];
    baseline_ping(c, j0, sizeof(j0));
    scenario_throughput(c, j1, sizeof(j1));
    scenario_fanout(c, j2, sizeof(j2));
    scenario_redelivery(c, j3, sizeof(j3));
    scenario_lease(c, j4, sizeof(j4));
    scenario_wake(c, j5, sizeof(j5));
    scenario_longpoll(c, j6, sizeof(j6));
    scenario_race(c, j7, sizeof(j7));
    cleanup(c);
    valkeyFree(c);
    printf("RESULT: %s\n", failures ? "FAIL" : "PASS");
    printf("{\"result\":\"%s\",\"failures\":%d,%s,%s,%s,%s,%s,%s,%s,%s}\n", failures ? "FAIL" : "PASS", failures,
           j0, j1, j2, j3, j4, j5, j6, j7);
    return failures ? 1 : 0;
}
