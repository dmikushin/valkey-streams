/* valkey-router: the routing process of one mailbox server.
 *
 * Design: design-docs/hierarchical-routing.md. The server's id is its locator
 * (e.g. root/site); addresses are locators of agents below some server
 * (root/site/agent). Threads, each with its own connections:
 *   inbox:    inbox -> mbox:<to> | down:<child> | outbox | dead (+ bounce), one MULTI
 *   uplink:   outbox (here) -> inbox (upstream), then XACK+XDEL here
 *   downlink: down:<id> (upstream) -> inbox (here), then XACK+XDEL upstream
 *   lock:     router-lock lease, one router per server
 *   sweep:    expiry of old link entries, age and memory alerts, wake sweep of
 *             unleased mailboxes, retention and removal of orphaned mailboxes
 */
#include <errno.h>
#include <limits.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include <valkey/valkey.h>

#include "monocypher-ed25519.h"

#include "ed25519-small-order.h"

typedef struct {
    const char *host;
    int port;
    const char *sock;
    const char *user;
    char *pass;
} endpoint_t;

static const char *opt_id = NULL;
static const char *P = "";
static endpoint_t local_ep = {"127.0.0.1", 6379, NULL, NULL, NULL};
static endpoint_t up_ep = {NULL, 6379, NULL, NULL, NULL};
/* Transport dedup window (fwd: keys): it only has to cover link retries,
 * flaps and restarts; recipients deduplicate by mid beyond it (A2). */
static long long opt_dedup_ttl = 3600 * 1000;
static int opt_max_hops = 16;
static int opt_block_ms = 1000;
static long long opt_lock_ttl = 10000;
static long long opt_link_max = 20000; /* entries in a link stream (outbox, down:<child>, inbox) */
static long long opt_sweep_ms = 60000;               /* period of the sweep */
static long long opt_retention = 7LL * 24 * 3600 * 1000; /* history kept in mbox:, dead, wake */
static long long opt_expire_margin = 3600 * 1000;    /* link entries expire at retention minus this */
static long long opt_alert_age = 3600 * 1000;        /* alert when the oldest link entry is older */
static int opt_mem_alert_pct = 80;                   /* alert when used_memory reaches this % of maxmemory */
static long long opt_radio_tombstone = 30LL * 24 * 3600 * 1000; /* inactive subscriptions are kept this long */
/* A reservation not claimed by its child's first lease within this time
 * expires: the address is free again (contract, agreed with the gateway). */
static long long opt_reservation_ttl = 24LL * 3600 * 1000;
/* Operator users the node needs (the shared claim user, the machines'
 * wakers): ACL state is not in the AOF, so they come from the server's
 * aclfile; the router refuses to start without them. */
#define MAX_REQUIRED_USERS 64
static const char *required_users[MAX_REQUIRED_USERS];
static int nrequired_users = 0;
static char lock_token[128];
/* The node's stable identity (key node-id, made once at the first start,
 * kept by the AOF): the server_id of lease challenges and reservations. */
static char node_id[33];
static volatile sig_atomic_t stopping = 0;

static void logmsg(const char *fmt, ...) {
    char ts[32];
    time_t t = time(NULL);
    struct tm tm;
    strftime(ts, sizeof(ts), "%Y-%m-%d %H:%M:%S", gmtime_r(&t, &tm));
    va_list ap;
    va_start(ap, fmt);
    fprintf(stderr, "%s router[%s] ", ts, opt_id);
    vfprintf(stderr, fmt, ap);
    fputc('\n', stderr);
    va_end(ap);
}

/* Allocation failure: there is nothing sensible to continue with; exit and
 * let the supervisor restart us (every entry is still in a PEL). */
static void *xcheck(void *p) {
    if (!p) {
        fputs("valkey-router: out of memory\n", stderr);
        abort();
    }
    return p;
}

static char *memdup0(const char *s, size_t len) {
    char *d = xcheck(malloc(len + 1));
    memcpy(d, s, len);
    d[len] = '\0';
    return d;
}

/* printf into a buffer of exactly the needed size (malloc'd): no length is
 * ever computed apart from the strings actually formatted. */
static char *xasprintf(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
static char *xasprintf(const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(NULL, 0, fmt, ap);
    va_end(ap);
    if (n < 0) abort();
    char *s = xcheck(malloc((size_t)n + 1));
    va_start(ap, fmt);
    vsnprintf(s, (size_t)n + 1, fmt, ap);
    va_end(ap);
    return s;
}

static char *key(const char *a, const char *b) {
    return xasprintf("%s%s%s", P, a, b ? b : "");
}

static void sleep_ms(long ms) {
    struct timespec ts = {ms / 1000, (ms % 1000) * 1000000L};
    nanosleep(&ts, NULL);
}

static char *read_pass_file(const char *path) {
    FILE *f = fopen(path, "r");
    if (!f) {
        fprintf(stderr, "cannot read %s: %s\n", path, strerror(errno));
        exit(2);
    }
    char *line = NULL;
    size_t cap = 0;
    if (getline(&line, &cap, f) < 0) {
        fprintf(stderr, "%s is empty\n", path);
        exit(2);
    }
    fclose(f);
    line[strcspn(line, "\r\n")] = '\0';
    return line;
}

/* Connect and authenticate; NULL on failure (logged). */
static valkeyContext *connect_ep(const endpoint_t *ep, const char *what) {
    struct timeval tv = {5, 0};
    valkeyContext *c = ep->sock ? valkeyConnectUnixWithTimeout(ep->sock, tv)
                                : valkeyConnectWithTimeout(ep->host, ep->port, tv);
    if (!c || c->err) {
        logmsg("%s: connect failed: %s", what, c ? c->errstr : "alloc");
        if (c) valkeyFree(c);
        return NULL;
    }
    if (ep->pass) {
        valkeyReply *r = ep->user ? valkeyCommand(c, "AUTH %s %s", ep->user, ep->pass)
                                  : valkeyCommand(c, "AUTH %s", ep->pass);
        int ok = r && r->type != VALKEY_REPLY_ERROR;
        if (!ok) logmsg("%s: AUTH failed: %s", what, r ? r->str : c->errstr);
        if (r) freeReplyObject(r);
        if (!ok) {
            valkeyFree(c);
            return NULL;
        }
    }
    return c;
}

/* Connect with exponential backoff until success or shutdown. */
static valkeyContext *connect_retry(const endpoint_t *ep, const char *what) {
    long backoff = 100;
    while (!stopping) {
        valkeyContext *c = connect_ep(ep, what);
        if (c) return c;
        sleep_ms(backoff);
        if (backoff < 5000) backoff *= 2;
    }
    return NULL;
}

static int is_err(valkeyReply *r, const char *prefix) {
    return r && r->type == VALKEY_REPLY_ERROR && !strncmp(r->str, prefix, strlen(prefix));
}

static int is_stream_or_none(const valkeyReply *t) {
    return t && t->type == VALKEY_REPLY_STATUS && (!strcmp(t->str, "stream") || !strcmp(t->str, "none"));
}

static void ensure_group(valkeyContext *c, const char *stream) {
    valkeyReply *r = valkeyCommand(c, "XGROUP CREATE %s router 0 MKSTREAM", stream);
    if (r && r->type == VALKEY_REPLY_ERROR && !is_err(r, "BUSYGROUP")) logmsg("XGROUP CREATE %s: %s", stream, r->str);
    if (r) freeReplyObject(r);
}

/* ---- stream entries ---- */
typedef struct {
    char *id;
    int nf; /* number of strings in f, field/value pairs; -1: deleted while pending */
    char **f;
    size_t *l; /* lengths: values are binary-safe, bodies may hold any bytes */
} entry_t;

static void entry_free(entry_t *e) {
    for (int i = 0; i < e->nf; i++) free(e->f[i]);
    free(e->f);
    free(e->l);
    free(e->id);
}

/* XACK + XDEL of one entry in a MULTI; 0 on I/O error. */
static int ack_del(valkeyContext *c, const char *stream, const char *id) {
    valkeyAppendCommand(c, "MULTI");
    valkeyAppendCommand(c, "XACK %s router %s", stream, id);
    valkeyAppendCommand(c, "XDEL %s %s", stream, id);
    valkeyAppendCommand(c, "EXEC");
    int ok = 1;
    for (int k = 0; k < 4; k++) {
        valkeyReply *x = NULL;
        if (valkeyGetReply(c, (void **)&x) != VALKEY_OK) ok = 0;
        if (x) freeReplyObject(x);
        if (!ok) break;
    }
    return ok;
}

static const char *entry_get(const entry_t *e, const char *field) {
    for (int i = 0; i + 1 < e->nf; i += 2)
        if (!strcmp(e->f[i], field)) return e->f[i + 1];
    return NULL;
}

/* Index of a field's name in e->f (its value is at +1), or -1. */
static int entry_find(const entry_t *e, const char *field) {
    for (int i = 0; i + 1 < e->nf; i += 2)
        if (!strcmp(e->f[i], field)) return i;
    return -1;
}

/* A field value that is usable as a C string: present and without a NUL
 * byte inside (it would silently cut the value short). */
static const char *entry_text(const entry_t *e, const char *field) {
    for (int i = 0; i + 1 < e->nf; i += 2)
        if (!strcmp(e->f[i], field)) return strlen(e->f[i + 1]) == e->l[i + 1] ? e->f[i + 1] : NULL;
    return NULL;
}

/* Locators (server ids and addresses, design: "Addressing"): non-empty
 * segments separated by '/', no ',' (it separates the router ids in path)
 * and no control character (below 0x20, and 0x7f): the signed lease texts
 * join fields with '\n', so an address with one would make them ambiguous.
 * A NUL byte is ruled out by the callers (entry_text, C strings). */
static int locator_valid(const char *s) {
    size_t n = strlen(s);
    for (size_t i = 0; i < n; i++)
        if ((unsigned char)s[i] < 0x20 || s[i] == 0x7f) return 0;
    return n > 0 && !strchr(s, ',') && s[0] != '/' && s[n - 1] != '/' && !strstr(s, "//");
}

/* Copy a list of stream entries (the reply of XRANGE, or the entries part of
 * an XREADGROUP reply); returns count. */
static int parse_entry_list(valkeyReply *entries, entry_t **out) {
    *out = NULL;
    if (!entries || entries->type != VALKEY_REPLY_ARRAY) return 0;
    int n = 0;
    *out = xcheck(calloc(entries->elements ? entries->elements : 1, sizeof(entry_t)));
    for (size_t i = 0; i < entries->elements; i++) {
        valkeyReply *en = entries->element[i];
        entry_t *e = &(*out)[n++];
        e->id = memdup0(en->element[0]->str, en->element[0]->len);
        valkeyReply *kv = en->element[1];
        if (kv->type != VALKEY_REPLY_ARRAY) { /* deleted while pending: only needs its XACK */
            e->nf = -1;
            continue;
        }
        e->nf = (int)kv->elements;
        e->f = xcheck(calloc(e->nf ? e->nf : 1, sizeof(char *)));
        e->l = xcheck(calloc(e->nf ? e->nf : 1, sizeof(size_t)));
        for (int j = 0; j < e->nf; j++) {
            e->f[j] = memdup0(kv->element[j]->str, kv->element[j]->len);
            e->l[j] = kv->element[j]->len;
        }
    }
    return n;
}

/* Copy the entries of an XREADGROUP reply for one stream; returns count. */
static int parse_entries(valkeyReply *r, entry_t **out) {
    *out = NULL;
    if (!r || r->type != VALKEY_REPLY_ARRAY || r->elements == 0) return 0;
    return parse_entry_list(r->element[0]->element[1], out);
}

/* Build "XADD <stream> * f v ... [extra pairs]" with field overrides. */
typedef struct {
    int argc, cap;
    const char **argv;
    size_t *len;
} argv_t;

static void av_pushn(argv_t *a, const char *s, size_t len) {
    if (a->argc == a->cap) {
        a->cap = a->cap ? a->cap * 2 : 16;
        a->argv = xcheck(realloc(a->argv, a->cap * sizeof(char *)));
        a->len = xcheck(realloc(a->len, a->cap * sizeof(size_t)));
    }
    a->argv[a->argc] = s;
    a->len[a->argc++] = len;
}

static void av_push(argv_t *a, const char *s) {
    av_pushn(a, s, strlen(s));
}

static void av_free(argv_t *a) {
    free(a->argv);
    free(a->len);
}

/* XADD stream * <entry fields except those named in skip...> <extra pairs> */
static void build_xadd(argv_t *a, const char *stream, const entry_t *e, const char **extra, int nextra) {
    av_push(a, "XADD");
    av_push(a, stream);
    av_push(a, "*");
    for (int i = 0; i + 1 < e->nf; i += 2) {
        int overridden = 0;
        for (int j = 0; j + 1 < nextra; j += 2)
            if (!strcmp(e->f[i], extra[j])) overridden = 1;
        if (overridden) continue;
        av_pushn(a, e->f[i], e->l[i]);
        av_pushn(a, e->f[i + 1], e->l[i + 1]);
    }
    for (int j = 0; j < nextra; j++) av_push(a, extra[j]);
}

static int path_contains(const char *path, const char *id) {
    size_t n = strlen(id);
    const char *p = path;
    while (p && *p) {
        const char *comma = strchr(p, ',');
        size_t len = comma ? (size_t)(comma - p) : strlen(p);
        if (len == n && !strncmp(p, id, n)) return 1;
        p = comma ? comma + 1 : NULL;
    }
    return 0;
}

/* ---- locators: root/site/agent (design: "Addressing") ---- */
enum { R_LOCAL, R_DOWN, R_UP, R_INVALID };

/* How `to` is reached from this server. For R_DOWN, *child is set to the
 * locator of the child server (malloc'd). */
static int classify(const char *to, char **child) {
    size_t n = strlen(opt_id);
    if (!locator_valid(to)) return R_INVALID;
    if (!strncmp(to, opt_id, n) && to[n] == '/') {
        const char *rest = to + n + 1;
        const char *slash = strchr(rest, '/');
        if (!slash) return R_LOCAL;
        *child = memdup0(to, (size_t)(slash - to));
        return R_DOWN;
    }
    return R_UP;
}

static int has_upstream(void) {
    return up_ep.host || up_ep.sock;
}

/* SipHash-2-4, from common/src/siphash.c (compiled into this program). */
uint64_t siphash(const uint8_t *in, const size_t inlen, const uint8_t *k);

/* Per-recipient idempotency key of a forwarded copy: a message fanned out to
 * several recipients shares its mid, so the key covers (to, mid). It is
 * P "fwd:" + a 16-byte digest of to NUL mid rather than the readable names:
 * measured 74.7 instead of 122.7 bytes of used_memory per key (with PX),
 * which is what a 7-day horizon costs (design: "Memory budget"). */
static char *fwd_key(const entry_t *e) {
    static const uint8_t k1[16] = {'v', 'a', 'l', 'k', 'e', 'y', '-', 's', 't', 'r', 'e', 'a', 'm', 's', '-', '1'};
    static const uint8_t k2[16] = {'v', 'a', 'l', 'k', 'e', 'y', '-', 's', 't', 'r', 'e', 'a', 'm', 's', '-', '2'};
    const char *to = entry_get(e, "to"), *mid = entry_get(e, "mid");
    size_t tl = strlen(to), ml = strlen(mid), pl = strlen(P);
    uint8_t *in = xcheck(malloc(tl + 1 + ml));
    memcpy(in, to, tl);
    in[tl] = 0;
    memcpy(in + tl + 1, mid, ml);
    uint64_t h[2] = {siphash(in, tl + 1 + ml, k1), siphash(in, tl + 1 + ml, k2)};
    free(in);
    char *k = xcheck(malloc(pl + 4 + 16));
    memcpy(k, P, pl);
    memcpy(k + pl, "fwd:", 4);
    memcpy(k + pl + 4, h, 16);
    return k; /* binary: used with %b and fwd_key_len() */
}

static size_t fwd_key_len(void) {
    return strlen(P) + 4 + 16;
}

static int is_bounce(const entry_t *e) {
    const char *kind = entry_get(e, "kind");
    return kind && !strcmp(kind, "bounce");
}

/* Queue (inside a MULTI) the bounce for a message that is being dead-lettered:
 * a new message to its sender, routed like any other. A bounce is never
 * bounced, and a message without a valid sender locator has nobody to bounce
 * to. Returns the number of commands queued (0 or 1). */
static int entry_kind(const entry_t *e);
static int is_copy(const entry_t *e);
static int radio_request_answerable(const entry_t *e);
static void queue_radio_reply(valkeyContext *c, const entry_t *e, const char **pairs, int npairs);
enum {
    K_TEXT,
    K_CONTROL,
    K_BOUNCE,
    K_RADIO_SUBSCRIBE,
    K_RADIO_UNSUBSCRIBE,
    K_RADIO_REPLY,
    K_CONTROL_VERDICT,
    K_LEASE_CHALLENGE,
    K_LEASE_CLAIM,
    K_LEASE_RENEW,
    K_LEASE_RELEASE,
    K_LEASE_RESERVE
};

static int is_lease_request(int kind) {
    return kind == K_LEASE_CHALLENGE || kind == K_LEASE_CLAIM || kind == K_LEASE_RENEW || kind == K_LEASE_RELEASE ||
           kind == K_LEASE_RESERVE;
}
static int queue_control_verdict(valkeyContext *c, const entry_t *e, const char *status, const char *reason);

static int queue_bounce(valkeyContext *c, const entry_t *e, const char *reason) {
    /* A radio copy or reply only ends in dead; a radio request that cannot
     * be handled is answered with an error reply to its subscriber. */
    const int kind = entry_kind(e);
    if (kind == K_RADIO_REPLY || kind == K_CONTROL_VERDICT || is_copy(e)) return 0;
    /* A lease request that could not be answered (not for a leaf of this
     * node) has nobody to bounce to: it only ends in dead. */
    if (is_lease_request(kind)) return 0;
    /* A control refused before its commissioned agent's node decided on it is
     * answered to its sender's control stream, where its post waits. */
    if (kind == K_CONTROL && entry_get(e, "control_type") && !entry_get(e, "control_decided")) {
        return queue_control_verdict(c, e, "refused", reason);
    }
    if (kind == K_RADIO_SUBSCRIBE || kind == K_RADIO_UNSUBSCRIBE) {
        if (!radio_request_answerable(e)) return 0;
        int ti = entry_find(e, "to");
        char *target = ti >= 0 ? memdup0(e->f[ti + 1], e->l[ti + 1]) : memdup0("", 0);
        const char *pairs[] = {"radio_to", target, "radio_status", "error", "radio_error", reason};
        queue_radio_reply(c, e, pairs, 6);
        free(target);
        return 1;
    }
    const char *from = entry_text(e, "from"), *mid = entry_text(e, "mid");
    int ti = entry_find(e, "to");
    if (is_bounce(e) || !from || !mid || ti < 0 || !locator_valid(from)) return 0;
    char *inbox = key("inbox", NULL);
    /* "bounce:<to>,<mid>": an address has no ',', so the pair is unambiguous
     * (with ':', which an address may contain, "a:b"+"c" and "a"+"b:c" would
     * meet). An address refused for a NUL byte inside is written with it
     * escaped (\0, and \\ for a backslash), so that the bounce's mid stays
     * text. orig_to carries the address byte for byte. */
    const char *to = e->f[ti + 1];
    size_t tl = e->l[ti + 1], ml = strlen(mid);
    char *bmid = xcheck(malloc(7 + 2 * tl + 1 + ml + 1)), *p = bmid;
    memcpy(p, "bounce:", 7);
    p += 7;
    for (size_t k = 0; k < tl; k++) {
        if (to[k] == '\0' || to[k] == '\\') {
            *p++ = '\\';
            *p++ = to[k] ? '\\' : '0';
        } else {
            *p++ = to[k];
        }
    }
    *p++ = ',';
    memcpy(p, mid, ml + 1);
    argv_t a = {0};
    av_push(&a, "XADD");
    av_push(&a, inbox);
    av_push(&a, "*");
    const char *pairs[] = {"kind", "bounce", "mid", bmid, "to", from, "from", opt_id, "reason", reason, "orig_mid", mid};
    for (size_t k = 0; k < sizeof(pairs) / sizeof(pairs[0]); k++) av_push(&a, pairs[k]);
    av_push(&a, "orig_to");
    av_pushn(&a, to, tl);
    int fi = entry_find(e, "from_id");
    if (fi >= 0) {
        av_push(&a, "to_id");
        av_pushn(&a, e->f[fi + 1], e->l[fi + 1]);
    }
    int bi = entry_find(e, "body");
    if (bi >= 0) {
        av_push(&a, "orig_body");
        av_pushn(&a, e->f[bi + 1], e->l[bi + 1]);
    }
    valkeyAppendCommandArgv(c, a.argc, a.argv, a.len);
    av_free(&a);
    free(bmid);
    free(inbox);
    return 1;
}

/* Move an entry of `stream` (pending in group router) to dead with a reason,
 * bouncing it to its sender, in one MULTI. 0 on I/O error. */
static int dead_letter(valkeyContext *c, const char *stream, const entry_t *e, const char *reason) {
    char *dead = key("dead", NULL);
    const char *extra[] = {"reason", reason, "at", opt_id};
    argv_t xa = {0};
    build_xadd(&xa, dead, e, extra, 4);
    valkeyAppendCommand(c, "MULTI");
    valkeyAppendCommandArgv(c, xa.argc, xa.argv, xa.len);
    int queued = 1 + queue_bounce(c, e, reason);
    valkeyAppendCommand(c, "XACK %s router %s", stream, e->id);
    valkeyAppendCommand(c, "XDEL %s %s", stream, e->id);
    valkeyAppendCommand(c, "EXEC");
    queued += 2;
    av_free(&xa);
    free(dead);
    int ok = 1;
    for (int k = 0; k < queued + 2 && ok; k++) {
        valkeyReply *x = NULL;
        if (valkeyGetReply(c, (void **)&x) != VALKEY_OK) ok = 0;
        if (x) freeReplyObject(x);
    }
    if (ok) logmsg("dead-lettered %s (mid %s): %s", e->id, entry_get(e, "mid") ? entry_get(e, "mid") : "-", reason);
    return ok;
}

/* Append a copy of an entry to the dead-letter stream (no PEL involved). */
static int dead_letter_copy(valkeyContext *c, const entry_t *e, const char *reason) {
    char *dead = key("dead", NULL);
    const char *extra[] = {"reason", reason, "at", opt_id};
    argv_t xa = {0};
    build_xadd(&xa, dead, e, extra, 4);
    valkeyReply *r = valkeyCommandArgv(c, xa.argc, xa.argv, xa.len);
    av_free(&xa);
    free(dead);
    int ok = r && r->type == VALKEY_REPLY_STRING;
    if (r) freeReplyObject(r);
    if (ok) logmsg("dead-lettered a copy of %s: %s", e->id, reason);
    return ok;
}

/* ---- radio: copies of an agent's incoming text mail to its subscribers ----
 * (design-docs/hierarchical-routing.md, "Radio") */

/* Netstring records: every field as "<len>:<bytes>,", records of a fixed
 * number of fields one after the other. Addresses may contain any byte but
 * '/'-rules, so a separator-free encoding keeps the values intact. */
typedef struct {
    int nrec, nfield;
    char **v; /* nrec * nfield strings */
} records_t;

static void records_free(records_t *r) {
    for (int i = 0; i < r->nrec * r->nfield; i++) free(r->v[i]);
    free(r->v);
    r->v = NULL;
    r->nrec = 0;
}

static const char *rec_get(const records_t *r, int rec, int field) {
    return r->v[rec * r->nfield + field];
}

static void rec_set(records_t *r, int rec, int field, const char *value) {
    free(r->v[rec * r->nfield + field]);
    r->v[rec * r->nfield + field] = memdup0(value, strlen(value));
}

static int rec_add(records_t *r) {
    r->v = xcheck(realloc(r->v, (size_t)(r->nrec + 1) * r->nfield * sizeof(char *)));
    for (int f = 0; f < r->nfield; f++) r->v[r->nrec * r->nfield + f] = memdup0("", 0);
    return r->nrec++;
}

static void rec_remove(records_t *r, int rec) {
    for (int f = 0; f < r->nfield; f++) free(r->v[rec * r->nfield + f]);
    memmove(&r->v[rec * r->nfield], &r->v[(rec + 1) * r->nfield],
            (size_t)(r->nrec - rec - 1) * r->nfield * sizeof(char *));
    r->nrec--;
}

/* 0 if `buf` is not a whole number of well-formed records. */
static int records_decode(const char *buf, size_t len, int nfield, records_t *out) {
    out->nrec = 0;
    out->nfield = nfield;
    out->v = NULL;
    size_t pos = 0;
    int nvals = 0;
    while (pos < len) {
        size_t n = 0, start = pos;
        while (pos < len && buf[pos] >= '0' && buf[pos] <= '9' && n <= len) n = n * 10 + (size_t)(buf[pos++] - '0');
        if (pos == start || n > len || pos >= len || buf[pos] != ':' || len - pos - 1 < n + 1 || buf[pos + 1 + n] != ',') {
            for (int i = 0; i < nvals; i++) free(out->v[i]); /* nrec is 0: records_free would leak them */
            free(out->v);
            out->v = NULL;
            return 0;
        }
        out->v = xcheck(realloc(out->v, (size_t)(nvals + 1) * sizeof(char *)));
        out->v[nvals++] = memdup0(buf + pos + 1, n);
        pos += n + 2;
    }
    if (nvals % nfield) {
        out->nrec = 0;
        for (int i = 0; i < nvals; i++) free(out->v[i]);
        free(out->v);
        out->v = NULL;
        return 0;
    }
    out->nrec = nvals / nfield;
    return 1;
}

static char *records_encode(const records_t *r, size_t *len) {
    size_t cap = 1;
    for (int i = 0; i < r->nrec * r->nfield; i++) cap += (size_t)snprintf(NULL, 0, "%zu:%s,", strlen(r->v[i]), r->v[i]);
    char *out = xcheck(malloc(cap));
    size_t used = 0;
    for (int i = 0; i < r->nrec * r->nfield; i++)
        used += (size_t)snprintf(out + used, cap - used, "%zu:%s,", strlen(r->v[i]), r->v[i]);
    *len = used;
    return out;
}

/* radio-subs:<target> on the target's node: the subscriptions of <target>. */
enum { RS_ID, RS_SUBSCRIBER, RS_CREATED, RS_ACTIVE, RS_INACTIVE_AT, RS_UPTO, RS_NFIELD };
/* radio-mine:<subscriber> on the subscriber's node: the subscriber's own
 * subscriptions as the replies reported them, and the copies that expired. */
enum { RM_ID, RM_TO, RM_CREATED, RM_ACTIVE, RM_INACTIVE_AT, RM_EXPIRED, RM_NFIELD };

static long long now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/* Milliseconds part of a stream entry id. */
static long long id_ms(const char *id) {
    return atoll(id);
}

/* Compares stream ids "<ms>-<seq>". */
static int id_cmp(const char *a, const char *b) {
    unsigned long long am = strtoull(a, NULL, 10), bm = strtoull(b, NULL, 10);
    if (am != bm) return am < bm ? -1 : 1;
    const char *ad = strchr(a, '-'), *bd = strchr(b, '-');
    unsigned long long as = ad ? strtoull(ad + 1, NULL, 10) : 0, bs = bd ? strtoull(bd + 1, NULL, 10) : 0;
    return as < bs ? -1 : as > bs;
}

static void random_hex(char *out, size_t bytes) {
    unsigned char b[32];
    FILE *f = fopen("/dev/urandom", "rb");
    if (!f || fread(b, 1, bytes, f) != bytes) {
        fputs("valkey-router: cannot read /dev/urandom\n", stderr);
        abort();
    }
    fclose(f);
    for (size_t i = 0; i < bytes; i++) snprintf(out + 2 * i, 3, "%02x", b[i]);
}

/* What an entry is, by its `kind` field: no kind (or "text") is user text,
 * and "control" a control message; the router's own kinds are bounces and
 * the radio's management entries. Any other kind is not text. */
static int entry_kind(const entry_t *e) {
    const char *k = entry_get(e, "kind");
    if (!k || !strcmp(k, "text")) return K_TEXT;
    if (!strcmp(k, "bounce")) return K_BOUNCE;
    if (!strcmp(k, "radio_subscribe")) return K_RADIO_SUBSCRIBE;
    if (!strcmp(k, "radio_unsubscribe")) return K_RADIO_UNSUBSCRIBE;
    if (!strcmp(k, "radio_reply")) return K_RADIO_REPLY;
    if (!strcmp(k, "control_verdict")) return K_CONTROL_VERDICT;
    if (!strcmp(k, "lease_challenge")) return K_LEASE_CHALLENGE;
    if (!strcmp(k, "lease_claim")) return K_LEASE_CLAIM;
    if (!strcmp(k, "lease_renew")) return K_LEASE_RENEW;
    if (!strcmp(k, "lease_release")) return K_LEASE_RELEASE;
    if (!strcmp(k, "lease_reserve")) return K_LEASE_RESERVE;
    return K_CONTROL;
}

static int is_copy(const entry_t *e) {
    return entry_find(e, "radio_sub") >= 0;
}

/* Copied to subscribers: user text that is not itself a copy. */
static int is_copyable(const entry_t *e) {
    return entry_kind(e) == K_TEXT && !is_copy(e) && entry_text(e, "mid");
}

/* Queue (inside a MULTI) the copy of source entry `e` (stream id `src_id`)
 * for subscription `subid` of `subscriber`, into the local inbox: it is then
 * routed like any message. Its mid radio:<subid>:<source mid> is its own
 * per-recipient id; radio_* fields carry the provenance; the copy expires
 * with its source (radio_expires). */
static void queue_copy(valkeyContext *c, const entry_t *e, const char *src_id, const char *subid,
                       const char *subscriber, const char *target) {
    char *inbox = key("inbox", NULL);
    const char *srcmid = entry_text(e, "mid");
    size_t n = strlen(subid) + strlen(srcmid) + 8;
    char *mid = xcheck(malloc(n));
    snprintf(mid, n, "radio:%s:%s", subid, srcmid);
    char expires[32];
    snprintf(expires, sizeof(expires), "%lld", id_ms(src_id) + opt_retention);
    argv_t a = {0};
    av_push(&a, "XADD");
    av_push(&a, inbox);
    av_push(&a, "*");
    for (int i = 0; i + 1 < e->nf; i += 2) {
        const char *f = e->f[i];
        /* the copy's own mid, to and route; radio_* are the router's fields
         * (a source is not a copy, so any it carries are not provenance) */
        if (!strcmp(f, "mid") || !strcmp(f, "to") || !strcmp(f, "path") || !strcmp(f, "hops") ||
            !strncmp(f, "radio_", 6))
            continue;
        av_pushn(&a, e->f[i], e->l[i]);
        av_pushn(&a, e->f[i + 1], e->l[i + 1]);
    }
    const char *pairs[] = {"mid", mid, "to", subscriber, "radio_sub", subid, "radio_src", srcmid,
                           "radio_to", target, "radio_expires", expires};
    for (size_t k = 0; k < sizeof(pairs) / sizeof(pairs[0]); k++) av_push(&a, pairs[k]);
    valkeyAppendCommandArgv(c, a.argc, a.argv, a.len);
    av_free(&a);
    free(mid);
    free(inbox);
}

/* Queue (inside a MULTI) the reply to a radio request `e`, routed back to its
 * sender like any message. `pairs` are the result fields. */
static void queue_radio_reply(valkeyContext *c, const entry_t *e, const char **pairs, int npairs) {
    const char *from = entry_text(e, "from"), *req = entry_text(e, "radio_req");
    char *inbox = key("inbox", NULL);
    size_t n = strlen(req) + 11;
    char *mid = xcheck(malloc(n));
    snprintf(mid, n, "radio-rep:%s", req);
    argv_t a = {0};
    av_push(&a, "XADD");
    av_push(&a, inbox);
    av_push(&a, "*");
    const char *head[] = {"kind", "radio_reply", "mid", mid, "to", from, "from", opt_id, "radio_req", req,
                          "radio_op", entry_kind(e) == K_RADIO_SUBSCRIBE ? "subscribe" : "unsubscribe"};
    for (size_t k = 0; k < sizeof(head) / sizeof(head[0]); k++) av_push(&a, head[k]);
    for (int k = 0; k < npairs; k++) av_push(&a, pairs[k]);
    valkeyAppendCommandArgv(c, a.argc, a.argv, a.len);
    av_free(&a);
    free(mid);
    free(inbox);
}

/* A radio request that cannot reach its target's node is answered with an
 * error reply instead of a bounce. Can it be answered at all? */
static int radio_request_answerable(const entry_t *e) {
    const char *from = entry_text(e, "from"), *req = entry_text(e, "radio_req");
    return from && req && locator_valid(from) && *req;
}

/* Handles a radio request on the node that delivers to its target, the
 * subscriptions' authoritative node, in one WATCH/MULTI: installs,
 * reactivates or deactivates the subscription, snapshots the target's
 * unacknowledged text into copies (subscribe), queues the reply, and
 * acknowledges the request. XADD, XACK and XREADGROUP all signal mbox:<target>,
 * so a send, read or acknowledgement racing the snapshot aborts the EXEC and
 * the request is handled again: the snapshot is atomic with the subscription.
 * Returns like route_entry. */
static int radio_request(valkeyContext *c, const entry_t *e) {
    const int subscribe = entry_kind(e) == K_RADIO_SUBSCRIBE;
    const char *target = entry_text(e, "to"), *subscriber = entry_text(e, "from");
    char *inbox = key("inbox", NULL), *lock = key("router-lock", NULL);
    char *subs = key("radio-subs:", target), *on = key("radio-on:", target), *mbox = key("mbox:", target);
    records_t recs = {0, RS_NFIELD, NULL};
    entry_t *srcs = NULL;
    int nsrc = 0, rc = -1;
    const char *why = NULL;
    if (!subscriber || !locator_valid(subscriber))
        why = "invalid subscriber";
    else if (!strcmp(subscriber, target))
        why = "an agent cannot subscribe to itself";

    valkeyAppendCommand(c, "WATCH %s %s %s", subs, mbox, lock);
    valkeyAppendCommand(c, "GET %s", lock);
    valkeyAppendCommand(c, "GET %s", subs);
    valkeyAppendCommand(c, "XINFO GROUPS %s", mbox);
    valkeyAppendCommand(c, "XPENDING %s agent - + %lld", mbox, LLONG_MAX);
    valkeyAppendCommand(c, "XRANGE %s - +", mbox);
    valkeyAppendCommand(c, "XREVRANGE %s + - COUNT 1", mbox);
    enum { NQ = 7 };
    valkeyReply *q[NQ] = {0};
    for (int i = 0; i < NQ; i++)
        if (valkeyGetReply(c, (void **)&q[i]) != VALKEY_OK) {
            for (int j = 0; j < NQ; j++)
                if (q[j]) freeReplyObject(q[j]);
            goto out;
        }
    int fenced = q[1]->type == VALKEY_REPLY_STRING && strcmp(q[1]->str, lock_token) != 0;
    int unlocked = q[1]->type != VALKEY_REPLY_STRING;
    int corrupt = q[2]->type == VALKEY_REPLY_STRING && !records_decode(q[2]->str, q[2]->len, RS_NFIELD, &recs);
    if (fenced || unlocked || corrupt || q[2]->type == VALKEY_REPLY_ERROR) {
        if (corrupt) logmsg("%s is not a radio record list: keeping %s pending", subs, e->id);
        for (int j = 0; j < NQ; j++) freeReplyObject(q[j]);
        freeReplyObject(valkeyCommand(c, "UNWATCH"));
        sleep_ms(unlocked ? 100 : 1000);
        rc = fenced ? -2 : 0;
        goto out;
    }
    /* What the agent-mail reader group `agent` has not acknowledged: its
     * pending entries and everything after its last-delivered id; all of the
     * mailbox if there is no such group. */
    char *last_delivered = NULL;
    if (q[3]->type == VALKEY_REPLY_ARRAY)
        for (size_t g = 0; g < q[3]->elements; g++) {
            valkeyReply *grp = q[3]->element[g];
            int is_agent = 0;
            const char *ld = NULL;
            for (size_t j = 0; j + 1 < grp->elements; j += 2) {
                if (!strcmp(grp->element[j]->str, "name") && !strcmp(grp->element[j + 1]->str, "agent")) is_agent = 1;
                if (!strcmp(grp->element[j]->str, "last-delivered-id")) ld = grp->element[j + 1]->str;
            }
            if (is_agent && ld) last_delivered = memdup0(ld, strlen(ld));
        }
    const char *last_id = q[6]->type == VALKEY_REPLY_ARRAY && q[6]->elements ? q[6]->element[0]->element[0]->str : "0-0";

    int found = -1;
    if (!why)
        for (int i = 0; i < recs.nrec; i++)
            if (!strcmp(rec_get(&recs, i, RS_SUBSCRIBER), subscriber)) found = i;
    int created = 0, removed = 0, backlog = 0, changed = 0;
    char nowbuf[32];
    snprintf(nowbuf, sizeof(nowbuf), "%lld", now_ms());
    const char *upto = "0-0";
    if (!why && subscribe) {
        if (found < 0) {
            char id[33];
            random_hex(id, 16);
            found = rec_add(&recs);
            rec_set(&recs, found, RS_ID, id);
            rec_set(&recs, found, RS_SUBSCRIBER, subscriber);
            rec_set(&recs, found, RS_CREATED, nowbuf);
            created = changed = 1;
        } else if (strcmp(rec_get(&recs, found, RS_ACTIVE), "1")) {
            upto = rec_get(&recs, found, RS_UPTO); /* copied before it was deactivated */
            created = changed = 1;
        }
        if (created) {
            rec_set(&recs, found, RS_ACTIVE, "1");
            rec_set(&recs, found, RS_INACTIVE_AT, "");
            nsrc = parse_entry_list(q[5], &srcs);
        }
    } else if (!why && found >= 0 && !strcmp(rec_get(&recs, found, RS_ACTIVE), "1")) {
        rec_set(&recs, found, RS_ACTIVE, "0");
        rec_set(&recs, found, RS_INACTIVE_AT, nowbuf);
        rec_set(&recs, found, RS_UPTO, last_id); /* all copies up to here are made */
        removed = changed = 1;
    }
    int any_active = 0;
    for (int i = 0; i < recs.nrec; i++)
        if (!strcmp(rec_get(&recs, i, RS_ACTIVE), "1")) any_active = 1;

    /* The backlog to copy: unacknowledged by `agent`, copyable, within the
     * retention, and newer than what an earlier activation already copied. */
    const long long cutoff = now_ms() - opt_retention;
    int *take = nsrc ? xcheck(calloc((size_t)nsrc, sizeof(int))) : NULL;
    for (int i = 0; i < nsrc; i++) {
        entry_t *s = &srcs[i];
        int unacked = !last_delivered || id_cmp(s->id, last_delivered) > 0;
        if (!unacked && q[4]->type == VALKEY_REPLY_ARRAY)
            for (size_t p = 0; p < q[4]->elements && !unacked; p++)
                if (!strcmp(q[4]->element[p]->element[0]->str, s->id)) unacked = 1;
        take[i] = unacked && is_copyable(s) && id_ms(s->id) > cutoff && id_cmp(s->id, upto) > 0;
        backlog += take[i];
    }
    for (int j = 0; j < NQ; j++) freeReplyObject(q[j]);
    free(last_delivered);

    int queued = 0;
    valkeyAppendCommand(c, "MULTI");
    if (changed) {
        size_t len;
        char *enc = records_encode(&recs, &len);
        valkeyAppendCommand(c, "SET %s %b", subs, enc, len);
        free(enc);
        if (any_active)
            valkeyAppendCommand(c, "SET %s 1", on);
        else
            valkeyAppendCommand(c, "DEL %s", on);
        queued += 2;
    }
    if (why) {
        const char *pairs[] = {"radio_to", target, "radio_status", "error", "radio_error", why};
        queue_radio_reply(c, e, pairs, 6);
    } else {
        char backlogbuf[16];
        snprintf(backlogbuf, sizeof(backlogbuf), "%d", backlog);
        const char *id = found >= 0 ? rec_get(&recs, found, RS_ID) : "";
        const char *pairs[] = {"radio_to", target, "radio_status", "ok", "radio_sub", id,
                               "radio_created_at", found >= 0 ? rec_get(&recs, found, RS_CREATED) : "",
                               "radio_active", found >= 0 ? rec_get(&recs, found, RS_ACTIVE) : "0",
                               "radio_inactive_at", found >= 0 ? rec_get(&recs, found, RS_INACTIVE_AT) : "",
                               "radio_created", created ? "1" : "0", "radio_backlog", backlogbuf,
                               "radio_removed", removed ? "1" : "0"};
        queue_radio_reply(c, e, pairs, 18);
    }
    queued++;
    /* The backlog copies after the answer: they are routed in this order, so
     * the subscriber has its answer before a large backlog has arrived. */
    for (int i = 0; i < nsrc; i++)
        if (take[i]) {
            queue_copy(c, &srcs[i], srcs[i].id, rec_get(&recs, found, RS_ID), subscriber, target);
            queued++;
        }
    valkeyAppendCommand(c, "XACK %s router %s", inbox, e->id);
    valkeyAppendCommand(c, "XDEL %s %s", inbox, e->id);
    valkeyAppendCommand(c, "EXEC");
    queued += 2;
    free(take);
    int io = 0, aborted = 0, failed = 0;
    for (int i = 0; i < queued + 2; i++) {
        valkeyReply *x = NULL;
        if (valkeyGetReply(c, (void **)&x) != VALKEY_OK) {
            io = 1;
            break;
        }
        if (i == queued + 1) {
            aborted = x->type == VALKEY_REPLY_NIL;
            failed = x->type == VALKEY_REPLY_ERROR;
            if (failed) logmsg("radio request %s failed: %s", e->id, x->str);
            if (x->type == VALKEY_REPLY_ARRAY)
                for (size_t k = 0; k < x->elements; k++)
                    if (x->element[k]->type == VALKEY_REPLY_ERROR)
                        logmsg("radio request %s: command %zu failed: %s", e->id, k, x->element[k]->str);
        }
        freeReplyObject(x);
    }
    if (io) goto out;
    if (failed) sleep_ms(1000);
    if (!aborted && !failed)
        logmsg("radio %s %s -> %s: %s%s", subscribe ? "subscribe" : "unsubscribe", subscriber ? subscriber : "-", target,
               why ? why : created ? "created" : removed ? "removed" : "unchanged", "");
    rc = aborted || failed ? 0 : 1;
out:
    for (int i = 0; i < nsrc; i++) entry_free(&srcs[i]);
    free(srcs);
    records_free(&recs);
    free(inbox);
    free(lock);
    free(subs);
    free(on);
    free(mbox);
    return rc;
}

/* The subscriptions of a target, for the live fan-out: the active records of
 * radio-subs:<target> (GET reply `r`). */
static int active_subscriptions(valkeyReply *r, records_t *out) {
    out->nrec = 0;
    out->nfield = RS_NFIELD;
    out->v = NULL;
    if (!r || r->type == VALKEY_REPLY_NIL) return 1;
    if (r->type != VALKEY_REPLY_STRING || !records_decode(r->str, r->len, RS_NFIELD, out)) return 0;
    for (int i = out->nrec - 1; i >= 0; i--)
        if (strcmp(rec_get(out, i, RS_ACTIVE), "1")) rec_remove(out, i);
    return 1;
}

/* The mirror radio-mine:<subscriber> after reply `e` (GET reply `r`); NULL if
 * the reply is not a successful one. */
static char *mirror_update(valkeyReply *r, const entry_t *e, size_t *len) {
    const char *status = entry_get(e, "radio_status"), *id = entry_get(e, "radio_sub");
    if (!status || strcmp(status, "ok") || !id || !*id) return NULL;
    records_t m;
    if (!(r && r->type == VALKEY_REPLY_STRING && records_decode(r->str, r->len, RM_NFIELD, &m))) {
        m.nrec = 0;
        m.nfield = RM_NFIELD;
        m.v = NULL;
    }
    int found = -1;
    for (int i = 0; i < m.nrec; i++)
        if (!strcmp(rec_get(&m, i, RM_ID), id)) found = i;
    if (found < 0) {
        found = rec_add(&m);
        rec_set(&m, found, RM_ID, id);
        rec_set(&m, found, RM_EXPIRED, "0");
    }
    const char *to = entry_get(e, "radio_to"), *created = entry_get(e, "radio_created_at"),
               *active = entry_get(e, "radio_active"), *inactive = entry_get(e, "radio_inactive_at");
    rec_set(&m, found, RM_TO, to ? to : "");
    rec_set(&m, found, RM_CREATED, created ? created : "");
    rec_set(&m, found, RM_ACTIVE, active ? active : "0");
    rec_set(&m, found, RM_INACTIVE_AT, inactive ? inactive : "");
    char *enc = records_encode(&m, len);
    records_free(&m);
    return enc;
}


/* ---- commissioner: control authority (design-docs/hierarchical-routing.md) ----
 * The one relation between agents is the commissioner: the agent that manages
 * another's lifetime, recorded on its registration (agent-meta:<address>, the
 * 7th line). Requests and reports go up to the commissioner, decisions and
 * orders come down from it; nobody else may send either. Decided on the
 * commissioned agent's node: for an up control its sender's node (first hop),
 * for a down control its recipient's node. Requests are correlated with their
 * responses there (ctl-corr:<digest>), as the gateway does. */

static int control_is_up(const char *type) {
    static const char *up[] = {"permission_request", "plan_approval_request", "idle_notification", "shutdown_approved",
                               "shutdown_rejected"};
    for (size_t i = 0; i < sizeof(up) / sizeof(up[0]); i++)
        if (!strcmp(type, up[i])) return 1;
    return 0;
}

/* The request a control is or answers, NULL if it is not correlated. */
static const char *control_request_type(const char *type) {
    if (!strcmp(type, "permission_response")) return "permission_request";
    if (!strcmp(type, "plan_approval_response")) return "plan_approval_request";
    if (!strcmp(type, "shutdown_approved") || !strcmp(type, "shutdown_rejected")) return "shutdown_request";
    if (!strcmp(type, "permission_request") || !strcmp(type, "plan_approval_request") ||
        !strcmp(type, "shutdown_request"))
        return type;
    return NULL;
}

struct control_decision {
    int decided;          /* this node decided, and accepted */
    const char *refused;  /* a static reason, or points into why[] */
    char why[512];
    char *corr_key, *corr_value;
    size_t corr_len;
    int corr_new;
};

static void control_decision_free(struct control_decision *d) {
    free(d->corr_key);
    free(d->corr_value);
    d->corr_key = d->corr_value = NULL;
}

/* The commissioner of an address from its agent-meta (GET reply `r`) and
 * whether a key is bound to it (EXISTS agent-key:<address>, reply `keyed`): 1
 * and *out (malloc'd, NULL for none) if the address is registered, 0 if not.
 * A registration without a bound key has no commissioner (fail closed,
 * design: "Commissioner"): its 7th line was never proven by an endorsement. */
static int meta_commissioner(valkeyReply *r, valkeyReply *keyed, char **out) {
    *out = NULL;
    if (!r || r->type != VALKEY_REPLY_STRING) return 0;
    if (!keyed || keyed->type != VALKEY_REPLY_INTEGER || keyed->integer != 1) return 1;
    const char *p = r->str, *end = r->str + r->len;
    for (int line = 0; line < 6; line++) {
        const char *nl = memchr(p, '\n', (size_t)(end - p));
        if (!nl) return 1; /* registered before commissioners: none */
        p = nl + 1;
    }
    if (p < end) *out = memdup0(p, (size_t)(end - p));
    return 1;
}

/* Decides on a control at this node. Returns -1 on a lost connection; else
 * fills `d`: decided (accepted here), refused (with a reason), or neither
 * (not this node's decision: route on). WATCHes what it read, so the routing
 * MULTI aborts if it changes. */
static int control_decide(valkeyContext *c, const entry_t *e, int cls, struct control_decision *d) {
    const char *type = entry_text(e, "control_type"), *cid = entry_text(e, "control_id");
    const char *from = entry_text(e, "from"), *to = entry_text(e, "to"), *mid = entry_text(e, "mid");
    if (entry_get(e, "control_decided")) return 0;
    if (!type || !*type || !from || !to || !mid) {
        d->refused = "a control needs control_type, from, to and mid";
        return 0;
    }
    const int up = control_is_up(type);
    if (up && entry_get(e, "path")) return 0; /* decided on the sender's node already: forged otherwise */
    if (!up && cls != R_LOCAL) return 0;      /* decided on the recipient's node */
    if (up) {
        char *fchild = NULL;
        int fcls = classify(from, &fchild);
        free(fchild);
        if (fcls != R_LOCAL) {
            d->refused = "a control starts on its sender's node";
            return 0;
        }
    }
    const char *commissioned = up ? from : to;
    const char *request_type = control_request_type(type);
    char *meta = key("agent-meta:", commissioned);
    char *corr = NULL;
    if (request_type) {
        if (!cid || !*cid) {
            free(meta);
            d->refused = "a correlated control needs control_id";
            return 0;
        }
        /* key: digest of commissioned NUL request type NUL id */
        static const uint8_t k1[16] = {'v', 's', '-', 'c', 'o', 'n', 't', 'r', 'o', 'l', '-', 'k', 'e', 'y', '-', '1'};
        size_t a = strlen(commissioned), b = strlen(request_type), n = strlen(cid);
        uint8_t *in = xcheck(malloc(a + b + n + 2));
        memcpy(in, commissioned, a);
        in[a] = 0;
        memcpy(in + a + 1, request_type, b);
        in[a + 1 + b] = 0;
        memcpy(in + a + b + 2, cid, n);
        uint64_t h1 = siphash(in, a + b + n + 2, k1);
        static const uint8_t k2[16] = {'v', 's', '-', 'c', 'o', 'n', 't', 'r', 'o', 'l', '-', 'k', 'e', 'y', '-', '2'};
        uint64_t h2 = siphash(in, a + b + n + 2, k2);
        free(in);
        char hex[40];
        snprintf(hex, sizeof(hex), "%016llx%016llx", (unsigned long long)h1, (unsigned long long)h2);
        corr = key("ctl-corr:", hex);
    }
    char *akey = key("agent-key:", commissioned);
    valkeyAppendCommand(c, "WATCH %s %s %s", meta, corr ? corr : meta, akey);
    valkeyAppendCommand(c, "GET %s", meta);
    valkeyAppendCommand(c, "GET %s", corr ? corr : meta);
    valkeyAppendCommand(c, "EXISTS %s", akey);
    free(akey);
    valkeyReply *w = NULL, *m = NULL, *k = NULL, *kd = NULL;
    if (valkeyGetReply(c, (void **)&w) != VALKEY_OK || valkeyGetReply(c, (void **)&m) != VALKEY_OK ||
        valkeyGetReply(c, (void **)&k) != VALKEY_OK || valkeyGetReply(c, (void **)&kd) != VALKEY_OK) {
        if (w) freeReplyObject(w);
        if (m) freeReplyObject(m);
        if (k) freeReplyObject(k);
        free(meta);
        free(corr);
        return -1;
    }
    char *owner = NULL;
    int registered = meta_commissioner(m, kd, &owner);
    freeReplyObject(kd);
    if (!registered) {
        snprintf(d->why, sizeof(d->why), "%s has never registered", commissioned);
        d->refused = d->why;
    } else if (up && (!owner || strcmp(owner, to))) {
        if (!owner)
            snprintf(d->why, sizeof(d->why), "%s goes to the agent that manages the sender's lifetime; %s has none", type, from);
        else
            snprintf(d->why, sizeof(d->why), "%s goes to the agent that manages the sender's lifetime, %s, not %s", type,
                     owner, to);
        d->refused = d->why;
    } else if (!up && (!owner || strcmp(owner, from))) {
        if (!owner)
            snprintf(d->why, sizeof(d->why),
                     "%s may come only from the agent that manages the recipient's lifetime; %s has none (an agent "
                     "started by hand is stopped by its human owner)",
                     type, to);
        else
            snprintf(d->why, sizeof(d->why),
                     "%s may come only from the agent that manages the recipient's lifetime, %s, not %s", type, owner, from);
        d->refused = d->why;
    } else if (request_type) {
        records_t r;
        const int existing = k->type == VALKEY_REPLY_STRING && records_decode(k->str, k->len, 4, &r);
        if (!strcmp(type, request_type)) {
            if (existing) {
                d->refused = "correlation_conflict: request correlation already has an accepted request or response";
                records_free(&r);
            } else {
                records_t n = {0, 4, NULL};
                rec_add(&n);
                rec_set(&n, 0, 0, from);
                rec_set(&n, 0, 1, to);
                rec_set(&n, 0, 2, mid);
                rec_set(&n, 0, 3, "");
                d->corr_value = records_encode(&n, &d->corr_len);
                records_free(&n);
                d->corr_new = 1;
            }
        } else if (!existing) {
            d->refused = "control response has no retained correlated request";
        } else {
            if (strcmp(rec_get(&r, 0, 0), to) || strcmp(rec_get(&r, 0, 1), from))
                d->refused = "control response must reverse the request's addresses";
            else if (*rec_get(&r, 0, 3))
                d->refused = "correlation_conflict: request correlation already has an accepted response";
            else {
                rec_set(&r, 0, 3, mid);
                d->corr_value = records_encode(&r, &d->corr_len);
            }
            records_free(&r);
        }
    }
    if (!d->refused) {
        d->decided = 1;
        if (d->corr_value) {
            d->corr_key = corr;
            corr = NULL;
        }
    }
    free(owner);
    freeReplyObject(w);
    freeReplyObject(m);
    freeReplyObject(k);
    free(meta);
    free(corr);
    return 0;
}

/* Queue (inside a MULTI) the verdict on a control for its sender: accepted or
 * refused, routed like any message to the sender's control stream, where its
 * post waits for it. */
static int queue_control_verdict(valkeyContext *c, const entry_t *e, const char *status, const char *reason) {
    const char *from = entry_text(e, "from"), *mid = entry_text(e, "mid");
    if (!from || !mid || !locator_valid(from)) return 0;
    char *inbox = key("inbox", NULL);
    size_t n = strlen(mid) + 9;
    char *vmid = xcheck(malloc(n));
    snprintf(vmid, n, "verdict:%s", mid);
    valkeyAppendCommand(c, "XADD %s * kind control_verdict mid %s to %s from %s control_mid %s control_status %s "
                           "control_reason %s",
                        inbox, vmid, from, opt_id, mid, status, reason);
    free(vmid);
    free(inbox);
    return 1;
}

/* ---- agent-key leases (design-docs/hierarchical-routing.md, "Commissioner") ----
 * The router is the only writer of lease:, lease-gen:, sub:, agent-meta:,
 * agent-key:, agent-reserved-by: and lease-nonces:, and of every agent's
 * mail: agents only ask. A claimant (the shared claim user) puts
 * lease_challenge / lease_claim (to = the address, lease_answer = where to
 * answer) into lease-req and reads its answer in ctl-claim:<lease_answer>; a
 * leased agent connects as its own ACL user (password: its lease token T;
 * lease:<a> = SHA-256(T)) and puts every request - posts, radio requests,
 * renew, release, challenges and reservations - into req:<a>, which only
 * that user can write, so the router knows who asks; answers go to
 * ctl:<a>. Each request is handled in one WATCHed MULTI fenced by
 * router-lock. */

#define LEASE_NONCE_TTL_MS 60000
#define COMMISSIONER_MAX 128

static int hex_digit(char ch) {
    if (ch >= '0' && ch <= '9') return ch - '0';
    if (ch >= 'a' && ch <= 'f') return ch - 'a' + 10;
    return -1;
}

/* Exactly 2n lowercase hex digits into out[n]; 0 if `s` is not that. */
static int hex_decode(const char *s, uint8_t *out, size_t n) {
    if (!s || strlen(s) != 2 * n) return 0;
    for (size_t i = 0; i < n; i++) {
        int hi = hex_digit(s[2 * i]), lo = hex_digit(s[2 * i + 1]);
        if (hi < 0 || lo < 0) return 0;
        out[i] = (uint8_t)(hi << 4 | lo);
    }
    return 1;
}

static int is_hex(const char *s, size_t n) {
    uint8_t buf[64];
    return n <= sizeof(buf) && hex_decode(s, buf, n);
}

/* Does `sig_hex` (64 bytes) verify as an Ed25519 signature by `key_hex`
 * (32 bytes) over msg? */
static int ed25519_verifies(const char *sig_hex, const char *key_hex, const char *msg) {
    uint8_t sig[64], pk[32];
    if (!hex_decode(sig_hex, sig, 64) || !hex_decode(key_hex, pk, 32)) return 0;
    return crypto_ed25519_check(sig, pk, (const uint8_t *)msg, strlen(msg)) == 0;
}

/* A key that can be bound: a point of the curve (Monocypher decodes it in
 * crypto_eddsa_check_equation, which fails at once for a 32-byte string
 * that is no point; with R = the identity, S = 0 and h = 0 the equation
 * itself holds for every point) and not of small order. */
static int ed25519_key_usable(const uint8_t pk[32]) {
    uint8_t sig[64] = {1}, h[32] = {0}; /* R = (0, 1), the identity; S = 0 */
    return !ge25519_has_small_order(pk) && crypto_eddsa_check_equation(sig, pk, h) == 0;
}

/* The bare agent id of a leaf of this node (the protocol's strings name
 * agents by id, as the gateway does; on valkey an address is
 * <node locator>/<agent id>), or NULL if `address` is not one. */
static const char *bare_id(const char *address) {
    size_t n = strlen(opt_id);
    if (!address || strncmp(address, opt_id, n) || address[n] != '/' || !address[n + 1] || strchr(address + n + 1, '/'))
        return NULL;
    return address + n + 1;
}

/* "dario-agent-lease-v1\n{nonce}\n{address}\n{session}\n{incarnation}\n{commissioner}\n{key}",
 * or NULL if an address or commissioner is not a leaf of this node. */
static char *lease_proof_message(const char *nonce, const char *address, const char *session, const char *incarnation,
                                 const char *commissioner, const char *pubkey) {
    const char *a = bare_id(address), *cm = commissioner ? bare_id(commissioner) : "";
    if (!a || !cm) return NULL;
    return xasprintf("dario-agent-lease-v1\n%s\n%s\n%s\n%s\n%s\n%s", nonce, a, session, incarnation, cm, pubkey);
}

/* "dario-agent-reserve-v1\n{server_id}\n{nonce}\n{commissioner}\n{address}\n{key}",
 * agreed with the gateway: the commissioner's reservation of a child's
 * address for the child's key, over a nonce of its own address. */
static char *reserve_message(const char *nonce, const char *commissioner, const char *address, const char *pubkey) {
    const char *c = bare_id(commissioner), *a = bare_id(address);
    if (!c || !a) return NULL;
    return xasprintf("dario-agent-reserve-v1\n%s\n%s\n%s\n%s\n%s", node_id, nonce, c, a, pubkey);
}

/* Line `line` (0-based) of an agent-meta record (GET reply `r`) into out. */
static void meta_line(valkeyReply *r, int line, char *out, size_t cap) {
    out[0] = '\0';
    if (!r || r->type != VALKEY_REPLY_STRING) return;
    const char *p = r->str, *end = r->str + r->len;
    for (int i = 0; i < line; i++) {
        const char *nl = memchr(p, '\n', (size_t)(end - p));
        if (!nl) return;
        p = nl + 1;
    }
    const char *nl = memchr(p, '\n', (size_t)(end - p));
    size_t len = (size_t)((nl ? nl : end) - p);
    if (len >= cap) len = cap - 1;
    memcpy(out, p, len);
    out[len] = '\0';
}

static valkeyReply *lcmd(valkeyContext *c, const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    valkeyReply *r = valkeyvCommand(c, fmt, ap);
    va_end(ap);
    return r;
}

/* The effective commissioner of a leaf, read under WATCH: 1 registered (with
 * *out malloc'd, NULL for none - also for a registration without a bound
 * key), 0 not registered, -1 I/O error. *keyed: whether a key is bound. */
static int effective_commissioner(valkeyContext *c, const char *address, char **out, int *keyed, char **bound_key) {
    char *meta = key("agent-meta:", address), *akey = key("agent-key:", address);
    valkeyAppendCommand(c, "WATCH %s %s", meta, akey);
    valkeyAppendCommand(c, "GET %s", meta);
    valkeyAppendCommand(c, "GET %s", akey);
    free(meta);
    free(akey);
    valkeyReply *q[3] = {0};
    for (int i = 0; i < 3; i++)
        if (valkeyGetReply(c, (void **)&q[i]) != VALKEY_OK) {
            for (int j = 0; j < 3; j++)
                if (q[j]) freeReplyObject(q[j]);
            return -1;
        }
    *keyed = q[2]->type == VALKEY_REPLY_STRING;
    if (bound_key) *bound_key = *keyed ? memdup0(q[2]->str, q[2]->len) : NULL;
    valkeyReply one = {.type = VALKEY_REPLY_INTEGER, .integer = *keyed};
    int registered = meta_commissioner(q[1], &one, out);
    for (int j = 0; j < 3; j++) freeReplyObject(q[j]);
    return registered;
}

/* A strictly positive decimal integer field, or -1. */
static long long positive_field(const entry_t *e, const char *field) {
    const char *v = entry_text(e, field);
    if (!v || !*v) return -1;
    char *end;
    errno = 0;
    long long n = strtoll(v, &end, 10);
    return *end || errno || n <= 0 ? -1 : n;
}

struct lease_answer {
    const char *status; /* ok | conflict | refused | fenced */
    const char *code;   /* the gateway's HTTP status: 200, 409, 400, 401, 403, 422 */
    char reason[512];
    const char *pairs[16];
    int npairs;
};

static void lease_refuse(struct lease_answer *a, const char *code, const char *fmt, ...) {
    if (a->status) return; /* the first refusal stands */
    a->status = "refused";
    a->code = code;
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(a->reason, sizeof(a->reason), fmt, ap);
    va_end(ap);
}

/* ---- per-agent ACL users ----
 * A leased agent connects as its own ACL user, whose password is its lease
 * token T: the router sets it with #<SHA-256(T)>, the value lease:<a> holds.
 * Its rules grant only the agent's own keys (agent_user_rules). */

#define AGENT_USER_PREFIX "vs-agent:"

/* Lowercase hex of s[0..n) (malloc'd). */
static char *hex_dup(const char *s, size_t n) {
    char *out = xcheck(malloc(2 * n + 1));
    for (size_t i = 0; i < n; i++) snprintf(out + 2 * i, 3, "%02x", (unsigned char)s[i]);
    out[2 * n] = '\0';
    return out;
}

/* "vs-agent:<hex of the key prefix>:", the start of every agent user's name
 * of this router (malloc'd). */
static char *agent_user_head(void) {
    char *hp = hex_dup(P, strlen(P));
    char *h = xasprintf("%s%s:", AGENT_USER_PREFIX, hp);
    free(hp);
    return h;
}

/* "vs-agent:<hex of the key prefix>:<hex of the address>": no operator user
 * starts with vs-agent:, and hex has no space, which user names cannot
 * contain. */
static char *agent_user_name(const char *addr) {
    char *head = agent_user_head(), *ha = hex_dup(addr, strlen(addr));
    char *u = xasprintf("%s%s", head, ha);
    free(head);
    free(ha);
    return u;
}

/* The address of an agent user of this router's prefix, or NULL. */
static char *agent_user_address(const char *user) {
    char *head = agent_user_head();
    size_t hl = strlen(head);
    int ours = !strncmp(user, head, hl);
    free(head);
    if (!ours) return NULL;
    const char *h = user + hl;
    size_t n = strlen(h);
    if (n == 0 || n % 2) return NULL;
    char *addr = xcheck(malloc(n / 2 + 1));
    for (size_t i = 0; i < n / 2; i++) {
        int hi = hex_digit(h[2 * i]), lo = hex_digit(h[2 * i + 1]);
        if (hi < 0 || lo < 0) {
            free(addr);
            return NULL;
        }
        addr[i] = (char)(hi << 4 | lo);
    }
    addr[n / 2] = '\0';
    return addr;
}

/* A key pattern for exactly `prefix_kind` + addr: glob characters of the
 * address escaped, so that an address ending in a star cannot widen it. */
static char *exact_pattern(const char *perm, const char *kind, const char *addr) {
    char *k = key(kind, addr);
    size_t n = strlen(k);
    size_t pl = strlen(perm);
    char *p = xcheck(malloc(pl + 2 * n + 1)), *o = p;
    memcpy(o, perm, pl);
    o += pl;
    for (size_t i = 0; i < n; i++) { /* at most two bytes per byte of k */
        if (strchr("*?[]\\", k[i])) *o++ = '\\';
        *o++ = k[i];
    }
    *o = '\0';
    free(k);
    return p;
}

/* ACL SETUSER <user> reset on #<hash> <rules>, appended (inside or outside a
 * MULTI), as selectors (one per kind of access, so that XADD reaches only
 * req:<a>). The rules, each needed by the agent-mail client on its own keys:
 *   ~mbox:<a>          its mailbox: XREADGROUP, XACK, XPENDING, XAUTOCLAIM,
 *                      XRANGE, XLEN, XINFO, XGROUP CREATE of the group
 *                      `agent` - no XADD: only the router writes mailboxes
 *   %R~ctl:<a>         answers of its router and wake notices (XREAD,
 *                      XREVRANGE)
 *   %R~mbox:<a>        with ctl:<a> in the same selector, so that one
 *                      XREAD BLOCK waits for mail and notices together
 *   %W~req:<a>         its requests to the router (XADD only)
 *   %R~radio-mine:<a>  its radio subscriptions (Radio::subscriptions)
 *   %R~lease:<a>       its own fence (GET, WATCH of lease:<a>)
 * No SCAN (no key pattern restricts it: it lists every key name of the
 * node) and no directory keys: Directory::list is a request (list_request).
 * Commands: the ones those calls use, no others (no DEL, XDEL, XTRIM,
 * XSETID, XGROUP DESTROY/SETID/DELCONSUMER, SET, ACL, ...). */
static void append_agent_user(valkeyContext *c, const char *addr, const char *hash) {
    char *user = agent_user_name(addr);
    char pass[66];
    snprintf(pass, sizeof(pass), "#%s", hash);
    char *mbox = exact_pattern("~", "mbox:", addr), *req = exact_pattern("%W~", "req:", addr);
    char *ctl = exact_pattern("%R~", "ctl:", addr), *mine = exact_pattern("%R~", "radio-mine:", addr);
    char *lease = exact_pattern("%R~", "lease:", addr), *rmbox = exact_pattern("%R~", "mbox:", addr);
    /* Selectors: a command runs if one of them allows it on its keys, so XADD
     * reaches req:<a> only, never the agent's own mailbox. */
    char *sel_mbox = xasprintf("(%s +xreadgroup +xack +xpending +xautoclaim +xinfo|groups +xinfo|stream +xrange "
                               "+xlen +xgroup|create)",
                               mbox);
    char *sel_req = xasprintf("(%s +xadd)", req);
    char *sel_read = xasprintf("(%s %s %s %s +get +exists +watch +xread +xrange +xrevrange +xlen)", ctl, rmbox, mine, lease);
    const char *args[] = {"ACL",   "SETUSER", user,      "reset",  "on",     pass,     "-@all",   "+auth", "+hello",
                          "+ping", "+multi",  "+exec",   "+discard", "+unwatch", sel_mbox, sel_req, sel_read};
    argv_t a = {0};
    for (size_t i = 0; i < sizeof(args) / sizeof(args[0]); i++) av_push(&a, args[i]);
    valkeyAppendCommandArgv(c, a.argc, a.argv, a.len);
    av_free(&a);
    free(mbox);
    free(req);
    free(ctl);
    free(mine);
    free(lease);
    free(rmbox);
    free(sel_mbox);
    free(sel_req);
    free(sel_read);
    free(user);
}

static void append_agent_user_delete(valkeyContext *c, const char *addr) {
    char *user = agent_user_name(addr);
    valkeyAppendCommand(c, "ACL DELUSER %s", user);
    free(user);
}

/* The leased addresses whose req:<a> the lease thread reads. Only that
 * thread touches it. */
static char **req_addrs = NULL;
static int nreq = 0;

static void req_set_add(const char *addr) {
    for (int i = 0; i < nreq; i++)
        if (!strcmp(req_addrs[i], addr)) return;
    req_addrs = xcheck(realloc(req_addrs, (size_t)(nreq + 1) * sizeof(char *)));
    req_addrs[nreq++] = memdup0(addr, strlen(addr));
}

static void req_set_remove(const char *addr) {
    for (int i = 0; i < nreq; i++)
        if (!strcmp(req_addrs[i], addr)) {
            free(req_addrs[i]);
            req_addrs[i] = req_addrs[--nreq];
            return;
        }
}

static void req_set_clear(void) {
    for (int i = 0; i < nreq; i++) free(req_addrs[i]);
    nreq = 0;
}

/* (Re)creates the user and the request stream's group of every live lease:
 * ACL state is not in the AOF, so after the server restarted (or at our
 * start) every leased agent's user is made again from lease:<a> = SHA-256
 * of its token; also refreshes the set of request streams to read. 1 done,
 * 0 retry later (e.g. LOADING), -1 I/O error. */
static int agent_users_rebuild(valkeyContext *c) {
    char *pat = key("lease:*", NULL);
    char cursor[32] = "0";
    int ok = 1;
    req_set_clear();
    do {
        valkeyReply *r = valkeyCommand(c, "SCAN %s MATCH %s COUNT 1000", cursor, pat);
        if (!r) {
            free(pat);
            return -1;
        }
        if (r->type != VALKEY_REPLY_ARRAY || r->elements != 2) {
            if (r->type == VALKEY_REPLY_ERROR) logmsg("rebuilding agent users: %s", r->str);
            freeReplyObject(r);
            free(pat);
            return 0;
        }
        snprintf(cursor, sizeof(cursor), "%s", r->element[0]->str);
        valkeyReply *keys = r->element[1];
        for (size_t i = 0; i < keys->elements && ok; i++) {
            const char *addr = keys->element[i]->str + strlen(P) + strlen("lease:");
            valkeyReply *g = valkeyCommand(c, "GET %s", keys->element[i]->str);
            if (!g) {
                ok = -1;
                break;
            }
            if (g->type == VALKEY_REPLY_STRING && is_hex(g->str, 32)) {
                append_agent_user(c, addr, g->str);
                char *rq = key("req:", addr);
                valkeyAppendCommand(c, "XGROUP CREATE %s router 0 MKSTREAM", rq);
                free(rq);
                for (int k = 0; k < 2 && ok == 1; k++) {
                    valkeyReply *x = NULL;
                    if (valkeyGetReply(c, (void **)&x) != VALKEY_OK) {
                        ok = -1;
                        break;
                    }
                    if (x->type == VALKEY_REPLY_ERROR && !is_err(x, "BUSYGROUP")) {
                        logmsg("rebuilding the user of %s: %s", addr, x->str);
                        if (is_err(x, "LOADING")) ok = 0;
                    }
                    freeReplyObject(x);
                }
                req_set_add(addr);
            }
            freeReplyObject(g);
        }
        freeReplyObject(r);
    } while (ok == 1 && strcmp(cursor, "0"));
    free(pat);
    return ok;
}

/* The nonces of an address: lease-nonces:<a>, records of (nonce, expiry
 * ms), at most LEASE_NONCE_MAX live ones. */
#define LEASE_NONCE_MAX 4
#define RESERVE_MAX 16 /* reservations of one commissioner waiting for their first lease */
enum { LN_NONCE, LN_EXPIRES, LN_NFIELD };

static void nonces_prune(records_t *r, long long now) {
    for (int i = r->nrec - 1; i >= 0; i--)
        if (atoll(rec_get(r, i, LN_EXPIRES)) <= now) rec_remove(r, i);
}

/* Walks the (effective) commissioner chain up from `commissioner`, which
 * must be a registered agent of this node, refusing if it meets `addr` (a
 * cycle). Every registration and key read is watched. *ckey: the
 * commissioner's bound key (malloc'd) or NULL. -1 on I/O error. */
static int commissioner_check(valkeyContext *c, const char *commissioner, const char *addr, struct lease_answer *a,
                              char **ckey) {
    char *up = NULL;
    int keyed = 0;
    *ckey = NULL;
    int reg = effective_commissioner(c, commissioner, &up, &keyed, ckey);
    if (reg < 0) return -1;
    if (!reg) {
        lease_refuse(a, "422", "commissioner %s has never registered on this node", commissioner);
    } else {
        for (int depth = 0; up && !a->status; depth++) {
            if (!strcmp(up, addr) || depth > 1000) {
                lease_refuse(a, "422", "commissioner %s of %s would close a commissioner cycle", commissioner, addr);
                break;
            }
            char *next = NULL, *child = NULL;
            int k2;
            int local = classify(up, &child) == R_LOCAL;
            free(child);
            int r = local ? effective_commissioner(c, up, &next, &k2, NULL) : 0;
            if (r < 0) {
                free(up);
                return -1;
            }
            free(up);
            up = next; /* not registered or not ours: the chain ends here */
        }
    }
    free(up);
    return 0;
}

/* Decides a lease_claim under WATCH; fills `a` with a refusal, or leaves
 * a->status NULL and sets *recorded_out to the commissioner the lease runs
 * under (malloc'd, NULL for none). `bound` (the bound key or NULL),
 * `reserved_by` (the reserving commissioner or NULL) and `own` (agent-meta
 * GET reply) were read already, `nonce_ok` too. */
static int lease_claim_decide(valkeyContext *c, const entry_t *e, const char *addr, int nonce_ok, const char *bound,
                              const char *reserved_by, valkeyReply *own, struct lease_answer *a, char **recorded_out) {
    const char *pub = entry_text(e, "lease_key"), *nonce = entry_text(e, "lease_nonce");
    const char *proof = entry_text(e, "lease_proof");
    const char *session = entry_text(e, "lease_session"), *incarnation = entry_text(e, "lease_incarnation");
    const char *commissioner = entry_text(e, "lease_commissioner");
    *recorded_out = NULL;
    if (!nonce_ok) {
        lease_refuse(a, "401", "unknown, used or expired nonce");
        return 0;
    }
    if (bound && strcmp(bound, pub)) {
        lease_refuse(a, "403", "%s is bound to another key", addr);
        return 0;
    }
    char *msg = lease_proof_message(nonce, addr, session, incarnation, commissioner, pub);
    int proven = msg && ed25519_verifies(proof, pub, msg);
    free(msg);
    if (!proven) {
        lease_refuse(a, "401", "the proof does not verify against the key");
        return 0;
    }
    /* The commissioner is recorded only by a reservation (or, for an address
     * bound before reservations, by its registration under that key), and a
     * lease must name it: the name is inside the signed proof, the agent's
     * consent. Naming none is no consent (else a reservation of a root
     * agent's fresh address for its public key would adopt it). */
    char *recorded = NULL;
    if (reserved_by) {
        recorded = memdup0(reserved_by, strlen(reserved_by));
    } else {
        valkeyReply one = {.type = VALKEY_REPLY_INTEGER, .integer = bound != NULL};
        meta_commissioner(own, &one, &recorded);
    }
    if (recorded && (!commissioner || strcmp(commissioner, recorded))) {
        lease_refuse(a, "403", "%s runs under %s: its lease must name it as commissioner", addr, recorded);
        free(recorded);
        return 0;
    }
    if (commissioner && !recorded) {
        /* As the gateway: naming a commissioner for an address nobody
         * reserved is 422 if that commissioner is unregistered or keyless,
         * otherwise 403. */
        const char *code = "403";
        if (!recorded) {
            char *up = NULL, *ckey = NULL;
            int keyed = 0, reg = effective_commissioner(c, commissioner, &up, &keyed, &ckey);
            free(up);
            free(ckey);
            if (reg < 0) {
                free(recorded);
                return -1;
            }
            if (!reg || !keyed) code = "422";
        }
        lease_refuse(a, code, "the commissioner of %s is %s: only a reservation records one", addr,
                     recorded ? recorded : "none");
        free(recorded);
        return 0;
    }
    *recorded_out = recorded;
    return 0;
}

/* Handles a lease request: from lease-req:<claim_addr> (`owner` NULL:
 * lease_challenge and lease_claim, answered into ctl-claim:<lease_answer>)
 * or from the agent's own req:<owner> (lease_renew, lease_release,
 * lease_reserve, answered into ctl:<owner>). Returns like route_entry. */
static int lease_request(valkeyContext *c, const char *stream, const entry_t *e, const char *owner,
                         const char *claim_addr) {
    const int kind = entry_kind(e);
    const char *req = entry_text(e, "lease_req"), *answer = entry_text(e, "lease_answer");
    /* the address is the stream's: req:<owner> or lease-req:<claim_addr> */
    const char *addr = owner ? owner : claim_addr;
    const char *misplaced = NULL;
    char *child = NULL;
    const int shared = owner == NULL;
    if (!req || !*req || !addr)
        misplaced = "malformed";
    else if (shared && (kind != K_LEASE_CHALLENGE && kind != K_LEASE_CLAIM))
        misplaced = "lease-req:<address> takes lease_challenge and lease_claim only";
    else if (!shared && kind == K_LEASE_CLAIM)
        misplaced = "a claim goes to lease-req:<address>";
    else if (shared && !is_hex(answer, 32))
        misplaced = "lease_answer must be 64 lowercase hex digits";
    else if (classify(addr, &child) != R_LOCAL)
        misplaced = "a lease request is for a leaf of this node";
    free(child);
    if (misplaced) return dead_letter(c, stream, e, misplaced) ? 1 : -1;
    const char *op = kind == K_LEASE_CHALLENGE ? "challenge"
                     : kind == K_LEASE_CLAIM   ? "claim"
                     : kind == K_LEASE_RENEW   ? "renew"
                     : kind == K_LEASE_RELEASE ? "release"
                                               : "reserve";
    /* reserve: the commissioner (owner) reserves `to` for a child's key */
    const char *target = kind == K_LEASE_RESERVE ? entry_text(e, "to") : addr;
    struct lease_answer a;
    memset(&a, 0, sizeof(a));
    char *tchild = NULL;
    if (!target || classify(target, &tchild) != R_LOCAL) {
        free(tchild);
        lease_refuse(&a, "400", "the reserved address must be an agent of this node");
        target = addr;
    } else {
        free(tchild);
    }
    char *lock = key("router-lock", NULL), *lease = key("lease:", addr), *gen = key("lease-gen:", addr);
    char *sub = key("sub:", addr), *meta = key("agent-meta:", addr), *akey = key("agent-key:", target);
    char *nonces = key("lease-nonces:", addr), *resv = key("agent-reserved-by:", target);
    char *ctl = shared ? key("ctl-claim:", answer) : key("ctl:", owner), *rq = key("req:", addr);
    char *bound = NULL, *reserved_by = NULL, *encoded = NULL, *nonces_enc = NULL, *recorded = NULL, *owner_key = NULL;
    size_t nonces_len = 0;
    char nonce_new[65] = "", genbuf[32] = "", holder[3][256];
    records_t nrecs = {0, LN_NFIELD, NULL}, resvs = {0, 1, NULL};
    int resvs_changed = 0, reserve_same = 0;
    valkeyReply *own = NULL;
    int rc = -1, nonce_ok = 0;
    unsigned long long next_gen = 1;
    long long ttl = positive_field(e, "lease_ttl"), retention = positive_field(e, "lease_retention");
    const long long now = now_ms();

    valkeyReply *r = lcmd(c, "WATCH %s %s %s %s %s %s %s %s", lock, lease, gen, sub, meta, akey, nonces, resv);
    if (!r) goto out;
    freeReplyObject(r);
    valkeyAppendCommand(c, "GET %s", lock);
    valkeyAppendCommand(c, "GET %s", lease);
    valkeyAppendCommand(c, "GET %s", akey);
    valkeyAppendCommand(c, "GET %s", nonces);
    valkeyAppendCommand(c, "GET %s", gen);
    valkeyAppendCommand(c, "GET %s", meta);
    valkeyAppendCommand(c, "GET %s", resv);
    enum { NQ = 7 };
    valkeyReply *q[NQ] = {0};
    for (int i = 0; i < NQ; i++)
        if (valkeyGetReply(c, (void **)&q[i]) != VALKEY_OK) {
            for (int j = 0; j < NQ; j++)
                if (q[j]) freeReplyObject(q[j]);
            goto out;
        }
    int fenced = q[0]->type == VALKEY_REPLY_STRING && strcmp(q[0]->str, lock_token) != 0;
    int unlocked = q[0]->type != VALKEY_REPLY_STRING;
    const int held = q[1]->type == VALKEY_REPLY_STRING;
    if (q[2]->type == VALKEY_REPLY_STRING) bound = memdup0(q[2]->str, q[2]->len);
    if (q[3]->type == VALKEY_REPLY_STRING && !records_decode(q[3]->str, q[3]->len, LN_NFIELD, &nrecs))
        nrecs.nrec = 0; /* not ours to keep: start again */
    nonces_prune(&nrecs, now);
    if (q[4]->type == VALKEY_REPLY_STRING) {
        char *end;
        errno = 0;
        unsigned long long g = strtoull(q[4]->str, &end, 10);
        if (*end || errno) {
            logmsg("%s is not a lease generation: keeping %s pending", gen, e->id);
            unlocked = 1; /* retry later, like a missing lock */
        }
        next_gen = g + 1;
    }
    own = q[5];
    q[5] = NULL;
    if (q[6]->type == VALKEY_REPLY_STRING) reserved_by = memdup0(q[6]->str, q[6]->len);
    for (int j = 0; j < NQ; j++)
        if (q[j]) freeReplyObject(q[j]);
    if (fenced || unlocked) {
        freeReplyObject(lcmd(c, "UNWATCH"));
        sleep_ms(unlocked ? 100 : 1000);
        rc = fenced ? -2 : 0;
        goto out;
    }
    const char *nonce = entry_text(e, "lease_nonce");
    int nonce_index = -1;
    for (int i = 0; nonce && i < nrecs.nrec; i++)
        if (!strcmp(rec_get(&nrecs, i, LN_NONCE), nonce)) nonce_index = i;
    nonce_ok = nonce_index >= 0;

    if (kind == K_LEASE_CHALLENGE) {
        /* At most LEASE_NONCE_MAX live nonces per address: the oldest one
         * makes room (a refusal would let anyone lock an address out by
         * holding its nonces). */
        while (nrecs.nrec >= LEASE_NONCE_MAX) rec_remove(&nrecs, 0);
        random_hex(nonce_new, 32);
        int i = rec_add(&nrecs);
        char exp[32];
        snprintf(exp, sizeof(exp), "%lld", now + LEASE_NONCE_TTL_MS);
        rec_set(&nrecs, i, LN_NONCE, nonce_new);
        rec_set(&nrecs, i, LN_EXPIRES, exp);
        a.pairs[a.npairs++] = "lease_nonce";
        a.pairs[a.npairs++] = nonce_new;
        a.pairs[a.npairs++] = "lease_server_id";
        a.pairs[a.npairs++] = node_id;
    } else if (kind == K_LEASE_RENEW || kind == K_LEASE_RELEASE) {
        /* Only the agent's own user writes req:<a>, and a new claim makes
         * that user anew: a live lease here is the requester's. */
        if (kind == K_LEASE_RENEW && (ttl < 0 || retention < 0))
            lease_refuse(&a, "400", "lease_ttl and lease_retention must be positive integers");
        else if (!held)
            lease_refuse(&a, "403", "the lease of %s has expired or was released", addr);
    } else if (kind == K_LEASE_RESERVE) {
        /* The commissioner (owner) reserves `target` for a child's key, in
         * the order agreed with the gateway: its own key bound, the
         * signature, its nonce, (the stream is its own), no cycle, the
         * address free or reserved the same way already. */
        uint8_t pk[32];
        const char *pub = entry_text(e, "lease_key"), *sig = entry_text(e, "lease_signature");
        if (!held) lease_refuse(&a, "403", "the lease of %s has expired or was released", addr);
        if (!hex_decode(pub, pk, 32))
            lease_refuse(&a, "400", "lease_key must be 64 lowercase hex digits");
        else if (!ed25519_key_usable(pk))
            lease_refuse(&a, "422", "lease_key is no point of the curve or of small order");
        if (!is_hex(sig, 64)) lease_refuse(&a, "400", "lease_signature must be 128 lowercase hex digits");
        if (!is_hex(nonce, 32)) lease_refuse(&a, "400", "lease_nonce must be 64 lowercase hex digits");
        if (strpbrk(target, " ()\"'\\"))
            lease_refuse(&a, "400", "an agent address cannot contain a space, parenthesis, quote or backslash (ACL rules)");
        if (!strcmp(target, addr)) lease_refuse(&a, "422", "an agent cannot commission itself");
        if (!a.status) {
            char *okey = key("agent-key:", addr);
            valkeyReply *w = lcmd(c, "WATCH %s", okey), *g = w ? lcmd(c, "GET %s", okey) : NULL;
            free(okey);
            if (w) freeReplyObject(w);
            if (!g) goto out;
            if (g->type == VALKEY_REPLY_STRING) owner_key = memdup0(g->str, g->len);
            freeReplyObject(g);
            if (!owner_key) lease_refuse(&a, "422", "%s has no bound key", addr); /* a */
        }
        if (!a.status) {
            char *rm = reserve_message(nonce, addr, target, pub);
            if (!rm || !ed25519_verifies(sig, owner_key, rm)) /* b (the owner's key was checked when bound) */
                lease_refuse(&a, "401", "the reservation does not verify against the key of %s", addr);
            free(rm);
        }
        if (!a.status && !nonce_ok) lease_refuse(&a, "401", "unknown, used or expired nonce"); /* c */
        if (!a.status) { /* e */
            char *ckey = NULL;
            if (commissioner_check(c, addr, target, &a, &ckey) < 0) goto out;
            free(ckey);
        }
        /* f: the same reservation again is accepted; otherwise the address
         * must have no lease history at all (a bound key, or a keyless
         * registration from before keys, would be locked out). */
        const int same = bound && !strcmp(bound, pub) && reserved_by && !strcmp(reserved_by, addr);
        reserve_same = same;
        if (!a.status && !same) {
            const char *kinds[] = {"lease:", "lease-gen:", "sub:", "agent-meta:", "agent-key:", "agent-reserved-by:"};
            argv_t ex = {0};
            char *ks[6];
            for (int i = 0; i < 6; i++) ks[i] = key(kinds[i], target);
            av_push(&ex, "WATCH");
            for (int i = 0; i < 6; i++) av_push(&ex, ks[i]);
            valkeyReply *wr = valkeyCommandArgv(c, ex.argc, ex.argv, ex.len);
            av_free(&ex);
            ex = (argv_t){0};
            av_push(&ex, "EXISTS");
            for (int i = 0; i < 6; i++) av_push(&ex, ks[i]);
            valkeyReply *n = wr ? valkeyCommandArgv(c, ex.argc, ex.argv, ex.len) : NULL;
            av_free(&ex);
            for (int i = 0; i < 6; i++) free(ks[i]);
            if (wr) freeReplyObject(wr);
            if (!n) goto out;
            if (n->type != VALKEY_REPLY_INTEGER || n->integer != 0)
                lease_refuse(&a, "403", "%s has a lease history or another reservation", target);
            freeReplyObject(n);
        }
        /* At most RESERVE_MAX reservations of one commissioner wait for
         * their first lease (reservations:<commissioner>, pruned of the
         * claimed and the no longer its): a leased agent cannot buy up the
         * node's names. */
        if (!a.status && !same) {
            char *rk = key("reservations:", addr);
            valkeyReply *w = valkeyCommand(c, "WATCH %s", rk), *g = w ? valkeyCommand(c, "GET %s", rk) : NULL;
            if (w) freeReplyObject(w);
            if (!g) {
                free(rk);
                goto out;
            }
            if (g->type == VALKEY_REPLY_STRING) records_decode(g->str, g->len, 1, &resvs);
            freeReplyObject(g);
            free(rk);
            for (int k = resvs.nrec - 1; k >= 0; k--) {
                const char *child = rec_get(&resvs, k, 0);
                char *gk = key("lease-gen:", child), *rb = key("agent-reserved-by:", child);
                valkeyReply *x = valkeyCommand(c, "EXISTS %s", gk), *y = x ? valkeyCommand(c, "GET %s", rb) : NULL;
                free(gk);
                free(rb);
                if (!x || !y) {
                    if (x) freeReplyObject(x);
                    goto out;
                }
                int waiting = x->type == VALKEY_REPLY_INTEGER && x->integer == 0 && y->type == VALKEY_REPLY_STRING &&
                              !strcmp(y->str, addr);
                freeReplyObject(x);
                freeReplyObject(y);
                if (!waiting) rec_remove(&resvs, k);
            }
            if (resvs.nrec >= RESERVE_MAX)
                lease_refuse(&a, "403", "%s has %d reservations waiting for their first lease already", addr, RESERVE_MAX);
            else
                rec_set(&resvs, rec_add(&resvs), 0, target);
            resvs_changed = 1;
        }
        if (!a.status) {
            rec_remove(&nrecs, nonce_index);
            const char *rp[] = {"lease_address", target, "lease_commissioner", addr};
            for (int i = 0; i < 4; i++) a.pairs[a.npairs++] = rp[i];
        }
    } else { /* claim */
        const char *pub = entry_text(e, "lease_key"), *proof = entry_text(e, "lease_proof");
        const char *commissioner = entry_text(e, "lease_commissioner");
        /* First of all: a commissioner is a leaf of this node (the signed
         * text names it by its bare id), or the claim names none. */
        if (entry_find(e, "lease_commissioner") >= 0) {
            if (!commissioner || !*commissioner || strlen(commissioner) > COMMISSIONER_MAX || !locator_valid(commissioner))
                lease_refuse(&a, "400", "commissioner must be a nonempty agent address of at most %d bytes",
                             COMMISSIONER_MAX);
            else if (!bare_id(commissioner))
                lease_refuse(&a, "422", "commissioner %s is not an agent of this node", commissioner);
            else if (!strcmp(commissioner, addr))
                lease_refuse(&a, "422", "an agent cannot commission itself");
        }
        const char *fields[] = {"lease_session", "lease_incarnation", "lease_machine", "lease_cwd", "lease_name"};
        for (size_t i = 0; i < sizeof(fields) / sizeof(fields[0]); i++) {
            const char *v = entry_text(e, fields[i]);
            if (!v || strchr(v, '\n')) lease_refuse(&a, "400", "%s must be present, without NUL or newline", fields[i]);
        }
        const char *pid = entry_text(e, "lease_pid");
        char *end = NULL;
        if (pid) {
            errno = 0;
            (void)strtoll(pid, &end, 10);
        }
        if (!pid || !*pid || *end || errno) lease_refuse(&a, "400", "lease_pid must be an integer");
        if (strpbrk(addr, " ()\"'\\"))
            lease_refuse(&a, "400", "an agent address cannot contain a space, parenthesis, quote or backslash (ACL rules)");
        uint8_t pk[32];
        if (!hex_decode(pub, pk, 32))
            lease_refuse(&a, "400", "lease_key must be 64 lowercase hex digits");
        else if (!ed25519_key_usable(pk)) /* never verifies, never binds */
            lease_refuse(&a, "401", "lease_key is no point of the curve or of small order");
        if (!is_hex(entry_text(e, "lease_token_hash"), 32))
            lease_refuse(&a, "400", "lease_token_hash must be 64 lowercase hex digits");
        if (!is_hex(nonce, 32)) lease_refuse(&a, "400", "lease_nonce must be 64 lowercase hex digits");
        if (!is_hex(proof, 64)) lease_refuse(&a, "400", "lease_proof must be 128 lowercase hex digits");
        if (ttl < 0 || retention < 0) lease_refuse(&a, "400", "lease_ttl and lease_retention must be positive integers");
        if (!a.status && held) {
            a.status = "conflict";
            a.code = "409";
            snprintf(a.reason, sizeof(a.reason), "%s is held", addr);
            meta_line(own, 2, holder[0], sizeof(holder[0]));
            meta_line(own, 3, holder[1], sizeof(holder[1]));
            meta_line(own, 1, holder[2], sizeof(holder[2]));
            const char *hp[] = {"lease_machine", holder[0], "lease_pid", holder[1], "lease_incarnation", holder[2]};
            for (int i = 0; i < 6; i++) a.pairs[a.npairs++] = hp[i];
        }
        if (!a.status && lease_claim_decide(c, e, addr, nonce_ok, bound, reserved_by, own, &a, &recorded) < 0) goto out;
        if (!a.status) {
            snprintf(genbuf, sizeof(genbuf), "%llu", next_gen);
            const char *ok[] = {"lease_generation", genbuf, "lease_bound", bound ? "existing" : "new"};
            for (int i = 0; i < 4; i++) a.pairs[a.npairs++] = ok[i];
            const char *lines[] = {entry_text(e, "lease_session"), entry_text(e, "lease_incarnation"),
                                   entry_text(e, "lease_machine"), pid, entry_text(e, "lease_cwd"),
                                   entry_text(e, "lease_name"), recorded ? recorded : ""};
            encoded = xasprintf("%s\n%s\n%s\n%s\n%s\n%s\n%s", lines[0], lines[1], lines[2], lines[3], lines[4],
                                lines[5], lines[6]);
            rec_remove(&nrecs, nonce_index); /* used: a failed claim leaves it */
        }
    }
    if (!a.status) {
        a.status = "ok";
        a.code = "200";
    }

    const int ok = !strcmp(a.status, "ok");
    int queued = 0;
    valkeyAppendCommand(c, "MULTI");
    if (ok && (kind == K_LEASE_CHALLENGE || kind == K_LEASE_CLAIM || kind == K_LEASE_RESERVE)) {
        if (nrecs.nrec) {
            nonces_enc = records_encode(&nrecs, &nonces_len);
            valkeyAppendCommand(c, "SET %s %b PX %d", nonces, nonces_enc, nonces_len, LEASE_NONCE_TTL_MS);
        } else {
            valkeyAppendCommand(c, "DEL %s", nonces);
        }
        queued++;
    }
    if (ok && kind == K_LEASE_CLAIM) {
        const char *hash = entry_text(e, "lease_token_hash");
        /* Trust on first use: an address without a key binds the agent's
         * own key, proven just now; never a commissioner's. */
        if (!bound) {
            valkeyAppendCommand(c, "SET %s %s", akey, entry_text(e, "lease_key"));
            queued++;
        } else if (reserved_by) {
            /* The child's first lease consumes its reservation: the key and
             * the commissioner it recorded are the address's own from now
             * on, and no longer expire. */
            valkeyAppendCommand(c, "SET %s %s", akey, bound); /* SET without PX: no expiry (PERSIST is not in this server) */
            valkeyAppendCommand(c, "SET %s %s", resv, reserved_by);
            queued += 2;
        }
        valkeyAppendCommand(c, "SET %s %s", gen, genbuf);
        valkeyAppendCommand(c, "SET %s %s NX PX %lld", lease, hash, ttl);
        valkeyAppendCommand(c, "SET %s %s PX %lld", sub, addr, retention);
        valkeyAppendCommand(c, "SET %s %s PX %lld", meta, encoded, retention);
        /* The agent's user, anew: DELUSER closes every connection of a
         * previous holder; the request stream starts empty. */
        append_agent_user_delete(c, addr);
        append_agent_user(c, addr, hash);
        valkeyAppendCommand(c, "DEL %s", rq);
        valkeyAppendCommand(c, "XGROUP CREATE %s router 0 MKSTREAM", rq);
        queued += 8;
    } else if (ok && kind == K_LEASE_RENEW) {
        valkeyAppendCommand(c, "PEXPIRE %s %lld", lease, ttl);
        valkeyAppendCommand(c, "PEXPIRE %s %lld", sub, retention);
        valkeyAppendCommand(c, "PEXPIRE %s %lld", meta, retention);
        queued += 3;
    } else if (ok && kind == K_LEASE_RESERVE && !reserve_same) {
        /* A reservation waits for its child's first lease, at most
         * --reservation-ttl: the key binding and the commissioner record
         * expire together, and the address is free again. The same
         * reservation again changes nothing (its time is not extended). */
        valkeyAppendCommand(c, "SET %s %s PX %lld", akey, entry_text(e, "lease_key"), opt_reservation_ttl);
        valkeyAppendCommand(c, "SET %s %s PX %lld", resv, addr, opt_reservation_ttl);
        queued += 2;
        if (resvs_changed) {
            size_t rl;
            char *enc = records_encode(&resvs, &rl), *rk = key("reservations:", addr);
            valkeyAppendCommand(c, "SET %s %b", rk, enc, rl);
            free(enc);
            free(rk);
            queued++;
        }
    }
    size_t mn = strlen(req) + 11;
    char *rmid = xcheck(malloc(mn));
    snprintf(rmid, mn, "lease-rep:%s", req);
    argv_t xa = {0};
    const char *head[] = {"XADD",         ctl,       "*",           "kind",   "lease_reply", "mid",          rmid,
                          "lease_req",    req,       "lease_op",    op,       "lease_status", a.status,     "lease_code",
                          a.code,         "lease_reason", a.reason};
    for (size_t i = 0; i < sizeof(head) / sizeof(head[0]); i++) av_push(&xa, head[i]);
    for (int i = 0; i < a.npairs; i++) av_push(&xa, a.pairs[i]);
    valkeyAppendCommandArgv(c, xa.argc, xa.argv, xa.len);
    av_free(&xa);
    free(rmid);
    queued++;
    if (shared) { /* a claim's answer stream lives a minute */
        valkeyAppendCommand(c, "PEXPIRE %s %d", ctl, LEASE_NONCE_TTL_MS);
        queued++;
    }
    valkeyAppendCommand(c, "XACK %s router %s", stream, e->id);
    valkeyAppendCommand(c, "XDEL %s %s", stream, e->id);
    queued += 2;
    if (ok && kind == K_LEASE_RELEASE) {
        /* After the answer: the user goes, and with it the agent's
         * connections (the release's own included). */
        valkeyAppendCommand(c, "DEL %s", lease);
        valkeyAppendCommand(c, "DEL %s", rq);
        append_agent_user_delete(c, addr);
        queued += 3;
    }
    valkeyAppendCommand(c, "EXEC");
    int io = 0, aborted = 0, failed = 0;
    for (int i = 0; i < queued + 2; i++) {
        valkeyReply *x = NULL;
        if (valkeyGetReply(c, (void **)&x) != VALKEY_OK) {
            io = 1;
            break;
        }
        if (i > 0 && i <= queued && x->type == VALKEY_REPLY_ERROR) /* refused when queued */
            logmsg("lease %s %s: command %d not queued: %s", op, e->id, i - 1, x->str);
        if (i == queued + 1) {
            aborted = x->type == VALKEY_REPLY_NIL;
            failed = x->type == VALKEY_REPLY_ERROR;
            if (failed) logmsg("lease %s %s failed: %s", op, e->id, x->str);
            if (x->type == VALKEY_REPLY_ARRAY)
                for (size_t k = 0; k < x->elements; k++)
                    if (x->element[k]->type == VALKEY_REPLY_ERROR && !is_err(x->element[k], "BUSYGROUP"))
                        logmsg("lease %s %s: command %zu failed: %s", op, e->id, k, x->element[k]->str);
        }
        freeReplyObject(x);
    }
    if (io) goto out;
    if (failed) sleep_ms(1000);
    if (!aborted && !failed) {
        logmsg("lease %s %s%s%s: %s%s%s", op, addr, kind == K_LEASE_RESERVE ? " -> " : "",
               kind == K_LEASE_RESERVE ? target : "", a.status, *a.reason ? ": " : "", a.reason);
        if (ok && kind == K_LEASE_CLAIM) req_set_add(addr);
        if (ok && kind == K_LEASE_RELEASE) req_set_remove(addr);
    }
    rc = aborted || failed ? 0 : 1;
out:
    free(bound);
    free(reserved_by);
    free(recorded);
    free(owner_key);
    free(encoded);
    free(nonces_enc);
    records_free(&nrecs);
    records_free(&resvs);
    if (own) freeReplyObject(own);
    free(lock);
    free(lease);
    free(gen);
    free(sub);
    free(meta);
    free(akey);
    free(nonces);
    free(resv);
    free(ctl);
    free(rq);
    return rc;
}

/* ---- links: copy an entry into another server's inbox ---- */

/* Forward one entry into `dst_inbox` on `dst`, under the per-recipient
 * fwd:<to>:<mid> key there. Returns 1 accepted (or duplicate), 0 retry later
 * (refused, wrong type, inbox at its cap), -1 connection lost. */
static int forward(valkeyContext *dst, const char *what, const entry_t *e) {
    char *fwd = fwd_key(e), *inbox = key("inbox", NULL);
    const char *mid = entry_get(e, "mid");
    char ttl[32];
    snprintf(ttl, sizeof(ttl), "%lld", opt_dedup_ttl);
    int rc = -1;
    for (;;) {
        valkeyAppendCommand(dst, "WATCH %b", fwd, fwd_key_len());
        valkeyAppendCommand(dst, "GET %b", fwd, fwd_key_len());
        valkeyAppendCommand(dst, "TYPE %s", inbox);
        valkeyAppendCommand(dst, "XLEN %s", inbox);
        valkeyReply *q[4] = {0};
        int qio = 0;
        for (int i = 0; i < 4 && !qio; i++)
            if (valkeyGetReply(dst, (void **)&q[i]) != VALKEY_OK) qio = 1;
        if (qio) {
            for (int i = 0; i < 4; i++)
                if (q[i]) freeReplyObject(q[i]);
            break;
        }
        int dup = q[1]->type == VALKEY_REPLY_STRING;
        valkeyReply *qerr = NULL;
        for (int i = 0; i < 4; i++)
            if (q[i]->type == VALKEY_REPLY_ERROR && !qerr) qerr = q[i];
        int inbox_ok = is_stream_or_none(q[2]);
        int full = q[3]->type == VALKEY_REPLY_INTEGER && q[3]->integer >= opt_link_max;
        if (qerr) logmsg("%s refused WATCH/GET/TYPE/XLEN for %s: %s", what, mid, qerr->str);
        else if (!inbox_ok) logmsg("%s %s is not a stream: keeping %s pending", what, inbox, mid);
        for (int i = 0; i < 4; i++) freeReplyObject(q[i]);
        if (qerr || !inbox_ok || (full && !dup)) {
            valkeyReply *u = valkeyCommand(dst, "UNWATCH");
            if (!u) break;
            freeReplyObject(u);
            rc = 0;
            break;
        }
        if (dup) {
            valkeyReply *u = valkeyCommand(dst, "UNWATCH");
            if (!u) break;
            freeReplyObject(u);
            rc = 1;
            break;
        }
        argv_t xa = {0};
        build_xadd(&xa, inbox, e, NULL, 0);
        valkeyAppendCommand(dst, "MULTI");
        valkeyAppendCommand(dst, "SET %b 1 NX PX %s", fwd, fwd_key_len(), ttl);
        valkeyAppendCommandArgv(dst, xa.argc, xa.argv, xa.len);
        valkeyAppendCommand(dst, "EXEC");
        av_free(&xa);
        valkeyReply *r[4] = {0};
        int io = 0;
        for (int i = 0; i < 4 && !io; i++)
            if (valkeyGetReply(dst, (void **)&r[i]) != VALKEY_OK) io = 1;
        if (io) {
            for (int i = 0; i < 4; i++)
                if (r[i]) freeReplyObject(r[i]);
            break;
        }
        int aborted = r[3]->type == VALKEY_REPLY_NIL;
        int err = r[3]->type == VALKEY_REPLY_ERROR;
        if (err) logmsg("%s refused %s: %s", what, mid, r[3]->str);
        /* EXEC ran both commands; the XADD may still have failed on its own
         * (inbox changed type after the TYPE check). The fwd key must not
         * stay then, or every resend would be taken for a duplicate. */
        int xadd_failed = r[3]->type == VALKEY_REPLY_ARRAY && r[3]->elements == 2 &&
                          r[3]->element[1]->type == VALKEY_REPLY_ERROR;
        int set_done = xadd_failed && r[3]->element[0]->type == VALKEY_REPLY_STATUS;
        if (xadd_failed) logmsg("%s XADD of %s failed: %s", what, mid, r[3]->element[1]->str);
        for (int i = 0; i < 4; i++) freeReplyObject(r[i]);
        if (aborted) continue; /* someone touched the fwd key: re-check */
        if (set_done) {
            valkeyReply *d = valkeyCommand(dst, "DEL %b", fwd, fwd_key_len());
            if (!d) break;
            freeReplyObject(d);
        }
        rc = err || xadd_failed ? 0 : 1;
        break;
    }
    free(fwd);
    free(inbox);
    return rc;
}

/* The two link directions share one loop: read `src_stream` on `*src`, forward
 * each entry into the inbox of `*dst`, then XACK+XDEL it on `*src`.
 *   uplink:   src = this server's outbox,       dst = the upstream
 *   downlink: src = the upstream's down:<id>,   dst = this server */
typedef struct {
    const char *name;
    const endpoint_t *src_ep, *dst_ep;
    char *src_stream;
} link_t;

static void *link_main(void *arg) {
    link_t *l = arg;
    valkeyContext *src = NULL, *dst = NULL;
    const char *from_id = "0"; /* our pending entries first, then new ones */
    long backoff = 100;
    while (!stopping) {
        if (!src) {
            src = connect_retry(l->src_ep, l->name);
            if (!src) break;
            ensure_group(src, l->src_stream);
            from_id = "0";
        }
        if (!dst) {
            dst = connect_retry(l->dst_ep, l->name);
            if (!dst) break;
            logmsg("%s connected", l->name);
            backoff = 100;
        }
        valkeyReply *r = valkeyCommand(src, "XREADGROUP GROUP router router COUNT 100 BLOCK %d STREAMS %s %s",
                                       opt_block_ms, l->src_stream, from_id);
        if (!r) {
            logmsg("%s: %s", l->name, src->errstr);
            valkeyFree(src);
            src = NULL;
            continue;
        }
        if (r->type == VALKEY_REPLY_ERROR) { /* e.g. NOGROUP after FLUSHALL */
            logmsg("XREADGROUP %s: %s", l->src_stream, r->str);
            freeReplyObject(r);
            sleep_ms(1000);
            ensure_group(src, l->src_stream);
            from_id = "0";
            continue;
        }
        entry_t *es;
        int n = parse_entries(r, &es);
        /* Alternate between our pending entries and new ones whenever a read
         * comes back empty: a replaced predecessor may have left entries
         * pending under the shared consumer name. */
        if (n == 0) from_id = strcmp(from_id, "0") ? "0" : ">";
        freeReplyObject(r);
        for (int i = 0; i < n && !stopping; i++) {
            if (es[i].nf < 0 || !entry_text(&es[i], "mid") || !entry_text(&es[i], "to")) {
                /* deleted while pending, or not a message (a field missing or
                 * with a NUL byte, which the key digest could not represent):
                 * nothing to forward */
                int ok = es[i].nf < 0 ? ack_del(src, l->src_stream, es[i].id)
                                      : dead_letter(src, l->src_stream, &es[i], "malformed");
                if (!ok) {
                    valkeyFree(src);
                    src = NULL;
                    break;
                }
                continue;
            }
            int rc = forward(dst, l->name, &es[i]);
            if (rc == -1) {
                logmsg("%s: %s; retrying", l->name, dst->errstr);
                valkeyFree(dst);
                dst = NULL;
                from_id = "0";
                break;
            }
            if (rc == 0) { /* refused, or the far inbox is full: keep pending, retry in order */
                from_id = "0";
                sleep_ms(backoff);
                if (backoff < 5000) backoff *= 2;
                break;
            }
            backoff = 100;
            if (!ack_del(src, l->src_stream, es[i].id)) { /* stays pending; the resend is a duplicate */
                valkeyFree(src);
                src = NULL;
                break;
            }
        }
        for (int i = 0; i < n; i++) entry_free(&es[i]);
        free(es);
    }
    if (src) valkeyFree(src);
    if (dst) valkeyFree(dst);
    return NULL;
}

/* ---- wakes: a notice to the nearest live ancestor, else the machine's waker ---- */

#define WAKE_NOTICE_TTL_MS 60000

enum { WAKE_NONE = 0, WAKE_MACHINE = 1, WAKE_NOTICE = 2 };

/* Who is woken for mail to the unleased leaf `addr`, walking up its
 * (effective) commissioner chain: the first ancestor A that holds its lease
 * (lease:<A> exists) gets a notice in its own ctl:<A> naming the stopped
 * agent C it commissions directly on that chain - the one A can resume (C is
 * `addr` itself or a stopped agent above it; started, C is the live ancestor
 * of what lies below) - (WAKE_NOTICE, *stream = the hold key
 * wake-notice:<A>,<C>, *target = A, *agent = C), unless a notice for (A, C)
 * is held (handed out within 60 s), which is nobody; with no live
 * ancestor, the root (the first agent without a commissioner) is started by
 * its machine's waker (WAKE_MACHINE, *stream = wake:<machine of the root>,
 * *target = the root). Nobody (WAKE_NONE) when the chain runs through an
 * address this node does not know or in a cycle, or is longer than 64.
 * -1 on an I/O error. Strings malloc'd (*agent only for a notice). Reads
 * only, but WATCHes the hold key: call outside a MULTI, and run the wake in
 * the MULTI that follows. */
static int wake_resolve(valkeyContext *c, const char *addr, char **stream, char **target, char **agent) {
    *stream = *target = *agent = NULL;
    char *up = memdup0(addr, strlen(addr)), *seen[64];
    int nseen = 0, rc = WAKE_NONE;
    for (;;) {
        for (int i = 0; i < nseen; i++)
            if (!strcmp(seen[i], up)) goto done; /* a cycle wakes nobody */
        if (nseen == 64) goto done;
        seen[nseen++] = memdup0(up, strlen(up));
        char *meta = key("agent-meta:", up), *akey = key("agent-key:", up), *lease = key("lease:", up);
        valkeyReply *m = valkeyCommand(c, "GET %s", meta), *k = m ? valkeyCommand(c, "EXISTS %s", akey) : NULL;
        valkeyReply *l = k ? valkeyCommand(c, "EXISTS %s", lease) : NULL;
        free(meta);
        free(akey);
        free(lease);
        if (!m || !k || !l) {
            if (m) freeReplyObject(m);
            if (k) freeReplyObject(k);
            rc = -1;
            goto done;
        }
        const int live = l->type == VALKEY_REPLY_INTEGER && l->integer == 1;
        freeReplyObject(l);
        char *next = NULL;
        int registered = meta_commissioner(m, k, &next);
        freeReplyObject(k);
        if (!registered) { /* an address this node does not know wakes nobody */
            freeReplyObject(m);
            free(next);
            goto done;
        }
        if (live && nseen > 1) { /* the nearest live ancestor: a notice to it */
            freeReplyObject(m);
            free(next);
            const char *child = seen[nseen - 2]; /* the stopped agent below `up` on this chain */
            char *dedup = xasprintf("%swake-notice:%s,%s", P, up, child); /* no locator holds a comma */
            valkeyReply *w = valkeyCommand(c, "WATCH %s", dedup), *x = w ? valkeyCommand(c, "EXISTS %s", dedup) : NULL;
            if (w) freeReplyObject(w);
            if (!x) {
                free(dedup);
                rc = -1;
                goto done;
            }
            const int outstanding = x->type == VALKEY_REPLY_INTEGER && x->integer == 1;
            freeReplyObject(x);
            if (outstanding) { /* one notice per (A, C) per 60 s, whatever its ack says */
                free(dedup);
                goto done;
            }
            *agent = memdup0(child, strlen(child));
            *stream = dedup;
            *target = up;
            up = NULL;
            rc = WAKE_NOTICE;
            goto done;
        }
        if (next) {
            freeReplyObject(m);
            free(up);
            up = next;
            continue;
        }
        char machine[256];
        meta_line(m, 2, machine, sizeof(machine));
        freeReplyObject(m);
        if (live || !*machine) goto done; /* `addr` itself leased, or no machine */
        *stream = key("wake:", machine);
        *target = up;
        up = NULL;
        rc = WAKE_MACHINE;
        goto done;
    }
done:
    for (int i = 0; i < nseen; i++) free(seen[i]);
    free(up);
    return rc;
}

/* Appends (inside a MULTI) the wake wake_resolve() chose for mail to `to`
 * (reason_mid `mid`, or reason "sweep" when NULL). Returns the number of
 * commands queued. A notice: XADD ctl:<target> * kind wake_request wake_id
 * <id> agent_id <agent> reason_msg_id <mid>, the hold key holding the id and
 * wake-id:<id> = "<target>\n<agent>", both PX 60 s; nobody deletes them (an
 * ack of "started" comes before the agent leases: clearing the hold then
 * would start it twice). */
static int append_wake(valkeyContext *c, int how, const char *stream, const char *target, const char *agent,
                       const char *to, const char *mid) {
    if (how == WAKE_MACHINE) {
        if (mid)
            valkeyAppendCommand(c, "XADD %s * addr %s for %s reason_mid %s", stream, target, to, mid);
        else
            valkeyAppendCommand(c, "XADD %s * addr %s for %s reason sweep", stream, target, to);
        return 1;
    }
    if (how != WAKE_NOTICE) return 0;
    char id[33];
    random_hex(id, 16);
    char *idkey = key("wake-id:", id), *ctl = key("ctl:", target);
    valkeyAppendCommand(c, "SET %s %s PX %d", stream, id, WAKE_NOTICE_TTL_MS);
    valkeyAppendCommand(c, "SET %s %s\n%s PX %d", idkey, target, agent, WAKE_NOTICE_TTL_MS);
    valkeyAppendCommand(c, "XADD %s * kind wake_request wake_id %s agent_id %s reason_msg_id %s", ctl, id, agent,
                        mid ? mid : "");
    free(idkey);
    free(ctl);
    return 3;
}

/* ---- inbox: route every message this server does not deliver directly ---- */

/* Returns 1 routed, 0 not done (retry), -1 connection lost, -2 router-lock lost. */
static int route_entry(valkeyContext *c, const entry_t *e) {
    const char *to = entry_text(e, "to");
    const char *mid = entry_text(e, "mid");
    const char *path = entry_get(e, "path");
    const char *hops = entry_get(e, "hops");
    const char *reason = NULL;
    char *child = NULL;
    int cls = R_INVALID;
    if (!entry_get(e, "to") || !mid)
        reason = "malformed";
    else if (!to)
        reason = "invalid"; /* a NUL byte inside the address */
    else if (path && path_contains(path, opt_id))
        reason = "loop";
    else if (hops && atoi(hops) > opt_max_hops)
        reason = "hops";
    else if ((cls = classify(to, &child)) == R_INVALID)
        reason = "invalid";
    else if (cls == R_UP && !has_upstream())
        reason = "noroute";
    const int kind = entry_kind(e);
    /* Lease requests go to lease-req, never through the inbox (which every
     * agent can read): one path. */
    if (is_lease_request(kind)) {
        free(child);
        char *inbox = key("inbox", NULL);
        int ok = dead_letter(c, inbox, e, "lease requests go to lease-req");
        free(inbox);
        return ok ? 1 : -1;
    }
    /* A radio request starts on its subscriber's own node (no path yet): the
     * subscriber must be a registered leaf of it, as the gateway requires a
     * lease for every radio operation. */
    if (!reason && (kind == K_RADIO_SUBSCRIBE || kind == K_RADIO_UNSUBSCRIBE) && !path) {
        const char *from = entry_text(e, "from");
        char *fchild = NULL;
        if (!from || classify(from, &fchild) != R_LOCAL) {
            reason = "subscriber not on this node";
        } else {
            char *fsub = key("sub:", from);
            valkeyReply *x = valkeyCommand(c, "EXISTS %s", fsub);
            free(fsub);
            if (!x) {
                free(fchild);
                free(child);
                return -1;
            }
            if (x->type != VALKEY_REPLY_INTEGER || x->integer != 1) reason = "unregistered subscriber";
            freeReplyObject(x);
        }
        free(fchild);
    }
    /* A radio request for a leaf of this server: this is the node of its
     * target's subscriptions. */
    if (!reason && cls == R_LOCAL && (kind == K_RADIO_SUBSCRIBE || kind == K_RADIO_UNSUBSCRIBE)) {
        if (radio_request_answerable(e)) return radio_request(c, e); /* no child for a leaf */
        reason = "malformed";
    }

    char *inbox = key("inbox", NULL), *dead = key("dead", NULL), *outbox = key("outbox", NULL);
    char *lock = key("router-lock", NULL);
    char *sub = key("sub:", to ? to : ""), *lease = key("lease:", to ? to : ""), *mbox = key("mbox:", to ? to : "");
    char *childk = key("child:", child ? child : ""), *down = key("down:", child ? child : "");
    char *rsubs = key("radio-subs:", to ? to : ""), *rmine = key("radio-mine:", to ? to : ""), *ctl = key("ctl:", to ? to : "");
    /* A radio reply is delivered to the subscriber's control stream, never to
     * its mailbox. */
    const char *link = cls == R_UP ? outbox : cls == R_DOWN ? down : kind == K_RADIO_REPLY || kind == K_CONTROL_VERDICT ? ctl : mbox;
    records_t subs = {0, RS_NFIELD, NULL};
    char *mirror = NULL;
    size_t mirror_len = 0;
    /* before the first goto out: out frees it */
    struct control_decision cd;
    memset(&cd, 0, sizeof(cd));
    int rc = -1;
    /* Fencing: router-lock is watched and must still hold our token at EXEC,
     * so a router whose lease lapsed (stalled, then replaced) cannot route an
     * entry its successor routes too. Our own renewals abort the EXEC now and
     * then; the entry is simply retried. */
    /* radio-subs is watched so that a subscription change racing this
     * delivery aborts it: every delivery is copied to exactly the
     * subscriptions active when it is made. radio-mine likewise for replies. */
    valkeyAppendCommand(c, "WATCH %s %s %s %s %s %s", sub, lease, lock, childk, rsubs, rmine);
    valkeyAppendCommand(c, "EXISTS %s", sub);
    valkeyAppendCommand(c, "EXISTS %s", lease);
    valkeyAppendCommand(c, "GET %s", lock);
    valkeyAppendCommand(c, "EXISTS %s", childk);
    valkeyAppendCommand(c, "TYPE %s", link);
    valkeyAppendCommand(c, "TYPE %s", dead);
    valkeyAppendCommand(c, "XLEN %s", link);
    valkeyAppendCommand(c, "GET %s", rsubs);
    valkeyAppendCommand(c, "GET %s", rmine);
    enum { NQ = 10 };
    valkeyReply *q[NQ] = {0};
    for (int i = 0; i < NQ; i++)
        if (valkeyGetReply(c, (void **)&q[i]) != VALKEY_OK) {
            for (int j = 0; j < NQ; j++)
                if (q[j]) freeReplyObject(q[j]);
            goto out;
        }
    int sane = q[1]->type == VALKEY_REPLY_INTEGER && q[2]->type == VALKEY_REPLY_INTEGER &&
               q[4]->type == VALKEY_REPLY_INTEGER;
    int local = sane && q[1]->integer == 1, leased = sane && q[2]->integer == 1;
    int child_known = sane && q[4]->integer == 1;
    /* Another router's token: we were replaced. No token at all: the lease
     * lapsed (e.g. the server restarted from an AOF after the key's expiry
     * time) and our lock thread has not re-acquired it yet: wait for it. */
    int fenced = q[3]->type == VALKEY_REPLY_STRING && strcmp(q[3]->str, lock_token) != 0;
    int unlocked = q[3]->type != VALKEY_REPLY_STRING;
    int link_ok = is_stream_or_none(q[5]), dead_ok = is_stream_or_none(q[6]);
    int full = q[7]->type == VALKEY_REPLY_INTEGER && q[7]->integer >= opt_link_max;
    if (cls == R_LOCAL && !active_subscriptions(q[8], &subs)) {
        logmsg("%s is not a radio record list: keeping %s pending", rsubs, e->id);
        sane = 0;
    }
    if (cls == R_LOCAL && kind == K_RADIO_REPLY) mirror = mirror_update(q[9], e, &mirror_len);
    if (!sane) logmsg("unexpected reply while routing %s", e->id);
    for (int j = 0; j < NQ; j++) freeReplyObject(q[j]);
    if (!sane || fenced || unlocked || !dead_ok) {
        freeReplyObject(valkeyCommand(c, "UNWATCH"));
        if (!dead_ok) logmsg("%s is not a stream: cannot route %s, keeping it pending", dead, e->id);
        if (!sane || !dead_ok) sleep_ms(1000);
        if (unlocked) sleep_ms(100);
        rc = fenced ? -2 : 0;
        goto out;
    }
    /* A leaf takes mail when it is registered; text also when somebody
     * listens to it (a channel); a radio reply always (it is the answer to
     * the subscriber's own request). */
    const int copies = cls == R_LOCAL && !reason && is_copyable(e) ? subs.nrec : 0;
    if (!reason && cls == R_LOCAL && !local && !copies && kind != K_RADIO_REPLY && kind != K_CONTROL_VERDICT)
        reason = "unknown";
    /* Control authority (design-docs/hierarchical-routing.md, "Commissioner"),
     * decided on the commissioned agent's node. */
    if (!reason && kind == K_CONTROL) {
        int r = control_decide(c, e, cls, &cd);
        if (r < 0) goto out;
        if (cd.refused) reason = cd.refused;
    }
    if (!reason && cls == R_DOWN && !child_known) reason = "noroute";
    if (!reason && !link_ok) reason = "wrongtype";
    /* A full link (an unreachable child or upstream) must not take this server
     * down under noeviction: refuse, and tell the sender. */
    if (!reason && cls != R_LOCAL && full) reason = "linkfull";

    const char *target = reason ? dead : link;
    char hopsbuf[16];
    char *newpath = NULL;
    argv_t xa = {0};
    if (reason) {
        const char *extra[] = {"reason", reason, "at", opt_id};
        build_xadd(&xa, target, e, extra, 4);
    } else if (cls == R_LOCAL) {
        if (cd.decided) {
            const char *extra[] = {"control_decided", "1"};
            build_xadd(&xa, target, e, extra, 2);
        } else {
            build_xadd(&xa, target, e, NULL, 0);
        }
    } else {
        /* Into a link stream: record this router in the path. */
        size_t plen = (path ? strlen(path) : 0) + strlen(opt_id) + 2;
        newpath = xcheck(malloc(plen));
        snprintf(newpath, plen, "%s%s%s", path && *path ? path : "", path && *path ? "," : "", opt_id);
        snprintf(hopsbuf, sizeof(hopsbuf), "%d", (hops ? atoi(hops) : 0) + 1);
        const char *extra[] = {"path", newpath, "hops", hopsbuf, "control_decided", "1"};
        build_xadd(&xa, target, e, extra, cd.decided ? 6 : 4);
    }
    int queued = 0;
    int with_wake = !reason && cls == R_LOCAL && local && !leased && kind != K_RADIO_REPLY && kind != K_CONTROL_VERDICT;
    char *wake_stream = NULL, *wake_target = NULL, *wake_agent = NULL;
    if (with_wake) {
        with_wake = wake_resolve(c, to, &wake_stream, &wake_target, &wake_agent);
        if (with_wake < 0) {
            av_free(&xa);
            free(newpath);
            goto out;
        }
    }
    valkeyAppendCommand(c, "MULTI");
    valkeyAppendCommandArgv(c, xa.argc, xa.argv, xa.len);
    queued++;
    const int nwake = append_wake(c, with_wake, wake_stream, wake_target, wake_agent, to, mid);
    queued += nwake;
    free(wake_stream);
    free(wake_target);
    free(wake_agent);
    if (!reason && mirror) {
        valkeyAppendCommand(c, "SET %s %b", rmine, mirror, mirror_len);
        queued++;
    }
    /* An accepted control: its correlation record and the sender's verdict,
     * in the same MULTI as its routing. */
    if (!reason && cd.decided) {
        if (cd.corr_key) {
            valkeyAppendCommand(c, cd.corr_new ? "SET %s %b PX %lld" : "SET %s %b KEEPTTL", cd.corr_key, cd.corr_value,
                                cd.corr_len, opt_retention);
            queued++;
        }
        queued += queue_control_verdict(c, e, "accepted", "");
    }
    /* The live fan-out: one copy per active subscription, in the same MULTI
     * as the delivery. */
    if (!reason && copies) {
        char src_id[32];
        snprintf(src_id, sizeof(src_id), "%lld-0", now_ms());
        for (int k = 0; k < subs.nrec; k++) {
            queue_copy(c, e, src_id, rec_get(&subs, k, RS_ID), rec_get(&subs, k, RS_SUBSCRIBER), to);
            queued++;
        }
    }
    if (reason && strcmp(reason, "malformed")) queued += queue_bounce(c, e, reason);
    valkeyAppendCommand(c, "XACK %s router %s", inbox, e->id);
    valkeyAppendCommand(c, "XDEL %s %s", inbox, e->id);
    valkeyAppendCommand(c, "EXEC");
    queued += 2;
    av_free(&xa);
    free(newpath);
    int io = 0, aborted = 0, failed = 0, write_failed = 0;
    for (int i = 0; i < queued + 2; i++) {
        valkeyReply *x = NULL;
        if (valkeyGetReply(c, (void **)&x) != VALKEY_OK) {
            io = 1;
            break;
        }
        if (i == queued + 1) {
            aborted = x->type == VALKEY_REPLY_NIL;
            failed = x->type == VALKEY_REPLY_ERROR; /* e.g. EXECABORT on OOM: nothing ran, retry later */
            if (failed) logmsg("routing %s failed: %s", e->id, x->str);
            /* EXEC ran every command; one may still have failed on its own */
            if (x->type == VALKEY_REPLY_ARRAY && x->elements > 0 && x->element[0]->type == VALKEY_REPLY_ERROR) {
                write_failed = 1;
                logmsg("XADD %s for %s failed after the entry was acknowledged: %s", target, e->id, x->element[0]->str);
            }
            if (x->type == VALKEY_REPLY_ARRAY)
                for (int k = 1; k <= nwake && (size_t)k < x->elements; k++)
                    if (x->element[k]->type == VALKEY_REPLY_ERROR)
                        logmsg("wake for %s failed: %s", to, x->element[k]->str);
        }
        freeReplyObject(x);
    }
    if (io) goto out;
    if (write_failed) {
        /* The entry left the inbox but did not reach its target (the key's type
         * changed between the TYPE check and EXEC): park it, and log it whole
         * if even that fails, so it is never lost without a trace. */
        if (target == dead || !dead_letter_copy(c, e, "write-failed")) {
            fprintf(stderr, "router[%s] LOST ENTRY %s:", opt_id, e->id);
            for (int i = 0; i < e->nf; i++) {
                fputc(' ', stderr);
                fwrite(e->f[i], 1, e->l[i], stderr);
            }
            fputc('\n', stderr);
        }
        rc = 1;
        goto out;
    }
    if (failed) sleep_ms(1000);
    if (reason && !aborted && !failed) logmsg("dead-lettered %s (mid %s): %s", e->id, mid ? mid : "-", reason);
    rc = aborted || failed ? 0 : 1;
out:
    control_decision_free(&cd);
    records_free(&subs);
    free(mirror);
    free(rsubs);
    free(rmine);
    free(ctl);
    free(child);
    free(sub);
    free(lease);
    free(mbox);
    free(childk);
    free(down);
    free(inbox);
    free(dead);
    free(outbox);
    free(lock);
        return rc;
}

static void *inbox_main(void *arg) {
    (void)arg;
    char *inbox = key("inbox", NULL);
    valkeyContext *c = NULL;
    const char *from_id = "0";
    while (!stopping) {
        if (!c) {
            c = connect_retry(&local_ep, "local");
            if (!c) break;
            ensure_group(c, inbox);
            from_id = "0";
        }
        valkeyReply *r = valkeyCommand(c, "XREADGROUP GROUP router router COUNT 100 BLOCK %d STREAMS %s %s",
                                       opt_block_ms, inbox, from_id);
        if (!r) {
            logmsg("local: %s", c->errstr);
            valkeyFree(c);
            c = NULL;
            continue;
        }
        if (r->type == VALKEY_REPLY_ERROR) { /* e.g. NOGROUP after FLUSHALL */
            logmsg("XREADGROUP inbox: %s", r->str);
            freeReplyObject(r);
            sleep_ms(1000);
            ensure_group(c, inbox);
            from_id = "0";
            continue;
        }
        entry_t *es;
        int n = parse_entries(r, &es);
        if (n == 0) from_id = strcmp(from_id, "0") ? "0" : ">";
        freeReplyObject(r);
        for (int i = 0; i < n; i++) {
            int rc;
            if (es[i].nf < 0)
                rc = ack_del(c, inbox, es[i].id) ? 1 : -1;
            else
                while ((rc = route_entry(c, &es[i])) == 0 && !stopping) {
                }
            if (rc == -2) {
                logmsg("router-lock no longer ours; exiting so that only one router runs");
                _exit(3); /* at once: the other threads must not route another entry */
            }
            if (rc == -1) {
                valkeyFree(c);
                c = NULL;
                break;
            }
        }
        for (int i = 0; i < n; i++) entry_free(&es[i]);
        free(es);
    }
    if (c) valkeyFree(c);
    free(inbox);
    return NULL;
}

/* ---- agent requests: req:<a>, written only by the agent's own user ----
 * The router is the only writer of mailboxes, the inbox, dedup records and
 * wakes: an agent posts by asking. `from` is the stream's owner, never a
 * field. */

#define DEDUP_TTL_MS 3600000

/* Client fields a post may carry besides mid, to, kind and body; every
 * other field (from, from_*, path, hops, control_decided, radio_*, ...) is
 * the routers' and is dropped. */
static const char *post_fields[] = {"summary", "sent_at", "control_type", "control_id", "to_id"};

/* P "dedup:" + 16 bytes of SipHash over from NUL to NUL mid: the
 * idempotency record of a post (binary, used with %b, dedup_key_len()). */
static char *dedup_key(const char *from, const char *to, const char *mid) {
    static const uint8_t k1[16] = {'v', 's', '-', 'd', 'e', 'd', 'u', 'p', '-', 'k', 'e', 'y', '-', '-', '-', '1'};
    static const uint8_t k2[16] = {'v', 's', '-', 'd', 'e', 'd', 'u', 'p', '-', 'k', 'e', 'y', '-', '-', '-', '2'};
    size_t fl = strlen(from), tl = strlen(to), ml = strlen(mid), pl = strlen(P);
    uint8_t *in = xcheck(malloc(fl + tl + ml + 2));
    memcpy(in, from, fl);
    in[fl] = 0;
    memcpy(in + fl + 1, to, tl);
    in[fl + 1 + tl] = 0;
    memcpy(in + fl + tl + 2, mid, ml);
    uint64_t h[2] = {siphash(in, fl + tl + ml + 2, k1), siphash(in, fl + tl + ml + 2, k2)};
    free(in);
    char *k = xcheck(malloc(pl + 6 + 16));
    memcpy(k, P, pl);
    memcpy(k + pl, "dedup:", 6);
    memcpy(k + pl + 6, h, 16);
    return k;
}

static size_t dedup_key_len(void) {
    return strlen(P) + 6 + 16;
}

/* The digest of what a post stores, to tell a retry from another message
 * under the same mid: kind, body and the kept fields, each NUL-terminated. */
static void content_digest(const entry_t *e, const char *kind, char out[33]) {
    static const uint8_t k1[16] = {'v', 's', '-', 'c', 'o', 'n', 't', 'e', 'n', 't', '-', 'k', 'e', 'y', '-', '1'};
    static const uint8_t k2[16] = {'v', 's', '-', 'c', 'o', 'n', 't', 'e', 'n', 't', '-', 'k', 'e', 'y', '-', '2'};
    size_t n = 0;
    int bi = entry_find(e, "body");
    n += strlen(kind) + 1 + (bi >= 0 ? e->l[bi + 1] : 0) + 1;
    for (size_t f = 0; f < sizeof(post_fields) / sizeof(post_fields[0]); f++) {
        int i = entry_find(e, post_fields[f]);
        if (i >= 0) n += strlen(post_fields[f]) + 1 + e->l[i + 1] + 1;
    }
    uint8_t *in = xcheck(malloc(n ? n : 1)), *p = in;
#define PUT(s, len)                                                                                                    \
    do {                                                                                                               \
        memcpy(p, s, len);                                                                                             \
        p += len;                                                                                                      \
        *p++ = 0;                                                                                                      \
    } while (0)
    PUT(kind, strlen(kind));
    if (bi >= 0)
        PUT(e->f[bi + 1], e->l[bi + 1]);
    else
        *p++ = 0;
    for (size_t f = 0; f < sizeof(post_fields) / sizeof(post_fields[0]); f++) {
        int i = entry_find(e, post_fields[f]);
        if (i >= 0) {
            PUT(post_fields[f], strlen(post_fields[f]));
            PUT(e->f[i + 1], e->l[i + 1]);
        }
    }
#undef PUT
    uint64_t h1 = siphash(in, (size_t)(p - in), k1), h2 = siphash(in, (size_t)(p - in), k2);
    free(in);
    snprintf(out, 33, "%016llx%016llx", (unsigned long long)h1, (unsigned long long)h2);
}

/* XADD ctl:<owner> * kind post_reply ... (appended inside a MULTI). */
static void append_post_reply(valkeyContext *c, const char *owner, const char *req, const char **pairs, int npairs) {
    char *ctl = key("ctl:", owner);
    argv_t a = {0};
    const char *head[] = {"XADD", ctl, "*", "kind", "post_reply", "post_req", req};
    for (size_t i = 0; i < sizeof(head) / sizeof(head[0]); i++) av_push(&a, head[i]);
    for (int i = 0; i < npairs; i++) av_push(&a, pairs[i]);
    valkeyAppendCommandArgv(c, a.argc, a.argv, a.len);
    av_free(&a);
    free(ctl);
}

/* Runs MULTI <queued commands appended by the caller> XACK XDEL EXEC: the
 * caller appended MULTI and `queued` commands. Returns like route_entry. */
static int finish_request(valkeyContext *c, const char *stream, const entry_t *e, int queued, const char *what) {
    valkeyAppendCommand(c, "XACK %s router %s", stream, e->id);
    valkeyAppendCommand(c, "XDEL %s %s", stream, e->id);
    valkeyAppendCommand(c, "EXEC");
    queued += 2;
    int io = 0, aborted = 0, failed = 0;
    for (int i = 0; i < queued + 2; i++) {
        valkeyReply *x = NULL;
        if (valkeyGetReply(c, (void **)&x) != VALKEY_OK) {
            io = 1;
            break;
        }
        if (i > 0 && i <= queued && x->type == VALKEY_REPLY_ERROR)
            logmsg("%s %s: command %d not queued: %s", what, e->id, i - 1, x->str);
        if (i == queued + 1) {
            aborted = x->type == VALKEY_REPLY_NIL;
            failed = x->type == VALKEY_REPLY_ERROR;
            if (failed) logmsg("%s %s failed: %s", what, e->id, x->str);
            if (x->type == VALKEY_REPLY_ARRAY)
                for (size_t k = 0; k < x->elements; k++)
                    if (x->element[k]->type == VALKEY_REPLY_ERROR)
                        logmsg("%s %s: command %zu failed: %s", what, e->id, k, x->element[k]->str);
        }
        freeReplyObject(x);
    }
    if (io) return -1;
    if (failed) sleep_ms(1000);
    return aborted || failed ? 0 : 1;
}

/* Answers a request of `owner` that is not handled (malformed, unknown
 * kind, no lease) with a refusal in ctl:<owner>, and acknowledges it. */
static int refuse_request(valkeyContext *c, const char *stream, const entry_t *e, const char *owner, const char *kind,
                          const char *status, const char *reason) {
    const char *req = entry_text(e, "post_req");
    valkeyAppendCommand(c, "MULTI");
    int queued = 0;
    if (kind && (!strcmp(kind, "radio_subscribe") || !strcmp(kind, "radio_unsubscribe"))) {
        const char *rr = entry_text(e, "radio_req");
        char *ctl = key("ctl:", owner);
        valkeyAppendCommand(c, "XADD %s * kind radio_reply radio_req %s radio_status error radio_error %s", ctl,
                            rr ? rr : "", reason);
        free(ctl);
        queued++;
    } else if (req) {
        const char *pairs[] = {"post_status", status, "post_reason", reason};
        append_post_reply(c, owner, req, pairs, 4);
        queued++;
    }
    logmsg("request %s of %s refused: %s", e->id, owner, reason);
    return finish_request(c, stream, e, queued, "request");
}

/* The registration fields of `owner` that travel with its posts:
 * from_machine, from_session, from_incarnation, from_name, from_pid and,
 * under a bound key, from_commissioner. Appends to `a` (values malloc'd in
 * vals[], at most 6). */
static int push_identity(valkeyContext *c, const char *owner, argv_t *a, char **vals) {
    char *meta = key("agent-meta:", owner), *akey = key("agent-key:", owner);
    valkeyReply *m = lcmd(c, "GET %s", meta), *k = m ? lcmd(c, "EXISTS %s", akey) : NULL;
    free(meta);
    free(akey);
    if (!m || !k) {
        if (m) freeReplyObject(m);
        return -1;
    }
    int n = 0;
    if (m->type == VALKEY_REPLY_STRING) {
        static const char *names[] = {"from_session", "from_incarnation", "from_machine", "from_pid", NULL, "from_name"};
        for (int line = 0; line < 6; line++) {
            if (!names[line]) continue;
            vals[n] = xcheck(malloc(256));
            meta_line(m, line, vals[n], 256);
            av_push(a, names[line]);
            av_push(a, vals[n++]);
        }
        char *commissioner = NULL;
        meta_commissioner(m, k, &commissioner);
        if (commissioner) {
            vals[n] = commissioner;
            av_push(a, "from_commissioner");
            av_push(a, vals[n++]);
        }
    }
    freeReplyObject(m);
    freeReplyObject(k);
    return n;
}

/* A post (kind text or control) of `owner`: what Sender::send did in the
 * client before, now with the router's authority. Fenced on the owner's
 * live lease; idempotent on (from, to, mid) with the content; a registered
 * leaf of this node without listeners gets it in its mailbox (and a wake
 * when unleased), everything else (controls too) goes into the inbox. The
 * entry id is chosen here so that the dedup record names it. Answers
 * post_reply in ctl:<owner>. Returns like route_entry. */
static int post_request(valkeyContext *c, const char *stream, const entry_t *e, const char *owner) {
    const char *req = entry_text(e, "post_req"), *mid = entry_text(e, "mid"), *to = entry_text(e, "to");
    const char *kindf = entry_text(e, "kind");
    const char *kind = !kindf || !*kindf ? "" : kindf;
    if (!req || !*req) return refuse_request(c, stream, e, owner, kindf, "refused", "post_req missing");
    if (!mid || !*mid) return refuse_request(c, stream, e, owner, kindf, "refused", "a post needs a mid without NUL");
    if (!to || !locator_valid(to)) return refuse_request(c, stream, e, owner, kindf, "refused", "invalid recipient address");
    if (*kind && strcmp(kind, "text") && strcmp(kind, "control"))
        return refuse_request(c, stream, e, owner, kindf, "refused", "kind is text or control");
    char *lock = key("router-lock", NULL), *ownlease = key("lease:", owner), *dedup = dedup_key(owner, to, mid);
    char *sub = key("sub:", to), *lease = key("lease:", to), *radio_on = key("radio-on:", to);
    char *mbox = key("mbox:", to), *inbox = key("inbox", NULL), *wake = NULL, *wake_target = NULL, *wake_agent = NULL, *child = NULL;
    char digest[33], idbuf[48], *vals[8] = {0};
    int nvals = 0, rc = -1;
    content_digest(e, kind, digest);
    const int leaf = classify(to, &child) == R_LOCAL;
    free(child);
    valkeyAppendCommand(c, "WATCH %s %s %b %s %s %s", lock, ownlease, dedup, dedup_key_len(), sub, lease, radio_on);
    valkeyAppendCommand(c, "GET %s", lock);
    valkeyAppendCommand(c, "EXISTS %s", ownlease);
    valkeyAppendCommand(c, "GET %b", dedup, dedup_key_len());
    valkeyAppendCommand(c, "EXISTS %s", sub);
    valkeyAppendCommand(c, "EXISTS %s", lease);
    valkeyAppendCommand(c, "EXISTS %s", radio_on);
    enum { NQ = 7 };
    valkeyReply *q[NQ] = {0};
    for (int i = 0; i < NQ; i++)
        if (valkeyGetReply(c, (void **)&q[i]) != VALKEY_OK) {
            for (int j = 0; j < NQ; j++)
                if (q[j]) freeReplyObject(q[j]);
            goto out;
        }
    int fenced = q[1]->type == VALKEY_REPLY_STRING && strcmp(q[1]->str, lock_token) != 0;
    int unlocked = q[1]->type != VALKEY_REPLY_STRING;
    const int holds = q[2]->type == VALKEY_REPLY_INTEGER && q[2]->integer == 1;
    char *previous = q[3]->type == VALKEY_REPLY_STRING ? memdup0(q[3]->str, q[3]->len) : NULL;
    const int here = strcmp(kind, "control") && leaf && q[4]->type == VALKEY_REPLY_INTEGER && q[4]->integer == 1 &&
                     q[6]->type == VALKEY_REPLY_INTEGER && q[6]->integer == 0;
    const int leased = here && q[5]->type == VALKEY_REPLY_INTEGER && q[5]->integer == 1;
    /* A leaf of this node that is not registered and nobody listens to (no
     * channel) cannot take mail: refuse the post now, as the gateway does,
     * instead of accepting it and bouncing it later. */
    const int unknown_leaf = leaf && !(q[4]->type == VALKEY_REPLY_INTEGER && q[4]->integer == 1) &&
                             !(q[6]->type == VALKEY_REPLY_INTEGER && q[6]->integer == 1);
    for (int j = 0; j < NQ; j++) freeReplyObject(q[j]);
    if (fenced || unlocked) {
        free(previous);
        freeReplyObject(lcmd(c, "UNWATCH"));
        sleep_ms(unlocked ? 100 : 1000);
        rc = fenced ? -2 : 0;
        goto out;
    }
    if (!holds) {
        free(previous);
        freeReplyObject(lcmd(c, "UNWATCH"));
        rc = refuse_request(c, stream, e, owner, kindf, "fenced", "the sender's lease has expired or was released");
        goto out;
    }
    if (unknown_leaf) {
        free(previous);
        freeReplyObject(lcmd(c, "UNWATCH"));
        rc = refuse_request(c, stream, e, owner, kindf, "refused", "the recipient is not a registered agent of this node");
        goto out;
    }
    if (previous) { /* the same (from, to, mid) within the hour */
        char *nl1 = strchr(previous, '\n'), *nl2 = nl1 ? strchr(nl1 + 1, '\n') : NULL, *nl3 = nl2 ? strchr(nl2 + 1, '\n') : NULL;
        int same = nl1 && nl2 && nl3 && (size_t)(nl1 - previous) == strlen(digest) && !strncmp(previous, digest, 32);
        freeReplyObject(lcmd(c, "UNWATCH"));
        valkeyAppendCommand(c, "MULTI");
        if (same) {
            *nl2 = *nl3 = '\0';
            const char *pairs[] = {"post_status", "duplicate", "post_stream", nl1 + 1, "post_id", nl2 + 1, "post_live",
                                   nl3 + 1};
            append_post_reply(c, owner, req, pairs, 8);
        } else {
            const char *pairs[] = {"post_status", "refused", "post_reason",
                                   "this mid was already sent to this recipient with a different content"};
            append_post_reply(c, owner, req, pairs, 4);
        }
        free(previous);
        rc = finish_request(c, stream, e, 1, "post");
        goto out;
    }
    const char *target = here ? mbox : inbox;
    /* The entry id: after the stream's last id, at our clock when that is
     * later; the stream is watched, so a concurrent append reruns this. */
    valkeyReply *w = lcmd(c, "WATCH %s", target);
    valkeyReply *info = w ? lcmd(c, "XINFO STREAM %s", target) : NULL;
    if (w) freeReplyObject(w);
    if (!info) goto out;
    if (is_err(info, "WRONGTYPE")) { /* not stored, no dedup record: a retry goes through once fixed */
        freeReplyObject(info);
        freeReplyObject(lcmd(c, "UNWATCH"));
        rc = refuse_request(c, stream, e, owner, kindf, "refused", "the recipient's stream holds another type");
        goto out;
    }
    unsigned long long last_ms = 0, last_seq = 0;
    if (info->type == VALKEY_REPLY_ARRAY || info->type == VALKEY_REPLY_MAP)
        for (size_t i = 0; i + 1 < info->elements; i += 2)
            if (info->element[i]->str && !strcmp(info->element[i]->str, "last-generated-id")) {
                const char *id = info->element[i + 1]->str, *dash = strchr(id, '-');
                last_ms = strtoull(id, NULL, 10);
                last_seq = dash ? strtoull(dash + 1, NULL, 10) : 0;
            }
    freeReplyObject(info);
    unsigned long long now = (unsigned long long)now_ms();
    if (now > last_ms)
        snprintf(idbuf, sizeof(idbuf), "%llu-0", now);
    else
        snprintf(idbuf, sizeof(idbuf), "%llu-%llu", last_ms, last_seq + 1);
    argv_t xa = {0};
    av_push(&xa, "XADD");
    av_push(&xa, target);
    av_push(&xa, idbuf);
    const char *headf[] = {"mid", mid, "to", to, "from", owner, "from_id", bare_id(owner) ? bare_id(owner) : owner};
    for (int i = 0; i < 8; i++) av_push(&xa, headf[i]);
    int bi = entry_find(e, "body");
    av_push(&xa, "body");
    if (bi >= 0)
        av_pushn(&xa, e->f[bi + 1], e->l[bi + 1]);
    else
        av_push(&xa, "");
    if (*kind) {
        av_push(&xa, "kind");
        av_push(&xa, kind);
    }
    for (size_t f = 0; f < sizeof(post_fields) / sizeof(post_fields[0]); f++) {
        int i = entry_find(e, post_fields[f]);
        if (i >= 0) {
            av_push(&xa, post_fields[f]);
            av_pushn(&xa, e->f[i + 1], e->l[i + 1]);
        }
    }
    nvals = push_identity(c, owner, &xa, vals);
    if (nvals < 0) {
        av_free(&xa);
        goto out;
    }
    int with_wake = 0;
    if (here && !leased) { /* nobody holds the address: wake its nearest live ancestor or its root */
        with_wake = wake_resolve(c, to, &wake, &wake_target, &wake_agent);
        if (with_wake < 0) {
            av_free(&xa);
            goto out;
        }
    }
    char *record = xasprintf("%s\n%s\n%s\n%s", digest, target, idbuf, leased ? "1" : "0");
    int queued = 0;
    valkeyAppendCommand(c, "MULTI");
    valkeyAppendCommand(c, "SET %b %s NX PX %d", dedup, dedup_key_len(), record, DEDUP_TTL_MS);
    valkeyAppendCommandArgv(c, xa.argc, xa.argv, xa.len);
    queued += 2;
    av_free(&xa);
    free(record);
    queued += append_wake(c, with_wake, wake, wake_target, wake_agent, to, mid);
    const char *pairs[] = {"post_status", "ok", "post_stream", target, "post_id", idbuf, "post_live", leased ? "1" : "0"};
    append_post_reply(c, owner, req, pairs, 8);
    queued++;
    rc = finish_request(c, stream, e, queued, "post");
out:
    for (int i = 0; i < nvals; i++) free(vals[i]);
    free(lock);
    free(ownlease);
    free(dedup);
    free(sub);
    free(lease);
    free(radio_on);
    free(mbox);
    free(inbox);
    free(wake);
    free(wake_target);
    free(wake_agent);
    return rc;
}

/* A radio request of `owner`: into the inbox with from = owner, where
 * route_entry handles it as before (radio_request on the target's node).
 * Fenced on the owner's live lease. */
static int radio_forward(valkeyContext *c, const char *stream, const entry_t *e, const char *owner) {
    const char *kind = entry_text(e, "kind"), *to = entry_text(e, "to"), *rr = entry_text(e, "radio_req");
    if (!to || !rr || !*rr) return refuse_request(c, stream, e, owner, kind, "refused", "malformed radio request");
    char *lock = key("router-lock", NULL), *ownlease = key("lease:", owner), *inbox = key("inbox", NULL);
    int rc = -1;
    valkeyAppendCommand(c, "WATCH %s %s", lock, ownlease);
    valkeyAppendCommand(c, "GET %s", lock);
    valkeyAppendCommand(c, "EXISTS %s", ownlease);
    valkeyReply *q[3] = {0};
    for (int i = 0; i < 3; i++)
        if (valkeyGetReply(c, (void **)&q[i]) != VALKEY_OK) {
            for (int j = 0; j < 3; j++)
                if (q[j]) freeReplyObject(q[j]);
            goto out;
        }
    int fenced = q[1]->type == VALKEY_REPLY_STRING && strcmp(q[1]->str, lock_token) != 0;
    int unlocked = q[1]->type != VALKEY_REPLY_STRING;
    int holds = q[2]->type == VALKEY_REPLY_INTEGER && q[2]->integer == 1;
    for (int j = 0; j < 3; j++) freeReplyObject(q[j]);
    if (fenced || unlocked) {
        freeReplyObject(lcmd(c, "UNWATCH"));
        sleep_ms(unlocked ? 100 : 1000);
        rc = fenced ? -2 : 0;
        goto out;
    }
    if (!holds) {
        freeReplyObject(lcmd(c, "UNWATCH"));
        rc = refuse_request(c, stream, e, owner, kind, "fenced", "the subscriber's lease has expired or was released");
        goto out;
    }
    size_t n = strlen(rr) + 11;
    char *mid = xcheck(malloc(n));
    snprintf(mid, n, "radio-req:%s", rr);
    valkeyAppendCommand(c, "MULTI");
    valkeyAppendCommand(c, "XADD %s * kind %s mid %s to %s from %s radio_req %s", inbox, kind, mid, to, owner, rr);
    free(mid);
    rc = finish_request(c, stream, e, 1, "radio request");
out:
    free(lock);
    free(ownlease);
    free(inbox);
    return rc;
}

/* The directory for an agent (kind directory_list): every registration of
 * this node - its address, its agent-meta record, whether a key is bound
 * (a registration without one has no commissioner) and whether it is leased
 * - as records (netstrings of 4 fields) in one answer, list_reply in
 * ctl:<owner>. The router reads them, so agents need neither SCAN (which
 * no key pattern restricts: it lists every key name) nor the directory
 * keys. Returns like route_entry. */
enum { DL_ADDR, DL_META, DL_KEYED, DL_ONLINE, DL_NFIELD };

static int list_request(valkeyContext *c, const char *stream, const entry_t *e, const char *owner) {
    const char *req = entry_text(e, "lease_req");
    if (!req || !*req) return refuse_request(c, stream, e, owner, "directory_list", "refused", "lease_req missing");
    char *pat = key("sub:*", NULL), cursor[32] = "0";
    records_t recs = {0, DL_NFIELD, NULL};
    int rc = -1;
    const size_t skip = strlen(P) + 4;
    do {
        valkeyReply *page = valkeyCommand(c, "SCAN %s MATCH %s COUNT 1000", cursor, pat);
        if (!page) goto out;
        if (page->type != VALKEY_REPLY_ARRAY || page->elements != 2) {
            freeReplyObject(page);
            rc = refuse_request(c, stream, e, owner, "directory_list", "refused", "the directory could not be read");
            goto out;
        }
        snprintf(cursor, sizeof(cursor), "%s", page->element[0]->str);
        for (size_t i = 0; i < page->element[1]->elements; i++) {
            const valkeyReply *k = page->element[1]->element[i];
            if (strlen(k->str) != k->len || k->len <= skip) continue;
            const char *addr = k->str + skip;
            char *meta = key("agent-meta:", addr), *akey = key("agent-key:", addr), *lease = key("lease:", addr);
            valkeyAppendCommand(c, "GET %s", meta);
            valkeyAppendCommand(c, "EXISTS %s", akey);
            valkeyAppendCommand(c, "EXISTS %s", lease);
            free(meta);
            free(akey);
            free(lease);
            valkeyReply *q[3] = {0};
            int io = 0;
            for (int j = 0; j < 3; j++)
                if (valkeyGetReply(c, (void **)&q[j]) != VALKEY_OK) io = 1;
            if (!io && q[0]->type == VALKEY_REPLY_STRING && strlen(q[0]->str) == q[0]->len) {
                int n = rec_add(&recs);
                rec_set(&recs, n, DL_ADDR, addr);
                rec_set(&recs, n, DL_META, q[0]->str);
                rec_set(&recs, n, DL_KEYED, q[1]->type == VALKEY_REPLY_INTEGER && q[1]->integer == 1 ? "1" : "0");
                rec_set(&recs, n, DL_ONLINE, q[2]->type == VALKEY_REPLY_INTEGER && q[2]->integer == 1 ? "1" : "0");
            }
            for (int j = 0; j < 3; j++)
                if (q[j]) freeReplyObject(q[j]);
            if (io) {
                freeReplyObject(page);
                goto out;
            }
        }
        freeReplyObject(page);
    } while (strcmp(cursor, "0"));
    {
        size_t len;
        char *enc = records_encode(&recs, &len), *ctl = key("ctl:", owner);
        valkeyAppendCommand(c, "MULTI");
        valkeyAppendCommand(c, "XADD %s * kind list_reply lease_req %s list_status ok list %b", ctl, req, enc, len);
        free(enc);
        free(ctl);
        rc = finish_request(c, stream, e, 1, "directory list");
    }
out:
    records_free(&recs);
    free(pat);
    return rc;
}

/* XADD ctl:<owner> * kind wake_reply wake_req <req> wake_status ok|refused
 * [wake_code <http status> wake_reason <why>], appended (in a MULTI). */
static void append_wake_reply(valkeyContext *c, const char *owner, const char *req, const char *code,
                              const char *reason) {
    char *ctl = key("ctl:", owner);
    if (code)
        valkeyAppendCommand(c, "XADD %s * kind wake_reply wake_req %s wake_status refused wake_code %s wake_reason %s",
                            ctl, req, code, reason);
    else
        valkeyAppendCommand(c, "XADD %s * kind wake_reply wake_req %s wake_status ok", ctl, req);
    free(ctl);
}

/* wake_ack of `owner` for the notice wake_id: checked now that outcome is
 * started or failed (422), that `owner` holds its lease (403), that the
 * notice (wake-id:<id>) exists (404 otherwise: unknown or older than 60 s)
 * and was issued to `owner` (403). Then, in one transaction: the outcome
 * into wake-outcome:<owner's machine> (fields wake, outcome, detail, addr =
 * owner, for = the agent the notice named; all set here) and the answer
 * wake_reply in ctl:<owner>. The hold stays until its 60 s run out, whatever
 * the outcome: "started" comes before the agent leases. Returns like
 * route_entry. */
static int wake_ack_request(valkeyContext *c, const char *stream, const entry_t *e, const char *owner) {
    const char *req = entry_text(e, "wake_req"), *id = entry_text(e, "wake_id");
    const char *outcome = entry_text(e, "outcome"), *detailf = entry_text(e, "detail");
    const char *detail = detailf ? detailf : "";
    const char *refusal = NULL, *code = "400";
    if (!req || !*req)
        refusal = "wake_req missing";
    else if (!id || !*id || strlen(id) > 64)
        refusal = "wake_id missing";
    else if (!outcome || (strcmp(outcome, "started") && strcmp(outcome, "failed"))) {
        code = "422";
        refusal = "wake outcome must be started or failed";
    }
    else if (strlen(detail) > 4096)
        refusal = "detail is at most 4096 bytes";
    if (refusal) {
        valkeyAppendCommand(c, "MULTI");
        int queued = 0;
        if (req && *req) {
            append_wake_reply(c, owner, req, code, refusal);
            queued++;
        }
        logmsg("wake ack %s of %s refused: %s", e->id, owner, refusal);
        return finish_request(c, stream, e, queued, "wake ack");
    }
    char *lock = key("router-lock", NULL), *ownlease = key("lease:", owner), *idkey = key("wake-id:", id);
    char *meta = key("agent-meta:", owner);
    int rc = -1;
    valkeyAppendCommand(c, "WATCH %s %s %s %s", lock, ownlease, idkey, meta);
    valkeyAppendCommand(c, "GET %s", lock);
    valkeyAppendCommand(c, "EXISTS %s", ownlease);
    valkeyAppendCommand(c, "GET %s", idkey);
    valkeyAppendCommand(c, "GET %s", meta);
    enum { NQ = 5 };
    valkeyReply *q[NQ] = {0};
    for (int i = 0; i < NQ; i++)
        if (valkeyGetReply(c, (void **)&q[i]) != VALKEY_OK) {
            for (int j = 0; j < NQ; j++)
                if (q[j]) freeReplyObject(q[j]);
            goto out;
        }
    const int unlocked = q[1]->type != VALKEY_REPLY_STRING;
    const int fenced = !unlocked && strcmp(q[1]->str, lock_token) != 0;
    const int holds = q[2]->type == VALKEY_REPLY_INTEGER && q[2]->integer == 1;
    char *notice = q[3]->type == VALKEY_REPLY_STRING ? memdup0(q[3]->str, q[3]->len) : NULL;
    char machine[256] = "";
    if (q[4]->type == VALKEY_REPLY_STRING) meta_line(q[4], 2, machine, sizeof(machine));
    for (int j = 0; j < NQ; j++) freeReplyObject(q[j]);
    char *nl = notice ? strchr(notice, '\n') : NULL;
    if (nl) *nl = '\0';
    if (fenced || unlocked) {
        refusal = "";
    } else if (!holds) {
        code = "403";
        refusal = "the acker's lease has expired or was released";
    } else if (!notice || !nl) {
        code = "404";
        refusal = "no such wake notice (unknown, acknowledged or older than 60 s)";
    } else if (strcmp(notice, owner)) {
        code = "403";
        refusal = "this wake notice was not issued to the acker";
    } else if (!*machine) {
        code = "403";
        refusal = "the acker has no machine to record the outcome for";
    }
    if (fenced || unlocked) {
        free(notice);
        freeReplyObject(lcmd(c, "UNWATCH"));
        sleep_ms(unlocked ? 100 : 1000);
        rc = fenced ? -2 : 0;
        goto out;
    }
    if (refusal) {
        free(notice);
        freeReplyObject(lcmd(c, "UNWATCH"));
        valkeyAppendCommand(c, "MULTI");
        append_wake_reply(c, owner, req, code, refusal);
        logmsg("wake ack %s of %s refused: %s", e->id, owner, refusal);
        rc = finish_request(c, stream, e, 1, "wake ack");
        goto out;
    }
    char *outcomes = key("wake-outcome:", machine);
    valkeyAppendCommand(c, "MULTI");
    valkeyAppendCommand(c, "XADD %s * wake %s outcome %s detail %s addr %s for %s", outcomes, id, outcome, detail,
                        owner, nl + 1);
    append_wake_reply(c, owner, req, NULL, NULL);
    free(outcomes);
    free(notice);
    rc = finish_request(c, stream, e, 2, "wake ack");
out:
    free(lock);
    free(ownlease);
    free(idkey);
    free(meta);
    return rc;
}

/* One entry of req:<owner>. */
static int agent_request(valkeyContext *c, const char *stream, const entry_t *e, const char *owner) {
    const char *kind = entry_get(e, "kind");
    const int k = entry_kind(e);
    if (k == K_LEASE_CHALLENGE || k == K_LEASE_RENEW || k == K_LEASE_RELEASE || k == K_LEASE_RESERVE)
        return lease_request(c, stream, e, owner, NULL);
    if (k == K_TEXT || (kind && !strcmp(kind, "control"))) return post_request(c, stream, e, owner);
    if (k == K_RADIO_SUBSCRIBE || k == K_RADIO_UNSUBSCRIBE) return radio_forward(c, stream, e, owner);
    if (kind && !strcmp(kind, "directory_list")) return list_request(c, stream, e, owner);
    if (kind && !strcmp(kind, "wake_ack")) return wake_ack_request(c, stream, e, owner);
    return refuse_request(c, stream, e, owner, kind, "refused", "not a request an agent can make");
}

/* The claim streams lease-req:<a> the lease thread reads (only that thread
 * touches the set). A claimant writes its request there, then a hint (`to`)
 * into lease-req; the router reads the hints, and as a recovery for lost
 * hints (a claimant can trim lease-req with XADD MAXLEN) walks the keyspace
 * with SCAN MATCH lease-req:*, COUNT 100 per round. A claim stream is
 * deleted once empty. */
static char **claim_addrs = NULL;
static int nclaim = 0;

static int claim_set_has(const char *addr) {
    for (int i = 0; i < nclaim; i++)
        if (!strcmp(claim_addrs[i], addr)) return 1;
    return 0;
}

static void claim_set_remove(const char *addr) {
    for (int i = 0; i < nclaim; i++)
        if (!strcmp(claim_addrs[i], addr)) {
            free(claim_addrs[i]);
            claim_addrs[i] = claim_addrs[--nclaim];
            return;
        }
}

static void claim_set_clear(void) {
    for (int i = 0; i < nclaim; i++) free(claim_addrs[i]);
    nclaim = 0;
}

static void claim_stream_retire(valkeyContext *c, const char *addr);

#define CLAIM_STREAM_MAX 16 /* entries kept per claim stream: a flood hurts only its own address */
/* Claim requests answered per second at most: each answer is a
 * ctl-claim:<random> stream living 60 s, so at most 60 x this many exist
 * (about 2.5 MB); a claim flood waits, it does not grow the store. */
#define CLAIM_ANSWERS_PER_S 200

/* Starts reading lease-req:<addr>: its group, and its length bounded. A
 * stream of something that is no leaf of this node is deleted. -1 on I/O
 * error. */
static int claim_stream_add(valkeyContext *c, const char *addr) {
    if (claim_set_has(addr)) return 0;
    char *k = key("lease-req:", addr), *child = NULL;
    int local = locator_valid(addr) && classify(addr, &child) == R_LOCAL;
    free(child);
    valkeyReply *r = local ? valkeyCommand(c, "XGROUP CREATE %s router 0", k) : valkeyCommand(c, "DEL %s", k);
    int ok = r != NULL;
    if (r && local && (r->type != VALKEY_REPLY_ERROR || is_err(r, "BUSYGROUP"))) {
        claim_addrs = xcheck(realloc(claim_addrs, (size_t)(nclaim + 1) * sizeof(char *)));
        claim_addrs[nclaim++] = memdup0(addr, strlen(addr));
    }
    if (r) freeReplyObject(r);
    if (ok && local) freeReplyObject(valkeyCommand(c, "XTRIM %s MAXLEN %d", k, CLAIM_STREAM_MAX));
    free(k);
    if (ok && local) claim_stream_retire(c, addr); /* an empty one (XADD MAXLEN 0) is not kept */
    return ok ? 0 : -1;
}

/* Deletes lease-req:<addr> if it is empty (watched: a claim appended
 * meanwhile keeps it). */
static void claim_stream_retire(valkeyContext *c, const char *addr) {
    char *k = key("lease-req:", addr);
    valkeyReply *w = valkeyCommand(c, "WATCH %s", k), *n = w ? valkeyCommand(c, "XLEN %s", k) : NULL;
    if (w) freeReplyObject(w);
    if (n && n->type == VALKEY_REPLY_INTEGER && n->integer == 0) {
        valkeyAppendCommand(c, "MULTI");
        valkeyAppendCommand(c, "DEL %s", k);
        valkeyAppendCommand(c, "EXEC");
        int done = 0;
        for (int i = 0; i < 3; i++) {
            valkeyReply *x = NULL;
            if (valkeyGetReply(c, (void **)&x) != VALKEY_OK) break;
            if (i == 2) done = x->type == VALKEY_REPLY_ARRAY;
            freeReplyObject(x);
        }
        if (done) claim_set_remove(addr);
    } else {
        freeReplyObject(valkeyCommand(c, "UNWATCH"));
    }
    if (n) freeReplyObject(n);
    free(k);
}

/* The request streams: the claim hints (lease-req), every lease-req:<a>
 * and the req:<a> of every leased agent, in one XREADGROUP, in their own
 * thread and connection; fenced by router-lock like routing. The agent
 * users are (re)made at every connect and every sweep period: ACL state is
 * not in the AOF. */
static void sweep_agent_users(valkeyContext *c);

/* How often the users of expired leases are deleted: a lease expires by its
 * PX, and only this deletes the user (ACL DELUSER, closing its
 * connections), so the period bounds how long an expired token still
 * reads its own mailbox. Independent of --sweep-interval. */
#define AGENT_USER_SWEEP_MS 500

static void *lease_main(void *arg) {
    (void)arg;
    long long users_swept_at = 0, claim_tokens_at = now_ms();
    double claim_tokens = CLAIM_ANSWERS_PER_S;
    char *hints = key("lease-req", NULL), *req_prefix = key("req:", NULL), *claim_prefix = key("lease-req:", NULL);
    char *claim_pat = key("lease-req:*", NULL);
    valkeyContext *c = NULL;
    const char *from_id = "0";
    long long rebuilt_at = 0;
    char cursor[32] = "0";
    while (!stopping) {
        if (!c) {
            c = connect_retry(&local_ep, "local (lease)");
            if (!c) break;
            freeReplyObject(valkeyCommand(c, "CLIENT SETNAME valkey-router-lease"));
            ensure_group(c, hints);
            from_id = "0";
            rebuilt_at = 0;
            claim_set_clear(); /* found again: by their hints and the walk */
            snprintf(cursor, sizeof(cursor), "0");
        }
        if (now_ms() - rebuilt_at >= opt_sweep_ms) {
            int r = agent_users_rebuild(c);
            if (r < 0) {
                valkeyFree(c);
                c = NULL;
                continue;
            }
            if (r == 0) {
                sleep_ms(500);
                continue;
            }
            rebuilt_at = now_ms();
        }
        if (now_ms() - users_swept_at >= AGENT_USER_SWEEP_MS) {
            sweep_agent_users(c);
            users_swept_at = now_ms();
            if (c->err) {
                valkeyFree(c);
                c = NULL;
                continue;
            }
        }
        /* one step of the recovery walk over lease-req:* */
        valkeyReply *sc = valkeyCommand(c, "SCAN %s MATCH %s COUNT 100", cursor, claim_pat);
        if (!sc) {
            valkeyFree(c);
            c = NULL;
            continue;
        }
        if (sc->type == VALKEY_REPLY_ARRAY && sc->elements == 2) {
            snprintf(cursor, sizeof(cursor), "%s", sc->element[0]->str);
            for (size_t i = 0; i < sc->element[1]->elements; i++) {
                const valkeyReply *k = sc->element[1]->element[i];
                if (strlen(k->str) != k->len) /* a NUL in the name: no address, never ours */
                    freeReplyObject(valkeyCommand(c, "DEL %b", k->str, k->len));
                else
                    claim_stream_add(c, k->str + strlen(claim_prefix));
            }
        }
        freeReplyObject(sc);
        argv_t a = {0};
        char block[16];
        snprintf(block, sizeof(block), "%d", opt_block_ms < AGENT_USER_SWEEP_MS ? opt_block_ms : AGENT_USER_SWEEP_MS);
        const char *head[] = {"XREADGROUP", "GROUP", "router", "router", "COUNT", "100", "BLOCK", block, "STREAMS"};
        for (size_t i = 0; i < sizeof(head) / sizeof(head[0]); i++) av_push(&a, head[i]);
        const int nkeys = 1 + nclaim + nreq;
        char **keys = xcheck(calloc((size_t)nkeys, sizeof(char *)));
        keys[0] = memdup0(hints, strlen(hints));
        for (int i = 0; i < nclaim; i++) keys[1 + i] = key("lease-req:", claim_addrs[i]);
        for (int i = 0; i < nreq; i++) keys[1 + nclaim + i] = key("req:", req_addrs[i]);
        for (int i = 0; i < nkeys; i++) av_push(&a, keys[i]);
        for (int i = 0; i < nkeys; i++) av_push(&a, from_id);
        valkeyReply *r = valkeyCommandArgv(c, a.argc, a.argv, a.len);
        av_free(&a);
        for (int i = 0; i < nkeys; i++) free(keys[i]);
        free(keys);
        if (!r) {
            logmsg("local (lease): %s", c->errstr);
            valkeyFree(c);
            c = NULL;
            continue;
        }
        if (r->type == VALKEY_REPLY_ERROR) { /* e.g. NOGROUP: a stream lost its group */
            logmsg("XREADGROUP lease requests: %s", r->str);
            freeReplyObject(r);
            sleep_ms(1000);
            ensure_group(c, hints);
            rebuilt_at = 0; /* recreate the groups of req:<a>, rediscover the claim streams */
            claim_set_clear();
            snprintf(cursor, sizeof(cursor), "0");
            from_id = "0";
            continue;
        }
        int total = 0, lost = 0;
        char **drained = NULL;
        int ndrained = 0;
        if (r->type == VALKEY_REPLY_ARRAY)
            for (size_t s = 0; s < r->elements && !lost; s++) {
                valkeyReply *sr = r->element[s];
                const char *name = sr->element[0]->str;
                entry_t *es;
                int n = parse_entry_list(sr->element[1], &es);
                total += n;
                const int is_hints = !strcmp(name, hints);
                const int is_claim = !is_hints && !strncmp(name, claim_prefix, strlen(claim_prefix));
                const char *owner = is_hints || is_claim ? NULL : name + strlen(req_prefix);
                const char *claim_addr = is_claim ? name + strlen(claim_prefix) : NULL;
                for (int i = 0; i < n; i++) {
                    int rc;
                    if (es[i].nf < 0) {
                        rc = ack_del(c, name, es[i].id) ? 1 : -1;
                    } else if (is_hints) {
                        const char *to = entry_text(&es[i], "to");
                        rc = (to && claim_stream_add(c, to) < 0) ? -1 : (ack_del(c, name, es[i].id) ? 1 : -1);
                    } else {
                        if (is_claim) { /* the claim answer budget: a token bucket */
                            long long t = now_ms();
                            claim_tokens += (double)(t - claim_tokens_at) * CLAIM_ANSWERS_PER_S / 1000.0;
                            if (claim_tokens > CLAIM_ANSWERS_PER_S) claim_tokens = CLAIM_ANSWERS_PER_S;
                            claim_tokens_at = t;
                            if (claim_tokens < 1) {
                                sleep_ms((long)((1 - claim_tokens) * 1000.0 / CLAIM_ANSWERS_PER_S) + 1);
                                claim_tokens = 1;
                                claim_tokens_at = now_ms();
                            }
                            claim_tokens -= 1;
                        }
                        /* An aborted EXEC (a watched key changed) is retried
                         * after a pause that doubles up to 100 ms: a client
                         * that keeps a watched key busy cannot make this
                         * thread, which serves every agent, spin. */
                        long pause = 1;
                        while ((rc = is_claim ? lease_request(c, name, &es[i], NULL, claim_addr)
                                              : agent_request(c, name, &es[i], owner)) == 0 &&
                               !stopping) {
                            sleep_ms(pause);
                            if (pause < 100) pause *= 2;
                        }
                    }
                    if (rc == -2) {
                        logmsg("router-lock no longer ours; exiting so that only one router runs");
                        _exit(3); /* at once: the other threads must not route another entry */
                    }
                    if (rc == -1) {
                        lost = 1;
                        break;
                    }
                }
                if (is_claim && n) {
                    drained = xcheck(realloc(drained, (size_t)(ndrained + 1) * sizeof(char *)));
                    drained[ndrained++] = memdup0(claim_addr, strlen(claim_addr));
                }
                for (int i = 0; i < n; i++) entry_free(&es[i]);
                free(es);
            }
        freeReplyObject(r);
        if (!lost)
            for (int i = 0; i < ndrained; i++) claim_stream_retire(c, drained[i]);
        for (int i = 0; i < ndrained; i++) free(drained[i]);
        free(drained);
        if (lost) {
            valkeyFree(c);
            c = NULL;
            continue;
        }
        if (total == 0) from_id = strcmp(from_id, "0") ? "0" : ">";
    }
    if (c) valkeyFree(c);
    free(hints);
    free(req_prefix);
    free(claim_prefix);
    free(claim_pat);
    return NULL;
}

/* ---- router-lock: one router per server ---- */
static void *lock_main(void *arg) {
    valkeyContext *c = arg;
    char *lock = key("router-lock", NULL);
    while (!stopping) {
        for (long long waited = 0; waited < opt_lock_ttl / 3 && !stopping; waited += 100) sleep_ms(100);
        if (stopping) break;
        valkeyReply *r = valkeyCommand(c, "SET %s %s PX %lld IFEQ %s", lock, lock_token, opt_lock_ttl, lock_token);
        if (!r) {
            valkeyFree(c);
            c = connect_retry(&local_ep, "local (lock)");
            if (!c) break;
            r = valkeyCommand(c, "SET %s %s PX %lld IFEQ %s", lock, lock_token, opt_lock_ttl, lock_token);
            if (!r) continue;
        }
        /* An error reply (e.g. LOADING while the server replays its AOF after
         * a restart) says nothing about the lock: try again later. Only a nil
         * reply - the condition did not hold - means the lock is not ours. */
        if (r->type == VALKEY_REPLY_ERROR) {
            logmsg("renewing router-lock: %s", r->str);
            freeReplyObject(r);
            continue;
        }
        int lost = r->type != VALKEY_REPLY_STATUS;
        freeReplyObject(r);
        if (lost) {
            /* Expired while the server was unreachable (e.g. restarted): take it
             * back unless another router got it in the meantime. */
            r = valkeyCommand(c, "SET %s %s NX PX %lld", lock, lock_token, opt_lock_ttl);
            if (!r) continue; /* connection lost: reconnect on the next round */
            if (r->type == VALKEY_REPLY_ERROR) {
                logmsg("re-taking router-lock: %s", r->str);
                freeReplyObject(r);
                continue;
            }
            lost = r->type != VALKEY_REPLY_STATUS;
            freeReplyObject(r);
        }
        if (lost) {
            logmsg("lost router-lock; exiting so that only one router runs");
            _exit(3); /* at once: the other threads must not route another entry */
        }
    }
    if (c) valkeyFree(c);
    free(lock);
    return NULL;
}

/* ---- sweep: expiry, alerts, wake sweep, retention, garbage collection ---- */

/* Calls fn(c, key, arg) for every key matching pattern (SCAN). 0 on I/O error. */
static int scan_keys(valkeyContext *c, const char *pattern, void (*fn)(valkeyContext *, const char *, void *), void *arg) {
    char cursor[32] = "0";
    do {
        valkeyReply *r = valkeyCommand(c, "SCAN %s MATCH %s COUNT 1000", cursor, pattern);
        if (!r) return 0;
        if (r->type != VALKEY_REPLY_ARRAY || r->elements != 2) {
            freeReplyObject(r);
            return 1;
        }
        snprintf(cursor, sizeof(cursor), "%s", r->element[0]->str);
        valkeyReply *keys = r->element[1];
        for (size_t i = 0; i < keys->elements; i++) fn(c, keys->element[i]->str, arg);
        freeReplyObject(r);
    } while (strcmp(cursor, "0") && !stopping);
    return 1;
}

/* An alert is a log line; the same condition is repeated at most every
 * 10 minutes per call site (each passes its own timestamp). */
static void alert(long long *last, const char *fmt, ...) {
    long long t = now_ms();
    if (t - *last < 600000) return;
    *last = t;
    char msg[512];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(msg, sizeof(msg), fmt, ap);
    va_end(ap);
    logmsg("ALERT %s", msg);
}

/* A2: an entry that has waited in a link stream for the retention minus a
 * margin is not going to be delivered within the time its mailbox would
 * keep it: dead-letter it with reason expired and bounce it. (A copy resent
 * after the 1-hour fwd: window may arrive twice; recipients drop it by mid.)
 * Also raise an alert when the oldest entry is older than --alert-age. */
static void sweep_link(valkeyContext *c, const char *stream, void *arg) {
    (void)arg;
    long long cutoff = now_ms() - (opt_retention - opt_expire_margin);
    for (;;) {
        valkeyReply *r = valkeyCommand(c, "XRANGE %s - (%lld-0 COUNT 100", stream, cutoff);
        if (!r) return;
        int n = 0;
        if (r->type == VALKEY_REPLY_ARRAY) {
            for (size_t i = 0; i < r->elements; i++) {
                valkeyReply *en = r->element[i];
                entry_t e = {0};
                e.id = memdup0(en->element[0]->str, en->element[0]->len);
                valkeyReply *kv = en->element[1];
                e.nf = (int)kv->elements;
                e.f = xcheck(calloc(e.nf ? e.nf : 1, sizeof(char *)));
                e.l = xcheck(calloc(e.nf ? e.nf : 1, sizeof(size_t)));
                for (int j = 0; j < e.nf; j++) {
                    e.f[j] = memdup0(kv->element[j]->str, kv->element[j]->len);
                    e.l[j] = kv->element[j]->len;
                }
                dead_letter(c, stream, &e, "expired");
                entry_free(&e);
                n++;
            }
        }
        freeReplyObject(r);
        if (n < 100) break;
    }
    valkeyReply *r = valkeyCommand(c, "XRANGE %s - + COUNT 1", stream);
    if (r && r->type == VALKEY_REPLY_ARRAY && r->elements == 1) {
        long long age = now_ms() - id_ms(r->element[0]->element[0]->str);
        static long long last_link_alert = 0;
        if (age > opt_alert_age) alert(&last_link_alert, "%s: oldest entry is %lld s old", stream, age / 1000);
    }
    if (r) freeReplyObject(r);
}

/* A6: an unleased mailbox with entries nobody has read or acknowledged gets
 * a wake entry on every sweep, not only when a message arrives. */
static int mailbox_needs_reader(valkeyContext *c, const char *mbox) {
    valkeyReply *len = valkeyCommand(c, "XLEN %s", mbox);
    long long xlen = len && len->type == VALKEY_REPLY_INTEGER ? len->integer : 0;
    if (len) freeReplyObject(len);
    if (xlen == 0) return 0;
    valkeyReply *g = valkeyCommand(c, "XINFO GROUPS %s", mbox);
    int need = 0;
    if (!g || g->type != VALKEY_REPLY_ARRAY) {
        need = 0;
    } else if (g->elements == 0) {
        need = 1; /* entries and no reader at all */
    } else {
        for (size_t i = 0; i < g->elements && !need; i++) {
            valkeyReply *grp = g->element[i]; /* flat field/value array */
            for (size_t j = 0; j + 1 < grp->elements; j += 2) {
                const char *f = grp->element[j]->str;
                valkeyReply *v = grp->element[j + 1];
                if (!strcmp(f, "pending") && v->type == VALKEY_REPLY_INTEGER && v->integer > 0) need = 1;
                if (!strcmp(f, "lag") && (v->type == VALKEY_REPLY_NIL || (v->type == VALKEY_REPLY_INTEGER && v->integer > 0))) need = 1;
            }
        }
    }
    if (g) freeReplyObject(g);
    return need;
}

static void sweep_sub(valkeyContext *c, const char *subkey, void *arg) {
    int *woken = arg;
    const char *addr = subkey + strlen(P) + 4;
    char *lease = key("lease:", addr), *mbox = key("mbox:", addr), *wake = NULL, *target = NULL, *agent = NULL;
    valkeyReply *l = valkeyCommand(c, "EXISTS %s", lease);
    int leased = l && l->type == VALKEY_REPLY_INTEGER && l->integer == 1;
    if (l) freeReplyObject(l);
    int how = !leased && mailbox_needs_reader(c, mbox) ? wake_resolve(c, addr, &wake, &target, &agent) : WAKE_NONE;
    if (how > WAKE_NONE) { /* the same resolution and dedup as a mail's wake */
        valkeyAppendCommand(c, "MULTI");
        const int n = append_wake(c, how, wake, target, agent, addr, NULL);
        valkeyAppendCommand(c, "EXEC");
        int done = 0;
        for (int i = 0; i < n + 2; i++) {
            valkeyReply *x = NULL;
            if (valkeyGetReply(c, (void **)&x) != VALKEY_OK) break;
            if (i == n + 1) done = x->type == VALKEY_REPLY_ARRAY;
            freeReplyObject(x);
        }
        if (done) (*woken)++;
    } else if (how == WAKE_NONE) {
        freeReplyObject(valkeyCommand(c, "UNWATCH"));
    }
    free(lease);
    free(mbox);
    free(wake);
    free(target);
    free(agent);
}

/* Retention: mailboxes keep --retention of history (MINID trim); a mailbox
 * whose address is no longer registered (sub: expired, see the design) is
 * deleted once retention has emptied it. */
static void sweep_radio_copies(valkeyContext *c, const char *mbox);

static void sweep_mbox(valkeyContext *c, const char *mbox, void *arg) {
    long long cutoff = *(long long *)arg;
    const char *addr = mbox + strlen(P) + 5;
    char *sub = key("sub:", addr);
    sweep_radio_copies(c, mbox);
    valkeyReply *t = valkeyCommand(c, "XTRIM %s MINID %lld-0", mbox, cutoff);
    if (t) freeReplyObject(t);
    valkeyReply *s = valkeyCommand(c, "EXISTS %s", sub);
    valkeyReply *n = valkeyCommand(c, "XLEN %s", mbox);
    if (s && n && s->type == VALKEY_REPLY_INTEGER && s->integer == 0 && n->type == VALKEY_REPLY_INTEGER && n->integer == 0) {
        valkeyReply *d = valkeyCommand(c, "DEL %s", mbox);
        if (d) freeReplyObject(d);
        logmsg("removed the empty mailbox of unregistered %s", addr);
    }
    if (s) freeReplyObject(s);
    if (n) freeReplyObject(n);
    free(sub);
}

/* Radio copies expire with their source (radio_expires), which can be earlier
 * than the retention of the subscriber's mailbox (a backlog copy is made
 * after its source). Removes them; the ones the agent-mail reader group had
 * not acknowledged are counted as expired in the subscriber's mirror. */
static void sweep_radio_copies(valkeyContext *c, const char *mbox) {
    const char *addr = mbox + strlen(P) + 5;
    char *mine = key("radio-mine:", addr);
    const long long now = now_ms();
    for (int attempt = 0; attempt < 5; attempt++) {
        valkeyAppendCommand(c, "WATCH %s %s", mbox, mine);
        valkeyAppendCommand(c, "XRANGE %s - +", mbox);
        valkeyAppendCommand(c, "XINFO GROUPS %s", mbox);
        valkeyAppendCommand(c, "XPENDING %s agent - + %lld", mbox, LLONG_MAX);
        valkeyAppendCommand(c, "GET %s", mine);
        valkeyReply *q[5] = {0};
        int io = 0;
        for (int i = 0; i < 5 && !io; i++)
            if (valkeyGetReply(c, (void **)&q[i]) != VALKEY_OK) io = 1;
        if (io) {
            for (int i = 0; i < 5; i++)
                if (q[i]) freeReplyObject(q[i]);
            break;
        }
        entry_t *es = NULL;
        int n = parse_entry_list(q[1], &es);
        const char *last_delivered = NULL;
        if (q[2]->type == VALKEY_REPLY_ARRAY)
            for (size_t g = 0; g < q[2]->elements; g++) {
                valkeyReply *grp = q[2]->element[g];
                int is_agent = 0;
                const char *ld = NULL;
                for (size_t j = 0; j + 1 < grp->elements; j += 2) {
                    if (!strcmp(grp->element[j]->str, "name") && !strcmp(grp->element[j + 1]->str, "agent")) is_agent = 1;
                    if (!strcmp(grp->element[j]->str, "last-delivered-id")) ld = grp->element[j + 1]->str;
                }
                if (is_agent) last_delivered = ld;
            }
        records_t m = {0, RM_NFIELD, NULL};
        int have_mirror = q[4]->type == VALKEY_REPLY_STRING && records_decode(q[4]->str, q[4]->len, RM_NFIELD, &m);
        argv_t del = {0}, ack = {0};
        av_push(&del, "XDEL");
        av_push(&del, mbox);
        av_push(&ack, "XACK");
        av_push(&ack, mbox);
        av_push(&ack, "agent");
        int expired = 0;
        for (int i = 0; i < n; i++) {
            const char *exp = entry_get(&es[i], "radio_expires"), *sub = entry_get(&es[i], "radio_sub");
            if (es[i].nf < 0 || !exp || !sub || atoll(exp) > now) continue;
            av_push(&del, es[i].id);
            int unacked = !last_delivered || id_cmp(es[i].id, last_delivered) > 0;
            if (!unacked && q[3]->type == VALKEY_REPLY_ARRAY)
                for (size_t p = 0; p < q[3]->elements && !unacked; p++)
                    if (!strcmp(q[3]->element[p]->element[0]->str, es[i].id)) {
                        unacked = 1;
                        av_push(&ack, es[i].id);
                    }
            if (unacked && have_mirror)
                for (int r = 0; r < m.nrec; r++)
                    if (!strcmp(rec_get(&m, r, RM_ID), sub)) {
                        char buf[32];
                        snprintf(buf, sizeof(buf), "%lld", atoll(rec_get(&m, r, RM_EXPIRED)) + 1);
                        rec_set(&m, r, RM_EXPIRED, buf);
                    }
            expired += unacked;
        }
        int aborted = 0;
        if (del.argc > 2) {
            int queued = 1;
            valkeyAppendCommand(c, "MULTI");
            valkeyAppendCommandArgv(c, del.argc, del.argv, NULL);
            if (ack.argc > 3) {
                valkeyAppendCommandArgv(c, ack.argc, ack.argv, NULL);
                queued++;
            }
            if (have_mirror) {
                size_t len;
                char *enc = records_encode(&m, &len);
                valkeyAppendCommand(c, "SET %s %b", mine, enc, len);
                free(enc);
                queued++;
            }
            valkeyAppendCommand(c, "EXEC");
            for (int i = 0; i < queued + 2; i++) {
                valkeyReply *x = NULL;
                if (valkeyGetReply(c, (void **)&x) != VALKEY_OK) break;
                if (i == queued + 1) aborted = x->type == VALKEY_REPLY_NIL;
                freeReplyObject(x);
            }
            if (!aborted) logmsg("expired %d radio copies in %s (%d unacknowledged)", del.argc - 2, mbox, expired);
        } else {
            freeReplyObject(valkeyCommand(c, "UNWATCH"));
        }
        av_free(&del);
        av_free(&ack);
        records_free(&m);
        for (int i = 0; i < n; i++) entry_free(&es[i]);
        free(es);
        for (int i = 0; i < 5; i++) freeReplyObject(q[i]);
        if (!aborted) break;
    }
    free(mine);
}

/* Retires inactive subscriptions older than the tombstone period, on the
 * target's node (radio-subs:*) and in the subscriber's mirror (radio-mine:*). */
static void sweep_radio_records(valkeyContext *c, const char *k, void *arg) {
    const int is_subs = *(const int *)arg;
    const int nfield = is_subs ? RS_NFIELD : RM_NFIELD, f_active = is_subs ? RS_ACTIVE : RM_ACTIVE,
              f_inactive = is_subs ? RS_INACTIVE_AT : RM_INACTIVE_AT;
    const long long cutoff = now_ms() - opt_radio_tombstone;
    char *on = is_subs ? key("radio-on:", k + strlen(P) + strlen("radio-subs:")) : NULL;
    valkeyAppendCommand(c, "WATCH %s", k);
    valkeyAppendCommand(c, "GET %s", k);
    valkeyReply *w = NULL, *g = NULL;
    if (valkeyGetReply(c, (void **)&w) != VALKEY_OK || valkeyGetReply(c, (void **)&g) != VALKEY_OK) {
        if (w) freeReplyObject(w);
        free(on);
        return;
    }
    records_t r;
    int retired = 0, any_active = 0;
    if (g->type == VALKEY_REPLY_STRING && records_decode(g->str, g->len, nfield, &r)) {
        for (int i = r.nrec - 1; i >= 0; i--) {
            if (!strcmp(rec_get(&r, i, f_active), "1"))
                any_active = 1;
            else if (atoll(rec_get(&r, i, f_inactive)) <= cutoff) {
                rec_remove(&r, i);
                retired++;
            }
        }
        if (retired) {
            size_t len;
            char *enc = records_encode(&r, &len);
            valkeyAppendCommand(c, "MULTI");
            if (r.nrec)
                valkeyAppendCommand(c, "SET %s %b", k, enc, len);
            else
                valkeyAppendCommand(c, "DEL %s", k);
            if (on) valkeyAppendCommand(c, any_active ? "SET %s 1" : "DEL %s", on);
            valkeyAppendCommand(c, "EXEC");
            for (int i = 0; i < (on ? 4 : 3); i++) {
                valkeyReply *x = NULL;
                if (valkeyGetReply(c, (void **)&x) != VALKEY_OK) break;
                freeReplyObject(x);
            }
            free(enc);
            logmsg("retired %d inactive radio subscription(s) in %s", retired, k);
        }
        records_free(&r);
    }
    if (!retired) freeReplyObject(valkeyCommand(c, "UNWATCH"));
    freeReplyObject(w);
    freeReplyObject(g);
    free(on);
}

/* Retention of a stream that is not a mailbox (ctl:*). */
static void sweep_trim(valkeyContext *c, const char *k, void *arg) {
    valkeyReply *t = valkeyCommand(c, "XTRIM %s MINID %lld-0", k, *(long long *)arg);
    if (t) freeReplyObject(t);
}

static void sweep_memory(valkeyContext *c) {
    valkeyReply *r = valkeyCommand(c, "INFO memory");
    if (!r || r->type != VALKEY_REPLY_STRING) {
        if (r) freeReplyObject(r);
        return;
    }
    const char *u = strstr(r->str, "used_memory:"), *m = strstr(r->str, "maxmemory:");
    long long used = u ? atoll(u + 12) : 0, max = m ? atoll(m + 10) : 0;
    if (max > 0 && used * 100 >= max * opt_mem_alert_pct)
    {
        static long long last_mem_alert = 0;
        alert(&last_mem_alert, "used_memory %lld is %lld%% of maxmemory %lld", used, used * 100 / max, max);
    }
    freeReplyObject(r);
}

static void *sweep_main(void *arg) {
    (void)arg;
    valkeyContext *c = NULL;
    char *lock = key("router-lock", NULL), *outbox = key("outbox", NULL), *dead = key("dead", NULL), *wake = key("wake:*", NULL);
    char *down_pat = key("down:*", NULL), *sub_pat = key("sub:*", NULL), *mbox_pat = key("mbox:*", NULL);
    char *wake_outcome = key("wake-outcome:*", NULL);
    char *ctl_pat = key("ctl:*", NULL), *rsubs_pat = key("radio-subs:*", NULL), *rmine_pat = key("radio-mine:*", NULL);
    const int is_subs = 1, is_mine = 0;
    while (!stopping) {
        for (long waited = 0; waited < opt_sweep_ms && !stopping; waited += 100) sleep_ms(100);
        if (stopping) break;
        if (!c && !(c = connect_retry(&local_ep, "local (sweep)"))) break;
        /* Only the router that holds the lock sweeps. */
        valkeyReply *g = valkeyCommand(c, "GET %s", lock);
        if (!g) {
            valkeyFree(c);
            c = NULL;
            continue;
        }
        int mine = g->type == VALKEY_REPLY_STRING && !strcmp(g->str, lock_token);
        freeReplyObject(g);
        if (!mine) continue;
        int ok = 1, woken = 0;
        sweep_link(c, outbox, NULL);
        ok &= scan_keys(c, down_pat, sweep_link, NULL);
        ok &= scan_keys(c, sub_pat, sweep_sub, &woken);
        long long cutoff = now_ms() - opt_retention;
        ok &= scan_keys(c, mbox_pat, sweep_mbox, &cutoff);
        valkeyReply *t1 = valkeyCommand(c, "XTRIM %s MINID %lld-0", dead, cutoff);
        ok &= scan_keys(c, wake, sweep_trim, &cutoff);
        ok &= scan_keys(c, wake_outcome, sweep_trim, &cutoff);
        if (t1) freeReplyObject(t1);
        ok &= scan_keys(c, ctl_pat, sweep_trim, &cutoff);
        ok &= scan_keys(c, rsubs_pat, sweep_radio_records, (void *)&is_subs);
        ok &= scan_keys(c, rmine_pat, sweep_radio_records, (void *)&is_mine);
        sweep_memory(c);
        if (woken) logmsg("sweep woke %d unleased mailbox(es)", woken);
        if (!ok || c->err) {
            valkeyFree(c);
            c = NULL;
        }
    }
    if (c) valkeyFree(c);
    free(lock);
    free(outbox);
    free(dead);
    free(wake);
    free(down_pat);
    free(sub_pat);
    free(mbox_pat);
    free(ctl_pat);
    free(wake_outcome);
    free(rsubs_pat);
    free(rmine_pat);
    return NULL;
}

/* Every user named by --claim-user / --waker-user exists: they are the
 * operator's, from the server's aclfile (not in the AOF). 0 names the first
 * that is missing. */
static int operator_users_present(valkeyContext *c) {
    for (int i = 0; i < nrequired_users; i++) {
        valkeyReply *r = valkeyCommand(c, "ACL GETUSER %s", required_users[i]);
        int present = r && r->type != VALKEY_REPLY_NIL && r->type != VALKEY_REPLY_ERROR;
        if (!present)
            logmsg("the ACL user %s is missing (%s): provision it in the server's aclfile, ACL is not in the AOF; "
                   "refusing to start",
                   required_users[i], r && r->type == VALKEY_REPLY_ERROR ? r->str : "no such user");
        if (r) freeReplyObject(r);
        if (!present) return 0;
    }
    return 1;
}

/* The node's identity, node-id: made once (SET NX) and kept by the AOF. */
static int node_identity(valkeyContext *c) {
    char *k = key("node-id", NULL), fresh[33];
    random_hex(fresh, 16);
    valkeyReply *s = valkeyCommand(c, "SET %s %s NX", k, fresh), *g = s ? valkeyCommand(c, "GET %s", k) : NULL;
    free(k);
    int ok = g && g->type == VALKEY_REPLY_STRING && is_hex(g->str, 16);
    if (ok)
        snprintf(node_id, sizeof(node_id), "%s", g->str);
    else
        logmsg("node-id is not 32 lowercase hex digits (%s): refusing to start", g && g->str ? g->str : "unreadable");
    if (s) freeReplyObject(s);
    if (g) freeReplyObject(g);
    return ok;
}

/* Every bound key must be 32 bytes of lowercase hex and not of small order:
 * a weak or malformed key in the store (bound before these checks, or
 * written by hand) stops the router, naming it. */
static int agent_keys_valid(valkeyContext *c) {
    char *pat = key("agent-key:*", NULL), cursor[32] = "0";
    int ok = 1;
    do {
        valkeyReply *r = valkeyCommand(c, "SCAN %s MATCH %s COUNT 1000", cursor, pat);
        if (!r || r->type != VALKEY_REPLY_ARRAY || r->elements != 2) {
            logmsg("checking agent keys: %s", r && r->str ? r->str : "no reply");
            if (r) freeReplyObject(r);
            ok = 0;
            break;
        }
        snprintf(cursor, sizeof(cursor), "%s", r->element[0]->str);
        for (size_t i = 0; i < r->element[1]->elements; i++) {
            const char *k = r->element[1]->element[i]->str;
            valkeyReply *g = valkeyCommand(c, "GET %s", k);
            uint8_t pk[32];
            if (!g || g->type != VALKEY_REPLY_STRING || !hex_decode(g->str, pk, 32) || !ed25519_key_usable(pk)) {
                logmsg("%s is not a valid Ed25519 public key (%s): refusing to start", k,
                       g && g->type == VALKEY_REPLY_STRING ? g->str : "not a string");
                ok = 0;
            }
            if (g) freeReplyObject(g);
        }
        freeReplyObject(r);
    } while (ok && strcmp(cursor, "0"));
    free(pat);
    return ok;
}

/* Removes the user of every agent whose lease is gone (expired): ACL
 * DELUSER, which closes the user's connections (a reset would leave them
 * authenticated). */
static void sweep_agent_users(valkeyContext *c) {
    valkeyReply *u = valkeyCommand(c, "ACL USERS");
    if (!u || u->type != VALKEY_REPLY_ARRAY) {
        if (u) freeReplyObject(u);
        return;
    }
    for (size_t i = 0; i < u->elements; i++) {
        char *addr = agent_user_address(u->element[i]->str);
        if (!addr) continue;
        char *lease = key("lease:", addr), *rq = key("req:", addr);
        valkeyReply *w = valkeyCommand(c, "WATCH %s", lease), *x = w ? valkeyCommand(c, "EXISTS %s", lease) : NULL;
        int gone = x && x->type == VALKEY_REPLY_INTEGER && x->integer == 0;
        if (w) freeReplyObject(w);
        if (x) freeReplyObject(x);
        if (gone) {
            valkeyAppendCommand(c, "MULTI");
            valkeyAppendCommand(c, "ACL DELUSER %s", u->element[i]->str);
            valkeyAppendCommand(c, "DEL %s", rq);
            valkeyAppendCommand(c, "EXEC");
            for (int k = 0; k < 4; k++) {
                valkeyReply *y = NULL;
                if (valkeyGetReply(c, (void **)&y) != VALKEY_OK) break;
                freeReplyObject(y);
            }
            logmsg("removed the user of %s: its lease has expired", addr);
        } else {
            freeReplyObject(valkeyCommand(c, "UNWATCH"));
        }
        free(lease);
        free(rq);
        free(addr);
    }
    freeReplyObject(u);
}

static void on_signal(int sig) {
    (void)sig;
    stopping = 1;
}
static void usage(void) {
    fprintf(stderr,
            "usage: valkey-router --id NAME [--socket PATH | --host H --port P] [--user U] [--pass-file F]\n"
            "         [--upstream-host H --upstream-port P | --upstream-socket PATH]\n"
            "         [--upstream-user U] [--upstream-pass-file F]\n"
            "         [--prefix P] [--max-hops N] [--dedup-ttl MS] [--block MS] [--lock-ttl MS]\n"
            "         [--link-max-len N] [--sweep-interval MS] [--retention MS] [--expire-margin MS]\n"
            "         [--alert-age MS] [--mem-alert-pct N] [--radio-tombstone MS] [--reservation-ttl MS]\n"
            "         [--claim-user USER] [--waker-user USER ...]\n"
            "NAME is the server's locator (root, root/site, ...). Without an upstream the server is a\n"
            "root: messages for addresses outside its subtree are dead-lettered and bounced.\n");
    exit(2);
}

int main(int argc, char **argv) {
    for (int i = 1; i < argc; i++) {
        const char *a = argv[i];
        if (i + 1 >= argc) usage();
        const char *v = argv[++i];
        if (!strcmp(a, "--id")) opt_id = v;
        else if (!strcmp(a, "--host")) local_ep.host = v;
        else if (!strcmp(a, "--port")) local_ep.port = atoi(v);
        else if (!strcmp(a, "--socket")) local_ep.sock = v;
        else if (!strcmp(a, "--user")) local_ep.user = v;
        else if (!strcmp(a, "--pass-file")) local_ep.pass = read_pass_file(v);
        else if (!strcmp(a, "--upstream-host")) up_ep.host = v;
        else if (!strcmp(a, "--upstream-port")) up_ep.port = atoi(v);
        else if (!strcmp(a, "--upstream-socket")) up_ep.sock = v;
        else if (!strcmp(a, "--upstream-user")) up_ep.user = v;
        else if (!strcmp(a, "--upstream-pass-file")) up_ep.pass = read_pass_file(v);
        else if (!strcmp(a, "--prefix")) P = v;
        else if (!strcmp(a, "--max-hops")) opt_max_hops = atoi(v);
        else if (!strcmp(a, "--dedup-ttl")) opt_dedup_ttl = atoll(v);
        else if (!strcmp(a, "--block")) opt_block_ms = atoi(v);
        else if (!strcmp(a, "--lock-ttl")) opt_lock_ttl = atoll(v);
        else if (!strcmp(a, "--link-max-len")) opt_link_max = atoll(v);
        else if (!strcmp(a, "--sweep-interval")) opt_sweep_ms = atoll(v);
        else if (!strcmp(a, "--retention")) opt_retention = atoll(v);
        else if (!strcmp(a, "--expire-margin")) opt_expire_margin = atoll(v);
        else if (!strcmp(a, "--alert-age")) opt_alert_age = atoll(v);
        else if (!strcmp(a, "--mem-alert-pct")) opt_mem_alert_pct = atoi(v);
        else if (!strcmp(a, "--radio-tombstone")) opt_radio_tombstone = atoll(v);
        else if (!strcmp(a, "--reservation-ttl")) opt_reservation_ttl = atoll(v);
        else if ((!strcmp(a, "--claim-user") || !strcmp(a, "--waker-user")) && nrequired_users < MAX_REQUIRED_USERS)
            required_users[nrequired_users++] = v;
        else usage();
    }
    if (!opt_id || !locator_valid(opt_id)) usage();
    signal(SIGTERM, on_signal);
    signal(SIGINT, on_signal);
    signal(SIGPIPE, SIG_IGN);

    char host[64] = "?";
    gethostname(host, sizeof(host) - 1);
    snprintf(lock_token, sizeof(lock_token), "%s:%ld:%s", host, (long)getpid(), opt_id);
    valkeyContext *lc = connect_retry(&local_ep, "local (lock)");
    if (!lc) return 1;
    char *lock = key("router-lock", NULL);
    for (int waited = 0;; waited++) {
        valkeyReply *r = valkeyCommand(lc, "SET %s %s NX PX %lld", lock, lock_token, opt_lock_ttl);
        if (!r) {
            logmsg("local: %s", lc->errstr);
            return 1;
        }
        int got = r->type == VALKEY_REPLY_STATUS;
        if (r->type == VALKEY_REPLY_ERROR) logmsg("taking router-lock: %s", r->str); /* e.g. LOADING */
        else if (!got && waited == 0) logmsg("another router holds router-lock; waiting");
        freeReplyObject(r);
        if (got) break;
        if (stopping) {
            free(lock);
            valkeyFree(lc);
            return 0;
        }
        sleep_ms(500);
    }
    free(lock);
    if (!node_identity(lc) || !agent_keys_valid(lc) || !operator_users_present(lc)) {
        char *lk = key("router-lock", NULL);
        freeReplyObject(valkeyCommand(lc, "DELIFEQ %s %s", lk, lock_token));
        free(lk);
        valkeyFree(lc);
        return 2;
    }
    logmsg("started (%s), node id %s", up_ep.host || up_ep.sock ? "with upstream" : "root", node_id);

    pthread_t tl, ti, tq, tu, td, ts;
    pthread_create(&tl, NULL, lock_main, lc);
    pthread_create(&ts, NULL, sweep_main, NULL);
    pthread_create(&ti, NULL, inbox_main, NULL);
    pthread_create(&tq, NULL, lease_main, NULL);
    link_t up = {"uplink", &local_ep, &up_ep, key("outbox", NULL)};
    link_t down = {"downlink", &up_ep, &local_ep, key("down:", opt_id)};
    if (has_upstream()) {
        pthread_create(&tu, NULL, link_main, &up);
        pthread_create(&td, NULL, link_main, &down);
    }
    pthread_join(ti, NULL);
    pthread_join(tq, NULL);
    if (has_upstream()) {
        pthread_join(tu, NULL);
        pthread_join(td, NULL);
    }
    pthread_join(ts, NULL);
    pthread_join(tl, NULL);
    free(up.src_stream);
    free(down.src_stream);
    valkeyContext *rc = connect_ep(&local_ep, "local (unlock)");
    if (rc) {
        char *lk = key("router-lock", NULL);
        valkeyReply *r = valkeyCommand(rc, "DELIFEQ %s %s", lk, lock_token);
        if (r) freeReplyObject(r);
        free(lk);
        valkeyFree(rc);
    }
    logmsg("stopped");
    return 0;
}
