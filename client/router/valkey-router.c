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
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include <valkey/valkey.h>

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
static char lock_token[128];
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

static char *key(const char *a, const char *b) {
    size_t n = strlen(P) + strlen(a) + (b ? strlen(b) : 0) + 1;
    char *k = xcheck(malloc(n));
    snprintf(k, n, "%s%s%s", P, a, b ? b : "");
    return k;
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
 * segments separated by '/', and no ',' (it separates the router ids in
 * path). A NUL byte is ruled out by the callers (entry_text, C strings). */
static int locator_valid(const char *s) {
    size_t n = strlen(s);
    return n > 0 && !strchr(s, ',') && s[0] != '/' && s[n - 1] != '/' && !strstr(s, "//");
}

/* Copy the entries of an XREADGROUP reply for one stream; returns count. */
static int parse_entries(valkeyReply *r, entry_t **out) {
    *out = NULL;
    if (!r || r->type != VALKEY_REPLY_ARRAY || r->elements == 0) return 0;
    valkeyReply *entries = r->element[0]->element[1];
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
static int queue_bounce(valkeyContext *c, const entry_t *e, const char *reason) {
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

    char *inbox = key("inbox", NULL), *dead = key("dead", NULL), *outbox = key("outbox", NULL);
    char *lock = key("router-lock", NULL), *wake = key("wake", NULL);
    char *sub = key("sub:", to ? to : ""), *lease = key("lease:", to ? to : ""), *mbox = key("mbox:", to ? to : "");
    char *childk = key("child:", child ? child : ""), *down = key("down:", child ? child : "");
    const char *link = cls == R_UP ? outbox : cls == R_DOWN ? down : mbox;
    int rc = -1;
    /* Fencing: router-lock is watched and must still hold our token at EXEC,
     * so a router whose lease lapsed (stalled, then replaced) cannot route an
     * entry its successor routes too. Our own renewals abort the EXEC now and
     * then; the entry is simply retried. */
    valkeyAppendCommand(c, "WATCH %s %s %s %s", sub, lease, lock, childk);
    valkeyAppendCommand(c, "EXISTS %s", sub);
    valkeyAppendCommand(c, "EXISTS %s", lease);
    valkeyAppendCommand(c, "GET %s", lock);
    valkeyAppendCommand(c, "EXISTS %s", childk);
    valkeyAppendCommand(c, "TYPE %s", link);
    valkeyAppendCommand(c, "TYPE %s", dead);
    valkeyAppendCommand(c, "XLEN %s", link);
    enum { NQ = 8 };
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
    if (!sane) logmsg("unexpected EXISTS reply while routing %s", e->id);
    for (int j = 0; j < NQ; j++) freeReplyObject(q[j]);
    if (!sane || fenced || unlocked || !dead_ok) {
        freeReplyObject(valkeyCommand(c, "UNWATCH"));
        if (!dead_ok) logmsg("%s is not a stream: cannot route %s, keeping it pending", dead, e->id);
        if (!sane || !dead_ok) sleep_ms(1000);
        if (unlocked) sleep_ms(100);
        rc = fenced ? -2 : 0;
        goto out;
    }
    if (!reason && cls == R_LOCAL && !local) reason = "unknown";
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
        build_xadd(&xa, target, e, NULL, 0);
    } else {
        /* Into a link stream: record this router in the path. */
        size_t plen = (path ? strlen(path) : 0) + strlen(opt_id) + 2;
        newpath = xcheck(malloc(plen));
        snprintf(newpath, plen, "%s%s%s", path && *path ? path : "", path && *path ? "," : "", opt_id);
        snprintf(hopsbuf, sizeof(hopsbuf), "%d", (hops ? atoi(hops) : 0) + 1);
        const char *extra[] = {"path", newpath, "hops", hopsbuf};
        build_xadd(&xa, target, e, extra, 4);
    }
    int queued = 0;
    valkeyAppendCommand(c, "MULTI");
    valkeyAppendCommandArgv(c, xa.argc, xa.argv, xa.len);
    queued++;
    int with_wake = !reason && cls == R_LOCAL && !leased;
    if (with_wake) {
        valkeyAppendCommand(c, "XADD %s * addr %s", wake, to);
        queued++;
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
            if (with_wake && x->type == VALKEY_REPLY_ARRAY && x->elements > 1 && x->element[1]->type == VALKEY_REPLY_ERROR)
                logmsg("wake entry for %s failed: %s", to, x->element[1]->str);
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
    free(wake);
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

static long long now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/* Milliseconds part of a stream entry id. */
static long long id_ms(const char *id) {
    return atoll(id);
}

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
    char *lease = key("lease:", addr), *mbox = key("mbox:", addr), *wake = key("wake", NULL);
    valkeyReply *l = valkeyCommand(c, "EXISTS %s", lease);
    int leased = l && l->type == VALKEY_REPLY_INTEGER && l->integer == 1;
    if (l) freeReplyObject(l);
    if (!leased && mailbox_needs_reader(c, mbox)) {
        valkeyReply *x = valkeyCommand(c, "XADD %s * addr %s reason sweep", wake, addr);
        if (x) freeReplyObject(x);
        (*woken)++;
    }
    free(lease);
    free(mbox);
    free(wake);
}

/* Retention: mailboxes keep --retention of history (MINID trim); a mailbox
 * whose address is no longer registered (sub: expired, see the design) is
 * deleted once retention has emptied it. */
static void sweep_mbox(valkeyContext *c, const char *mbox, void *arg) {
    long long cutoff = *(long long *)arg;
    const char *addr = mbox + strlen(P) + 5;
    char *sub = key("sub:", addr);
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
    char *lock = key("router-lock", NULL), *outbox = key("outbox", NULL), *dead = key("dead", NULL), *wake = key("wake", NULL);
    char *down_pat = key("down:*", NULL), *sub_pat = key("sub:*", NULL), *mbox_pat = key("mbox:*", NULL);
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
        valkeyReply *t2 = valkeyCommand(c, "XTRIM %s MINID %lld-0", wake, cutoff);
        if (t1) freeReplyObject(t1);
        if (t2) freeReplyObject(t2);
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
    return NULL;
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
            "         [--alert-age MS] [--mem-alert-pct N]\n"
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
    logmsg("started (%s)", up_ep.host || up_ep.sock ? "with upstream" : "root");

    pthread_t tl, ti, tu, td, ts;
    pthread_create(&tl, NULL, lock_main, lc);
    pthread_create(&ts, NULL, sweep_main, NULL);
    pthread_create(&ti, NULL, inbox_main, NULL);
    link_t up = {"uplink", &local_ep, &up_ep, key("outbox", NULL)};
    link_t down = {"downlink", &up_ep, &local_ep, key("down:", opt_id)};
    if (has_upstream()) {
        pthread_create(&tu, NULL, link_main, &up);
        pthread_create(&td, NULL, link_main, &down);
    }
    pthread_join(ti, NULL);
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
