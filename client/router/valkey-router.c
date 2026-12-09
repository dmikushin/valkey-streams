/* valkey-router: the routing process of one mailbox server.
 *
 * Design: design-docs/hierarchical-routing.md. Two loops, each in its own
 * thread with its own connections:
 *   uplink: outbox (local server) -> inbox (upstream), then XACK+XDEL locally
 *   inbox:  inbox (local server)  -> mbox:<to> | outbox | dead, in one MULTI
 * A lease on router-lock keeps the router single per server.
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
static long long opt_dedup_ttl = 7LL * 24 * 3600 * 1000;
static int opt_max_hops = 16;
static int opt_block_ms = 1000;
static long long opt_lock_ttl = 10000;
static char lock_token[128];
static volatile sig_atomic_t stopping = 0;

static void logmsg(const char *fmt, ...) {
    char ts[32];
    time_t t = time(NULL);
    strftime(ts, sizeof(ts), "%Y-%m-%d %H:%M:%S", gmtime(&t));
    va_list ap;
    va_start(ap, fmt);
    fprintf(stderr, "%s router[%s] ", ts, opt_id);
    vfprintf(stderr, fmt, ap);
    fputc('\n', stderr);
    va_end(ap);
}

static char *key(const char *a, const char *b) {
    size_t n = strlen(P) + strlen(a) + (b ? strlen(b) : 0) + 1;
    char *k = malloc(n);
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
    char buf[512];
    if (!fgets(buf, sizeof(buf), f)) buf[0] = '\0';
    fclose(f);
    buf[strcspn(buf, "\r\n")] = '\0';
    return strdup(buf);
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
} entry_t;

static void entry_free(entry_t *e) {
    for (int i = 0; i < e->nf; i++) free(e->f[i]);
    free(e->f);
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

/* Copy the entries of an XREADGROUP reply for one stream; returns count. */
static int parse_entries(valkeyReply *r, entry_t **out) {
    *out = NULL;
    if (!r || r->type != VALKEY_REPLY_ARRAY || r->elements == 0) return 0;
    valkeyReply *entries = r->element[0]->element[1];
    int n = 0;
    *out = calloc(entries->elements ? entries->elements : 1, sizeof(entry_t));
    for (size_t i = 0; i < entries->elements; i++) {
        valkeyReply *en = entries->element[i];
        entry_t *e = &(*out)[n++];
        e->id = strdup(en->element[0]->str);
        valkeyReply *kv = en->element[1];
        if (kv->type != VALKEY_REPLY_ARRAY) { /* deleted while pending: only needs its XACK */
            e->nf = -1;
            continue;
        }
        e->nf = (int)kv->elements;
        e->f = calloc(e->nf ? e->nf : 1, sizeof(char *));
        for (int j = 0; j < e->nf; j++) e->f[j] = strdup(kv->element[j]->str);
    }
    return n;
}

/* Build "XADD <stream> * f v ... [extra pairs]" with field overrides. */
typedef struct {
    int argc, cap;
    const char **argv;
    size_t *len;
} argv_t;

static void av_push(argv_t *a, const char *s) {
    if (a->argc == a->cap) {
        a->cap = a->cap ? a->cap * 2 : 16;
        a->argv = realloc(a->argv, a->cap * sizeof(char *));
        a->len = realloc(a->len, a->cap * sizeof(size_t));
    }
    a->argv[a->argc] = s;
    a->len[a->argc++] = strlen(s);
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
        av_push(a, e->f[i]);
        av_push(a, e->f[i + 1]);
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

/* Move an entry of `stream` to the dead-letter stream with a reason; 0 on I/O error. */
static int dead_letter(valkeyContext *c, const char *stream, const entry_t *e, const char *reason) {
    char *dead = key("dead", NULL);
    const char *extra[] = {"reason", reason, "at", opt_id};
    argv_t xa = {0};
    build_xadd(&xa, dead, e, extra, 4);
    valkeyAppendCommand(c, "MULTI");
    valkeyAppendCommandArgv(c, xa.argc, xa.argv, xa.len);
    valkeyAppendCommand(c, "XACK %s router %s", stream, e->id);
    valkeyAppendCommand(c, "XDEL %s %s", stream, e->id);
    valkeyAppendCommand(c, "EXEC");
    av_free(&xa);
    free(dead);
    int ok = 1;
    for (int k = 0; k < 5 && ok; k++) {
        valkeyReply *x = NULL;
        if (valkeyGetReply(c, (void **)&x) != VALKEY_OK) ok = 0;
        if (x) freeReplyObject(x);
    }
    if (ok) logmsg("dead-lettered %s (mid %s): %s", e->id, entry_get(e, "mid") ? entry_get(e, "mid") : "-", reason);
    return ok;
}

/* ---- uplink: outbox -> upstream inbox ---- */

/* Returns 1 accepted (or duplicate), 0 retry later, -1 connection lost. */
static int send_upstream(valkeyContext *up, const entry_t *e) {
    const char *mid = entry_get(e, "mid");
    /* fwd:<mid>, not dedup:<mid>: the upstream's own clients' idempotency keys
     * are a separate namespace, so a message coming back around a loop is
     * accepted into the inbox and dead-lettered there, not dropped as a
     * duplicate of what a client sent. */
    char *dedup = key("fwd:", mid), *inbox = key("inbox", NULL);
    const char *path = entry_get(e, "path");
    const char *hops_s = entry_get(e, "hops");
    char hops[16], ttl[32];
    size_t plen = (path ? strlen(path) : 0) + strlen(opt_id) + 2;
    char *newpath = malloc(plen);
    snprintf(newpath, plen, "%s%s%s", path && *path ? path : "", path && *path ? "," : "", opt_id);
    snprintf(hops, sizeof(hops), "%d", (hops_s ? atoi(hops_s) : 0) + 1);
    snprintf(ttl, sizeof(ttl), "%lld", opt_dedup_ttl);
    int rc = -1;
    for (;;) {
        valkeyAppendCommand(up, "WATCH %s", dedup);
        valkeyAppendCommand(up, "GET %s", dedup);
        valkeyReply *w = NULL, *g = NULL;
        if (valkeyGetReply(up, (void **)&w) != VALKEY_OK || valkeyGetReply(up, (void **)&g) != VALKEY_OK) break;
        int dup = g->type == VALKEY_REPLY_STRING;
        int werr = w->type == VALKEY_REPLY_ERROR || g->type == VALKEY_REPLY_ERROR;
        if (werr) logmsg("upstream refused WATCH/GET for %s: %s", mid, w->type == VALKEY_REPLY_ERROR ? w->str : g->str);
        freeReplyObject(w);
        freeReplyObject(g);
        if (werr) {
            freeReplyObject(valkeyCommand(up, "UNWATCH"));
            rc = 0;
            break;
        }
        if (dup) {
            valkeyReply *u = valkeyCommand(up, "UNWATCH");
            if (!u) break;
            freeReplyObject(u);
            rc = 1;
            break;
        }
        const char *extra[] = {"path", newpath, "hops", hops};
        argv_t xa = {0};
        build_xadd(&xa, inbox, e, extra, 4);
        valkeyAppendCommand(up, "MULTI");
        valkeyAppendCommand(up, "SET %s 1 NX PX %s", dedup, ttl);
        valkeyAppendCommandArgv(up, xa.argc, xa.argv, xa.len);
        valkeyAppendCommand(up, "EXEC");
        av_free(&xa);
        valkeyReply *r[4] = {0};
        int io = 0;
        for (int i = 0; i < 4; i++)
            if (valkeyGetReply(up, (void **)&r[i]) != VALKEY_OK) io = 1;
        if (io) {
            for (int i = 0; i < 4; i++)
                if (r[i]) freeReplyObject(r[i]);
            break;
        }
        int aborted = r[3]->type == VALKEY_REPLY_NIL;
        int err = r[3]->type == VALKEY_REPLY_ERROR;
        if (err) logmsg("upstream refused %s: %s", mid, r[3]->str);
        for (int i = 0; i < 4; i++) freeReplyObject(r[i]);
        if (aborted) continue; /* someone touched fwd:<mid>: re-check */
        rc = err ? 0 : 1;
        break;
    }
    free(newpath);
    free(dedup);
    free(inbox);
    return rc;
}

static void *uplink_main(void *arg) {
    (void)arg;
    char *outbox = key("outbox", NULL);
    valkeyContext *lc = NULL, *up = NULL;
    const char *from_id = "0"; /* first our own pending entries, then new ones */
    long backoff = 100;
    while (!stopping) {
        if (!lc) {
            lc = connect_retry(&local_ep, "local");
            if (!lc) break;
            ensure_group(lc, outbox);
            from_id = "0";
        }
        if (!up) {
            up = connect_retry(&up_ep, "upstream");
            if (!up) break;
            logmsg("connected to upstream");
            backoff = 100;
        }
        valkeyReply *r = valkeyCommand(lc, "XREADGROUP GROUP router router COUNT 100 BLOCK %d STREAMS %s %s",
                                       opt_block_ms, outbox, from_id);
        if (!r) {
            logmsg("local: %s", lc->errstr);
            valkeyFree(lc);
            lc = NULL;
            continue;
        }
        if (r->type == VALKEY_REPLY_ERROR) { /* e.g. NOGROUP after FLUSHALL */
            logmsg("XREADGROUP outbox: %s", r->str);
            freeReplyObject(r);
            sleep_ms(1000);
            ensure_group(lc, outbox);
            from_id = "0";
            continue;
        }
        entry_t *es;
        int n = parse_entries(r, &es);
        if (r->type == VALKEY_REPLY_ARRAY && n == 0 && !strcmp(from_id, "0")) from_id = ">";
        freeReplyObject(r);
        for (int i = 0; i < n && !stopping; i++) {
            if (es[i].nf < 0 || !entry_get(&es[i], "mid") || !entry_get(&es[i], "to")) {
                /* deleted while pending, or not a message: nothing to forward */
                if (es[i].nf >= 0 && !dead_letter(lc, outbox, &es[i], "malformed")) {
                    valkeyFree(lc);
                    lc = NULL;
                    break;
                }
                if (es[i].nf < 0 && !ack_del(lc, outbox, es[i].id)) {
                    valkeyFree(lc);
                    lc = NULL;
                    break;
                }
                continue;
            }
            int rc = send_upstream(up, &es[i]);
            if (rc == -1) {
                logmsg("upstream: %s; retrying", up->errstr);
                valkeyFree(up);
                up = NULL;
                from_id = "0";
                break;
            }
            if (rc == 0) { /* refused (e.g. OOM upstream): keep pending, retry from PEL */
                from_id = "0";
                sleep_ms(backoff);
                if (backoff < 5000) backoff *= 2;
                break;
            }
            backoff = 100;
            if (!ack_del(lc, outbox, es[i].id)) { /* stays pending; the resend is a duplicate upstream */
                valkeyFree(lc);
                lc = NULL;
                break;
            }
        }
        for (int i = 0; i < n; i++) entry_free(&es[i]);
        free(es);
    }
    if (lc) valkeyFree(lc);
    if (up) valkeyFree(up);
    free(outbox);
    return NULL;
}

/* ---- inbox: route entries forwarded by downstream routers ---- */

/* Returns 1 routed, 0 aborted (retry), -1 connection lost. */
static int route_entry(valkeyContext *c, const entry_t *e) {
    char *inbox = key("inbox", NULL);
    const char *to = entry_get(e, "to");
    const char *path = entry_get(e, "path");
    const char *hops = entry_get(e, "hops");
    char *sub = key("sub:", to ? to : ""), *lease = key("lease:", to ? to : "");
    const char *reason = NULL;
    if (!to || !entry_get(e, "mid"))
        reason = "malformed";
    else if (path && path_contains(path, opt_id))
        reason = "loop";
    else if (hops && atoi(hops) > opt_max_hops)
        reason = "hops";
    int rc = -1;
    valkeyAppendCommand(c, "WATCH %s %s", sub, lease);
    valkeyAppendCommand(c, "EXISTS %s", sub);
    valkeyAppendCommand(c, "EXISTS %s", lease);
    valkeyReply *w = NULL, *s = NULL, *l = NULL;
    if (valkeyGetReply(c, (void **)&w) != VALKEY_OK || valkeyGetReply(c, (void **)&s) != VALKEY_OK ||
        valkeyGetReply(c, (void **)&l) != VALKEY_OK) {
        if (w) freeReplyObject(w);
        if (s) freeReplyObject(s);
        goto out;
    }
    int local = s->integer == 1, leased = l->integer == 1;
    freeReplyObject(w);
    freeReplyObject(s);
    freeReplyObject(l);
    if (!reason && !local && !up_ep.host && !up_ep.sock) reason = "noroute";

    char *target = reason ? key("dead", NULL) : local ? key("mbox:", to) : key("outbox", NULL);
    const char *extra[] = {"reason", reason, "at", opt_id};
    argv_t xa = {0};
    build_xadd(&xa, target, e, extra, reason ? 4 : 0);
    char *wake = key("wake", NULL);
    int queued = 0;
    valkeyAppendCommand(c, "MULTI");
    valkeyAppendCommandArgv(c, xa.argc, xa.argv, xa.len);
    queued++;
    if (!reason && local && !leased) {
        valkeyAppendCommand(c, "XADD %s * addr %s", wake, to);
        queued++;
    }
    valkeyAppendCommand(c, "XACK %s router %s", inbox, e->id);
    valkeyAppendCommand(c, "XDEL %s %s", inbox, e->id);
    valkeyAppendCommand(c, "EXEC");
    queued += 2;
    av_free(&xa);
    int io = 0, aborted = 0, failed = 0;
    for (int i = 0; i < queued + 2; i++) {
        valkeyReply *x = NULL;
        if (valkeyGetReply(c, (void **)&x) != VALKEY_OK) {
            io = 1;
            break;
        }
        if (i == queued + 1) {
            aborted = x->type == VALKEY_REPLY_NIL;
            failed = x->type == VALKEY_REPLY_ERROR; /* e.g. EXECABORT on OOM: retry later */
            if (failed) logmsg("routing %s failed: %s", e->id, x->str);
        }
        freeReplyObject(x);
    }
    free(target);
    free(wake);
    if (io) goto out;
    if (failed) sleep_ms(1000);
    if (reason && !aborted && !failed) logmsg("dead-lettered %s (mid %s): %s", e->id, entry_get(e, "mid") ? entry_get(e, "mid") : "-", reason);
    rc = aborted || failed ? 0 : 1;
out:
    free(sub);
    free(lease);
    free(inbox);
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
        if (r->type == VALKEY_REPLY_ARRAY && n == 0 && !strcmp(from_id, "0")) from_id = ">";
        freeReplyObject(r);
        for (int i = 0; i < n; i++) {
            int rc;
            if (es[i].nf < 0)
                rc = ack_del(c, inbox, es[i].id) ? 1 : -1;
            else
                while ((rc = route_entry(c, &es[i])) == 0 && !stopping) {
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
        sleep_ms(opt_lock_ttl / 3);
        valkeyReply *r = valkeyCommand(c, "SET %s %s PX %lld IFEQ %s", lock, lock_token, opt_lock_ttl, lock_token);
        if (!r) {
            valkeyFree(c);
            c = connect_retry(&local_ep, "local (lock)");
            if (!c) break;
            r = valkeyCommand(c, "SET %s %s PX %lld IFEQ %s", lock, lock_token, opt_lock_ttl, lock_token);
            if (!r) continue;
        }
        int lost = r->type != VALKEY_REPLY_STATUS;
        freeReplyObject(r);
        if (lost) {
            /* Expired while the server was unreachable (e.g. restarted): take it
             * back unless another router got it in the meantime. */
            r = valkeyCommand(c, "SET %s %s NX PX %lld", lock, lock_token, opt_lock_ttl);
            lost = !r || r->type != VALKEY_REPLY_STATUS;
            if (r) freeReplyObject(r);
        }
        if (lost) {
            logmsg("lost router-lock; exiting so that only one router runs");
            exit(3);
        }
    }
    free(lock);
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
            "Without an upstream the server is a root: messages for unknown addresses are dead-lettered.\n");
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
        else usage();
    }
    if (!opt_id || !*opt_id || strchr(opt_id, ',')) usage();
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
        freeReplyObject(r);
        if (got) break;
        if (waited == 0) logmsg("another router holds router-lock; waiting");
        if (stopping) return 0;
        sleep_ms(500);
    }
    free(lock);
    logmsg("started (%s)", up_ep.host || up_ep.sock ? "with upstream" : "root");

    pthread_t tl, ti, tu;
    pthread_create(&tl, NULL, lock_main, lc);
    pthread_create(&ti, NULL, inbox_main, NULL);
    int has_up = up_ep.host || up_ep.sock;
    if (has_up) pthread_create(&tu, NULL, uplink_main, NULL);
    pthread_join(ti, NULL);
    if (has_up) pthread_join(tu, NULL);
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
