/*
 * Copyright (c) 2009-2012, Redis Ltd.
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 *
 *   * Redistributions of source code must retain the above copyright notice,
 *     this list of conditions and the following disclaimer.
 *   * Redistributions in binary form must reproduce the above copyright
 *     notice, this list of conditions and the following disclaimer in the
 *     documentation and/or other materials provided with the distribution.
 *   * Neither the name of Redis nor the names of its contributors may be used
 *     to endorse or promote products derived from this software without
 *     specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
 * AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE
 * LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
 * CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
 * SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
 * INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
 * CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
 * ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
 * POSSIBILITY OF SUCH DAMAGE.
 */
/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "server.h"

/*-----------------------------------------------------------------------------
 * String Commands
 *----------------------------------------------------------------------------*/

/* Forward declaration */
static int getExpireMillisecondsOrReply(client *c, robj *expire, int flags, int unit, mstime_t *milliseconds);

static int getGenericCommand(client *c);

/* The setGenericCommand() function implements the SET operation.
 *
 * 'flags' changes the behavior of the command (NX, XX, IFEQ, IFNE or GET).
 *
 * 'expire' represents an expire to set in the form of an Object as passed
 * by the user. It is interpreted according to the specified 'unit'. */
static void setGenericCommand(client *c, int flags, robj *key, robj *val, robj *expire, int unit, robj *comparison) {
    mstime_t milliseconds = 0; /* initialized to avoid any harmness warning */
    int found = 0;
    int setkey_flags = 0;

    if (expire && getExpireMillisecondsOrReply(c, expire, flags, unit, &milliseconds) != C_OK) {
        return;
    }

    if (flags & ARGS_SET_GET) {
        if (getGenericCommand(c) == C_ERR) return;
    }

    robj *existing_value = lookupKeyWrite(c->db, key);
    found = existing_value != NULL;

    /* Handle the IFEQ or IFNE conditional check */
    if (flags & ARGS_SET_IFEQ && found) {
        if (!(flags & ARGS_SET_GET) && checkType(c, existing_value, OBJ_STRING)) {
            return;
        }

        if (compareStringObjects(existing_value, comparison) != 0) {
            if (!(flags & ARGS_SET_GET)) {
                addReply(c, shared.null[c->resp]);
            }
            return;
        }
    } else if (flags & ARGS_SET_IFEQ && !found) {
        if (!(flags & ARGS_SET_GET)) {
            addReply(c, shared.null[c->resp]);
        }
        return;
    } else if (flags & ARGS_SET_IFNE && found) {
        if (!(flags & ARGS_SET_GET) && checkType(c, existing_value, OBJ_STRING)) {
            return;
        }

        if (compareStringObjects(existing_value, comparison) == 0) {
            if (!(flags & ARGS_SET_GET)) {
                addReply(c, shared.null[c->resp]);
            }
            return;
        }
    }

    if ((flags & ARGS_SET_NX && found) || (flags & ARGS_SET_XX && !found)) {
        if (!(flags & ARGS_SET_GET)) {
            addReply(c, shared.null[c->resp]);
        }
        return;
    }

    /* If the `milliseconds` have expired, then we don't need to set it into the
     * database, and then wait for the active expire to delete it, it is wasteful.
     * If the key already exists, delete it. */
    if (expire && checkAlreadyExpired(milliseconds)) {
        if (found) deleteExpiredKeyFromOverwriteAndPropagate(c, key);
        if (!(flags & ARGS_SET_GET)) addReply(c, shared.ok);
        return;
    }

    /* When expire is not NULL, we avoid deleting the TTL so it can be updated later instead of being deleted and then
     * created again. */
    setkey_flags |= ((flags & ARGS_KEEPTTL) || expire) ? SETKEY_KEEPTTL : 0;
    setkey_flags |= found ? SETKEY_ALREADY_EXIST : SETKEY_DOESNT_EXIST;

    setKey(c->db, key, &val, setkey_flags);
    if (expire) val = setExpire(c->db, key, milliseconds);

    /* By setting the reallocated value back into argv, we can avoid duplicating
     * a large string value when adding it to the db. */
    c->argv[2] = val;
    incrRefCount(val);

    server.dirty++;

    if (expire) {
        /* Propagate as SET Key Value PXAT millisecond-timestamp if there is
         * EX/PX/EXAT flag. */
        if (!(flags & ARGS_PXAT)) {
            robj *milliseconds_obj = createStringObjectFromLongLong(milliseconds);
            if (c->argc == 5) {
                /* If the command is in the form of "SET key value EX/PX/EXAT ttl",
                 * then we don't need to rewrite the entire command vector. */
                serverAssert(flags & (ARGS_EX | ARGS_PX | ARGS_EXAT));
                rewriteClientCommandArgument(c, 3, shared.pxat);
                rewriteClientCommandArgument(c, 4, milliseconds_obj);
            } else {
                rewriteClientCommandVector(c, 5, shared.set, key, val, shared.pxat, milliseconds_obj);
            }
            decrRefCount(milliseconds_obj);
        }
    }

    if (!(flags & ARGS_SET_GET)) {
        addReply(c, shared.ok);
    }

    /* Propagate without the GET argument (Isn't needed if we had expire since in that case we completely re-written the
     * command argv) */
    if ((flags & ARGS_SET_GET) && !expire) {
        int argc = 0;
        int j;
        robj **argv = zmalloc((c->argc - 1) * sizeof(robj *));
        for (j = 0; j < c->argc; j++) {
            char *a = objectGetVal(c->argv[j]);
            /* Skip GET which may be repeated multiple times. */
            if (j >= 3 && (a[0] == 'g' || a[0] == 'G') && (a[1] == 'e' || a[1] == 'E') &&
                (a[2] == 't' || a[2] == 'T') && a[3] == '\0')
                continue;
            argv[argc++] = c->argv[j];
            incrRefCount(c->argv[j]);
        }
        replaceClientCommandVector(c, argc, argv);
    }
}

/*
 * Extract the `expire` argument of a SET command as an absolute timestamp in milliseconds.
 *
 * "client" is the client that sent the `expire` argument.
 * "expire" is the `expire` argument to be extracted.
 * "flags" represents the behavior of the command (e.g. PX or EX).
 * "unit" is the original unit of the given `expire` argument (e.g. UNIT_SECONDS).
 * "milliseconds" is output argument.
 *
 * If return C_OK, "milliseconds" output argument will be set to the resulting absolute timestamp.
 * If return C_ERR, an error reply has been added to the given client.
 */
static int getExpireMillisecondsOrReply(client *c, robj *expire, int flags, int unit, mstime_t *milliseconds) {
    int ret = getLongLongFromObjectOrReply(c, expire, milliseconds, NULL);
    if (ret != C_OK) {
        return ret;
    }

    if (*milliseconds <= 0 || (unit == UNIT_SECONDS && *milliseconds > LLONG_MAX / 1000)) {
        /* Negative value provided or multiplication is gonna overflow. */
        addReplyErrorExpireTime(c);
        return C_ERR;
    }

    if (unit == UNIT_SECONDS) *milliseconds *= 1000;

    if ((flags & ARGS_PX) || (flags & ARGS_EX)) {
        /* Relative expire: check for overflow *before* adding the base time.
         * Signed overflow is undefined behavior in C, so we can't rely on the
         * wrapped result coming out negative. */
        mstime_t basetime = commandTimeSnapshot();
        if (*milliseconds > LLONG_MAX - basetime) {
            addReplyErrorExpireTime(c);
            return C_ERR;
        }
        *milliseconds += basetime;
    }

    return C_OK;
}

/* Parse the options of SET: NX/XX/IFEQ/IFNE/GET and EX/PX/EXAT/PXAT/KEEPTTL.
 *
 * Flags are updated upon parsing the arguments. Unit and expire are updated if there are any
 * EX/EXAT/PX/PXAT arguments. Unit is updated to millisecond if PX/PXAT is set.
 *
 * If there are any syntax violations C_ERR is returned and an error is replied, else C_OK. */
static int parseSetArgumentsOrReply(client *c, int *flags, int *unit, robj **expire, robj **compare_val) {
    for (int j = 3; j < c->argc; j++) {
        char *opt = objectGetVal(c->argv[j]);
        robj *next = (j == c->argc - 1) ? NULL : c->argv[j + 1];

        /* clang-format off */
        if ((opt[0] == 'n' || opt[0] == 'N') &&
            (opt[1] == 'x' || opt[1] == 'X') && opt[2] == '\0' &&
            !(*flags & (ARGS_SET_CONDITIONAL & ~ARGS_SET_NX))) /* Repeated NX allowed */
        {
            *flags |= ARGS_SET_NX;
        } else if ((opt[0] == 'x' || opt[0] == 'X') &&
                   (opt[1] == 'x' || opt[1] == 'X') && opt[2] == '\0' &&
                   !(*flags & (ARGS_SET_CONDITIONAL & ~ARGS_SET_XX))) /* Repeated XX allowed */
        {
            *flags |= ARGS_SET_XX;
        } else if ((opt[0] == 'i' || opt[0] == 'I') &&
                   (opt[1] == 'f' || opt[1] == 'F') &&
                   (opt[2] == 'e' || opt[2] == 'E') &&
                   (opt[3] == 'q' || opt[3] == 'Q') && opt[4] == '\0' &&
                   next && !(*flags & ARGS_SET_CONDITIONAL))
        {
            *flags |= ARGS_SET_IFEQ;
            *compare_val = next;
            j++;
        } else if ((opt[0] == 'i' || opt[0] == 'I') &&
                   (opt[1] == 'f' || opt[1] == 'F') &&
                   (opt[2] == 'n' || opt[2] == 'N') &&
                   (opt[3] == 'e' || opt[3] == 'E') && opt[4] == '\0' &&
                   next && !(*flags & ARGS_SET_CONDITIONAL))
        {
            *flags |= ARGS_SET_IFNE;
            *compare_val = next;
            j++;
        } else if ((opt[0] == 'g' || opt[0] == 'G') &&
                   (opt[1] == 'e' || opt[1] == 'E') &&
                   (opt[2] == 't' || opt[2] == 'T') && opt[3] == '\0')
        {
            *flags |= ARGS_SET_GET;
        } else if (!strcasecmp(opt, "KEEPTTL") &&
                   !(*flags & ARGS_EX) && !(*flags & ARGS_EXAT) &&
                   !(*flags & ARGS_PX) && !(*flags & ARGS_PXAT))
        {
            *flags |= ARGS_KEEPTTL;
        } else if ((opt[0] == 'e' || opt[0] == 'E') &&
                   (opt[1] == 'x' || opt[1] == 'X') && opt[2] == '\0' &&
                   !(*flags & ARGS_KEEPTTL) &&
                   !(*flags & ARGS_EXAT) && !(*flags & ARGS_PX) &&
                   !(*flags & ARGS_PXAT) && next)
        {
            *flags |= ARGS_EX;
            *expire = next;
            j++;
        } else if ((opt[0] == 'p' || opt[0] == 'P') &&
                   (opt[1] == 'x' || opt[1] == 'X') && opt[2] == '\0' &&
                   !(*flags & ARGS_KEEPTTL) &&
                   !(*flags & ARGS_EX) && !(*flags & ARGS_EXAT) &&
                   !(*flags & ARGS_PXAT) && next)
        {
            *flags |= ARGS_PX;
            *unit = UNIT_MILLISECONDS;
            *expire = next;
            j++;
        } else if ((opt[0] == 'e' || opt[0] == 'E') &&
                   (opt[1] == 'x' || opt[1] == 'X') &&
                   (opt[2] == 'a' || opt[2] == 'A') &&
                   (opt[3] == 't' || opt[3] == 'T') && opt[4] == '\0' &&
                   !(*flags & ARGS_KEEPTTL) &&
                   !(*flags & ARGS_EX) && !(*flags & ARGS_PX) &&
                   !(*flags & ARGS_PXAT) && next)
        {
            *flags |= ARGS_EXAT;
            *expire = next;
            j++;
        } else if ((opt[0] == 'p' || opt[0] == 'P') &&
                   (opt[1] == 'x' || opt[1] == 'X') &&
                   (opt[2] == 'a' || opt[2] == 'A') &&
                   (opt[3] == 't' || opt[3] == 'T') && opt[4] == '\0' &&
                   !(*flags & ARGS_KEEPTTL) &&
                   !(*flags & ARGS_EX) && !(*flags & ARGS_EXAT) &&
                   !(*flags & ARGS_PX) && next)
        {
            *flags |= ARGS_PXAT;
            *unit = UNIT_MILLISECONDS;
            *expire = next;
            j++;
        } else {
            addReplyErrorObject(c, shared.syntaxerr);
            return C_ERR;
        }
        /* clang-format on */
    }
    return C_OK;
}

/* SET key value [NX | XX | IFEQ comparison-value | IFNE comparison-value] [GET]
 *     [EX seconds | PX milliseconds |
 *      EXAT seconds-timestamp | PXAT milliseconds-timestamp | KEEPTTL] */
void setCommand(client *c) {
    robj *expire = NULL;
    robj *comparison = NULL;
    int unit = UNIT_SECONDS;
    int flags = ARGS_NO_FLAGS;

    if (parseSetArgumentsOrReply(c, &flags, &unit, &expire, &comparison) != C_OK) {
        return;
    }

    c->argv[2] = tryObjectEncoding(c->argv[2]);
    setGenericCommand(c, flags, c->argv[1], c->argv[2], expire, unit, comparison);
}

/* DELIFEQ key value */
void delifeqCommand(client *c) {
    robj *o;
    if ((o = lookupKeyWriteOrReply(c, c->argv[1], shared.czero)) == NULL || checkType(c, o, OBJ_STRING)) return;

    if (compareStringObjects(o, c->argv[2]) != 0) {
        addReply(c, shared.czero);
        return;
    }
    serverAssert(dbSyncDelete(c->db, c->argv[1]));

    /* Propagate as DEL command */
    rewriteClientCommandVector(c, 2, shared.del, c->argv[1]);
    signalModifiedKey(c->db, c->argv[1]);
    server.dirty++;
    addReply(c, shared.cone);
}

static int getGenericCommand(client *c) {
    robj *o;

    if ((o = lookupKeyReadOrReply(c, c->argv[1], shared.null[c->resp])) == NULL)
        return C_OK;

    if (checkType(c, o, OBJ_STRING)) {
        return C_ERR;
    }

    addReplyBulk(c, o);
    return C_OK;
}

void getCommand(client *c) {
    getGenericCommand(c);
}
