/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 */

#include "generated_wrappers.hpp"

#include <cassert>
#include <cstdint>
#include <sys/time.h>

extern "C" {
#include "adlist.h"
#include "fmacros.h"
#include "listpack.h"
#include "sds.h"
#include "zmalloc.h"

extern bool accurate;
/* Function declarations from listpack.c */
unsigned char *lpSkip(unsigned char *p);
}

#define LP_INTBUF_SIZE 21 /* 20 digits of -2^63 + 1 null term. */

/* Macros from listpack.c needed for testing */
#define LP_HDR_SIZE 6u /* 32 bit total len + 16 bit number of elements. */
#define LP_EOF 0xFF
#define LP_HDR_NUMELE_UNKNOWN (uint32_t) UINT16_MAX
#define LP_HDR_NUMELE_UNKNOWN_UL (unsigned long)UINT16_MAX
#define LP_ENCODING_7BIT_UINT_MASK 0x80
#define LP_ENCODING_IS_7BIT_UINT(byte) (((byte) & LP_ENCODING_7BIT_UINT_MASK) == 0)
#define LP_ENCODING_6BIT_STR 0x80
#define LP_ENCODING_6BIT_STR_MASK 0xC0
#define LP_ENCODING_IS_6BIT_STR(byte) (((byte) & LP_ENCODING_6BIT_STR_MASK) == LP_ENCODING_6BIT_STR)
#define LP_ENCODING_13BIT_INT 0xC0
#define LP_ENCODING_13BIT_INT_MASK 0xE0
#define LP_ENCODING_IS_13BIT_INT(byte) (((byte) & LP_ENCODING_13BIT_INT_MASK) == LP_ENCODING_13BIT_INT)
#define LP_ENCODING_12BIT_STR 0xE0
#define LP_ENCODING_12BIT_STR_MASK 0xF0
#define LP_ENCODING_IS_12BIT_STR(byte) (((byte) & LP_ENCODING_12BIT_STR_MASK) == LP_ENCODING_12BIT_STR)
#define LP_ENCODING_16BIT_INT 0xF1
#define LP_ENCODING_16BIT_INT_MASK 0xFF
#define LP_ENCODING_IS_16BIT_INT(byte) (((byte) & LP_ENCODING_16BIT_INT_MASK) == LP_ENCODING_16BIT_INT)
#define LP_ENCODING_24BIT_INT 0xF2
#define LP_ENCODING_24BIT_INT_MASK 0xFF
#define LP_ENCODING_IS_24BIT_INT(byte) (((byte) & LP_ENCODING_24BIT_INT_MASK) == LP_ENCODING_24BIT_INT)
#define LP_ENCODING_32BIT_INT 0xF3
#define LP_ENCODING_32BIT_INT_MASK 0xFF
#define LP_ENCODING_IS_32BIT_INT(byte) (((byte) & LP_ENCODING_32BIT_INT_MASK) == LP_ENCODING_32BIT_INT)
#define LP_ENCODING_64BIT_INT 0xF4
#define LP_ENCODING_64BIT_INT_MASK 0xFF
#define LP_ENCODING_IS_64BIT_INT(byte) (((byte) & LP_ENCODING_64BIT_INT_MASK) == LP_ENCODING_64BIT_INT)
#define LP_ENCODING_32BIT_STR 0xF0
#define LP_ENCODING_32BIT_STR_MASK 0xFF
#define LP_ENCODING_IS_32BIT_STR(byte) (((byte) & LP_ENCODING_32BIT_STR_MASK) == LP_ENCODING_32BIT_STR)
#define lpGetNumElements(p) (((uint32_t)((p)[4]) << 0) | ((uint32_t)((p)[5]) << 8))

static const char *mixlist[] = {"hello", "foo", "quux", "1024"};
static const char *intlist[] = {"4294967296", "-100", "100", "128000",
                                "non integer", "much much longer non integer"};

static unsigned char *createList(void) {
    unsigned char *lp = lpNew(0);
    for (int i = 0; i < 4; i++) lp = lpAppend(lp, (unsigned char *)mixlist[i], strlen(mixlist[i]));
    return lp;
}

static unsigned char *createIntList(void) {
    unsigned char *lp = lpNew(0);
    for (int i = 0; i < 6; i++) lp = lpAppend(lp, (unsigned char *)intlist[i], strlen(intlist[i]));
    return lp;
}

static long long usec(void) {
    struct timeval tv;
    gettimeofday(&tv, nullptr);
    return ((long long)tv.tv_sec * 1000000) + tv.tv_usec;
}

static int randstring(char *target, unsigned int min, unsigned int max) {
    int p = 0;
    int len = min + rand() % (max - min + 1);
    int minval = 0, maxval = 0;
    switch (rand() % 3) {
    case 0:
        minval = 0;
        maxval = 255;
        break;
    case 1:
        minval = 48;
        maxval = 122;
        break;
    case 2:
        minval = 48;
        maxval = 52;
        break;
    default:
        ADD_FAILURE() << "Unexpected random value";
        return 0;
    }

    while (p < len) target[p++] = minval + rand() % (maxval - minval + 1);
    return len;
}

static int verifyEntry(unsigned char *p, unsigned char *s, size_t slen) {
    assert(lpCompare(p, s, slen));
    return 0;
}

static int lpValidation(unsigned char *p, unsigned int head_count, void *userdata) {
    UNUSED(p);
    UNUSED(head_count);

    int ret;
    long *count = (long *)userdata;
    ret = lpCompare(p, (unsigned char *)mixlist[*count], strlen(mixlist[*count]));
    (*count)++;
    return ret;
}

class ListpackTest : public ::testing::Test {
  protected:
    void SetUp() override {
        /* Seed random for tests that need it */
        srand(0);
    }
};

TEST_F(ListpackTest, listpackCreateIntList) {
    /* Create int list */
    unsigned char *lp;

    lp = createIntList();
    ASSERT_EQ(lpLength(lp), 6u);
    lpFree(lp);
}

TEST_F(ListpackTest, listpackCreateList) {
    /* Create list */
    unsigned char *lp;

    lp = createList();
    ASSERT_EQ(lpLength(lp), 4u);
    lpFree(lp);
}

TEST_F(ListpackTest, listpackGetElementAtIndex) {
    /* Get element at index */
    unsigned char *lp;

    lp = createList();
    verifyEntry(lpSeek(lp, 0), (unsigned char *)("hello"), 5);
    verifyEntry(lpSeek(lp, 3), (unsigned char *)("1024"), 4);
    verifyEntry(lpSeek(lp, -1), (unsigned char *)("1024"), 4);
    verifyEntry(lpSeek(lp, -4), (unsigned char *)("hello"), 5);
    ASSERT_EQ(lpSeek(lp, 4), nullptr);
    ASSERT_EQ(lpSeek(lp, -5), nullptr);
    lpFree(lp);
}

TEST_F(ListpackTest, listpackIterate0toEnd) {
    /* Iterate list from 0 to end */
    int i;
    unsigned char *lp, *p;

    lp = createList();
    p = lpFirst(lp);
    i = 0;
    while (p) {
        verifyEntry(p, (unsigned char *)mixlist[i], strlen(mixlist[i]));
        p = lpNext(lp, p);
        i++;
    }
    lpFree(lp);
}

TEST_F(ListpackTest, listpackIterate1toEnd) {
    /* Iterate list from 1 to end */
    int i;
    unsigned char *lp, *p;

    lp = createList();
    i = 1;
    p = lpSeek(lp, i);
    while (p) {
        verifyEntry(p, (unsigned char *)mixlist[i], strlen(mixlist[i]));
        p = lpNext(lp, p);
        i++;
    }
    lpFree(lp);
}

TEST_F(ListpackTest, listpackIterate2toEnd) {
    /* Iterate list from 2 to end */
    int i;
    unsigned char *lp, *p;

    lp = createList();
    i = 2;
    p = lpSeek(lp, i);
    while (p) {
        verifyEntry(p, (unsigned char *)mixlist[i], strlen(mixlist[i]));
        p = lpNext(lp, p);
        i++;
    }
    lpFree(lp);
}

TEST_F(ListpackTest, listpackIterateBackToFront) {
    /* Iterate from back to front */
    int i;
    unsigned char *lp, *p;

    lp = createList();
    p = lpLast(lp);
    i = 3;
    while (p) {
        verifyEntry(p, (unsigned char *)mixlist[i], strlen(mixlist[i]));
        p = lpPrev(lp, p);
        i--;
    }
    lpFree(lp);
}

TEST_F(ListpackTest, listpackRegressionGt255Bytes) {
    /* Regression test for >255 byte strings */
    unsigned char *lp, *p, *vstr;
    int64_t vlen;

    char v1[257] = {0}, v2[257] = {0};
    memset(v1, 'x', 256);
    memset(v2, 'y', 256);
    lp = lpNew(0);
    lp = lpAppend(lp, (unsigned char *)v1, strlen(v1));
    lp = lpAppend(lp, (unsigned char *)v2, strlen(v2));

    /* Pop values again and compare their value. */
    p = lpFirst(lp);
    vstr = lpGet(p, &vlen, nullptr);
    ASSERT_EQ(strncmp(v1, (char *)vstr, vlen), 0);
    p = lpSeek(lp, 1);
    vstr = lpGet(p, &vlen, nullptr);
    ASSERT_EQ(strncmp(v2, (char *)vstr, vlen), 0);
    lpFree(lp);
}

TEST_F(ListpackTest, listpackCreateLongListAndCheckIndices) {
    /* Create long list and check indices */
    unsigned char *lp, *p;
    int64_t vlen;

    lp = lpNew(0);
    char buf[32];
    int i, len;
    for (i = 0; i < 1000; i++) {
        len = snprintf(buf, sizeof(buf), "%d", i);
        lp = lpAppend(lp, (unsigned char *)buf, len);
    }
    for (i = 0; i < 1000; i++) {
        p = lpSeek(lp, i);
        lpGet(p, &vlen, nullptr);
        ASSERT_EQ(i, vlen);

        p = lpSeek(lp, -i - 1);
        lpGet(p, &vlen, nullptr);
        ASSERT_EQ(999 - i, vlen);
    }
    lpFree(lp);
}

TEST_F(ListpackTest, listpackCompareStrsWithLpEntries) {
    /* Compare strings with listpack entries */
    unsigned char *lp, *p;

    lp = createList();
    p = lpSeek(lp, 0);
    ASSERT_TRUE(lpCompare(p, (unsigned char *)("hello"), 5));
    ASSERT_FALSE(lpCompare(p, (unsigned char *)("hella"), 5));

    p = lpSeek(lp, 3);
    ASSERT_TRUE(lpCompare(p, (unsigned char *)("1024"), 4));
    lpFree(lp);
}

TEST_F(ListpackTest, listpackPushVariousEncodings) {
    /* push various encodings */
    unsigned char *lp;

    lp = lpNew(0);

    /* Push integer encode element using lpAppend */
    lp = lpAppend(lp, (unsigned char *)("127"), 3);
    ASSERT_TRUE(LP_ENCODING_IS_7BIT_UINT(lpLast(lp)[0]));
    lp = lpAppend(lp, (unsigned char *)("4095"), 4);
    ASSERT_TRUE(LP_ENCODING_IS_13BIT_INT(lpLast(lp)[0]));
    lp = lpAppend(lp, (unsigned char *)("32767"), 5);
    ASSERT_TRUE(LP_ENCODING_IS_16BIT_INT(lpLast(lp)[0]));
    lp = lpAppend(lp, (unsigned char *)("8388607"), 7);
    ASSERT_TRUE(LP_ENCODING_IS_24BIT_INT(lpLast(lp)[0]));
    lp = lpAppend(lp, (unsigned char *)("2147483647"), 10);
    ASSERT_TRUE(LP_ENCODING_IS_32BIT_INT(lpLast(lp)[0]));
    lp = lpAppend(lp, (unsigned char *)("9223372036854775807"), 19);
    ASSERT_TRUE(LP_ENCODING_IS_64BIT_INT(lpLast(lp)[0]));

    /* Push integer encode element using lpAppendInteger */
    lp = lpAppendInteger(lp, 127);
    ASSERT_TRUE(LP_ENCODING_IS_7BIT_UINT(lpLast(lp)[0]));
    verifyEntry(lpLast(lp), (unsigned char *)("127"), 3);
    lp = lpAppendInteger(lp, 4095);
    verifyEntry(lpLast(lp), (unsigned char *)("4095"), 4);
    ASSERT_TRUE(LP_ENCODING_IS_13BIT_INT(lpLast(lp)[0]));
    lp = lpAppendInteger(lp, 32767);
    verifyEntry(lpLast(lp), (unsigned char *)("32767"), 5);
    ASSERT_TRUE(LP_ENCODING_IS_16BIT_INT(lpLast(lp)[0]));
    lp = lpAppendInteger(lp, 8388607);
    verifyEntry(lpLast(lp), (unsigned char *)("8388607"), 7);
    ASSERT_TRUE(LP_ENCODING_IS_24BIT_INT(lpLast(lp)[0]));
    lp = lpAppendInteger(lp, 2147483647);
    verifyEntry(lpLast(lp), (unsigned char *)("2147483647"), 10);
    ASSERT_TRUE(LP_ENCODING_IS_32BIT_INT(lpLast(lp)[0]));
    lp = lpAppendInteger(lp, 9223372036854775807);
    verifyEntry(lpLast(lp), (unsigned char *)("9223372036854775807"), 19);
    ASSERT_TRUE(LP_ENCODING_IS_64BIT_INT(lpLast(lp)[0]));

    /* string encode */
    unsigned char *str = (unsigned char *)(zmalloc(65535));
    memset(str, 0, 65535);
    lp = lpAppend(lp, str, 63);
    ASSERT_TRUE(LP_ENCODING_IS_6BIT_STR(lpLast(lp)[0]));
    lp = lpAppend(lp, str, 4095);
    ASSERT_TRUE(LP_ENCODING_IS_12BIT_STR(lpLast(lp)[0]));
    lp = lpAppend(lp, str, 65535);
    ASSERT_TRUE(LP_ENCODING_IS_32BIT_STR(lpLast(lp)[0]));
    zfree(str);
    lpFree(lp);
}

TEST_F(ListpackTest, listpackLpValidateIntegrity) {
    /* Test lpValidateIntegrity */
    unsigned char *lp;

    lp = createList();
    long count = 0;
    ASSERT_EQ(lpValidateIntegrity(lp, lpBytes(lp), lpValidation, &count, 0), 1);
    lpFree(lp);
}

/* Write 'l' into 'buf' using 'width' bytes with the listpack backlen group
 * layout: the first byte holds the most significant group of seven bits without
 * the continuation bit, every following byte holds the next group with it set.
 * For 16383, 2097151 and 268435455 both the minimal width and one byte more
 * occur in persisted listpacks, the minimal one having been written by 9.1.0
 * through 9.1.2 and the wider one by every other version. */
static void encodeBacklenWidth(unsigned char *buf, uint64_t l, int width) {
    for (int i = 0; i < width; i++) {
        buf[i] = (l >> (7 * (width - 1 - i))) & 127;
        if (i) buf[i] |= 128;
    }
}

/* Build a listpack holding a single 32 bit string entry whose encoded length,
 * backlen excluded, is exactly 'enclen', with the backlen written in 'width'
 * bytes. */
static unsigned char *createBacklenListpack(uint64_t enclen, int width, unsigned char fill) {
    uint32_t datalen = (uint32_t)(enclen - 5); /* 1 encoding byte + 4 length bytes */
    size_t total = LP_HDR_SIZE + enclen + width + 1;
    unsigned char *lp = (unsigned char *)zmalloc(total);

    lp[0] = total & 0xff;
    lp[1] = (total >> 8) & 0xff;
    lp[2] = (total >> 16) & 0xff;
    lp[3] = (total >> 24) & 0xff;
    lp[4] = 1; /* one element */
    lp[5] = 0;

    unsigned char *p = lp + LP_HDR_SIZE;
    *p++ = LP_ENCODING_32BIT_STR;
    *p++ = datalen & 0xff;
    *p++ = (datalen >> 8) & 0xff;
    *p++ = (datalen >> 16) & 0xff;
    *p++ = (datalen >> 24) & 0xff;
    memset(p, fill, datalen);
    p += datalen;
    encodeBacklenWidth(p, enclen, width);
    p += width;
    *p = LP_EOF;
    return lp;
}

/* Benchmark tests - these are DISABLED by default.
 * To run benchmark tests explicitly, use:
 *   ./src/unit/valkey-unit-gtests --gtest_filter=ListpackTest.DISABLED_listpackBenchmark* --gtest_also_run_disabled_tests
 */

class ListpackBenchmark : public ::testing::Test {
  protected:
    static unsigned char *lp;
    static int iteration;

    static void SetUpTestSuite() {
        iteration = accurate ? 100000 : 100;
        lp = lpNew(0);
    }

    static void TearDownTestSuite() {
        if (lp) {
            lpFree(lp);
            lp = nullptr;
        }
    }
};

unsigned char *ListpackBenchmark::lp = nullptr;
int ListpackBenchmark::iteration = 0;

TEST_F(ListpackBenchmark, DISABLED_listpackBenchmarkLpAppend) {
    /* Benchmark lpAppend */
    unsigned long long start = usec();
    for (int i = 0; i < iteration; i++) {
        char buf[4096] = "asdf";
        lp = lpAppend(lp, (unsigned char *)buf, 4);
        lp = lpAppend(lp, (unsigned char *)buf, 40);
        lp = lpAppend(lp, (unsigned char *)buf, 400);
        lp = lpAppend(lp, (unsigned char *)buf, 4000);
        lp = lpAppend(lp, (unsigned char *)("1"), 1);
        lp = lpAppend(lp, (unsigned char *)("10"), 2);
        lp = lpAppend(lp, (unsigned char *)("100"), 3);
        lp = lpAppend(lp, (unsigned char *)("1000"), 4);
        lp = lpAppend(lp, (unsigned char *)("10000"), 5);
        lp = lpAppend(lp, (unsigned char *)("100000"), 6);
    }
    printf("Done. usec=%lld\n", usec() - start);
}

TEST_F(ListpackBenchmark, DISABLED_listpackBenchmarkLpSeek) {
    /* Benchmark lpSeek */
    unsigned long long start = usec();
    for (int i = 0; i < 2000; i++) {
        lpSeek(lp, 99999);
    }
    printf("Done. usec=%lld\n", usec() - start);
}

TEST_F(ListpackBenchmark, DISABLED_listpackBenchmarkLpValidateIntegrity) {
    /* Benchmark lpValidateIntegrity */
    unsigned long long start = usec();
    for (int i = 0; i < 2000; i++) {
        lpValidateIntegrity(lp, lpBytes(lp), nullptr, nullptr, 0);
    }
    printf("Done. usec=%lld\n", usec() - start);
}

TEST_F(ListpackBenchmark, DISABLED_listpackBenchmarkLpCompareWithString) {
    /* Benchmark lpCompare with string */
    unsigned long long start = usec();
    for (int i = 0; i < 2000; i++) {
        unsigned char *eptr = lpSeek(lp, 0);
        while (eptr != nullptr) {
            lpCompare(eptr, (unsigned char *)("nothing"), 7);
            eptr = lpNext(lp, eptr);
        }
    }
    printf("Done. usec=%lld\n", usec() - start);
}

TEST_F(ListpackBenchmark, DISABLED_listpackBenchmarkLpCompareWithNumber) {
    /* Benchmark lpCompare with number */
    unsigned long long start = usec();
    for (int i = 0; i < 2000; i++) {
        unsigned char *eptr = lpSeek(lp, 0);
        while (eptr != nullptr) {
            lpCompare(eptr, (unsigned char *)("99999"), 5);
            eptr = lpNext(lp, eptr);
        }
    }
    printf("Done. usec=%lld\n", usec() - start);
}
