/*
 * Copyright (c) Valkey Contributors
 * All rights reserved.
 * SPDX-License-Identifier: BSD-3-Clause
 *
 * Checks that the O(1) memory counters of a stream match a full walk of the
 * stream after every kind of change.
 */

#include "generated_wrappers.hpp"

#include <cstdio>
#include <cstring>

extern "C" {
#include "listpack.h"
#include "rax.h"
#include "sds.h"
#include "server.h"
#include "stream.h"

void streamDelConsumer(stream *s, streamCG *cg, streamConsumer *consumer);
}

/* Logical bytes of the listpacks, recomputed here independently of
 * streamComputeListpackBytes(). */
static size_t walkListpackBytes(stream *s) {
    size_t bytes = 0;
    raxIterator ri;
    raxStart(&ri, s->rax);
    raxSeek(&ri, "^", NULL, 0);
    while (raxNext(&ri)) bytes += lpBytes((unsigned char *)ri.data);
    raxStop(&ri);
    return bytes;
}

/* Logical bytes of one consumer group, recomputed here independently of
 * streamComputeCGBytes(). Each NACK is counted once, through the group PEL. */
static size_t walkGroupBytes(streamCG *cg) {
    size_t bytes = sizeof(streamCG) + raxAllocSize(cg->pel) + raxAllocSize(cg->consumers);
    bytes += raxSize(cg->pel) * sizeof(streamNACK);
    raxIterator ri;
    raxStart(&ri, cg->consumers);
    raxSeek(&ri, "^", NULL, 0);
    while (raxNext(&ri)) {
        streamConsumer *consumer = (streamConsumer *)ri.data;
        bytes += sizeof(streamConsumer);
        bytes += sdsReqSize(sdslen(consumer->name), sdsType(consumer->name));
        bytes += raxAllocSize(consumer->pel);
    }
    raxStop(&ri);
    return bytes;
}

static size_t walkGroupsBytes(stream *s) {
    if (s->cgroups == NULL) return 0;
    size_t bytes = 0;
    raxIterator ri;
    raxStart(&ri, s->cgroups);
    raxSeek(&ri, "^", NULL, 0);
    while (raxNext(&ri)) {
        streamCG *cg = (streamCG *)ri.data;
        EXPECT_EQ(cg->memory_bytes, walkGroupBytes(cg));
        bytes += walkGroupBytes(cg);
    }
    raxStop(&ri);
    return bytes;
}

#define ASSERT_STREAM_COUNTERS(s)                                         \
    do {                                                                  \
        ASSERT_EQ((s)->listpack_bytes, walkListpackBytes(s));             \
        ASSERT_EQ((s)->listpack_bytes, streamComputeListpackBytes(s));    \
        ASSERT_EQ((s)->cgroups_bytes, walkGroupsBytes(s));                \
        ASSERT_EQ((s)->cgroups_bytes, streamComputeCGroupsBytes(s));      \
        size_t expected_usage = sizeof(stream) + raxAllocSize((s)->rax) + \
                                (s)->listpack_bytes;                      \
        if ((s)->cgroups)                                                 \
            expected_usage += raxAllocSize((s)->cgroups) +                \
                              (s)->cgroups_bytes;                         \
        ASSERT_EQ(streamMemUsage(s), expected_usage);                     \
    } while (0)

class StreamMemoryTest : public ::testing::Test {
  protected:
    void SetUp() override {
        saved_node_max_entries = server.stream_node_max_entries;
        saved_node_max_bytes = server.stream_node_max_bytes;
        saved_debug_assert = server.enable_debug_assert;
        server.stream_node_max_entries = 10;
        server.stream_node_max_bytes = 4096;
        /* Also run the walk checks inside streamMemUsage() and freeStream(). */
        server.enable_debug_assert = 1;
    }

    void TearDown() override {
        server.stream_node_max_entries = saved_node_max_entries;
        server.stream_node_max_bytes = saved_node_max_bytes;
        server.enable_debug_assert = saved_debug_assert;
    }

    /* Append one entry with the given ID and a value of 'value_len' bytes. */
    static void appendEntry(stream *s, uint64_t ms, size_t value_len) {
        robj *argv[2];
        argv[0] = createStringObject("field", 5);
        char *value = (char *)zmalloc(value_len + 1);
        memset(value, 'v', value_len);
        argv[1] = createStringObject(value, value_len);
        zfree(value);
        streamID id = {ms, 0};
        ASSERT_EQ(streamAppendItem(s, argv, 1, NULL, &id, 1), C_OK);
        decrRefCount(argv[0]);
        decrRefCount(argv[1]);
    }

    static streamCG *createGroup(stream *s, const char *name) {
        streamID id = {0, 0};
        return streamCreateCG(s, (char *)name, strlen(name), &id, 0);
    }

    static streamConsumer *createConsumer(stream *s, streamCG *cg, const char *name) {
        sds consumer_name = sdsnew(name);
        streamConsumer *consumer = streamCreateConsumer(s, cg, consumer_name, NULL, 0, SCC_NO_NOTIFY | SCC_NO_DIRTIFY);
        sdsfree(consumer_name);
        return consumer;
    }

    /* Deliver entry 'ms'-0 to 'consumer', as XREADGROUP does for a new entry. */
    static void deliver(stream *s, streamCG *cg, streamConsumer *consumer, uint64_t ms) {
        unsigned char rawid[sizeof(streamID)];
        streamID id = {ms, 0};
        streamEncodeID(rawid, &id);
        streamNACK *nack = streamCreateNACK(consumer);
        ASSERT_EQ(streamGroupPELInsert(s, cg, rawid, nack, 0), 1);
        ASSERT_EQ(streamConsumerPELInsert(s, cg, consumer, rawid, nack, 0), 1);
    }

    long long saved_node_max_entries;
    size_t saved_node_max_bytes;
    int saved_debug_assert;
};

TEST_F(StreamMemoryTest, TestEmptyStream) {
    stream *s = streamNew();
    ASSERT_EQ(s->listpack_bytes, 0u);
    ASSERT_EQ(s->cgroups_bytes, 0u);
    ASSERT_STREAM_COUNTERS(s);
    ASSERT_EQ(streamMemUsage(s), sizeof(stream) + raxAllocSize(s->rax));
    freeStream(s);
}

TEST_F(StreamMemoryTest, TestAppendAcrossNodes) {
    stream *s = streamNew();
    for (uint64_t ms = 1; ms <= 95; ms++) {
        appendEntry(s, ms, ms % 40);
        ASSERT_STREAM_COUNTERS(s);
    }
    /* Ten entries per node, so the nodes before the tail are sealed. */
    ASSERT_EQ(raxSize(s->rax), 10u);
    freeStream(s);
}

TEST_F(StreamMemoryTest, TestNodeSplitByBytes) {
    server.stream_node_max_entries = 0;
    server.stream_node_max_bytes = 512;
    stream *s = streamNew();
    for (uint64_t ms = 1; ms <= 50; ms++) {
        appendEntry(s, ms, 100);
        ASSERT_STREAM_COUNTERS(s);
    }
    ASSERT_GT(raxSize(s->rax), 1u);
    freeStream(s);
}

TEST_F(StreamMemoryTest, TestDeleteAndTrim) {
    stream *s = streamNew();
    for (uint64_t ms = 1; ms <= 100; ms++) appendEntry(s, ms, 20);
    size_t full = streamMemUsage(s);

    /* Mark entries deleted in place, and delete every entry of one node. */
    for (uint64_t ms = 11; ms <= 20; ms++) {
        streamID id = {ms, 0};
        ASSERT_EQ(streamDeleteItem(s, &id), 1);
        ASSERT_STREAM_COUNTERS(s);
    }
    streamID id = {55, 0};
    ASSERT_EQ(streamDeleteItem(s, &id), 1);
    ASSERT_STREAM_COUNTERS(s);

    /* Trim whole nodes, then entries inside a node. */
    streamID minid = {33, 0};
    streamTrimByID(s, minid, 0);
    ASSERT_STREAM_COUNTERS(s);
    streamTrimByLength(s, 40, 1);
    ASSERT_STREAM_COUNTERS(s);
    streamTrimByLength(s, 25, 0);
    ASSERT_STREAM_COUNTERS(s);
    ASSERT_LT(streamMemUsage(s), full);

    /* Trim everything: the data rax is created again. */
    streamTrimByLength(s, 0, 0);
    ASSERT_EQ(s->listpack_bytes, 0u);
    ASSERT_STREAM_COUNTERS(s);
    freeStream(s);
}

TEST_F(StreamMemoryTest, TestInPlaceChangesOfCounterEncoding) {
    /* The live and deleted counters of a node change their listpack encoding
     * when they cross 127, which changes lpBytes() of a node that is changed
     * in place. */
    server.stream_node_max_entries = 300;
    stream *s = streamNew();
    for (uint64_t ms = 1; ms <= 200; ms++) appendEntry(s, ms, 5);
    ASSERT_EQ(raxSize(s->rax), 1u);
    size_t bytes_before_delete = s->listpack_bytes;
    for (uint64_t ms = 1; ms <= 100; ms++) {
        streamID id = {ms, 0};
        ASSERT_EQ(streamDeleteItem(s, &id), 1);
        ASSERT_STREAM_COUNTERS(s);
    }
    ASSERT_NE(s->listpack_bytes, bytes_before_delete);

    /* An exact trim inside the node marks entries deleted in place. */
    size_t bytes_before_trim = s->listpack_bytes;
    streamTrimByLength(s, 20, 0);
    ASSERT_STREAM_COUNTERS(s);
    ASSERT_NE(s->listpack_bytes, bytes_before_trim);
    freeStream(s);
}

TEST_F(StreamMemoryTest, TestConsumerGroups) {
    robj *original = createStreamObject();
    stream *s = (stream *)objectGetVal(original);
    for (uint64_t ms = 1; ms <= 50; ms++) appendEntry(s, ms, 10);
    streamCG *cg = createGroup(s, "group");
    ASSERT_NE(cg, nullptr);
    ASSERT_STREAM_COUNTERS(s);

    streamConsumer *alice = createConsumer(s, cg, "alice");
    streamConsumer *bob = createConsumer(s, cg, "a-consumer-name-longer-than-thirty-one-bytes");
    ASSERT_NE(alice, nullptr);
    ASSERT_NE(bob, nullptr);
    ASSERT_EQ(createConsumer(s, cg, "alice"), nullptr);
    ASSERT_STREAM_COUNTERS(s);

    for (uint64_t ms = 1; ms <= 30; ms++) {
        deliver(s, cg, ms % 2 ? alice : bob, ms);
        ASSERT_STREAM_COUNTERS(s);
    }
    ASSERT_EQ(raxSize(cg->pel), 30u);

    /* A second insert of the same pending entry adds nothing. */
    unsigned char rawid[sizeof(streamID)];
    streamID id = {1, 0};
    streamEncodeID(rawid, &id);
    streamNACK *duplicate = streamCreateNACK(alice);
    ASSERT_EQ(streamGroupPELInsert(s, cg, rawid, duplicate, 0), 0);
    streamFreeNACK(duplicate);
    ASSERT_STREAM_COUNTERS(s);

    /* Deleting a consumer drops its pending entries and its own bytes. */
    streamDelConsumer(s, cg, bob);
    ASSERT_EQ(raxSize(cg->pel), 15u);
    ASSERT_STREAM_COUNTERS(s);

    /* A second group, then a copy of the whole stream. */
    streamCG *other = createGroup(s, "other");
    streamConsumer *carol = createConsumer(s, other, "carol");
    for (uint64_t ms = 1; ms <= 50; ms++) deliver(s, other, carol, ms);
    ASSERT_STREAM_COUNTERS(s);

    robj *copy = streamDup(original);
    stream *copied_stream = (stream *)objectGetVal(copy);
    ASSERT_STREAM_COUNTERS(copied_stream);
    ASSERT_EQ(copied_stream->listpack_bytes, s->listpack_bytes);
    decrRefCount(copy);
    decrRefCount(original);
}

TEST_F(StreamMemoryTest, TestGroupCounterHoldsAllItsBytes) {
    stream *s = streamNew();
    for (uint64_t ms = 1; ms <= 20; ms++) appendEntry(s, ms, 10);
    streamCG *cg = createGroup(s, "group");
    for (int consumer_index = 0; consumer_index < 5; consumer_index++) {
        char name[32];
        snprintf(name, sizeof(name), "consumer-%d", consumer_index);
        streamConsumer *consumer = createConsumer(s, cg, name);
        for (uint64_t ms = 1 + consumer_index * 4; ms <= (uint64_t)(4 + consumer_index * 4); ms++) {
            deliver(s, cg, consumer, ms);
        }
    }
    /* The only group holds every consumer group byte, which is what
     * XGROUP DESTROY subtracts in O(1). */
    ASSERT_EQ(cg->memory_bytes, s->cgroups_bytes);
    ASSERT_EQ(cg->memory_bytes, walkGroupBytes(cg));
    ASSERT_STREAM_COUNTERS(s);
    freeStream(s);
}
