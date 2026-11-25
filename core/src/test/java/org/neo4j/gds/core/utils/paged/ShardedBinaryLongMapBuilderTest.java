/*
 * Copyright (c) "Neo4j"
 * Neo4j Sweden AB [http://neo4j.com]
 *
 * This file is part of Neo4j.
 *
 * Neo4j is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package org.neo4j.gds.core.utils.paged;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.gds.core.concurrency.ParallelUtil;

import java.nio.charset.StandardCharsets;
import java.util.BitSet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.gds.core.utils.paged.ShardedBinaryLongMap.BLOCK_SIZE;

/**
 * Tests the intermediate values returned by {@link ShardedBinaryLongMap.Builder#add(byte[], int, int)},
 * independent of {@link ShardedBinaryLongMap.Builder#build()}, and the builder's lifecycle around build:
 * no adds and no second build after it.
 * <p>
 * The k-th key added to a shard gets {@code blocks[k / BLOCK_SIZE] * BLOCK_SIZE + k % BLOCK_SIZE},
 * where {@code blocks} holds the global block ids the shard reserved, in order.
 */
class ShardedBinaryLongMapBuilderTest {

    // With 1 shard bit, ~32k keys per shard: many table growths, chunks and blocks per shard.
    private static final int KEY_COUNT = 1 << 16;

    @Test
    void firstKeyGetsZero() {
        var builder = ShardedBinaryLongMap.builder();

        assertThat(builder.add(bytes("foo"))).isZero();
    }

    @Test
    void existingKeyReturnsEncodedIntermediateValue() {
        var builder = ShardedBinaryLongMap.builder();
        long foo = builder.add(bytes("foo"));
        long bar = builder.add(bytes("bar"));

        assertThat(foo).isNotNegative();
        assertThat(bar).isNotNegative().isNotEqualTo(foo);

        assertThat(builder.add(bytes("foo"))).isEqualTo(-foo - 1);
        assertThat(builder.add(bytes("bar"))).isEqualTo(-bar - 1);
        // repeated adds keep returning the same encoded value
        assertThat(builder.add(bytes("foo"))).isEqualTo(-foo - 1);
        // the same key at a different position in a larger buffer
        assertThat(builder.add(bytes("xxfooyy"), 2, 3)).isEqualTo(-foo - 1);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 4, 14})
    void newKeysGetValidIntermediateValues(int shardBits) {
        var builder = new ShardedBinaryLongMap.Builder(shardBits);

        long[] intermediates = new long[KEY_COUNT];
        for (int i = 0; i < KEY_COUNT; i++) {
            intermediates[i] = builder.add(key(i));
        }

        assertValidIntermediates(shardBits, intermediates);
    }

    /**
     * Lookups of existing keys run after table growth and across chunks
     * and blocks, so they find keys that were moved or stored long ago.
     */
    @ParameterizedTest
    @ValueSource(ints = {1, 4, 14})
    void reAddingKeysReturnsEncodedIntermediateValues(int shardBits) {
        var builder = new ShardedBinaryLongMap.Builder(shardBits);

        long[] intermediates = new long[KEY_COUNT];
        for (int i = 0; i < KEY_COUNT; i++) {
            intermediates[i] = builder.add(key(i));
        }
        for (int i = 0; i < KEY_COUNT; i++) {
            assertThat(builder.add(key(i))).as("re-add of key %d", i).isEqualTo(-intermediates[i] - 1);
        }
    }

    /**
     * Within a block, a shard assigns consecutive values. Only the first key of
     * a block may jump, to the start of a newly reserved block.
     */
    @ParameterizedTest
    @ValueSource(ints = {1, 4})
    void keysOfAShardFillBlocksConsecutively(int shardBits) {
        var hashing = new ShardedBinaryLongMap.Hashing(shardBits);
        var builder = new ShardedBinaryLongMap.Builder(shardBits);
        int[] keysPerShard = new int[1 << shardBits];
        long[] previous = new long[1 << shardBits];

        for (int i = 0; i < KEY_COUNT; i++) {
            byte[] key = key(i);
            int shard = shardOf(hashing, key);
            int localIndex = keysPerShard[shard]++;
            long value = builder.add(key);

            assertThat(value % BLOCK_SIZE)
                .as("position of key %d in its block", i)
                .isEqualTo(localIndex % BLOCK_SIZE);
            if (localIndex % BLOCK_SIZE != 0) {
                assertThat(value)
                    .as("key %d follows the previous key of shard %d", i, shard)
                    .isEqualTo(previous[shard] + 1);
            }
            previous[shard] = value;
        }
    }

    /**
     * A shard reserves its first block on its first key, and blocks are handed
     * out in reservation order. So the first keys of distinct shards get
     * 0, BLOCK_SIZE, 2 * BLOCK_SIZE, ...
     */
    @Test
    void shardsReserveBlocksInOrderOfFirstUse() {
        int shardBits = 4;
        int shardCount = 1 << shardBits;
        var hashing = new ShardedBinaryLongMap.Hashing(shardBits);
        var builder = new ShardedBinaryLongMap.Builder(shardBits);
        var usedShards = new BitSet(shardCount);

        for (int i = 0; usedShards.cardinality() < shardCount; i++) {
            byte[] key = key(i);
            int shard = shardOf(hashing, key);
            if (usedShards.get(shard)) {
                continue;
            }
            long expected = (long) usedShards.cardinality() * BLOCK_SIZE;
            usedShards.set(shard);

            assertThat(builder.add(key)).as("first key of shard %d", shard).isEqualTo(expected);
        }
    }

    /**
     * Distinct keys with equal fingerprints must not be merged: a fingerprint
     * match is only a candidate, equality is decided on the key bytes.
     * XXH3 makes such collisions rare (a few per shard at billions of keys),
     * so the shard is called with a fixed fingerprint directly.
     * <p>
     * A fingerprint of 0 must be legal, and -1 has its home in the last slot,
     * so its probe wraps around immediately.
     */
    @ParameterizedTest
    @ValueSource(ints = {0, 42, -1})
    void distinctKeysWithEqualFingerprints(int fp) {
        // enough keys for several table growths, chunks and blocks, all in one probe cluster
        int keyCount = 1000;
        // a single shard owns the block counter, so its values are its local indices
        var shard = new ShardedBinaryLongMap.Shard(new AtomicInteger());

        for (int i = 0; i < keyCount; i++) {
            byte[] key = key(i);
            assertThat(shard.getOrAdd(key, 0, key.length, fp)).as("add of key %d", i).isEqualTo(i);
        }
        for (int i = 0; i < keyCount; i++) {
            byte[] key = key(i);
            assertThat(shard.getOrAdd(key, 0, key.length, fp)).as("re-add of key %d", i).isEqualTo(-i - 1L);
        }
        for (int i = 0; i < keyCount; i++) {
            byte[] key = key(i);
            assertThat(shard.copyKey(i)).as("copy of key for value %d", i).isEqualTo(key);
        }
        for (int i = 0; i < keyCount; i++) {
            byte[] key = key(i);
            assertThat(shard.get(key, 0, key.length, fp)).as("get of key %d", i).isEqualTo(i);
        }

        // Absent keys with the same fingerprint walk the whole cluster and must not
        // match any stored key: neither a new key of the same shape, nor a prefix
        // of all stored keys, which differs only in length.
        byte[] absent = key(keyCount);
        assertThat(shard.get(absent, 0, absent.length, fp)).isEqualTo(ShardedBinaryLongMap.VALUE_NOT_FOUND);
        byte[] prefix = bytes("node-");
        assertThat(shard.get(prefix, 0, prefix.length, fp)).isEqualTo(ShardedBinaryLongMap.VALUE_NOT_FOUND);
    }

    @Test
    void concurrentAddsOfDisjointKeys() {
        // few shards, so that threads contend on the same shards
        int shardBits = 2;
        int threads = 4;
        int keysPerThread = KEY_COUNT / threads;
        var builder = new ShardedBinaryLongMap.Builder(shardBits);
        long[] intermediates = new long[KEY_COUNT];

        var tasks = IntStream.range(0, threads).mapToObj(thread -> (Runnable) () -> {
            for (int i = thread * keysPerThread; i < (thread + 1) * keysPerThread; i++) {
                intermediates[i] = builder.add(key(i));
            }
        }).toList();
        ParallelUtil.run(tasks);

        assertValidIntermediates(shardBits, intermediates);
    }

    @Test
    void concurrentAddsOfOverlappingKeys() {
        int shardBits = 2;
        int threads = 4;
        var builder = new ShardedBinaryLongMap.Builder(shardBits);
        long[][] results = new long[threads][KEY_COUNT];

        // every thread adds every key, starting at a different offset,
        // so that each key is contended by several threads
        var tasks = IntStream.range(0, threads).mapToObj(thread -> (Runnable) () -> {
            int start = thread * (KEY_COUNT / threads);
            for (int i = 0; i < KEY_COUNT; i++) {
                int k = (start + i) % KEY_COUNT;
                results[thread][k] = builder.add(key(k));
            }
        }).toList();
        ParallelUtil.run(tasks);

        long[] intermediates = new long[KEY_COUNT];
        for (int k = 0; k < KEY_COUNT; k++) {
            int newCount = 0;
            long intermediate = -1;
            for (int thread = 0; thread < threads; thread++) {
                if (results[thread][k] >= 0) {
                    newCount++;
                    intermediate = results[thread][k];
                }
            }
            assertThat(newCount).as("number of threads that saw key %d as new", k).isEqualTo(1);
            for (int thread = 0; thread < threads; thread++) {
                long result = results[thread][k];
                long decoded = result >= 0 ? result : -result - 1;
                assertThat(decoded).as("intermediate value of key %d in thread %d", k, thread).isEqualTo(intermediate);
            }
            intermediates[k] = intermediate;
        }
        assertValidIntermediates(shardBits, intermediates);
    }

    /**
     * After build, the builder rejects all adds, new and existing keys alike,
     * so the built map can never change.
     */
    @Test
    void addAfterBuildThrows() {
        var builder = ShardedBinaryLongMap.builder();
        builder.add(bytes("foo"));
        var map = builder.build();

        assertThatThrownBy(() -> builder.add(bytes("bar"))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> builder.add(bytes("foo"))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> builder.add(bytes("xxbaryy"), 2, 3)).isInstanceOf(IllegalStateException.class);

        // the rejected adds left the map unchanged
        assertThat(map.size()).isEqualTo(1);
        assertThat(map.getValue(bytes("foo"))).isZero();
        assertThat(map.getValue(bytes("bar"))).isEqualTo(ShardedBinaryLongMap.VALUE_NOT_FOUND);
    }

    /**
     * The builder allocates {@code 1 << shardBits} shards, so shard bits beyond 30
     * overflow the shard count. They must be rejected up front, not fail with
     * an array allocation error.
     */
    @ParameterizedTest
    @ValueSource(ints = {0, 31, 32})
    void rejectsIllegalShardBits(int shardBits) {
        assertThatThrownBy(() -> new ShardedBinaryLongMap.Builder(shardBits))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void buildTwiceThrows() {
        var builder = ShardedBinaryLongMap.builder();
        builder.add(bytes("foo"));
        builder.build();

        assertThatThrownBy(builder::build).isInstanceOf(IllegalStateException.class);
    }

    /**
     * Key {@code i} is {@code key(i)}, its intermediate value is {@code intermediates[i]}.
     * Asserts that the values are non-negative and unique, and that the block ids
     * in use are exactly {@code 0..m-1}, where {@code m} is the number of blocks the
     * shards need for their keys. So the only holes are the unused tails of each
     * shard's last block.
     */
    private static void assertValidIntermediates(int shardBits, long[] intermediates) {
        var hashing = new ShardedBinaryLongMap.Hashing(shardBits);
        int[] keysPerShard = new int[1 << shardBits];
        var values = new BitSet();
        var blocks = new BitSet();

        for (int i = 0; i < intermediates.length; i++) {
            keysPerShard[shardOf(hashing, key(i))]++;

            long value = intermediates[i];
            assertThat(value).as("key %d is new", i).isNotNegative();
            assertThat(values.get((int) value)).as("value %d assigned twice", value).isFalse();
            values.set((int) value);
            blocks.set((int) (value / BLOCK_SIZE));
        }

        int expectedBlocks = 0;
        for (int count : keysPerShard) {
            expectedBlocks += Math.ceilDiv(count, BLOCK_SIZE);
        }
        assertThat(blocks.cardinality()).as("blocks in use").isEqualTo(expectedBlocks);
        assertThat(blocks.length()).as("highest block id + 1").isEqualTo(expectedBlocks);
    }

    private static int shardOf(ShardedBinaryLongMap.Hashing hashing, byte[] key) {
        return hashing.shard(ShardedBinaryLongMap.Hashing.hash(key, 0, key.length));
    }

    private static byte[] key(int i) {
        return bytes("node-" + i);
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
