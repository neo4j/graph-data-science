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

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ShardedBinaryLongMapHashingTest {

    @ParameterizedTest
    @ValueSource(ints = {1, 14, 30})
    void allOnes(int shardBits) {
        var hashing = new ShardedBinaryLongMap.Hashing(shardBits);

        long hash = -1L;

        var shard = hashing.shard(hash);
        assertThat(shard).isEqualTo((1 << shardBits) - 1);
        var fp = hashing.fingerprint(hash);
        assertThat(fp).isEqualTo(-1);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 14, 30})
    void allZeros(int shardBits) {
        var hashing = new ShardedBinaryLongMap.Hashing(shardBits);

        long hash = 0L;

        var shard = hashing.shard(hash);
        assertThat(shard).isZero();
        var fp = hashing.fingerprint(hash);
        assertThat(fp).isZero();
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 14, 30})
    void onlyShardBitsSet(int shardBits) {
        var hashing = new ShardedBinaryLongMap.Hashing(shardBits);

        long hash = -1L << (64 - shardBits);

        var shard = hashing.shard(hash);
        assertThat(shard).isEqualTo((1 << shardBits) - 1);
        var fp = hashing.fingerprint(hash);
        assertThat(fp).isZero();
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 14, 30})
    void onlyFingerprintBitsSet(int shardBits) {
        var hashing = new ShardedBinaryLongMap.Hashing(shardBits);

        long hash = 0xFFFF_FFFFL << (32 - shardBits);

        var shard = hashing.shard(hash);
        assertThat(shard).isZero();
        var fp = hashing.fingerprint(hash);
        assertThat(fp).isEqualTo(-1);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 14, 30})
    void singleBitWalk(int shardBits) {
        var hashing = new ShardedBinaryLongMap.Hashing(shardBits);

        var shardStart = 64 - shardBits;
        var fpStart = 32 - shardBits;

        for (int i = 0; i < 64; i++) {
            long hash = 1L << i;
            var shard = hashing.shard(hash);
            var fp = hashing.fingerprint(hash);

            if (i >= shardStart) {
                assertThat(shard).isEqualTo(1 << (i - shardStart));
                assertThat(fp).isZero();
            } else if (fpStart <= i) {
                assertThat(shard).isZero();
                assertThat(fp).isEqualTo(1 << (i - fpStart));
            } else {
                assertThat(shard).isZero();
                assertThat(fp).isZero();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 0, 32})
    void illegalShardBits(int shardBits) {
        assertThatThrownBy(() -> new ShardedBinaryLongMap.Hashing(shardBits))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("1..30");
    }

    // We test different key lengths as XX3 hash has different code paths depending on key length.
    @ParameterizedTest
    @ValueSource(ints = {1, 3, 4, 8, 9, 16, 17, 128, 129, 240, 241, 1024})
    void hashWithRange(int keyLength) {
        int padding = 8;
        int length = keyLength + 2 * padding;

        byte[] bytes = new byte[length];
        for (int i = 0; i < length; i++) {
            bytes[i] = (byte) i;
        }

        long hash = ShardedBinaryLongMap.Hashing.hash(bytes, padding, keyLength);
        byte[] copy = Arrays.copyOfRange(bytes, padding, keyLength + padding);
        long expected = ShardedBinaryLongMap.Hashing.hash(copy, 0, keyLength);

        assertThat(hash).isEqualTo(expected);

        // change padding bytes
        for (int i = 0; i < padding; i++) {
            bytes[i] = (byte) ~bytes[i];
            bytes[keyLength + i + padding] = (byte) ~bytes[keyLength + i + padding];
        }
        long afterPaddingChange = ShardedBinaryLongMap.Hashing.hash(bytes, padding, keyLength);

        assertThat(afterPaddingChange).isEqualTo(expected);
    }

    /**
     * Sequential keys (node-1, node-2, ..., node-n) share a constant prefix
     * and differ only in their last bytes. The shard is taken from the top
     * bits of the hash, so those bits must depend on every byte of the key.
     * A hash without a final avalanche step (e.g. raw FNV-1a) fails this
     * and leaves shards empty.
     */
    @Test
    void evenShardDistributionForSequentialKeys() {
        int keyCount = 1 << 20;
        int shardBits = 14;
        int shardCount = 1 << shardBits;

        var hashing = new ShardedBinaryLongMap.Hashing(shardBits);

        int[] shardSizes = new int[shardCount];

        for (int i = 0; i < keyCount; i++) {
            byte[] key = ("node-" + i).getBytes(StandardCharsets.UTF_8);
            long hash = ShardedBinaryLongMap.Hashing.hash(key, 0, key.length);
            int shard = hashing.shard(hash);
            shardSizes[shard] += 1;
        }

        int expectedMean = keyCount / shardCount;
        var stats = Arrays.stream(shardSizes).summaryStatistics();
        assertThat(stats.getAverage()).isEqualTo(expectedMean);
        // xx3, 2^20 keys: shardBits 14 -> mean 64, min 36, max 99
        assertThat(stats.getMin()).as("empty shard").isPositive();
        assertThat(stats.getMax()).as("largest shard").isLessThan((int) (2 * stats.getAverage()));
    }

    /**
     * The home slot of a key is derived from the top bits of its fingerprint.
     * Within one shard, those bits must still vary, otherwise all keys of the
     * shard cluster in a few slots. This fails if fingerprint and shard bits
     * overlap, because the overlapping bits are constant within a shard.
     */
    @ParameterizedTest
    @ValueSource(ints = {4, 8})
    void evenFingerprintDistributionWithinShards(int shardBits) {
        int keyCount = 1 << 18;
        int bucketBits = 4;
        var hashing = new ShardedBinaryLongMap.Hashing(shardBits);

        // one bucket per (shard, top fingerprint bits)
        int[] bucketSizes = new int[(1 << shardBits) << bucketBits];
        for (int i = 0; i < keyCount; i++) {
            byte[] key = ("node-" + i).getBytes(StandardCharsets.UTF_8);
            long hash = ShardedBinaryLongMap.Hashing.hash(key, 0, key.length);
            int shard = hashing.shard(hash);
            int topFpBits = hashing.fingerprint(hash) >>> (Integer.SIZE - bucketBits);
            bucketSizes[(shard << bucketBits) | topFpBits]++;
        }

        var stats = Arrays.stream(bucketSizes).summaryStatistics();
        // xx3, 2^18 keys: shardBits 4 -> mean 1024, min 941, max 1129
        //                 shardBits 8 -> mean   64, min  36, max   94
        assertThat(stats.getMin()).as("empty (shard, fingerprint) bucket").isPositive();
        assertThat(stats.getMax()).as("largest (shard, fingerprint) bucket").isLessThan((int) (2 * stats.getAverage()));
    }
}
