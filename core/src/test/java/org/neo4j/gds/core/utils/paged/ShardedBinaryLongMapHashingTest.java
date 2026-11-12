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

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ShardedBinaryLongMapHashingTest {

    @ParameterizedTest
    @ValueSource(ints = {1, 14, 31})
    void allOnes(int shardBits) {
        var hashing = new ShardedBinaryLongMap.Hashing(shardBits);

        long hash = -1L;

        var shard = hashing.shard(hash);
        assertThat(shard).isEqualTo((1 << shardBits) - 1);
        var fp = hashing.fingerprint(hash);
        assertThat(fp).isEqualTo(-1);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 14, 31})
    void allZeros(int shardBits) {
        var hashing = new ShardedBinaryLongMap.Hashing(shardBits);

        long hash = 0L;

        var shard = hashing.shard(hash);
        assertThat(shard).isZero();
        var fp = hashing.fingerprint(hash);
        assertThat(fp).isZero();
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 14, 31})
    void onlyShardBitsSet(int shardBits) {
        var hashing = new ShardedBinaryLongMap.Hashing(shardBits);

        long hash = -1L << (64 - shardBits);

        var shard = hashing.shard(hash);
        assertThat(shard).isEqualTo((1 << shardBits) - 1);
        var fp = hashing.fingerprint(hash);
        assertThat(fp).isZero();
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 14, 31})
    void onlyFingerprintBitsSet(int shardBits) {
        var hashing = new ShardedBinaryLongMap.Hashing(shardBits);

        long hash = 0xFFFF_FFFFL << (32 - shardBits);

        var shard = hashing.shard(hash);
        assertThat(shard).isZero();
        var fp = hashing.fingerprint(hash);
        assertThat(fp).isEqualTo(-1);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 14, 31})
    void singleBitWalk(int shardBits) {
        var hashing = new ShardedBinaryLongMap.Hashing(shardBits);

        for (int i = 0; i < 64; i++) {
            long hash = 1L << i;
            var shard = hashing.shard(hash);
            var fp = hashing.fingerprint(hash);

            var shardStart = 64 - shardBits;
            var fpStart = 32 - shardBits;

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
            .hasMessageContaining("1..31");
    }

}
