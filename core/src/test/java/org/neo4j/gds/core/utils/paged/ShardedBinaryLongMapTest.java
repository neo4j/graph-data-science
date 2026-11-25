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
import java.util.Arrays;
import java.util.BitSet;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.gds.core.utils.paged.ShardedBinaryLongMap.MAX_KEY_LENGTH;
import static org.neo4j.gds.core.utils.paged.ShardedBinaryLongMap.VALUE_NOT_FOUND;

class ShardedBinaryLongMapTest {

    // Used with 2 and 16 shards (see manyKeysGetDenseValues), so that every
    // shard spans many full blocks and chunks, and intermediate values
    // differ from final values.
    private static final int MANY_KEYS = 1 << 20;

    @Test
    void emptyMap() {
        var map = builder().build();

        assertThat(map.size()).isZero();
        assertThat(map.highestIntermediateValue()).isEqualTo(-1);
        assertThatThrownBy(() -> map.getKey(0)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThat(map.getValue(new byte[0])).isEqualTo(VALUE_NOT_FOUND);
        assertThat(map.getValue(bytes("foo"))).isEqualTo(VALUE_NOT_FOUND);
    }

    @Test
    void addSingleKey() {
        byte[] originalId = bytes("foobar");
        var builder = builder();
        long intermediateId = builder.add(originalId);
        assertThat(intermediateId).isGreaterThanOrEqualTo(0);
        var map = builder.build();

        assertThat(map.size()).isEqualTo(1);
        assertThat(map.highestIntermediateValue()).isEqualTo(intermediateId);
        var internalId = map.valueMapper().applyAsLong(intermediateId);
        assertThat(map.getValue(originalId)).isEqualTo(internalId);
        assertThat(map.getKey(internalId)).isEqualTo(originalId);
    }

    @Test
    void highestIntermediateValueIsMaxIntermediateValue() {
        var builder = builder();
        long highest = -1;
        for (int i = 0; i < 1000; i++) {
            long intermediate = builder.add(key(i));
            assertThat(intermediate).isNotNegative();
            highest = Math.max(highest, intermediate);
        }
        // adding an existing key does not hand out a new intermediate value
        assertThat(builder.add(key(0))).isNegative();
        var map = builder.build();

        assertThat(map.highestIntermediateValue()).isEqualTo(highest);
    }

    @Test
    void getKeyRejectsOutOfRangeValues() {
        var builder = builder();
        builder.add(bytes("foo"));
        var map = builder.build();

        assertThatThrownBy(() -> map.getKey(-1)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> map.getKey(1)).isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    void addExistingKeyReturnsEncodedIntermediateValue() {
        var builder = builder();
        long first = builder.add(bytes("foo"));
        // equal content, different array instance
        long second = builder.add(bytes("foo"));

        assertThat(first).isNotNegative();
        assertThat(second).isEqualTo(-first - 1);
        assertThat(builder.build().size()).isEqualTo(1);
    }

    @Test
    void getValueMissesOnNonEmptyMap() {
        var builder = builder();
        builder.add(bytes("foo"));
        var map = builder.build();

        assertThat(map.getValue(bytes("bar"))).isEqualTo(VALUE_NOT_FOUND);
        assertThat(map.getValue(bytes("fo"))).isEqualTo(VALUE_NOT_FOUND);
        assertThat(map.getValue(bytes("fooo"))).isEqualTo(VALUE_NOT_FOUND);
        assertThat(map.getValue(new byte[0])).isEqualTo(VALUE_NOT_FOUND);
    }

    @Test
    void addCopiesKeyBytes() {
        byte[] key = bytes("foo");
        var builder = builder();
        long intermediate = builder.add(key);
        // importers reuse their buffers
        Arrays.fill(key, (byte) 'x');
        var map = builder.build();

        long value = map.valueMapper().applyAsLong(intermediate);
        assertThat(map.getValue(bytes("foo"))).isEqualTo(value);
        assertThat(map.getValue(bytes("xxx"))).isEqualTo(VALUE_NOT_FOUND);
        assertThat(map.getKey(value)).isEqualTo(bytes("foo"));
    }

    @Test
    void getKeyReturnsCopy() {
        var builder = builder();
        builder.add(bytes("foo"));
        var map = builder.build();

        long value = map.getValue(bytes("foo"));
        Arrays.fill(map.getKey(value), (byte) 'x');

        assertThat(map.getKey(value)).isEqualTo(bytes("foo"));
        assertThat(map.getValue(bytes("foo"))).isEqualTo(value);
    }

    @Test
    void getKeyIntoBufferWritesAtOffset() {
        var builder = builder();
        builder.add(bytes("foo"));
        var map = builder.build();
        long value = map.getValue(bytes("foo"));

        byte[] target = bytes("________");
        assertThat(map.getKey(value, target, 2)).isEqualTo(3);
        // the key occupies target[2, 5), the rest is untouched
        assertThat(target).isEqualTo(bytes("__foo___"));
    }

    @Test
    void getKeyIntoBufferFitsExactly() {
        var builder = builder();
        builder.add(bytes("foo"));
        var map = builder.build();
        long value = map.getValue(bytes("foo"));

        byte[] target = bytes("_____");
        assertThat(map.getKey(value, target, 2)).isEqualTo(3);
        assertThat(target).isEqualTo(bytes("__foo"));

        byte[] exact = new byte[3];
        assertThat(map.getKey(value, exact, 0)).isEqualTo(3);
        assertThat(exact).isEqualTo(bytes("foo"));
    }

    @ParameterizedTest
    @ValueSource(ints = {3, 4, 5})
    void getKeyIntoBufferReturnsNegativeLengthIfTooSmall(int offset) {
        var builder = builder();
        builder.add(bytes("foo"));
        var map = builder.build();
        long value = map.getValue(bytes("foo"));

        // 2, 1 and 0 bytes left from offset, the key needs 3
        byte[] target = bytes("_____");
        assertThat(map.getKey(value, target, offset)).isEqualTo(-3);
        // nothing is written
        assertThat(target).isEqualTo(bytes("_____"));

        assertThat(map.getKey(value, new byte[0], 0)).isEqualTo(-3);
    }

    @Test
    void getKeyIntoBufferRejectsOutOfRangeValues() {
        var builder = builder();
        builder.add(bytes("foo"));
        var map = builder.build();
        byte[] target = new byte[MAX_KEY_LENGTH];

        assertThatThrownBy(() -> map.getKey(-1, target, 0)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> map.getKey(1, target, 0)).isInstanceOf(IndexOutOfBoundsException.class);

        var empty = builder().build();
        assertThatThrownBy(() -> empty.getKey(0, target, 0)).isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    void getKeyIntoBufferRejectsOutOfRangeOffsets() {
        var builder = builder();
        builder.add(bytes("foo"));
        var map = builder.build();
        long value = map.getValue(bytes("foo"));
        byte[] target = new byte[8];

        assertThatThrownBy(() -> map.getKey(value, target, -1)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> map.getKey(value, target, 9)).isInstanceOf(IndexOutOfBoundsException.class);
        // offset == target.length is in range: no space left
        assertThat(map.getKey(value, target, 8)).isEqualTo(-3);
    }

    @Test
    void getKeyIntoBufferOfMaxLength() {
        byte[] key = new byte[MAX_KEY_LENGTH];
        Arrays.fill(key, (byte) 'k');
        var builder = builder();
        builder.add(key);
        var map = builder.build();
        long value = map.getValue(key);

        byte[] target = new byte[MAX_KEY_LENGTH];
        assertThat(map.getKey(value, target, 0)).isEqualTo(MAX_KEY_LENGTH);
        assertThat(target).isEqualTo(key);
        assertThat(map.getKey(value, target, 1)).isEqualTo(-MAX_KEY_LENGTH);
    }

    @Test
    void getKeyIntoBufferAppendsAndGrows() {
        var builder = builder();
        int keyCount = 100;
        for (int i = 0; i < keyCount; i++) {
            builder.add(key(i));
        }
        var map = builder.build();

        // an export appends all keys into one buffer, Arrow VarBinary style,
        // and grows the buffer whenever a key does not fit
        byte[] data = new byte[4];
        int[] offsets = new int[keyCount + 1];
        for (int value = 0; value < keyCount; value++) {
            int length = map.getKey(value, data, offsets[value]);
            if (length < 0) {
                data = Arrays.copyOf(data, Math.max(2 * data.length, offsets[value] - length));
                length = map.getKey(value, data, offsets[value]);
            }
            assertThat(length).as("length of key %d", value).isPositive();
            offsets[value + 1] = offsets[value] + length;
        }

        for (int value = 0; value < keyCount; value++) {
            assertThat(Arrays.copyOfRange(data, offsets[value], offsets[value + 1]))
                .as("key of value %d", value)
                .isEqualTo(map.getKey(value));
        }
    }

    @Test
    void keysAreComparedOnAllBytes() {
        byte[][] keys = {
            bytes("a"),
            bytes("ab"),
            bytes("abc"),
            bytes("b"),
            bytes("ba"),
            {0},
            {0, 0},
            {0, 0, 0},
            {(byte) 0xFF},
            {(byte) 0xFF, 0},
            {0, (byte) 0xFF},
        };
        var builder = builder();
        long[] intermediates = new long[keys.length];
        for (int i = 0; i < keys.length; i++) {
            intermediates[i] = builder.add(keys[i]);
            assertThat(intermediates[i]).as("key %d is new", i).isNotNegative();
        }
        var map = builder.build();

        assertThat(map.size()).isEqualTo(keys.length);
        var mapper = map.valueMapper();
        for (int i = 0; i < keys.length; i++) {
            long value = mapper.applyAsLong(intermediates[i]);
            assertThat(map.getValue(keys[i])).as("value of key %d", i).isEqualTo(value);
            assertThat(map.getKey(value)).as("key of value %d", value).isEqualTo(keys[i]);
        }
        assertThat(map.getValue(bytes("abcd"))).isEqualTo(VALUE_NOT_FOUND);
        assertThat(map.getValue(new byte[]{0, 0, 0, 0})).isEqualTo(VALUE_NOT_FOUND);
    }

    @Test
    void addAndGetWithOffset() {
        byte[] buffer = bytes("xxfooyy");
        var builder = builder();
        long intermediate = builder.add(buffer, 2, 3);
        var map = builder.build();

        long value = map.valueMapper().applyAsLong(intermediate);
        assertThat(map.size()).isEqualTo(1);
        assertThat(map.getValue(bytes("foo"))).isEqualTo(value);
        assertThat(map.getValue(bytes("__foo"), 2, 3)).isEqualTo(value);
        assertThat(map.getValue(buffer, 2, 2)).isEqualTo(VALUE_NOT_FOUND);
        assertThat(map.getValue(buffer, 1, 3)).isEqualTo(VALUE_NOT_FOUND);
        assertThat(map.getKey(value)).isEqualTo(bytes("foo"));
    }

    @Test
    void rejectsOutOfBoundsRanges() {
        byte[] buffer = bytes("foo");
        var builder = builder();

        assertThatThrownBy(() -> builder.add(buffer, 1, 3)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> builder.add(buffer, -1, 2)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> builder.add(buffer, 0, -1)).isInstanceOf(IndexOutOfBoundsException.class);

        var map = builder.build();
        assertThat(map.size()).isZero();
        assertThatThrownBy(() -> map.getValue(buffer, 1, 3)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> map.getValue(buffer, -1, 2)).isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    void rejectsEmptyKey() {
        var builder = builder();

        assertThatThrownBy(() -> builder.add(new byte[0]))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("got length 0");
        assertThatThrownBy(() -> builder.add(bytes("foo"), 1, 0))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void acceptsKeyOfMaxLength() {
        byte[] key = new byte[MAX_KEY_LENGTH];
        Arrays.fill(key, (byte) 'k');
        var builder = builder();
        long intermediate = builder.add(key);
        var map = builder.build();

        long value = map.valueMapper().applyAsLong(intermediate);
        assertThat(map.getValue(key)).isEqualTo(value);
        assertThat(map.getKey(value)).isEqualTo(key);
    }

    @Test
    void rejectsKeyLongerThanMaxLength() {
        var builder = builder();

        assertThatThrownBy(() -> builder.add(new byte[MAX_KEY_LENGTH + 1]))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining(String.valueOf(MAX_KEY_LENGTH))
            .hasMessageContaining(String.valueOf(MAX_KEY_LENGTH + 1));
        assertThat(builder.build().size()).isZero();
    }

    @Test
    void getValueReturnsNotFoundForInvalidKeyLengths() {
        // a stored key of max length, so that the over-long probe below
        // starts with the bytes of an existing key
        byte[] stored = new byte[MAX_KEY_LENGTH];
        Arrays.fill(stored, (byte) 'k');
        var builder = builder();
        builder.add(stored);
        var map = builder.build();

        byte[] tooLong = Arrays.copyOf(stored, MAX_KEY_LENGTH + 1);
        tooLong[MAX_KEY_LENGTH] = 'k';

        // lookups never throw for invalid lengths
        assertThat(map.getValue(new byte[0])).isEqualTo(VALUE_NOT_FOUND);
        assertThat(map.getValue(stored, 3, 0)).isEqualTo(VALUE_NOT_FOUND);
        assertThat(map.getValue(tooLong)).isEqualTo(VALUE_NOT_FOUND);
        assertThat(map.getValue(tooLong, 0, MAX_KEY_LENGTH + 1)).isEqualTo(VALUE_NOT_FOUND);

        // the range check still comes first
        assertThatThrownBy(() -> map.getValue(stored, 0, MAX_KEY_LENGTH + 1))
            .isInstanceOf(IndexOutOfBoundsException.class);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 4})
    void manyKeysGetDenseValues(int shardBits) {
        var builder = new ShardedBinaryLongMap.Builder(shardBits);
        long[] intermediates = new long[MANY_KEYS];
        for (int i = 0; i < MANY_KEYS; i++) {
            intermediates[i] = builder.add(key(i));
        }
        var map = builder.build();

        assertThat(map.size()).isEqualTo(MANY_KEYS);
        assertDenseAndBidirectional(map, intermediates);
        assertThat(map.getValue(key(MANY_KEYS))).isEqualTo(VALUE_NOT_FOUND);
    }

    @Test
    void concurrentAddsOfOverlappingKeys() {
        int threads = 4;
        int keyCount = 1 << 18;
        var builder = builder();
        long[][] results = new long[threads][keyCount];

        // every thread adds every key, starting at a different offset,
        // so that each key is contended by several threads
        var tasks = IntStream.range(0, threads).mapToObj(thread -> (Runnable) () -> {
            int start = thread * (keyCount / threads);
            for (int i = 0; i < keyCount; i++) {
                int k = (start + i) % keyCount;
                results[thread][k] = builder.add(key(k));
            }
        }).toList();
        ParallelUtil.run(tasks);

        var map = builder.build();
        assertThat(map.size()).isEqualTo(keyCount);

        long[] intermediates = new long[keyCount];
        for (int k = 0; k < keyCount; k++) {
            int newCount = 0;
            long intermediate = -1;
            for (int thread = 0; thread < threads; thread++) {
                long result = results[thread][k];
                if (result >= 0) {
                    newCount++;
                    intermediate = result;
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
        assertDenseAndBidirectional(map, intermediates);
    }

    /**
     * Key {@code i} is {@code key(i)}, its intermediate value is {@code intermediates[i]}.
     * Asserts that the final values are a permutation of {@code 0..n-1}
     * and that both directions agree, for both {@code getKey} overloads.
     */
    private static void assertDenseAndBidirectional(ShardedBinaryLongMap map, long[] intermediates) {
        var mapper = map.valueMapper();
        var seen = new BitSet(intermediates.length);
        byte[] target = new byte[MAX_KEY_LENGTH];
        for (int i = 0; i < intermediates.length; i++) {
            long value = mapper.applyAsLong(intermediates[i]);
            assertThat(value).as("final value of key %d", i).isBetween(0L, intermediates.length - 1L);
            assertThat(seen.get((int) value)).as("final value %d assigned twice", value).isFalse();
            seen.set((int) value);
            assertThat(map.getValue(key(i))).as("value of key %d", i).isEqualTo(value);
            byte[] key = key(i);
            assertThat(map.getKey(value)).as("key of value %d", value).isEqualTo(key);
            assertThat(map.getKey(value, target, 0)).as("key length of value %d", value).isEqualTo(key.length);
            assertThat(Arrays.equals(target, 0, key.length, key, 0, key.length))
                .as("key of value %d in buffer", value)
                .isTrue();
        }
        assertThat(seen.cardinality()).isEqualTo(intermediates.length);
    }

    private static ShardedBinaryLongMap.Builder builder() {
        return ShardedBinaryLongMap.builder();
    }

    private static byte[] key(int i) {
        return bytes("node-" + i);
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
