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

import net.openhft.hashing.LongHashFunction;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.core.concurrency.Concurrency;

import java.util.Objects;
import java.util.function.LongUnaryOperator;

import static org.neo4j.gds.utils.StringFormatting.formatWithLocale;

/**
 * A mapping of binary keys to numeric values.
 * For n keys, the values are in the range of 0 to n (exclusive).
 * <p>
 * The mapping is immutable and thread-safe for multiple readers.
 * Key equality is raw-byte equality.
 */
public final class ShardedBinaryLongMap {

    public static final long VALUE_NOT_FOUND = NodeTranslator.NOT_FOUND;
    public static final int MAX_KEY_LENGTH = 1024;

    private final long size;

    private ShardedBinaryLongMap(long size) {
        this.size = size;
    }

    /**
     * Number of keys stored in the map.
     *
     * @return number of keys
     */
    public long size() {
        return this.size;
    }

    /**
     * See {@link org.neo4j.gds.core.utils.paged.ShardedBinaryLongMap#getValue(byte[], int, int)}
     *
     * @param key binary key
     * @return final value or {@link org.neo4j.gds.api.nodes.NodeTranslator#NOT_FOUND}
     */
    public long getValue(byte[] key) {
        return getValue(key, 0, key.length);
    }

    /**
     * Returns the final value for the given key, or
     * {@link org.neo4j.gds.api.nodes.NodeTranslator#NOT_FOUND}
     * if the key is not present in the map or if
     * the given key length is out of the supported range.
     *
     * @param bytes  a byte array containing the key
     * @param offset offset in byte array where the key starts
     * @param length length of the key
     * @return final value or {@link org.neo4j.gds.api.nodes.NodeTranslator#NOT_FOUND}
     * @throws java.lang.IndexOutOfBoundsException if offset / length are invalid
     */
    public long getValue(byte[] bytes, int offset, int length) {
        Objects.checkFromIndexSize(offset, length, bytes.length);
        if (length == 0 || length > MAX_KEY_LENGTH) {
            return VALUE_NOT_FOUND;
        }
        return VALUE_NOT_FOUND;
    }

    /**
     * Returns the key for the given value.
     *
     * @param value value, within 0..size()-1
     * @return a copy of the key
     * @throws java.lang.IndexOutOfBoundsException if the value is outside 0..size()-1
     */
    public byte[] getKey(long value) {
        Objects.checkIndex(value, size);
        throw new UnsupportedOperationException("not yet implemented");
    }

    /**
     * A mapper that can be used to translate intermediate
     * values returned by the {@code Builder} into final values.
     *
     * @return function to map intermediate to final values
     */
    public LongUnaryOperator valueMapper() {
        return i -> i;
    }

    public static Builder builder(Concurrency concurrency) {
        return new Builder(concurrency);
    }

    public static final class Builder {
        private final Concurrency concurrency;

        Builder(Concurrency concurrency) {
            this.concurrency = concurrency;
        }

        /**
         * See {@link Builder#add(byte[], int, int)}
         *
         * @param key binary key to add
         * @return intermediate value or {@code -(intermediate value) - 1} if key exists
         */
        public long add(byte[] key) {
            return add(key, 0, key.length);
        }

        /**
         * Adds the key to the map and returns an intermediate value.
         * The intermediate value can be translated to the final value
         * once the map has been built.
         * <p>
         * If the key has been added before and is already assigned
         * to a value, the value returned will be {@code -(intermediate value) - 1}.
         * <p>
         * Note that the bytes are copied to the underlying storage.
         * <p>
         * The method is thread-safe.
         *
         * @param bytes  a byte array containing the key
         * @param offset offset in byte array where the key starts
         * @param length length of the key
         * @return intermediate value or {@code -(intermediate value) - 1} if key exists
         * @throws java.lang.IllegalArgumentException if key is empty or exceeds {@link org.neo4j.gds.core.utils.paged.ShardedBinaryLongMap#MAX_KEY_LENGTH}
         */
        public long add(byte[] bytes, int offset, int length) {
            Objects.checkFromIndexSize(offset, length, bytes.length);
            if (length == 0 || length > MAX_KEY_LENGTH) {
                throw new IllegalArgumentException(formatWithLocale(
                    "Invalid key length. Expected length to be in range 1..%d, got length %d",
                    MAX_KEY_LENGTH,
                    length
                ));
            }
            return 0;
        }

        /**
         * Finalizes building the map.
         * Must not be called concurrently with the {@link Builder#add(byte[], int, int)} operation.
         * Once built, the builder must not be used afterwards.
         *
         * @return final map
         */
        public ShardedBinaryLongMap build() {
            return new ShardedBinaryLongMap(0);
        }
    }

    static final class Hashing {
        private static final LongHashFunction XX3 = LongHashFunction.xx3();
        // The hash of a key encodes shard id and fingerprint for the key.
        // Given h = hash(key) and s = shardBits
        // shard = h[64-s..63]
        // fp    = h[32-s..63-s]
        private static final int DEFAULT_SHARD_BITS = 14;
        private static final int MAX_SHARD_BITS = 31;
        private static final int FP_BITS = 32;

        private final int shardShift;
        private final int fpShift;

        Hashing() {
            this(DEFAULT_SHARD_BITS);
        }

        Hashing(int shardBits) {
            if (shardBits < 1 || shardBits > MAX_SHARD_BITS) {
                throw new IllegalArgumentException(formatWithLocale(
                    "shard bits must be within 1..%d, was %d",
                    MAX_SHARD_BITS,
                    shardBits
                ));
            }
            this.shardShift = Long.SIZE - shardBits;
            this.fpShift = Long.SIZE - shardBits - FP_BITS;
        }

        static long hash(byte[] bytes, int offset, int length) {
            return XX3.hashBytes(bytes, offset, length);
        }

        int shard(long hash) {
            return (int) (hash >>> shardShift);
        }

        int fingerprint(long hash) {
            return (int) (hash >>> fpShift);
        }
    }
}
