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
import org.neo4j.gds.mem.BitUtil;

import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongUnaryOperator;

import static org.neo4j.gds.utils.StringFormatting.formatWithLocale;

/**
 * <!-- @formatter:off -->
 * A mapping of binary keys to numeric values.
 * For n keys, the values are in the range of 0 to n (exclusive).
 * Key equality is raw-byte equality.
 * <p>
 * The map is created in two phases:
 * <ol>
 *   <li>Building: threads add keys concurrently with {@link Builder#add(byte[], int, int)},
 *       which returns an intermediate value for each key right away.</li>
 *   <li>Building ends with {@link Builder#build()}, which compacts the intermediate values
 *       into final values and returns the map. The map is immutable and thread-safe for
 *       multiple readers. {@link #valueMapper()} translates intermediate values into
 *       final values.</li>
 * </ol>
 * Keys are distributed over shards by their hash. Three id spaces are involved:
 * <ul>
 *   <li><b>local index</b>: the insertion ordinal of a key within its shard.</li>
 *   <li><b>intermediate value</b>: unique, but not dense. Each shard reserves blocks of
 *       consecutive intermediate values from a global counter, one block per 64 new keys.
 *       A key's intermediate value is the start of its block plus its position in the block.
 *       Only the unused end of each shard's last block is never assigned.</li>
 *   <li><b>final value</b>: dense, {@code 0..n-1}. Full blocks keep their size and are
 *       numbered first, in block id order. The partially filled last blocks of the shards,
 *       the tail blocks, are packed behind them.</li>
 * </ul>
 * <!-- @formatter:on -->
 */
public final class ShardedBinaryLongMap {

    // Indicates that there is no value associated with a given key.
    public static final long VALUE_NOT_FOUND = NodeTranslator.NOT_FOUND;
    // Maximum supported length of a key in bytes.
    public static final int MAX_KEY_LENGTH = 1024;

    // The hash of a key encodes shard id and fingerprint (fp) for the key.
    //
    // The upper bits are used to identify the shard in which the key is stored.
    // The next 32 bits are used to represent the fingerprint (fp) of the key.
    //
    // Given h = hash(key) and s = shardBits
    // shard = h[64-s..63]
    // fp    = h[32-s..63-s]
    //
    // By default, we use 14 bits for the shard, i.e. 16384 shards in total.
    // hash(key) = [63...50|49.........18|17.....0]
    //             [ shard | fingerprint | unused ]
    private static final int DEFAULT_SHARD_BITS = 14;
    private static final int MAX_SHARD_BITS = 30;
    private static final int FP_BITS = 32;

    // A block is a range of BLOCK_SIZE consecutive intermediate values,
    // reserved by a shard from a global counter, one block at a time.
    // Note: Must be a power of 2.
    static final int BLOCK_SIZE = 64;
    // log2(BLOCK_SIZE): localIndex >>> LOG_BLOCK_SIZE is the block index within a shard.
    //                   intermediate value >>> LOG_BLOCK_SIZE is the global block index.
    //                   final value >>> LOG_BLOCK_SIZE is the full-block index.
    private static final int LOG_BLOCK_SIZE = Integer.numberOfTrailingZeros(BLOCK_SIZE);
    // A chunk stores the raw bytes of KEYS_PER_CHUNK keys back to back.
    // Note: Must be a power of 2 and a multiple of BLOCK_SIZE,
    // so that a block never spans two chunks.
    private static final int KEYS_PER_CHUNK = 256;
    // log2(KEYS_PER_CHUNK): localIndex >>> LOG_KEYS_PER_CHUNK is the chunk index within a shard.
    private static final int LOG_KEYS_PER_CHUNK = Integer.numberOfTrailingZeros(KEYS_PER_CHUNK);
    // Initial size of the first chunk's data in bytes, assuming 8 bytes per key.
    // Subsequent chunks are sized based on the previous chunks size.
    private static final int DEFAULT_CHUNK_SIZE = KEYS_PER_CHUNK * 8;

    // Initial number of slots in a shard's table.
    // A slot stores the fingerprint and local index of a key.
    private static final int INITIAL_TABLE_SIZE = 16;
    // The factor by which a table grows.
    private static final float TABLE_GROWTH_FACTOR = 1.25f;
    // The load (occupied slots / slots) above which a table grows.
    private static final float TABLE_GROWTH_THRESHOLD = 0.8f;

    static {
        assert (BitUtil.isPowerOfTwo(BLOCK_SIZE)) : "BLOCK_SIZE must be a power of 2";
        assert (KEYS_PER_CHUNK % BLOCK_SIZE == 0) : "KEYS_PER_CHUNK must be a multiple of BLOCK_SIZE";
    }

    // The number of keys in the map.
    private final long size;
    // Shards storing the keys.
    private final Shard[] shards;
    // The hashing logic used to select the shard for a key.
    private final Hashing hashing;
    // The final value of the first key of each block, indexed by global block id.
    private final long[] blockBase;
    // The owner of each full block, indexed by full-block rank (blockIndex(final value)),
    // encoded as (shardId << 32 | local block index), see pack(int, int).
    private final long[] fullOwner;
    // The first final value of the tail blocks. Smaller values lie in full blocks.
    private final long tailStart;
    // The final value of the first key of each tail block, indexed by tail rank.
    // Ascending, tailIndex(long) binary-searches it.
    private final long[] tailBase;
    // The owner of each tail block, indexed by tail rank,
    // encoded as (shardId << 32 | local block index), see owner(int, int).
    private final long[] tailOwner;
    // The highest intermediate value handed out by the builder, or VALUE_NOT_FOUND if the map is empty.
    private final long highestIntermediateValue;

    private ShardedBinaryLongMap(
        long keyCount,
        Shard[] shards,
        Hashing hashing,
        long[] blockBase,
        long[] fullOwner,
        long tailStart,
        long[] tailBase,
        long[] tailOwner,
        long highestIntermediateValue
    ) {
        this.size = keyCount;
        this.shards = shards;
        this.hashing = hashing;
        this.blockBase = blockBase;
        this.fullOwner = fullOwner;
        this.tailStart = tailStart;
        this.tailBase = tailBase;
        this.tailOwner = tailOwner;
        this.highestIntermediateValue = highestIntermediateValue;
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
     * Returns the highest intermediate value handed out by the builder,
     * or {@code -1} if the map is empty. Every intermediate value is
     * within {@code 0..}{@link #highestIntermediateValue()}.
     *
     * @return highest intermediate value, or -1 if the map is empty
     */
    public long highestIntermediateValue() {
        return this.highestIntermediateValue;
    }

    /**
     * Returns the final value for the given key.
     * See {@link #getValue(byte[], int, int)}.
     *
     * @param key binary key
     * @return final value or {@link #VALUE_NOT_FOUND}
     */
    public long getValue(byte[] key) {
        return getValue(key, 0, key.length);
    }

    /**
     * Returns the final value for the given key, or {@link #VALUE_NOT_FOUND}
     * if the key is not present in the map or if its length is outside
     * {@code 1..}{@link #MAX_KEY_LENGTH}.
     *
     * @param bytes  a byte array containing the key
     * @param offset offset in byte array where the key starts
     * @param length length of the key
     * @return final value or {@link #VALUE_NOT_FOUND}
     * @throws IndexOutOfBoundsException if offset and length are out of bounds of bytes
     */
    public long getValue(byte[] bytes, int offset, int length) {
        Objects.checkFromIndexSize(offset, length, bytes.length);
        if (length == 0 || length > MAX_KEY_LENGTH) {
            return VALUE_NOT_FOUND;
        }

        long hash = Hashing.hash(bytes, offset, length);
        int shard = this.hashing.shard(hash);
        int fp = this.hashing.fingerprint(hash);

        long intermediateValue = this.shards[shard].get(bytes, offset, length, fp);

        return intermediateValue != VALUE_NOT_FOUND
            ? finalValue(intermediateValue)
            : VALUE_NOT_FOUND;
    }

    /**
     * Returns the key for the given value.
     *
     * @param value final value, within {@code 0..size()-1}
     * @return a copy of the key
     * @throws IndexOutOfBoundsException if the value is outside {@code 0..size()-1}
     */
    public byte[] getKey(long value) {
        Objects.checkIndex(value, size);

        long shardAndIndex = shardAndIndex(value);
        int shard = high(shardAndIndex);
        int index = low(shardAndIndex);

        return this.shards[shard].copyKey(index);
    }

    /**
     * Writes the key for the given value into {@code target}, starting at {@code offset}.
     * On success, the key occupies {@code target[offset, offset + length)}.
     * If fewer than {@code length} bytes are left from {@code offset}, nothing is written
     * and {@code -length} is returned. Keys are never empty, so a negative return value
     * always means the buffer is too small.
     *
     * @param value  final value, within {@code 0..size()-1}
     * @param target output buffer
     * @param offset start index in {@code target}, within {@code 0..target.length}
     * @return the key length, or {@code -length} if the buffer is too small
     * @throws IndexOutOfBoundsException if the value or the offset is out of range
     */
    public int getKey(long value, byte[] target, int offset) {
        Objects.checkIndex(value, size);
        Objects.checkIndex(offset, target.length + 1);

        long shardAndIndex = shardAndIndex(value);
        int shard = high(shardAndIndex);
        int index = low(shardAndIndex);

        return this.shards[shard].copyKey(index, target, offset);
    }

    /**
     * Returns the shard and the local index within the shard
     * where the key for the given value is stored.
     *
     * @param value final value, within {@code 0..size()-1}
     * @return shard and local index, packed into a long, see pack(int, int).
     */
    private long shardAndIndex(long value) {
        long owner;
        int inBlock;

        if (value < this.tailStart) {
            // value within full blocks
            var rank = blockIndex(value);
            owner = this.fullOwner[rank];
            inBlock = indexInBlock(value);
        } else {
            // value within tail blocks
            var rank = tailRank(value);
            owner = this.tailOwner[rank];
            long base = this.tailBase[rank];
            inBlock = (int) (value - base);
        }

        int shard = high(owner);
        int block = low(owner);
        int index = (int) (blockStart(block) + inBlock);

        return pack(shard, index);
    }

    /**
     * Returns the floor, i.e., the last tail block whose base is {@code <=} the given value.
     */
    private int tailRank(long value) {
        int i = Arrays.binarySearch(this.tailBase, value);
        return i >= 0 ? i : -i - 2;
    }

    /**
     * A mapper that translates intermediate values returned by
     * {@link Builder#add(byte[], int, int)} into final values.
     * <p>
     * The given value must be non-negative.
     *
     * @return function to map intermediate to final values
     */
    public LongUnaryOperator valueMapper() {
        return this::finalValue;
    }

    /**
     * Creates a new builder.
     *
     * @return empty builder
     */
    public static Builder builder() {
        return new Builder(DEFAULT_SHARD_BITS);
    }

    /**
     * Maps the given intermediate value to its final value.
     */
    private long finalValue(long intermediateValue) {
        int blockIndex = blockIndex(intermediateValue);
        int indexInBlock = indexInBlock(intermediateValue);
        return this.blockBase[blockIndex] + indexInBlock;
    }

    /**
     * Returns the index of the block containing the given id.
     * For a local index this is the shard block, for an intermediate
     * value the global block id and for a final value the full-block rank.
     */
    private static int blockIndex(long id) {
        return (int) (id >>> LOG_BLOCK_SIZE);
    }

    /**
     * Returns the position of an id within its block.
     */
    private static int indexInBlock(long id) {
        return (int) (id & (BLOCK_SIZE - 1));
    }

    /**
     * Returns the first id of the given block, the inverse of {@link #blockIndex(long)}:
     * the first local index of a shard block, the first intermediate value
     * of a global block id, or the first final value of a full-block rank.
     */
    private static long blockStart(int block) {
        return (long) block << LOG_BLOCK_SIZE;
    }

    /**
     * Packs two ints into a long.
     */
    private static long pack(int high, int low) {
        return ((long) high << Integer.SIZE) | (low & 0xFFFF_FFFFL);
    }

    /**
     * Decodes the high word from a packed value.
     */
    private static int high(long packed) {
        return (int) (packed >>> Integer.SIZE);
    }

    /**
     * Decodes the low word from a packed value.
     */
    private static int low(long packed) {
        return (int) packed;
    }

    /**
     * Collects keys concurrently and assigns each distinct key an intermediate value.
     * Intermediate values are unique, but not dense; {@link #build()} compacts them
     * into final values {@code 0..n-1}, see {@link ShardedBinaryLongMap#valueMapper()}.
     */
    public static final class Builder {
        private final Shard[] shards;
        private final Hashing hashing;
        private final AtomicInteger nextBlockId;

        Builder(int shardBits) {
            this.hashing = new Hashing(shardBits);

            int shardCount = 1 << shardBits;
            this.shards = new Shard[shardCount];
            this.nextBlockId = new AtomicInteger(0);
            for (int i = 0; i < shardCount; i++) {
                this.shards[i] = new Shard(nextBlockId);
            }
        }

        /**
         * Adds the key if absent.
         * See {@link #add(byte[], int, int)}.
         *
         * @param key binary key to add
         * @return intermediate value, or {@code -(intermediate value) - 1} if the key exists
         * @throws IllegalArgumentException if the key is empty or longer than {@link #MAX_KEY_LENGTH}
         * @throws IllegalStateException    if called after build()
         * @throws IllegalStateException    if the id space is exhausted
         */
        public long add(byte[] key) {
            return add(key, 0, key.length);
        }

        /**
         * Adds the key if absent and returns its intermediate value.
         * The intermediate value can be translated to the final value
         * with {@link ShardedBinaryLongMap#valueMapper()} once the map has been built.
         * <p>
         * If the key has been added before, nothing is added and the
         * method returns {@code -(intermediate value) - 1} of the existing key.
         * <p>
         * The key bytes are copied; the caller may reuse the array afterwards.
         * <p>
         * The method is thread-safe.
         *
         * @param bytes  a byte array containing the key
         * @param offset offset in byte array where the key starts
         * @param length length of the key
         * @return intermediate value, or {@code -(intermediate value) - 1} if the key exists
         * @throws IndexOutOfBoundsException if offset and length are out of bounds of bytes
         * @throws IllegalArgumentException  if the key is empty or longer than {@link #MAX_KEY_LENGTH}
         * @throws IllegalStateException     if called after build()
         * @throws IllegalStateException     if the id space is exhausted
         */
        public long add(byte[] bytes, int offset, int length) {
            Objects.checkFromIndexSize(offset, length, bytes.length);
            if (length == 0 || length > MAX_KEY_LENGTH) {
                throw new IllegalArgumentException(
                    formatWithLocale(
                        "Invalid key length. Expected length to be in range 1..%d, got length %d",
                        MAX_KEY_LENGTH,
                        length
                    )
                );
            }
            long hash = Hashing.hash(bytes, offset, length);
            int shard = hashing.shard(hash);
            int fp = hashing.fingerprint(hash);

            return this.shards[shard].getOrAdd(bytes, offset, length, fp);
        }

        /**
         * Finalizes the build state and creates an immutable map.
         * Must not be called concurrently with {@link #add(byte[], int, int)}.
         * The builder must not be used after this call.
         *
         * @return final map
         * @throws IllegalStateException if called multiple times
         */
        public ShardedBinaryLongMap build() {
            // Memory model
            //
            // While building, every write to a shard happens in getOrAdd,
            // i.e. while holding the shard's monitor.
            //
            // Step 1 acquires each shard's monitor once. The last unlock by an
            // adding thread happens-before that lock (JLS 17.4.5), so this thread
            // sees all slots, chunks and blocks written to the shard. Setting the
            // sealed flag under the same lock makes every later getOrAdd throw
            // before it touches any state. Once step 1 is done, no other thread
            // writes to the shards and the global block counter no longer changes,
            // so steps 2-4 read and trim the shards without locking.
            //
            // The map holds the shards and the lookup arrays in final fields.
            // Everything written before its constructor returns, including the
            // trims in step 4, is visible to any thread that reaches it through
            // those fields (JLS 17.5), even if the map itself is published
            // without synchronization. Nothing writes to the shards after build,
            // so Shard.get probes the table without locking.
            int shardCount = this.shards.length;
            int blockCount = 0;
            long keyCount = 0L;
            int[] blocksPerShard = new int[shardCount];

            // 1. Count keys and blocks per shard
            for (int shardId = 0; shardId < shardCount; shardId++) {
                var shard = this.shards[shardId];
                // Acquire each shard's monitor once to make all earlier writes visible
                // and to update the sealed flag to reject new write operations.
                synchronized (shard) {
                    if (shard.sealed) {
                        throw new IllegalStateException("build() called more than once");
                    }
                    shard.sealed = true;
                    int nextLocalIndex = shard.nextLocalIndex;
                    int localBlockCount = Math.ceilDiv(nextLocalIndex, BLOCK_SIZE);
                    blocksPerShard[shardId] = localBlockCount;
                    keyCount += nextLocalIndex;
                    blockCount += localBlockCount;
                }
            }
            assert blockCount == this.nextBlockId.get();

            // 2. Find owning shard and store length of each block
            long[] blockOwner = new long[blockCount];
            int[] blockLength = new int[blockCount];
            int fullBlockCount = 0;
            int tailBlockCount = 0;

            for (int shardId = 0; shardId < shardCount; shardId++) {
                var shard = this.shards[shardId];
                int remainder = indexInBlock(shard.nextLocalIndex);
                int localBlockCount = blocksPerShard[shardId];

                for (int blockIndex = 0; blockIndex < localBlockCount; blockIndex++) {
                    // assign block owner
                    int globalBlockId = shard.blocks[blockIndex];
                    blockOwner[globalBlockId] = pack(shardId, blockIndex);
                    // store block length
                    boolean isLast = blockIndex + 1 == localBlockCount;
                    if (isLast && remainder != 0) {
                        blockLength[globalBlockId] = remainder;
                        tailBlockCount++;
                    } else {
                        blockLength[globalBlockId] = BLOCK_SIZE;
                        fullBlockCount++;
                    }
                }
            }

            // 3. Arrange blocks: full blocks first, tail blocks separate
            // *Base arrays are prefix-sums over the block lengths
            long[] blockBase = new long[blockCount];
            long[] fullOwner = new long[fullBlockCount];
            long[] tailBase = new long[tailBlockCount];
            long[] tailOwner = new long[tailBlockCount];

            int fullRank = 0;
            int tailRank = 0;
            long tailStart = blockStart(fullBlockCount);
            long tailNext = tailStart;
            for (int globalBlockId = 0; globalBlockId < blockCount; globalBlockId++) {
                if (blockLength[globalBlockId] == BLOCK_SIZE) {
                    blockBase[globalBlockId] = blockStart(fullRank);
                    fullOwner[fullRank] = blockOwner[globalBlockId];
                    fullRank++;
                } else {
                    blockBase[globalBlockId] = tailNext;
                    tailBase[tailRank] = tailNext;
                    tailOwner[tailRank] = blockOwner[globalBlockId];
                    tailNext += blockLength[globalBlockId];
                    tailRank++;
                }
            }
            assert fullRank + tailRank == blockCount;
            assert tailNext == keyCount;

            // 4. trim slack from building
            for (int shardId = 0; shardId < shardCount; shardId++) {
                var shard = this.shards[shardId];
                // Trim the block array
                int localBlockCount = blocksPerShard[shardId];
                if (localBlockCount < shard.blocks.length) {
                    shard.blocks = Arrays.copyOf(shard.blocks, localBlockCount);
                }
                // Trim data/offsets of last chunk if not full
                int localChunkCount = Math.ceilDiv(shard.nextLocalIndex, KEYS_PER_CHUNK);
                if (localChunkCount > 0) {
                    var last = shard.chunks[localChunkCount - 1];
                    int size = Shard.indexInChunk(shard.nextLocalIndex);
                    if (size > 0) {
                        last.trim(size);
                    }
                }
            }

            // Block ids are assigned in order and every block holds at least one key,
            // so the last block holds the highest intermediate value.
            long highestIntermediateValue = blockCount == 0
                ? VALUE_NOT_FOUND
                : blockStart(blockCount - 1) + blockLength[blockCount - 1] - 1;

            return new ShardedBinaryLongMap(
                keyCount,
                shards,
                hashing,
                blockBase,
                fullOwner,
                tailStart,
                tailBase,
                tailOwner,
                highestIntermediateValue
            );
        }
    }

    /**
     * Holds the keys whose hash falls into this shard: an open-addressing table
     * that maps fingerprints to local indices, the key bytes in chunks, and
     * the global block ids reserved by the shard.
     * <p>
     * A key's local index is its insertion ordinal within the shard.
     * <p>
     * While building, all mutable state is guarded by the shard's monitor
     * ({@code synchronized} on the shard), see {@link #getOrAdd(byte[], int, int, int)}.
     * Once {@link Builder#build()} has sealed the shard, it is read-only,
     * see the memory model notes in {@link Builder#build()}.
     */
    static final class Shard {
        // Global block id counter, shared by all shards of a builder.
        private final AtomicInteger nextBlockId;
        // Open-addressing table, see word(int, int) for the slot layout.
        private long[] slots;
        // Number of occupied slots.
        // TODO: use nextLocalIndex instead
        private int size;
        // Key bytes, KEYS_PER_CHUNK keys per chunk, indexed by chunkIndex(localIndex).
        private KeyChunk[] chunks;
        // Global block id per shard block, indexed by blockIndex(localIndex).
        private int[] blocks;
        // Local index assigned to the next new key.
        private int nextLocalIndex;
        // A flag indicating that the build process started and the shard is sealed.
        // Write operations on a sealed shard are not allowed and lead to an exception.
        // Guarded by the shard's monitor and is set once in build().
        private boolean sealed;

        Shard(AtomicInteger nextBlockId) {
            this.nextBlockId = nextBlockId;
            this.slots = new long[INITIAL_TABLE_SIZE];
            this.size = 0;
            this.chunks = new KeyChunk[1];
            this.blocks = new int[1];
            this.nextLocalIndex = 0;
        }

        /**
         * Looks up the given key within the shard.
         * If the key is absent, it is appended and assigned a new intermediate value.
         * If the key is present, {@code -(intermediate value) - 1} is returned.
         * <p>
         * The method is thread-safe: it holds the shard's monitor for the whole
         * lookup, including table growth, key append and block reservation.
         *
         * @param bytes  bytes containing the key
         * @param offset key offset within bytes
         * @param length key length
         * @param fp     fingerprint of the key
         * @return intermediate value, or {@code -(intermediate value) - 1} if present
         */
        synchronized long getOrAdd(byte[] bytes, int offset, int length, int fp) {
            if (sealed) {
                throw new IllegalStateException("Cannot add keys after build() was called");
            }
            // make space if needed
            if (size + 1 > TABLE_GROWTH_THRESHOLD * this.slots.length) {
                this.slots = growSlots(this.slots);
            }
            long[] slots = this.slots;
            int slot = home(fp, slots.length);
            // linear probing
            while (true) {
                long word = slots[slot];
                // case 1: empty slot
                if (word == 0) {
                    int localIndex = appendKey(bytes, offset, length);
                    this.slots[slot] = word(fp, localIndex);
                    this.size++;
                    return intermediateValue(localIndex);
                }
                // case 2: same fingerprint (candidate)
                if (fp(word) == fp) {
                    int localIndex = localIndex(word);
                    if (keyEquals(localIndex, bytes, offset, length)) {
                        return -intermediateValue(localIndex) - 1;
                    }
                }
                // advance
                slot = nextIndex(slot, slots.length);
            }
        }

        /**
         * Looks up the given key within the shard.
         * If the key is present, its intermediate value is returned.
         * If the key is absent, {@code VALUE_NOT_FOUND} is returned.
         * <p>
         * Must only be called on a built map; safe for concurrent
         * readers since the shard is no longer modified.
         *
         * @param bytes  bytes containing the key
         * @param offset key offset within bytes
         * @param length key length
         * @param fp     fingerprint of the key
         * @return intermediate value, or {@code VALUE_NOT_FOUND} if absent
         */
        long get(byte[] bytes, int offset, int length, int fp) {
            long[] slots = this.slots;
            int slot = home(fp, slots.length);
            // linear probing
            while (true) {
                long word = slots[slot];
                // case 1: empty slot
                if (word == 0) {
                    return VALUE_NOT_FOUND;
                }
                // case 2: same fingerprint (candidate)
                if (fp(word) == fp) {
                    int localIndex = localIndex(word);
                    if (keyEquals(localIndex, bytes, offset, length)) {
                        return intermediateValue(localIndex);
                    }
                }
                // advance
                slot = nextIndex(slot, slots.length);
            }
        }

        /**
         * Assigns the next local index to the key and appends the key bytes to the
         * current chunk. The first key of a block reserves a new global block id,
         * the first key of a chunk opens a new chunk.
         *
         * @param bytes  bytes containing the key
         * @param offset key offset in bytes
         * @param length key length
         * @return local index
         * @throws IllegalStateException if the block id space is exhausted
         */
        int appendKey(byte[] bytes, int offset, int length) {
            int localIndex = this.nextLocalIndex;

            int blockIndex = blockIndex(localIndex);
            int indexInBlock = indexInBlock(localIndex);

            // first key of a new block reserves a global block id
            if (indexInBlock == 0) {
                this.blocks = ensureCapacity(this.blocks, blockIndex + 1);
                // get a new global block id (happens once per BLOCK_SIZE keys).
                // On overflow, the block id and thus the intermediate value turn
                // negative, which add() uses to signal an existing key.
                int nextBlockId = this.nextBlockId.getAndIncrement();
                if (nextBlockId < 0) {
                    throw new IllegalStateException("Too many keys: block id space exhausted");
                }
                this.blocks[blockIndex] = nextBlockId;
            }

            int chunkIndex = chunkIndex(localIndex);
            int indexInChunk = indexInChunk(localIndex);
            // first key of a new chunk creates a new chunk
            if (indexInChunk == 0) {
                this.chunks = ensureCapacity(this.chunks, chunkIndex + 1);
                this.chunks[chunkIndex] = new KeyChunk(initialChunkSize(chunkIndex));
            }
            // insert into chunk
            this.chunks[chunkIndex].append(indexInChunk, bytes, offset, length);

            // trim chunk if full
            if (indexInChunk == KEYS_PER_CHUNK - 1) {
                this.chunks[chunkIndex].trim(KEYS_PER_CHUNK);
            }

            // only increment if the append operation was successful
            this.nextLocalIndex++;

            return localIndex;
        }

        /**
         * Returns the initial data size in bytes for the chunk at the given index:
         * the bytes used by the previous chunk, or the default for the first chunk.
         * Assuming keys of similar length, the new chunk then rarely needs to grow.
         *
         * @param chunkIndex index of the chunk to create
         * @return initial data size in bytes
         */
        int initialChunkSize(int chunkIndex) {
            return chunkIndex == 0
                ? DEFAULT_CHUNK_SIZE
                : this.chunks[chunkIndex - 1].offsets[KEYS_PER_CHUNK];
        }

        /**
         * Computes the intermediate value for the given local index:
         * {@code blocks[blockIndex] * BLOCK_SIZE + indexInBlock}.
         *
         * @param localIndex local index of a key in this shard
         * @return intermediate value
         */
        long intermediateValue(int localIndex) {
            int blockIndex = blockIndex(localIndex);
            int globalBlockId = this.blocks[blockIndex];
            long globalBlockOffset = blockStart(globalBlockId);
            return globalBlockOffset + indexInBlock(localIndex);
        }

        /**
         * Checks if the key stored at the local index equals the given key.
         *
         * @param localIndex local index of the stored key
         * @param bytes      bytes containing the given key
         * @param offset     key offset in bytes
         * @param length     key length
         * @return true iff both keys have the same length and bytes
         */
        boolean keyEquals(int localIndex, byte[] bytes, int offset, int length) {
            int chunkIndex = chunkIndex(localIndex);
            int indexInChunk = indexInChunk(localIndex);

            return this.chunks[chunkIndex].keyEquals(indexInChunk, bytes, offset, length);
        }

        /**
         * Returns the given array if it holds at least length elements,
         * otherwise a copy grown by 1.5x, or to length if that is larger.
         */
        static int[] ensureCapacity(int[] array, int length) {
            if (array.length < length) {
                int newLength = Math.max(array.length + (array.length / 2), length);
                return Arrays.copyOf(array, newLength);
            }
            return array;
        }

        /**
         * Returns the given array if it holds at least length elements,
         * otherwise a copy grown by 1.5x, or to length if that is larger.
         */
        static KeyChunk[] ensureCapacity(KeyChunk[] array, int length) {
            if (array.length < length) {
                int newLength = Math.max(array.length + (array.length / 2), length);
                return Arrays.copyOf(array, newLength);
            }
            return array;
        }

        /**
         * Returns a new table, {@link #TABLE_GROWTH_FACTOR} times larger, holding all
         * entries of the given table. Each entry is placed at its new home slot, or the
         * next empty slot after it. Entries are not compared, since they are distinct.
         *
         * @param slots table to grow
         * @return new, larger table
         */
        static long[] growSlots(long[] slots) {
            int newLength = (int) (slots.length * TABLE_GROWTH_FACTOR);
            long[] newSlots = new long[newLength];

            for (long word : slots) {
                if (word == 0) {
                    continue;
                }
                int probe = home(fp(word), newLength);

                while (newSlots[probe] != 0) {
                    probe = nextIndex(probe, newLength);
                }
                newSlots[probe] = word;
            }

            return newSlots;
        }

        /**
         * Compares and wraps the given index according to length.
         *
         * @param index  the current index
         * @param length the length to wrap at
         * @return new index wrapped around length
         */
        static int nextIndex(int index, int length) {
            return index + 1 == length ? 0 : index + 1;
        }

        /**
         * Computes the home slot using Lemire's fastrange, which maps the
         * unsigned fingerprint from {@code [0, 2^32)} to {@code [0, capacity)}.
         * Unlike a power-of-two mask, it works for any capacity.
         *
         * @param fp       fingerprint
         * @param capacity number of slots in the table
         * @return home slot for fp
         * @see <a href="https://github.com/lemire/fastrange">fastrange</a>
         */
        static int home(int fp, int capacity) {
            return (int) (((fp & 0xFFFF_FFFFL) * capacity) >>> 32);
        }

        /**
         * Packs a fingerprint and a local index into a slot word:
         * {@code fp << 32 | (localIndex + 1)}. The {@code + 1} makes every
         * occupied slot non-zero, so 0 marks an empty slot, even for {@code fp == 0}.
         */
        static long word(int fp, int localIndex) {
            return ((long) fp << 32) | ((localIndex + 1) & 0xFFFF_FFFFL);
        }

        /**
         * Extracts the fingerprint from the given slot word.
         */
        static int fp(long word) {
            return (int) (word >>> 32);
        }

        /**
         * Extracts the local index from the given occupied slot word.
         */
        static int localIndex(long word) {
            return (int) (word & 0xFFFF_FFFFL) - 1;
        }

        /**
         * Returns the index of the chunk that stores the key with the given local index.
         */
        static int chunkIndex(int localIndex) {
            return localIndex >>> LOG_KEYS_PER_CHUNK;
        }

        /**
         * Returns the index of a key within a chunk.
         */
        static int indexInChunk(int localIndex) {
            return localIndex & (KEYS_PER_CHUNK - 1);
        }

        /**
         * Returns a copy of the key associated with the local index.
         */
        byte[] copyKey(int localIndex) {
            var chunkIndex = chunkIndex(localIndex);
            var indexInChunk = indexInChunk(localIndex);
            var chunk = this.chunks[chunkIndex];

            return Arrays.copyOfRange(
                chunk.data,
                chunk.offsets[indexInChunk],
                chunk.offsets[indexInChunk + 1]
            );
        }

        /**
         * Copies the key into target at offset; returns its length, or -length if it does not fit.
         */
        int copyKey(int localIndex, byte[] target, int offset) {
            var chunkIndex = chunkIndex(localIndex);
            var indexInChunk = indexInChunk(localIndex);
            var chunk = this.chunks[chunkIndex];

            int from = chunk.offsets[indexInChunk];
            int to = chunk.offsets[indexInChunk + 1];
            int length = to - from;

            if (length > target.length - offset) {
                return -length;
            }

            System.arraycopy(chunk.data, from, target, offset, length);

            return length;
        }
    }

    /**
     * Stores up to {@link #KEYS_PER_CHUNK} variable-length keys in the
     * Arrow VarBinary layout: the key bytes back to back in {@code data},
     * and key {@code i} at {@code data[offsets[i]..offsets[i + 1])}.
     * Offsets are relative to the chunk, {@code offsets[0] == 0}.
     */
    static final class KeyChunk {
        // Key bytes, back to back. Grows as keys are appended.
        private byte[] data;
        // Offsets into data; at most KEYS_PER_CHUNK + 1.
        private int[] offsets;

        private KeyChunk(int initialSize) {
            this.data = new byte[initialSize];
            this.offsets = new int[KEYS_PER_CHUNK + 1];
        }

        /**
         * Stores the key at the given index.
         * The index must be the next free index of the chunk.
         */
        void append(int index, byte[] bytes, int offset, int length) {
            int start = this.offsets[index];
            ensureCapacity(start + length);
            System.arraycopy(bytes, offset, this.data, start, length);
            this.offsets[index + 1] = start + length;
        }

        /**
         * Checks if the key at the given index has the same length and bytes as the given key.
         */
        boolean keyEquals(int index, byte[] bytes, int offset, int length) {
            int start = this.offsets[index];
            int limit = this.offsets[index + 1];

            return limit - start == length && Arrays.equals(this.data, start, limit, bytes, offset, offset + length);
        }

        /**
         * Ensures that data holds at least length bytes, growing it by 1.5x if needed.
         */
        void ensureCapacity(int length) {
            assert length <= MAX_KEY_LENGTH * KEYS_PER_CHUNK; // a chunk never exceeds 256 KiB

            if (data.length < length) {
                int newLength = Math.clamp(
                    data.length + (data.length / 2),
                    length,
                    MAX_KEY_LENGTH * KEYS_PER_CHUNK
                );
                this.data = Arrays.copyOf(this.data, newLength);
            }
        }

        /**
         * Shrinks the data buffer and offsets to the given size.
         * The size is the number of keys in the chunk.
         */
        void trim(int size) {
            if (this.offsets[size] < this.data.length) {
                this.data = Arrays.copyOf(this.data, this.offsets[size]);
            }
            if (this.offsets.length > size + 1) {
                this.offsets = Arrays.copyOf(this.offsets, size + 1);
            }
        }
    }

    /**
     * Derives shard and fingerprint from a single 64-bit XXH3 hash of the key.
     * See the bit layout next to {@link #DEFAULT_SHARD_BITS}.
     */
    static final class Hashing {
        private static final LongHashFunction XX3 = LongHashFunction.xx3();

        private final int shardShift;
        private final int fpShift;

        Hashing(int shardBits) {
            if (shardBits < 1 || shardBits > MAX_SHARD_BITS) {
                throw new IllegalArgumentException(
                    formatWithLocale(
                        "shard bits must be within 1..%d, was %d",
                        MAX_SHARD_BITS,
                        shardBits
                    )
                );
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
