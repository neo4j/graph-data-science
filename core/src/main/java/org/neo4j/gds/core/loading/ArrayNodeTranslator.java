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
package org.neo4j.gds.core.loading;

import com.carrotsearch.hppc.BitSet;
import com.carrotsearch.hppc.BitSetIterator;
import org.neo4j.gds.api.nodes.FilterableNodeTranslator;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.collections.ha.HugeLongArray;
import org.neo4j.gds.collections.hsa.HugeSparseCollections;
import org.neo4j.gds.collections.hsa.HugeSparseLongArray;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.mem.Estimate;
import org.neo4j.gds.mem.MemoryEstimation;
import org.neo4j.gds.mem.MemoryEstimations;
import org.neo4j.gds.mem.MemoryRange;

/**
 * This is basically a long to int mapper. It sorts the id's in ascending order so its
 * guaranteed that there is no ID greater then nextGraphId / capacity
 */
public class ArrayNodeTranslator implements FilterableNodeTranslator {

    private static final MemoryEstimation ESTIMATION = MemoryEstimations
        .builder(ArrayNodeTranslator.class)
        .perNode("Neo4j identifiers", HugeLongArray::memoryEstimation)
        .rangePerGraphDimension(
            "Mapping from Neo4j identifiers to internal identifiers",
            (dimensions, concurrency) -> HugeSparseCollections.estimateLong(
                dimensions.highestPossibleNodeCount(),
                dimensions.nodeCount()
            )
        )
        .perGraphDimension(
            "Node Label BitSets",
            (dimensions, concurrency) -> MemoryRange
                .of(dimensions.estimationNodeLabelCount() * Estimate.sizeOfBitset(dimensions.nodeCount()))
        )
        .build();

    private final long nodeCount;
    private final long highestNeoId;

    private final HugeLongArray internalToOriginalIds;
    private final HugeSparseLongArray originalToInternalIds;

    public static MemoryEstimation memoryEstimation() {
        return ESTIMATION;
    }

    /**
     * initialize the map with pre-built sub arrays
     */
    public ArrayNodeTranslator(
        HugeLongArray internalToOriginalIds,
        HugeSparseLongArray originalToInternalIds,
        long nodeCount,
        long highestNeoId
    ) {
        this.internalToOriginalIds = internalToOriginalIds;
        this.originalToInternalIds = originalToInternalIds;
        this.nodeCount = nodeCount;
        this.highestNeoId = highestNeoId;
    }

    @Override
    public long toMappedNodeId(long originalNodeId) {
        return originalToInternalIds.get(originalNodeId);
    }

    @Override
    public String typeId() {
        return ArrayNodeTranslatorBuilder.ID;
    }

    @Override
    public long toOriginalNodeId(long mappedNodeId) {
        return internalToOriginalIds.get(mappedNodeId);
    }

    @Override
    public boolean containsOriginalId(final long originalNodeId) {
        return originalToInternalIds.contains(originalNodeId);
    }

    @Override
    public long nodeCount() {
        return this.nodeCount;
    }

    @Override
    public long highestOriginalId() {
        return this.highestNeoId;
    }

    @Override
    public NodeTranslator filteredNodeTranslator(BitSet unionBitSet, Concurrency concurrency) {
        long filteredNodeCount = unionBitSet.cardinality();
        HugeLongArray filteredToRoot = HugeLongArray.newArray(filteredNodeCount);

        BitSetIterator iterator = unionBitSet.iterator();
        long rootMappedId;
        long cursor = 0L;
        while ((rootMappedId = iterator.nextSetBit()) != BitSetIterator.NO_MORE) {
            filteredToRoot.set(cursor++, rootMappedId);
        }

        // The root mapped space this translator keys on is dense 0..nodeCount-1,
        // so its highest original id is the highest root mapped id.
        long highestRootMappedId = nodeCount - 1;

        HugeSparseLongArray rootToFiltered = ArrayNodeTranslatorBuilderOps.buildSparseIdMap(
            filteredNodeCount,
            highestRootMappedId,
            concurrency,
            filteredToRoot
        );

        return new ArrayNodeTranslator(
            filteredToRoot,
            rootToFiltered,
            filteredNodeCount,
            highestRootMappedId
        );
    }
}
