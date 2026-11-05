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

import org.jetbrains.annotations.NotNull;
import org.neo4j.gds.api.nodes.ComposedIdMap;
import org.neo4j.gds.api.nodes.LabelInformation;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.collections.cursor.HugeCursor;
import org.neo4j.gds.collections.ha.HugeLongArray;
import org.neo4j.gds.collections.hsa.HugeSparseLongArray;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.concurrency.DefaultPool;
import org.neo4j.gds.core.concurrency.ParallelUtil;
import org.neo4j.gds.core.loading.construction.NodesBuilder;

import java.util.OptionalLong;
import java.util.stream.LongStream;

final class ArrayIdMapBuilderOps {

    static ComposedIdMap build(
        HugeLongArray internalToOriginalIds,
        long nodeCount,
        LabelInformation.Builder labelInformationBuilder,
        long highestNodeId,
        Concurrency concurrency
    ) {
        if (highestNodeId == NodesBuilder.UNKNOWN_MAX_ID) {
            highestNodeId = findMaxNodeId(internalToOriginalIds).orElse(NodesBuilder.UNKNOWN_MAX_ID);
        }

        HugeSparseLongArray originalToInternalIds = buildSparseIdMap(
            nodeCount,
            highestNodeId,
            concurrency,
            internalToOriginalIds
        );

        var nodeTranslator = new ArrayIdMap(
            internalToOriginalIds,
            originalToInternalIds,
            nodeCount,
            highestNodeId
        );
        var labelInformation = labelInformationBuilder.build(nodeCount, originalToInternalIds::get);

        return ComposedIdMap.of(nodeTranslator, labelInformation);
    }

    private static OptionalLong findMaxNodeId(HugeLongArray nodeIds) {
        var nodeCount = nodeIds.size();
        return LongStream
            .range(0, nodeCount)
            .parallel()
            .map(nodeIds::get)
            .max();
    }

    @NotNull
    static HugeSparseLongArray buildSparseIdMap(
        long nodeCount,
        long highestNodeId,
        Concurrency concurrency,
        HugeLongArray graphIds
    ) {
        HugeSparseLongArray.Builder idMapBuilder = HugeSparseLongArray.builder(
            NodeTranslator.NOT_FOUND,
            // We need to allocate space for `highestNode + 1` since we
            // need to be able to store a node with `id = highestNodeId`.
            highestNodeId + 1
        );
        ParallelUtil.readParallel(
            concurrency,
            nodeCount,
            DefaultPool.INSTANCE,
            (start, end) -> addNodes(graphIds, idMapBuilder, start, end)
        );
        return idMapBuilder.build();
    }

    private static void addNodes(
        HugeLongArray graphIds,
        HugeSparseLongArray.Builder builder,
        long startNode,
        long endNode
    ) {
        try (HugeCursor<long[]> cursor = graphIds.initCursor(graphIds.newCursor(), startNode, endNode)) {
            while (cursor.next()) {
                long[] array = cursor.array;
                int offset = cursor.offset;
                int limit = cursor.limit;
                long internalId = cursor.base + offset;
                for (int i = offset; i < limit; ++i, ++internalId) {
                    builder.set(array[i], internalId);
                }
            }
        }
    }

    private ArrayIdMapBuilderOps() {
    }
}
