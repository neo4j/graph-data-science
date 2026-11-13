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

import com.carrotsearch.hppc.IntObjectHashMap;
import com.carrotsearch.hppc.IntObjectMap;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.Test;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.api.nodes.NodeStore;
import org.neo4j.gds.collections.ha.HugeLongArray;
import org.neo4j.gds.core.GraphDimensions;
import org.neo4j.gds.core.ImmutableGraphDimensions;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.mem.MemoryRange;
import org.neo4j.gds.mem.MemoryTree;

import java.util.Arrays;
import java.util.List;

import static java.util.Collections.singletonList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;

class ArrayNodeTranslatorTest {

    @Test
    void shouldComputeMemoryEstimation() {
        GraphDimensions dimensions = ImmutableGraphDimensions
            .builder()
            .nodeCount(0)
            .highestPossibleNodeCount(0)
            .nodeIdCapacityEstimate(0L)
            .build();
        var concurrency = new Concurrency(1);
        MemoryTree memRec = ArrayNodeTranslator.memoryEstimation().estimate(dimensions, concurrency);
        assertEquals(MemoryRange.of(48L + 40L + 40L), memRec.memoryUsage());

        dimensions = ImmutableGraphDimensions.builder().nodeCount(100L).highestPossibleNodeCount(100L).build();
        memRec = ArrayNodeTranslator.memoryEstimation().estimate(dimensions, concurrency);
        assertEquals(MemoryRange.of(48L + 840L + 32832L), memRec.memoryUsage());

        dimensions = ImmutableGraphDimensions
            .builder()
            .nodeCount(1L)
            .highestPossibleNodeCount(100_000_000_000L)
            .nodeIdCapacityEstimate(100_000_000_000L)
            .build();
        memRec = ArrayNodeTranslator.memoryEstimation().estimate(dimensions, concurrency);
        assertEquals(MemoryRange.of(48L + 48L + 97_689_080L), memRec.memoryUsage());

        dimensions = ImmutableGraphDimensions
            .builder()
            .nodeCount(10_000_000L)
            .highestPossibleNodeCount(100_000_000_000L)
            .nodeIdCapacityEstimate(100_000_000_000L)
            .build();
        memRec = ArrayNodeTranslator.memoryEstimation().estimate(dimensions, concurrency);
        assertEquals(
            MemoryRange.of(48L + 80_000_040L + 177_714_824L, 48L + 80_000_040L + 327_937_656_296L),
            memRec.memoryUsage()
        );

        dimensions = ImmutableGraphDimensions
            .builder()
            .nodeCount(100_000_000L)
            .highestPossibleNodeCount(100_000_000_000L)
            .nodeIdCapacityEstimate(100_000_000_000L)
            .build();
        memRec = ArrayNodeTranslator.memoryEstimation().estimate(dimensions, concurrency);
        assertEquals(
            MemoryRange.of(48L + 800_000_040L + 898_077_656L, 48L + 800_000_040L + 800_488_297_688L),
            memRec.memoryUsage()
        );


        IntObjectMap<List<NodeLabel>> labelTokenNodeLabelMappings = new IntObjectHashMap<>();
        labelTokenNodeLabelMappings.put(1, singletonList(NodeLabel.of("A")));

        dimensions = ImmutableGraphDimensions.builder()
            .nodeCount(100L)
            .highestPossibleNodeCount(100L)
            .nodeIdCapacityEstimate(100L)
            .tokenNodeLabelMapping(labelTokenNodeLabelMappings)
            .build();
        memRec = ArrayNodeTranslator.memoryEstimation().estimate(dimensions, concurrency);
        assertEquals(MemoryRange.of(48L + 840L + 32832L + 56L), memRec.memoryUsage());

        labelTokenNodeLabelMappings.put(2, Arrays.asList(NodeLabel.of("A"), NodeLabel.of("B")));
        dimensions = ImmutableGraphDimensions.builder()
            .nodeCount(100L)
            .highestPossibleNodeCount(100L)
            .nodeIdCapacityEstimate(100L)
            .tokenNodeLabelMapping(labelTokenNodeLabelMappings)
            .build();
        memRec = ArrayNodeTranslator.memoryEstimation().estimate(dimensions, concurrency);
        assertEquals(MemoryRange.of(48L + 840L + 32832L + 112L), memRec.memoryUsage());
    }

    @Test
    void withFilteredLabelsShouldReturnEmptyIfAllLabelsAreRequested() {
        var nodeStore = buildArrayNodeStore();

        // filtering by all available labels is a no-op; callers fall back to
        // the root id map and avoid the cost of a filtered id map copy
        var filteredNodes = NodeFiltering.filterByLabels(
            nodeStore,
            List.of(NodeLabel.of("A"), NodeLabel.of("B")),
            new Concurrency(1)
        );

        assertThat(filteredNodes).isEmpty();
    }

    @Test
    void withFilteredLabelsShouldFilterIfSubsetOfLabelsIsRequested() {
        var nodeStore = buildArrayNodeStore();

        var filteredNodes = NodeFiltering.filterByLabels(
            nodeStore,
            List.of(NodeLabel.of("B")),
            new Concurrency(1)
        );

        assertThat(filteredNodes).isPresent();
        assertThat(filteredNodes.get().nodeCount()).isEqualTo(1);
    }

    @Test
    void shouldStoreCorrectHighestNeoId() {
        long length = 1337;
        long highestNeoId = length - 1;
        var arrayNodeTranslatorBuilder = ArrayNodeTranslatorBuilder.of(length);

        var nodeTranslator = ArrayNodeTranslatorBuilderOps.build(
            arrayNodeTranslatorBuilder.array(),
            length,
            highestNeoId,
            new Concurrency(1)
        );

        assertThat(nodeTranslator.highestOriginalId()).isEqualTo(highestNeoId);
    }

    private static @NonNull NodeStore buildArrayNodeStore() {
        long length = 2;
        long highestNeoId = length - 1;

        var arrayNodeTranslatorBuilder = ArrayNodeTranslatorBuilder.of(length);
        ArrayNodeTranslatorBuilder.BulkAdder batch = arrayNodeTranslatorBuilder.allocate(2);
        batch.insert(new long[]{0, 1});
        batch.nextBuffer();

        var labelBuilder = LabelInformationBuilders.multiLabelWithCapacity(length);
        labelBuilder.addNodeIdToLabel(NodeLabel.of("A"), 0);
        labelBuilder.addNodeIdToLabel(NodeLabel.of("B"), 1);


        var nodeTranslator = ArrayNodeTranslatorBuilderOps.build(
            arrayNodeTranslatorBuilder.array(),
            length,
            highestNeoId,
            new Concurrency(1)
        );

        return NodeStore.of(nodeTranslator, labelBuilder.build(nodeTranslator));
    }

    @Test
    void buildSparseIdMapWithPageSizeEntries() {
        long nodeId = 4096; // equals the PAGE_SIZE in a HugeSparseLongArray
        var hugeSparseLongArray = ArrayNodeTranslator.buildSparseIdMap(
            1,
            nodeId,
            new Concurrency(1),
            HugeLongArray.of(nodeId)
        );

        assertThat(hugeSparseLongArray.contains(nodeId)).isTrue();
    }
}
