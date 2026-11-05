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

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.api.nodes.LabelInformation;
import org.neo4j.gds.api.nodes.NodeStore;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.api.nodes.RootNodeMapping;
import org.neo4j.gds.core.concurrency.Concurrency;

import java.util.ArrayList;
import java.util.List;
import java.util.PrimitiveIterator;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class ArrayNodeTranslatorFilterTest {
    private static final NodeLabel A = NodeLabel.of("A");
    private static final NodeLabel B = NodeLabel.of("B");
    private static final NodeLabel C = NodeLabel.of("C");
    private static final Concurrency CONCURRENCY = new Concurrency(1);

    private NodeStore rootNodeStore;
    private NodeFiltering.FilteredNodes filtered;
    private NodeTranslator filteredTranslator;

    @BeforeEach
    void setUp() {
        var builder = ArrayNodeTranslatorBuilder.of(10);
        builder.allocate(10).insert(new long[]{100, 101, 102, 103, 104, 105, 106, 107, 108, 109});
        var lib = LabelInformationBuilders.multiLabelWithCapacity(10);
        for (long original = 100; original <= 109; original++)
            lib.addNodeIdToLabel(original % 2 == 0 ? A : B, original);
        var rootTranslator = builder.build(109, CONCURRENCY);
        this.rootNodeStore = NodeStore.of(rootTranslator, lib.build(rootTranslator));
        this.filtered = NodeFiltering
            .filterByLabels(rootNodeStore, List.of(A), CONCURRENCY)
            .orElseThrow();
        this.filteredTranslator = RootNodeMapping
            .nodeTranslator(rootNodeStore.nodeTranslator(), filtered.rootNodeMapping());
    }

    @Test
    void shouldFilterAndTranslate() {
        var rootNodeMapping = filtered.rootNodeMapping();
        assertThat(filteredTranslator.typeId()).isEqualTo(ArrayNodeTranslatorBuilder.ID);
        assertThat(filtered.nodeCount()).isEqualTo(5);
        assertThat(rootNodeMapping.rootNodeCount()).isSameAs(rootNodeStore.nodeCount());
        assertThat(rootNodeMapping.fromRootNodeId(4)).isEqualTo(2);
        assertThat(rootNodeMapping.toRootNodeId(2)).isEqualTo(4);
        assertThat(filteredTranslator.toOriginalNodeId(2)).isEqualTo(104);
        assertThat(filteredTranslator.toMappedNodeId(104)).isEqualTo(2);
        assertThat(rootNodeMapping.containsRootNodeId(4)).isTrue();
        assertThat(rootNodeMapping.containsRootNodeId(5)).isFalse();
        assertThat(filteredTranslator.highestOriginalId())
            .isEqualTo(rootNodeStore.nodeTranslator().highestOriginalId());
    }

    @Test
    void shouldDelegateLabelsAndIterate() {
        var nodeLabels = filtered.labelInformation();
        assertThat(nodeLabels.hasLabel(2, A)).isTrue();
        assertThat(nodeLabels.nodeLabelsForNodeId(2)).containsExactly(A);
        assertThat(nodeLabels.availableNodeLabels()).containsExactly(A);
        assertThat(nodeLabels.nodeCountForLabel(A)).isEqualTo(5);
        // label-restricted iteration must yield filtered ids
        assertThat(collect(nodeLabels.nodeIterator(Set.of(A)))).containsExactly(0L, 1L, 2L, 3L, 4L);
    }

    @Test
    void shouldIterateLabelsInFilteredIdSpace() {
        // root mapped ids 0..5 (original == mapped here)
        var builder = ArrayNodeTranslatorBuilder.of(6);
        builder.allocate(6).insert(new long[]{0, 1, 2, 3, 4, 5});
        var lib = LabelInformationBuilders.multiLabelWithCapacity(6);
        lib.addNodeIdToLabel(A, 0);
        lib.addNodeIdToLabel(A, 2);
        lib.addNodeIdToLabel(A, 4);
        lib.addNodeIdToLabel(B, 1);
        lib.addNodeIdToLabel(B, 5);
        lib.addNodeIdToLabel(C, 3);
        var localNodeTranslator = builder.build(5, CONCURRENCY);
        var localLabelInformation = lib.build(localNodeTranslator);


        // keep A and B -> root id 3 (only C) is filtered out, so filtered ids shift:
        // root 0,1,2 -> 0,1,2 ; root 4 -> 3 ; root 5 -> 4
        var filteredNodes = NodeFiltering.filterByLabels(
            NodeStore.of(localNodeTranslator, localLabelInformation),
            List.of(A, B),
            CONCURRENCY
        ).orElseThrow();
        var nodeLabels = filteredNodes.labelInformation();

        assertThat(filteredNodes.nodeCount()).isEqualTo(5);
        assertThat(nodeLabels.availableNodeLabels()).containsExactlyInAnyOrder(A, B);
        assertThat(nodeLabels.nodeCountForLabel(A)).isEqualTo(3);
        assertThat(nodeLabels.nodeCountForLabel(B)).isEqualTo(2);
        assertThat(collect(nodeLabels.nodeIterator(Set.of(A)))).containsExactly(0L, 2L, 3L);
        assertThat(collect(nodeLabels.nodeIterator(Set.of(B)))).containsExactly(1L, 4L);
        assertThat(collect(nodeLabels.nodeIterator(Set.of(A, B)))).containsExactly(0L, 1L, 2L, 3L, 4L);
    }

    private static List<Long> collect(PrimitiveIterator.OfLong iterator) {
        var ids = new ArrayList<Long>();
        iterator.forEachRemaining((long id) -> ids.add(id));
        return ids;
    }

    @Test
    void shouldReturnEmptyForEmptyLabelInformation() {
        var b = ArrayNodeTranslatorBuilder.of(2);
        b.allocate(2).insert(new long[]{0, 1});
        var nodeTranslator = b.build(1, CONCURRENCY);
        var labelInformation = LabelInformationBuilders.allNodes().build(nodeTranslator);
        assertThat(
            NodeFiltering.filterByLabels(
                NodeStore.of(nodeTranslator, labelInformation),
                List.of(NodeLabel.ALL_NODES),
                CONCURRENCY
            )
        ).isEmpty();
    }
}
