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
package org.neo4j.gds.api.nodes;

import com.carrotsearch.hppc.BitSet;
import com.carrotsearch.hppc.BitSetIterator;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.loading.NodeFiltering;
import org.neo4j.gds.core.loading.LabelInformationBuilders;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class NodeStoreTest {

    private static final NodeLabel A = NodeLabel.of("A");
    private static final NodeLabel B = NodeLabel.of("B");
    private static final Concurrency CONCURRENCY = new Concurrency(1);

    private static final class ListTranslator implements FilterableNodeTranslator {
        // original id = mapped id + offset
        private final long[] mappedToOriginal;

        ListTranslator(long[] mappedToOriginal) {
            this.mappedToOriginal = mappedToOriginal;
        }

        @Override
        public String typeId() {
            return "list";
        }

        @Override
        public long toMappedNodeId(long originalNodeId) {
            for (int i = 0; i < mappedToOriginal.length; i++) {
                if (mappedToOriginal[i] == originalNodeId) {
                    return i;
                }
            }
            return NOT_FOUND;
        }

        @Override
        public long toOriginalNodeId(long mappedNodeId) {
            return mappedToOriginal[(int) mappedNodeId];
        }

        @Override
        public boolean containsOriginalId(long originalNodeId) {
            return toMappedNodeId(originalNodeId) != NOT_FOUND;
        }

        @Override
        public long nodeCount() {
            return mappedToOriginal.length;
        }

        @Override
        public long highestOriginalId() {
            return mappedToOriginal[mappedToOriginal.length - 1];
        }

        @Override
        public NodeTranslator filteredNodeTranslator(BitSet unionBitSet, Concurrency concurrency) {
            var selected = new ArrayList<Long>();
            var bitIterator = unionBitSet.iterator();

            long index;
            while ((index = bitIterator.nextSetBit()) != BitSetIterator.NO_MORE) {
                selected.add(index);
            }

            return new ListTranslator(selected.stream().mapToLong(Long::longValue).toArray());
        }
    }

    @Test
    void shouldDelegateTranslationAndLabels() {
        var nodeStore = nodeStore(10, 100);
        assertThat(nodeStore.nodeTranslator().typeId()).isEqualTo("list");
        assertThat(nodeStore.nodeCount()).isEqualTo(10);
        assertThat(nodeStore.nodeTranslator().toMappedNodeId(104)).isEqualTo(4);
        assertThat(nodeStore.nodeTranslator().toOriginalNodeId(4)).isEqualTo(104);
        assertThat(nodeStore.nodeTranslator().containsOriginalId(104)).isTrue();
        assertThat(nodeStore.nodeTranslator().highestOriginalId()).isEqualTo(109);
        assertThat(nodeStore.labelInformation().availableNodeLabels()).containsExactlyInAnyOrder(A, B);
        assertThat(nodeStore.labelInformation().hasLabel(4, A)).isTrue();
        assertThat(nodeStore.labelInformation().nodeCountForLabel(A)).isEqualTo(5);
    }

    @Test
    void shouldUpgradeSingleLabelOnMutation() {
        var translator = new ListTranslator(new long[]{100, 101, 102});
        var nodeStore = NodeStore.of(
            translator,
            LabelInformationBuilders.singleLabel(A).build(3, translator::toMappedNodeId)
        );
        nodeStore.addNodeLabel(B);
        nodeStore.labelInformation().addNodeIdToLabel(1, B);
        assertThat(nodeStore.labelInformation().availableNodeLabels()).contains(A, B);
        assertThat(nodeStore.labelInformation().hasLabel(1, B)).isTrue();
    }

    @Test
    void shouldComposeFilteredView() {
        var nodeStore = nodeStore(10, 100);
        var filtered = NodeFiltering
            .filterByLabels(nodeStore, List.of(A), CONCURRENCY)
            .orElseThrow();
        var rootNodeMapping = filtered.rootNodeMapping();
        var translator = RootNodeMapping.nodeTranslator(nodeStore.nodeTranslator(), rootNodeMapping);
        assertThat(filtered.nodeCount()).isEqualTo(5);
        assertThat(rootNodeMapping.fromRootNodeId(4)).isEqualTo(2);   // root mapped 4 -> filtered 2
        assertThat(rootNodeMapping.toRootNodeId(2)).isEqualTo(4);
        assertThat(translator.toOriginalNodeId(2)).isEqualTo(104);
        assertThat(translator.toMappedNodeId(104)).isEqualTo(2);
        assertThat(rootNodeMapping.containsRootNodeId(4)).isTrue();
        assertThat(rootNodeMapping.containsRootNodeId(5)).isFalse();
        assertThat(translator.typeId()).isEqualTo("list");
        assertThat(filtered.labelInformation().hasLabel(2, A)).isTrue();            // filtered 2 -> root 4 -> A
        assertThat(filtered.labelInformation().availableNodeLabels()).containsExactly(A);
    }

    @Test
    void shouldThrowWhenTranslatorNotFilterable() {
        var translator = new NodeTranslator() {
            @Override
            public String typeId() {
                return "plain";
            }

            @Override
            public long toMappedNodeId(long o) {
                return o;
            }

            @Override
            public long toOriginalNodeId(long m) {
                return m;
            }

            @Override
            public boolean containsOriginalId(long o) {
                return o < 2;
            }

            @Override
            public long nodeCount() {
                return 2;
            }

            @Override
            public long highestOriginalId() {
                return 1;
            }
        };
        var lb = LabelInformationBuilders.multiLabelWithCapacity(2);
        lb.addNodeIdToLabel(A, 0);
        var nodeStore = NodeStore.of(translator, lb.build(2, id -> id));
        Assertions
            .assertThatThrownBy(
                () -> NodeFiltering.filterByLabels(nodeStore, List.of(A), CONCURRENCY)
            )
            .isInstanceOf(UnsupportedOperationException.class);
    }

    private static NodeStore nodeStore(long nodeCount, long originalIdOffset) {
        var mappedToOriginal = new long[(int) nodeCount];
        var labelBuilder = LabelInformationBuilders.multiLabelWithCapacity(nodeCount);
        for (int mapped = 0; mapped < nodeCount; mapped++) {
            long originalId = originalIdOffset + mapped;
            mappedToOriginal[mapped] = originalId;
            labelBuilder.addNodeIdToLabel(mapped % 2 == 0 ? A : B, originalId);
        }
        var translator = new ListTranslator(mappedToOriginal);
        return NodeStore.of(translator, labelBuilder.build(nodeCount, translator::toMappedNodeId));
    }
}
