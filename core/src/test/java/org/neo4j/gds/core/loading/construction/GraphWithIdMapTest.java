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
package org.neo4j.gds.core.loading.construction;

import org.junit.jupiter.api.Test;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.nodes.NodeTranslator;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class GraphWithIdMapTest {

    private static GraphWithIdMap graphWithSparseOriginalIds() {
        var nodesBuilder = GraphFactory.initNodesBuilder().maxOriginalId(1337).build();
        nodesBuilder.addNode(1337);
        nodesBuilder.addNode(42);
        nodesBuilder.addNode(7);
        var nodeStore = nodesBuilder.build().nodeStore();

        var relationshipsBuilder = GraphFactory.initRelationshipsBuilder()
            .nodes(nodeStore)
            .relationshipType(RelationshipType.of("REL"))
            .build();
        relationshipsBuilder.add(42, 1337);
        relationshipsBuilder.add(1337, 7);

        return GraphWithIdMap.create(nodeStore, relationshipsBuilder.build());
    }

    @Test
    void shouldShareTheIdSpaceOfGraphAndIdMap() {
        var graphWithIdMap = graphWithSparseOriginalIds();
        var graph = graphWithIdMap.graph();
        var nodeTranslator = graphWithIdMap.nodeTranslator();

        assertThat(graph.nodeCount()).isEqualTo(graphWithIdMap.nodeStore().nodeCount()).isEqualTo(3);
        assertThat(graph.relationshipCount()).isEqualTo(2);

        Set<List<Long>> relationships = new HashSet<>();
        graph.forEachNode(nodeId -> {
            graph.forEachRelationship(nodeId, (source, target) -> {
                relationships.add(
                    List.of(
                        nodeTranslator.toOriginalNodeId(source),
                        nodeTranslator.toOriginalNodeId(target)
                    )
                );
                return true;
            });
            return true;
        });

        assertThat(relationships).containsExactlyInAnyOrder(List.of(42L, 1337L), List.of(1337L, 7L));
    }

    @Test
    void shouldTranslateBetweenOriginalAndMappedIds() {
        var graphWithIdMap = graphWithSparseOriginalIds();
        var graph = graphWithIdMap.graph();
        var nodeTranslator = graphWithIdMap.nodeTranslator();

        for (long originalId : new long[]{7, 42, 1337}) {
            var mappedId = nodeTranslator.toMappedNodeId(originalId);
            assertThat(mappedId).isBetween(0L, graph.nodeCount() - 1);
            assertThat(nodeTranslator.toOriginalNodeId(mappedId)).isEqualTo(originalId);
        }
        assertThat(graph.exists(nodeTranslator.toMappedNodeId(42), nodeTranslator.toMappedNodeId(1337))).isTrue();
        assertThat(graph.exists(nodeTranslator.toMappedNodeId(1337), nodeTranslator.toMappedNodeId(42))).isFalse();

        assertThat(nodeTranslator.containsOriginalId(8)).isFalse();
        assertThat(nodeTranslator.toMappedNodeId(8)).isEqualTo(NodeTranslator.NOT_FOUND);
    }
}
