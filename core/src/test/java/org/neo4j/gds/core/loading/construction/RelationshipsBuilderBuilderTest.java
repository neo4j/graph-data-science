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
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.gdl.GdlFactory;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RelationshipsBuilderBuilderTest {

    private static RelationshipsBuilder builderWithNodeCount(long nodeCount) {
        return GraphFactory.initRelationshipsBuilder()
            .nodeCount(nodeCount)
            .relationshipType(RelationshipType.of("REL"))
            .build();
    }

    @Test
    void shouldAddFromInternalWithNodeCount() {
        var relBuilder = builderWithNodeCount(4);

        assertThat(relBuilder.addFromInternal(0, 1)).isTrue();
        assertThat(relBuilder.addFromInternal(3, 2)).isTrue();

        var relationships = relBuilder.build();
        assertThat(relationships.count()).isEqualTo(2);

        var adjacencyList = relationships.topology().adjacencyList();
        assertThat(adjacencyList.degree(0)).isEqualTo(1);
        assertThat(adjacencyList.degree(1)).isEqualTo(0);
        assertThat(adjacencyList.degree(2)).isEqualTo(0);
        assertThat(adjacencyList.degree(3)).isEqualTo(1);
    }

    @Test
    void shouldNotAddByOriginalIdsWithNodeCount() {
        var relBuilder = builderWithNodeCount(4);

        assertThatThrownBy(() -> relBuilder.add(0, 1))
            .isInstanceOf(UnsupportedOperationException.class)
            .hasMessageContaining("addFromInternal");
    }

    @Test
    void shouldSizeForRootNodesOfFilteredIdMap() {
        var gdlFactory = GdlFactory.of("(a:A), (b:B), (c:B)");
        var filteredIdMap = gdlFactory.build()
            .nodes()
            .withFilteredLabels(List.of(NodeLabel.of("A")), new Concurrency(1))
            .orElseThrow();
        assertThat(filteredIdMap.nodeCount()).isEqualTo(1);

        var relBuilder = GraphFactory.initRelationshipsBuilder()
            .nodes(filteredIdMap)
            .relationshipType(RelationshipType.of("REL"))
            .build();

        // root node ids exceed the node count of the filtered id map
        var b = gdlFactory.nodeId("b");
        var c = gdlFactory.nodeId("c");
        assertThat(relBuilder.addFromInternal(c, b)).isTrue();

        var relationships = relBuilder.build();
        assertThat(relationships.count()).isEqualTo(1);
        assertThat(relationships.topology().adjacencyList().degree(c)).isEqualTo(1);
    }
}
