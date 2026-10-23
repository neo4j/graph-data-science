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
}
