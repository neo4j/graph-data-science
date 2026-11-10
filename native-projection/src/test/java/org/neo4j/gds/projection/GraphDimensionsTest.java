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
package org.neo4j.gds.projection;

import org.assertj.core.api.SoftAssertions;
import org.assertj.core.api.junit.jupiter.SoftAssertionsExtension;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.core.GraphDimensions;

import java.util.Map;

@ExtendWith(SoftAssertionsExtension.class)
class GraphDimensionsTest {

    @Test
    void shouldBeConstructedCorrectlyWithNodeCount(SoftAssertions assertions) {
        var dimensions = GraphDimensions.of(19);

        assertions.assertThat(dimensions.nodeCount()).isEqualTo(19L);
        assertions.assertThat(dimensions.nodeLabelTokens()).isNull();
        assertions.assertThat(dimensions.relationshipTypeTokens()).isNull();
        assertions.assertThat(dimensions.tokenNodeLabelMapping()).isNull();
        assertions.assertThat(dimensions.relationshipCounts()).containsExactly(Map.entry(RelationshipType.ALL_RELATIONSHIPS, 0L));
        assertions.assertThat(dimensions.tokenRelationshipTypeMapping()).isNull();
        assertions.assertThat(dimensions.highestRelationshipId()).isEqualTo(0L);
        assertions.assertThat(dimensions.relCountUpperBound()).isEqualTo(0L);
        assertions.assertThat(dimensions.averageDegree()).isEqualTo(0L);
        assertions.assertThat(dimensions.relationshipPropertyTokens()).isEmpty();
        assertions.assertThat(dimensions.estimationNodeLabelCount()).isEqualTo(0L);
    }

    @Test
    void shouldBeConstructedCorrectlyWithNodeAndRelationshipCounts(SoftAssertions assertions) {
        var dimensions = GraphDimensions.of(19, 33);

        assertions.assertThat(dimensions.nodeCount()).isEqualTo(19L);
        assertions.assertThat(dimensions.nodeLabelTokens()).isNull();
        assertions.assertThat(dimensions.relationshipTypeTokens()).isNull();
        assertions.assertThat(dimensions.tokenNodeLabelMapping()).isNull();
        assertions.assertThat(dimensions.relationshipCounts()).containsExactly(Map.entry(RelationshipType.ALL_RELATIONSHIPS, 33L));
        assertions.assertThat(dimensions.tokenRelationshipTypeMapping()).isNull();
        assertions.assertThat(dimensions.highestRelationshipId()).isEqualTo(33L);
        assertions.assertThat(dimensions.relCountUpperBound()).isEqualTo(33L);
        assertions.assertThat(dimensions.averageDegree()).isEqualTo(1L);
        assertions.assertThat(dimensions.relationshipPropertyTokens()).isEmpty();
        assertions.assertThat(dimensions.estimationNodeLabelCount()).isEqualTo(0L);
    }
}
