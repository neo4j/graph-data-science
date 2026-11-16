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

import org.junit.jupiter.api.Test;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.core.GraphDimensions;
import org.neo4j.gds.core.RelationshipCount;
import org.neo4j.gds.core.TokenElementIdentifierMap;

import static org.assertj.core.api.Assertions.assertThat;

public class ScanningRelationshipsImporterTest {

    @Test
    void shouldComputeEmptyRelationshipTypeTokensFromDimensionsWithoutRelationshipTypes() {
        var dimWithoutRelCount = GraphDimensions.of(19);
        assertThat(ScanningRelationshipsImporter.relationshipTypeTokenMapping(dimWithoutRelCount)).isEmpty();

        var dimWithNodeAndRelCount = GraphDimensions.of(19, 33);
        assertThat(ScanningRelationshipsImporter.relationshipTypeTokenMapping(dimWithNodeAndRelCount)).isEmpty();

        var emptyTokenRelationshipTypeMap = TokenElementIdentifierMap.builderForRelationshipTypeTokenMap().build();
        var dimFromNodeAndRelCountButEmptyTokenRelationshipTypeMapping = GraphDimensions.builder()
            .nodeCount(19)
            .relationshipCount(RelationshipCount.all(33L))
            .tokenRelationshipTypeMapping(emptyTokenRelationshipTypeMap).build();
        assertThat(ScanningRelationshipsImporter.relationshipTypeTokenMapping(
            dimFromNodeAndRelCountButEmptyTokenRelationshipTypeMapping)).isEmpty();
    }

    @Test
    void shouldComputeExistingRelationshipTypeTokensFromDimensionsWithRelationshipType() {
        var type = RelationshipType.of("Hej");
        var builder = TokenElementIdentifierMap.builderForRelationshipTypeTokenMap();
        builder.put(1, type);
        var tokenRelationshipTypeMap = builder.build();
        var dim = GraphDimensions.builder()
            .tokenRelationshipTypeMapping(tokenRelationshipTypeMap)
            .nodeCount(1)
            .build();
        var r = ScanningRelationshipsImporter.relationshipTypeTokenMapping(dim);
        assertThat(r.indexExists(1)).isTrue();
        assertThat(r.get(type)).isEqualTo(1);
    }
}
