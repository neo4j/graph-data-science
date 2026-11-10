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

import com.carrotsearch.hppc.IntObjectHashMap;
import com.carrotsearch.hppc.IntObjectMap;
import org.junit.jupiter.api.Test;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.core.GraphDimensions;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

public class ScanningRelationshipsImporterTest {

    @Test
    void shouldComputeEmptyRelationshipTypeTokensFromDimensionsWithoutRelationshipTypes() {
        var dimWithoutRelCount = GraphDimensions.of(19);
        assertThat(ScanningRelationshipsImporter.relationshipTypeTokenMapping(dimWithoutRelCount)).isEmpty();

        var dimWithNodeAndRelCount = GraphDimensions.of(19, 33);
        assertThat(ScanningRelationshipsImporter.relationshipTypeTokenMapping(dimWithNodeAndRelCount)).isEmpty();

        IntObjectMap<List<RelationshipType>> emptyTokenRelationshipType = new IntObjectHashMap<>();
        var dimFromNodeAndRelCountButEmptyTokenRelationshipTypeMapping = GraphDimensions.builder()
            .nodeCount(19).relationshipCounts(Map.of(RelationshipType.ALL_RELATIONSHIPS, 33L))
            .tokenRelationshipTypeMapping(emptyTokenRelationshipType).build();
        assertThat(ScanningRelationshipsImporter.relationshipTypeTokenMapping(
            dimFromNodeAndRelCountButEmptyTokenRelationshipTypeMapping)).isEmpty();
    }

    @Test
    void shouldComputeExistingRelationshipTypeTokensFromDimensionsWithRelationshipType() {
        var type = RelationshipType.of("Hej");
        var mapping = new IntObjectHashMap<List<RelationshipType>>();
        mapping.put(1, List.of(type));
        var dim = GraphDimensions.builder()
            .tokenRelationshipTypeMapping(mapping)
            .nodeCount(1)
            .build();
        var r = ScanningRelationshipsImporter.relationshipTypeTokenMapping(dim);
        assertThat(r.indexExists(1)).isTrue();
        assertThat(r.get(type)).isEqualTo(1);
    }
}
