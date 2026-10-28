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
package org.neo4j.gds.api;

import org.junit.jupiter.api.Test;
import org.neo4j.gds.Orientation;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.schema.Direction;
import org.neo4j.gds.api.schema.GraphSchema;
import org.neo4j.gds.api.schema.MutableGraphSchema;
import org.neo4j.gds.api.schema.MutableRelationshipSchema;
import org.neo4j.gds.api.schema.MutableRelationshipSchemaEntry;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.gds.GdlSupport.fromGdl;

class ExportRelationshipsTest {

    @Test
    void shouldDescribeGraph() {
        var graph = fromGdl("(a)-[:REL {w: 1.0}]->(b), (b)-[:REL {w: 2.0}]->(c)", Orientation.UNDIRECTED);

        var relationships = ExportRelationships.of(graph);

        assertThat(relationships.relationshipIterator()).isSameAs(graph);
        assertThat(relationships.relationshipCount()).isEqualTo(4);
        assertThat(relationships.nodeCount()).isEqualTo(3);
        assertThat(relationships.direction()).isEqualTo(Direction.UNDIRECTED);
        assertThat(relationships.hasRelationshipProperty()).isTrue();
    }

    @Test
    void shouldTakeDirectionFromTheSchema() {
        // like the spanning tree result: a directed view on an undirected graph
        var undirectedGraph = fromGdl("(a)-[:REL]->(b)", Orientation.UNDIRECTED);
        var directedView = new GraphAdapter(undirectedGraph) {
            @Override
            public GraphSchema schema() {
                return MutableGraphSchema.builderFrom(undirectedGraph.schema())
                    .relationshipSchema(new MutableRelationshipSchema(Map.of(
                        RelationshipType.ALL_RELATIONSHIPS,
                        new MutableRelationshipSchemaEntry(RelationshipType.ALL_RELATIONSHIPS, Direction.DIRECTED)
                    )))
                    .build();
            }

            @Override
            public Graph concurrentCopy() {
                return this;
            }
        };

        assertThat(directedView.characteristics().isUndirected()).isTrue();
        assertThat(ExportRelationships.of(directedView).direction()).isEqualTo(Direction.DIRECTED);
    }
}
