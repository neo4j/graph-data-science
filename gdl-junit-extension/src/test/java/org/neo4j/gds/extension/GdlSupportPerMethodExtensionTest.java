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
package org.neo4j.gds.extension;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodes.NodeTranslator;

import static org.assertj.core.api.Assertions.assertThat;

@GdlExtension
class GdlSupportPerMethodExtensionTest {

    @GdlGraph(idOffset = 42, graphNamePrefix = "idOffset")
    public static final String ID_OFFSET_GRAPH = "(a)-[:REL]->(b)";
    @Inject
    private org.neo4j.gds.TestGraph idOffsetGraph;
    @Inject
    private IdFunction idOffsetIdFunction;
    @Inject
    private NodeTranslator idOffsetNodeTranslator;


    @Test
    void testIdOffset() {
        Assertions.assertThat(idOffsetGraph.nodeCount()).isEqualTo(2L);
        Assertions.assertThat(idOffsetGraph.relationshipCount()).isEqualTo(1L);
        assertThat(idOffsetIdFunction.of("a")).isEqualTo(42L);
        assertThat(idOffsetIdFunction.of("b")).isEqualTo(43L);
        Assertions.assertThat(idOffsetNodeTranslator.toMappedNodeId(42L)).isEqualTo(0L);
        Assertions.assertThat(idOffsetNodeTranslator.toMappedNodeId(43L)).isEqualTo(1L);
        Assertions.assertThat(idOffsetGraph.toMappedNodeId("a")).isEqualTo(0L);
        Assertions.assertThat(idOffsetGraph.toMappedNodeId("b")).isEqualTo(1L);
    }

    @GdlGraph(graphNamePrefix = "withoutDatabase")
    public static final String WITHOUT_DATABASE_GRAPH = "(a)-[:REL]->(b)";
    @Inject
    private GraphStore withoutDatabaseGraphStore;

    @Test
    void withoutDatabaseName() {
        Assertions.assertThat(withoutDatabaseGraphStore.databaseInfo().databaseId().databaseName()).isEqualTo("gdl");
    }

    @GdlGraph(graphNamePrefix = "withDatabase", databaseName = "foobar")
    public static final String WITH_DATABASE_GRAPH = "(a)-[:REL]->(b)";
    @Inject
    private GraphStore withDatabaseGraphStore;

    @Test
    void withDatabaseName() {
        Assertions.assertThat(withDatabaseGraphStore.databaseInfo().databaseId().databaseName()).isEqualTo("foobar");
    }
}
