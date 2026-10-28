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
package org.neo4j.gds.core.write.resultstore;

import org.junit.jupiter.api.Test;
import org.neo4j.gds.api.EphemeralResultStore;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.ResultStoreEntry;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.core.JobId;

import java.util.function.LongUnaryOperator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class ResultStoreRelationshipExporterTest {

    @Test
    void shouldWriteRelationshipWithoutPropertyToResultStore() {
        var jobId = new JobId("test");
        var resultStore = new EphemeralResultStore();
        var graph = mock(Graph.class);
        var nodeTranslator = mock(NodeTranslator.class);
        new ResultStoreRelationshipExporter(jobId, resultStore, graph, nodeTranslator).write("REL");

        var entry = resultStore.get(jobId);
        assertThat(entry).isInstanceOf(ResultStoreEntry.RelationshipTopology.class);

        var jobIdRelationshipEntry = (ResultStoreEntry.RelationshipTopology) entry;
        assertThat(jobIdRelationshipEntry.relationshipType()).isEqualTo("REL");
        assertThat(jobIdRelationshipEntry.graph()).isEqualTo(graph);
        assertThat(jobIdRelationshipEntry.nodeTranslator()).isEqualTo(nodeTranslator);
    }

    @Test
    void shouldWriteRelationshipWithPropertyToResultStore() {
        var jobId = new JobId("test");
        var resultStore = new EphemeralResultStore();
        var graph = mock(Graph.class);
        var nodeTranslator = mock(NodeTranslator.class);
        new ResultStoreRelationshipExporter(jobId, resultStore, graph, nodeTranslator).write("REL", "prop");

        var entry = resultStore.get(jobId);
        assertThat(entry).isInstanceOf(ResultStoreEntry.RelationshipsFromGraph.class);

        var jobIdRelationshipEntry = (ResultStoreEntry.RelationshipsFromGraph) entry;

        assertThat(jobIdRelationshipEntry.relationshipType()).isEqualTo("REL");
        assertThat(jobIdRelationshipEntry.propertyKey()).isEqualTo("prop");
        assertThat(jobIdRelationshipEntry.graph()).isEqualTo(graph);
        assertThat(jobIdRelationshipEntry.nodeTranslator()).isEqualTo(nodeTranslator);
    }
}
