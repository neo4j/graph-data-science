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
package org.neo4j.gds;

import org.junit.jupiter.api.Test;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.core.loading.ShardedByteArrayNodeTranslator;
import org.neo4j.gds.gdl.GdlFactory;

import java.nio.charset.StandardCharsets;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.gds.GdlSupport.fromGdl;
import static org.neo4j.gds.GdlSupport.fromGdlWithStringIds;
import static org.neo4j.gds.TestSupport.assertGraphEquals;

class GdlSupportStringIdsTest {

    @Test
    void importsStructure() {
        var graph = fromGdlWithStringIds("(a)-->(b), (b)-->(c)");

        assertThat(graph.nodeCount()).isEqualTo(3);
        assertThat(graph.relationshipCount()).isEqualTo(2);
        assertGraphEquals(fromGdl("()-->()-->()"), graph);
    }

    @Test
    void mapsVariableNamesToDistinctNodes() {
        var graph = fromGdlWithStringIds("(a)-->(b), (b)-->(c)");

        assertThat(graph.degree(graph.toMappedNodeId("a"))).isEqualTo(1);
        assertThat(graph.degree(graph.toMappedNodeId("b"))).isEqualTo(1);
        assertThat(graph.degree(graph.toMappedNodeId("c"))).isEqualTo(0);
        assertThat(graph.toMappedNodeId("a")).isNotEqualTo(graph.toMappedNodeId("b"));
    }

    @Test
    void importsLabelsAndNodeProperties() {
        var gdl = "(a:A {prop: 1})-->(b:B {prop: 2})";

        assertGraphEquals(fromGdl(gdl), fromGdlWithStringIds(gdl));
    }

    @Test
    void importsRelationshipTypesAndProperties() {
        var gdl = "(a)-[:R {weight: 2.0}]->(b), (a)-[:S {weight: 3.0}]->(c)";

        assertGraphEquals(fromGdl(gdl), fromGdlWithStringIds(gdl));
    }

    @Test
    void usesGeneratedVariablesForAnonymousNodes() {
        var graph = fromGdlWithStringIds("()-->()");

        assertThat(graph.nodeCount()).isEqualTo(2);
        assertThat(graph.relationshipCount()).isEqualTo(1);
    }

    @Test
    void unknownVariableIsNotFound() {
        var graph = fromGdlWithStringIds("(a)-->(b)");

        assertThat(graph.toMappedNodeId("missing")).isEqualTo(NodeTranslator.NOT_FOUND);
    }

    @Test
    void hasNoLongOriginalId() {
        var graph = fromGdlWithStringIds("(a)-->(b)");

        assertThatThrownBy(() -> graph.toOriginalNodeId("a")).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void concurrentCopyKeepsTheStringIds() {
        var graph = fromGdlWithStringIds("(a)-->(b)");

        var copy = (StringIdTestGraph) graph.concurrentCopy();

        assertThat(copy.toMappedNodeId("b")).isEqualTo(graph.toMappedNodeId("b"));
    }

    @Test
    void filtersNodesAndRelationshipsByNodeLabel() {
        var gdl = "(a:A)-->(b:A), (b)-->(c:B)";
        var graphStore = GdlFactory.builder().gdlGraph(gdl).idMapBuilderType(ShardedByteArrayNodeTranslator.ID).build().build();

        var filtered = graphStore.getGraph(NodeLabel.of("A"), RelationshipType.ALL_RELATIONSHIPS, Optional.empty());

        assertThat(filtered.nodeCount()).isEqualTo(2);
        assertThat(filtered.relationshipCount()).isEqualTo(1);
        assertGraphEquals(fromGdl("(:A)-->(:A)"), filtered);
    }

    @Test
    void filtersNodesOnlyByNodeLabel() {
        var gdl = "(a:A)-->(b:A), (b)-->(c:B)";
        var graphStore = GdlFactory.builder().gdlGraph(gdl).idMapBuilderType(ShardedByteArrayNodeTranslator.ID).build().build();

        var filtered = graphStore.getGraph(NodeLabel.of("A"));

        assertThat(filtered.nodeCount()).isEqualTo(2);
        assertThat(filtered.relationshipCount()).isEqualTo(0);
    }

    @Test
    void readsOriginalIdsThroughTheTranslatorOfAFilteredGraph() {
        var gdl = "(a:A)-->(b:A), (b)-->(c:B)";
        var graphStore = GdlFactory.builder().gdlGraph(gdl).idMapBuilderType(ShardedByteArrayNodeTranslator.ID).build().build();
        var filtered = graphStore.getGraph(NodeLabel.of("A"), RelationshipType.ALL_RELATIONSHIPS, Optional.empty());

        var translator = graphStore.nodeTranslator(filtered.rootNodeMapping());

        for (String variable : new String[]{"a", "b"}) {
            var bytes = variable.getBytes(StandardCharsets.UTF_8);
            var mapped = translator.toMappedNodeId(bytes);
            assertThat(mapped).isBetween(0L, 1L);
            assertThat(translator.toOriginalNodeIdAsBytes(mapped)).isEqualTo(bytes);
        }
        assertThat(translator.toMappedNodeId("c".getBytes(StandardCharsets.UTF_8))).isEqualTo(NodeTranslator.NOT_FOUND);
    }

    @Test
    void byteArrayTypeThroughTheGdlBuilderGivesAStringIdGraph() {
        var graph = new GdlBuilder().gdl("(a)-->(b)").idMapBuilderType(ShardedByteArrayNodeTranslator.ID).build();

        assertThat(graph).isInstanceOf(StringIdTestGraph.class);
        assertThat(graph.toMappedNodeId("a")).isNotEqualTo(NodeTranslator.NOT_FOUND);
        assertThat(graph.toMappedNodeId("b")).isNotEqualTo(NodeTranslator.NOT_FOUND);
    }

    @Test
    void rejectsStringIdsTogetherWithANodeIdFunction() {
        var builder = GdlFactory.builder()
            .gdlGraph("(a)-->(b)")
            .idMapBuilderType(ShardedByteArrayNodeTranslator.ID)
            .nodeIdFunction(() -> 0L);

        assertThatThrownBy(builder::build)
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("node id function cannot be combined with string node ids");
    }

    @Test
    void rejectsAnIdSupplierForStringIds() {
        assertThatThrownBy(
            () -> new GdlBuilder()
                .gdl("(a)-->(b)")
                .idMapBuilderType(ShardedByteArrayNodeTranslator.ID)
                .idSupplier(() -> 0L)
                .build()
        ).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void filteredTranslatorOfAStringGraphUsesStringIds() {
        var gdl = "(a:A)-->(b:A), (b)-->(c:B)";
        var graphStore = GdlFactory.builder().gdlGraph(gdl).idMapBuilderType(ShardedByteArrayNodeTranslator.ID).build().build();
        var filtered = graphStore.getGraph(NodeLabel.of("A"), RelationshipType.ALL_RELATIONSHIPS, Optional.empty());

        assertThat(graphStore.nodeTranslator().usesStringIds()).isTrue();
        assertThat(graphStore.nodeTranslator(filtered.rootNodeMapping()).usesStringIds()).isTrue();
    }

    @Test
    void filteredTranslatorOfALongGraphDoesNotUseStringIds() {
        var graphStore = GdlFactory.of("(a:A)-->(b:A), (b)-->(c:B)").build();
        var filtered = graphStore.getGraph(NodeLabel.of("A"), RelationshipType.ALL_RELATIONSHIPS, Optional.empty());

        assertThat(graphStore.nodeTranslator().usesStringIds()).isFalse();
        assertThat(graphStore.nodeTranslator(filtered.rootNodeMapping()).usesStringIds()).isFalse();
    }
}
