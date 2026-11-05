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
package org.neo4j.gds.core.huge;

import org.apache.commons.lang3.mutable.MutableLong;
import org.junit.jupiter.api.Test;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.api.properties.relationships.RelationshipCursor;
import org.neo4j.gds.extension.GdlExtension;
import org.neo4j.gds.extension.GdlGraph;
import org.neo4j.gds.extension.IdFunction;
import org.neo4j.gds.extension.Inject;
import org.neo4j.gds.gdl.GdlFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.LongConsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;

@GdlExtension
class NodeFilteredGraphTest {

    @GdlGraph(idOffset = 1337, indexInverse = true)
    static String GDL = " (x:Ignore)," +
        " (a:Person)," +
        " (b:Ignore:Person)," +
        " (c:Ignore:Person)," +
        " (d:Person)," +
        " (e:Ignore)," +
        " (x)-->(d)," + // ignored for index inverse
        " (a)-->(b)," +
        " (a)-->(e)," +
        " (b)-->(c)," +
        " (x)-->(c)," + // ignored for index inverse
        " (b)-->(d)," +
        " (c)-->(e)";

    @Inject
    private GraphStore graphStore;

    @Inject
    private IdFunction idFunction;

    @Test
    void filteredIdMapThatIncludesAllNodes() {
        Graph unfilteredGraph = graphStore.getGraph(RelationshipType.ALL_RELATIONSHIPS);

        NodeLabel filterLabel = NodeLabel.of("Person");

        NodeFilteredGraph filteredGraph = (NodeFilteredGraph) graphStore.getGraph(
            filterLabel,
            RelationshipType.ALL_RELATIONSHIPS,
            Optional.empty()
        );

        assertEquals(4L, filteredGraph.nodeCount());

        var unfilteredNodeTranslator = graphStore.nodeTranslator(unfilteredGraph.rootNodeMapping());
        var filteredNodeTranslator = graphStore.nodeTranslator(filteredGraph.rootNodeMapping());

        unfilteredGraph.forEachNode(nodeId -> {
            long filteredNodeId = filteredGraph.rootNodeMapping().fromRootNodeId(nodeId);
            if (unfilteredGraph.labelInformation().hasLabel(nodeId, filterLabel)) {
                assertThat(filteredNodeTranslator.toOriginalNodeId(filteredNodeId))
                    .isEqualTo(unfilteredNodeTranslator.toOriginalNodeId(nodeId));
            } else {
                assertThat(filteredNodeId).isEqualTo(NodeTranslator.NOT_FOUND);
            }

            return true;
        });
    }

    @Test
    void shouldFilterRelationshipCount() {
        var graph = graphStore.getGraph(
            NodeLabel.of("Person"),
            RelationshipType.ALL_RELATIONSHIPS,
            Optional.empty()
        );
        assertThat(graph.relationshipCount()).isEqualTo(3L);
    }

    @Test
    void filterDegree() {
        var graph = graphStore.getGraph(
            NodeLabel.of("Person"),
            RelationshipType.ALL_RELATIONSHIPS,
            Optional.empty()
        );

        assertThat(graph.degree(filteredIdFunction(graph).apply("a"))).isEqualTo(1L);
    }

    @Test
    void filterDegreeWithoutParallelRelationships() {
        var graph = graphStore.getGraph(
            NodeLabel.of("Person"),
            RelationshipType.ALL_RELATIONSHIPS,
            Optional.empty()
        );

        assertThat(graph.degreeWithoutParallelRelationships(filteredIdFunction(graph).apply("a"))).isEqualTo(1L);
    }

    @Test
    void filterDegreeInverse() {
        var graph = graphStore.getGraph(
            NodeLabel.of("Person"),
            RelationshipType.ALL_RELATIONSHIPS,
            Optional.empty()
        );

        assertThat(graph.degreeInverse(filteredIdFunction(graph).apply("d"))).isEqualTo(1L);
    }

    @Test
    void foreachInverseRelationship() {
        var graph = graphStore.getGraph(
            NodeLabel.of("Person"),
            RelationshipType.ALL_RELATIONSHIPS,
            Optional.empty()
        );

        graph.forEachInverseRelationship(filteredIdFunction(graph).apply("d"), (source, target) -> {
            assertThat(source).isEqualTo(filteredIdFunction(graph).apply("d"));
            assertThat(target).isEqualTo(filteredIdFunction(graph).apply("b"));
            return true;
        });
    }

    @Test
    void filterStreamRelationships() {
        var graph = graphStore.getGraph(
            NodeLabel.of("Person"),
            RelationshipType.ALL_RELATIONSHIPS,
            Optional.empty()
        );

        Function<String, Long> filteredIdFunction = filteredIdFunction(graph);

        var expected = Map.<Long, List<String>>of(
            filteredIdFunction.apply("a"),
            List.of("b"),
            filteredIdFunction.apply("b"),
            List.of("c", "d"),
            filteredIdFunction.apply("c"),
            List.of()
        );

        expected.forEach((source, targets) -> {
            assertThat(
                graph.streamRelationships(source, Double.NaN)
                    .mapToLong(RelationshipCursor::targetId)
            ).containsExactlyInAnyOrder(
                targets.stream()
                    .map(filteredIdFunction)
                    .toArray(Long[]::new)
            );
        });
    }

    @Test
    void containsOnFilteredGraph() {
        var personGraph = graphStore.getGraph(NodeLabel.of("Person"));
        var nodeTranslator = graphStore.nodeTranslator(personGraph.rootNodeMapping());
        assertThat(nodeTranslator.containsOriginalId(idFunction.of("a"))).isTrue();
        assertThat(nodeTranslator.containsOriginalId(idFunction.of("b"))).isTrue();
        assertThat(nodeTranslator.containsOriginalId(idFunction.of("c"))).isTrue();
        assertThat(nodeTranslator.containsOriginalId(idFunction.of("d"))).isTrue();

        assertThat(nodeTranslator.containsOriginalId(idFunction.of("x"))).isFalse();
        assertThat(nodeTranslator.containsOriginalId(idFunction.of("e"))).isFalse();
    }

    @Test
    void shouldReturnLabelSpecificNodeCount() {
        var personLabel = NodeLabel.of("Person");
        var personGraph = graphStore.getGraph(personLabel);

        assertThat(personGraph.nodeCount()).isEqualTo(personGraph.labelInformation().nodeCountForLabel(personLabel));
        assertThat(personGraph.labelInformation().nodeCountForLabel(personLabel)).isEqualTo(4);
    }

    @Test
    void shouldReturnNodeLabelsInFilteredIdSpace() {
        var person = NodeLabel.of("Person");
        var personGraph = graphStore.getGraph(person);
        var toFilteredId = filteredIdFunction(personGraph);

        for (var variable : List.of("a", "b", "c", "d")) {
            long filteredId = toFilteredId.apply(variable);
            assertThat(personGraph.labelInformation().nodeLabelsForNodeId(filteredId)).containsExactly(person);
            assertThat(personGraph.labelInformation().hasLabel(filteredId, person)).isTrue();

            var labels = new ArrayList<NodeLabel>();
            personGraph.labelInformation().forEachNodeLabel(filteredId, label -> labels.add(label));
            assertThat(labels).containsExactly(person);
        }
    }

    @Test
    void shouldOnlyExposeLabelsOfTheFilter() {
        var person = NodeLabel.of("Person");
        var ignore = NodeLabel.of("Ignore");
        var personGraph = graphStore.getGraph(person);
        long b = filteredIdFunction(personGraph).apply("b");

        assertThat(
            graphStore.nodes()
                .labelInformation()
                .nodeLabelsForNodeId(graphStore.nodeTranslator().toMappedNodeId(idFunction.of("b")))
        )
            .containsExactlyInAnyOrder(person, ignore);

        assertThat(personGraph.labelInformation().availableNodeLabels()).containsExactly(person);
        assertThat(personGraph.labelInformation().nodeLabelsForNodeId(b)).containsExactly(person);
        assertThat(personGraph.labelInformation().hasLabel(b, ignore)).isFalse();
        assertThatThrownBy(() -> personGraph.labelInformation().nodeCountForLabel(ignore))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldReturnLabelInformationInFilteredIdSpace() {
        var person = NodeLabel.of("Person");
        var personGraph = graphStore.getGraph(person);
        var toFilteredId = filteredIdFunction(personGraph);

        var labelInformation = personGraph.labelInformation();

        assertThat(labelInformation.nodeCountForLabel(person)).isEqualTo(4);
        for (var variable : List.of("a", "b", "c", "d")) {
            assertThat(labelInformation.hasLabel(toFilteredId.apply(variable), person)).isTrue();
        }
    }

    @Test
    void shouldIterateNodesInFilteredIdSpace() {
        var person = NodeLabel.of("Person");
        var personGraph = graphStore.getGraph(person);

        var nodeIds = new ArrayList<Long>();
        personGraph.labelInformation().nodeIterator(Set.of(person)).forEachRemaining((LongConsumer) nodeIds::add);

        assertThat(nodeIds).containsExactly(0L, 1L, 2L, 3L);
    }

    @Test
    void shouldNotSeeLabelsAddedAfterCreation() {
        var graphStore = GdlFactory.of("(a:A)-[:R]->(b:B), (c:B)").build();
        var newLabel = NodeLabel.of("New");
        var unfilteredGraph = graphStore.getUnion();
        var filteredGraph = graphStore.getGraph(NodeLabel.of("B"));

        graphStore.addNodeLabel(newLabel);
        graphStore.nodes().labelInformation().addNodeIdToLabel(0, newLabel);

        assertThat(unfilteredGraph.labelInformation().availableNodeLabels()).contains(newLabel);
        assertThat(unfilteredGraph.labelInformation().hasLabel(0, newLabel)).isTrue();
        assertThat(filteredGraph.labelInformation().availableNodeLabels()).containsExactly(NodeLabel.of("B"));
    }

    @Test
    void shouldReturnRootNodeCount() {
        var personGraph = graphStore.getGraph(NodeLabel.of("Person"));

        assertThat(personGraph.rootNodeMapping().nodeCount()).isEqualTo(4);
        assertThat(personGraph.rootNodeMapping().rootNodeCount()).isEqualTo(6);
        assertThat(graphStore.getUnion().rootNodeMapping().rootNodeCount()).isEqualTo(6);
    }

    @Test
    void shouldStreamRelationshipsCorrectly() {
        var ids = new MutableLong(42);
        String gdl = " (a:A)," +
            " (b:B)," +
            " (a2:A)," +
            " (a)-[:REL]->(b)," +
            " (a)-[:REL]->(a2)," +
            " (a2)-[:REL]->(a)" +
            " (a2)-[:REL]->(b)" +
            " (a2)-[:REL]->(a2)";

        var graphStore = GdlFactory.builder()
            .graphName("test")
            .gdlGraph(gdl)
            .nodeIdFunction(ids::getAndIncrement)
            .build()
            .build();

        var nodeFilteredGraph = graphStore.getGraph(NodeLabel.of("A"), RelationshipType.of("REL"), Optional.empty());

        nodeFilteredGraph.forEachNode(id -> {
            var degree = nodeFilteredGraph.degree(id);

            MutableLong degree_from_stream_relationship = new MutableLong();
            nodeFilteredGraph.streamRelationships(id, 0).forEach(rel -> {
                degree_from_stream_relationship.increment();
            });
            assertThat(degree_from_stream_relationship.longValue()).isEqualTo(degree);

            return true;
        });

    }

    @Test
    void throwDegreeInverseIfNotIndexed() {
        var graph = GdlFactory.of("(a:A)-->(b:B)-->(:B)").build().getGraph(NodeLabel.of("B"));

        assertThatThrownBy(() -> graph.degreeInverse(0))
            .isInstanceOf(UnsupportedOperationException.class)
            .hasMessageContaining("Cannot access inverse relationships as this graph is not inverse indexed.");
    }

    @Test
    void throwForeachInverseRelationshipIfNotIndexed() {
        var graph = GdlFactory.of("(a:A)-->(b:B)-->(:B)").build().getGraph(NodeLabel.of("B"));

        assertThatThrownBy(() -> graph.forEachInverseRelationship(0, (sourceNodeId, targetNodeId) -> true))
            .isInstanceOf(UnsupportedOperationException.class)
            .hasMessageContaining("Cannot access inverse relationships as this graph is not inverse indexed.");
    }

    Function<String, Long> filteredIdFunction(Graph graph) {
        var nodeTranslator = graphStore.nodeTranslator(graph.rootNodeMapping());
        return (variable) -> nodeTranslator.toMappedNodeId(idFunction.of(variable));
    }
}
