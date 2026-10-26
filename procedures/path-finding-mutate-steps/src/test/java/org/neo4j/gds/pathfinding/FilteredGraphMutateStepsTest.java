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
package org.neo4j.gds.pathfinding;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.applications.algorithms.machinery.MutateRelationshipService;
import org.neo4j.gds.collections.ha.HugeDoubleArray;
import org.neo4j.gds.collections.ha.HugeLongArray;
import org.neo4j.gds.collections.ha.HugeObjectArray;
import org.neo4j.gds.extension.GdlExtension;
import org.neo4j.gds.extension.GdlGraph;
import org.neo4j.gds.extension.IdFunction;
import org.neo4j.gds.extension.Inject;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.maxflow.FlowRelationship;
import org.neo4j.gds.maxflow.FlowResult;
import org.neo4j.gds.paths.PathResult;
import org.neo4j.gds.paths.dijkstra.PathFindingResult;
import org.neo4j.gds.pricesteiner.PrizeCollectingSteinerTreeResult;
import org.neo4j.gds.spanningtree.SpanningTree;
import org.neo4j.gds.steiner.ShortestPathsSteinerAlgorithm;
import org.neo4j.gds.steiner.SteinerTreeResult;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The mutate steps receive results in the id space of a node filtered graph,
 * but must add the relationships to the graph store in the root id space.
 */
@GdlExtension
class FilteredGraphMutateStepsTest {

    @GdlGraph(idOffset = 42)
    private static final String GDL =
        "  (x:Ignore)" +
        ", (a:Node)" +
        ", (b:Node)" +
        ", (c:Node)" +
        ", (a)-[:REL]->(b)" +
        ", (b)-[:REL]->(c)";

    private static final String MUTATE_TYPE = "MUTATED";
    private static final String MUTATE_PROPERTY = "p";

    @Inject
    private GraphStore graphStore;

    @Inject
    private IdFunction idFunction;

    private final MutateRelationshipService mutateRelationshipService = new MutateRelationshipService(Log.noOpLog());

    private Graph filteredGraph;
    private NodeTranslator filteredTranslator;

    @BeforeEach
    void setup() {
        filteredGraph = graphStore.getGraph(NodeLabel.of("Node"));
        filteredTranslator = graphStore.nodeTranslator(filteredGraph.rootNodeMapping());
        // guard: the filtered id space must differ from the root id space
        assertThat(filteredId("a")).isNotEqualTo(graphStore.nodeTranslator().toMappedNodeId(idFunction.of("a")));
    }

    @Test
    void spanningTree() {
        var parent = parentArray("b", "a", "c", "b");
        var spanningTree = new SpanningTree(filteredId("a"), 3, 3, parent, n -> 1.0, 2.0);

        new SpanningTreeMutateStep(MUTATE_TYPE, MUTATE_PROPERTY, mutateRelationshipService)
            .execute(filteredGraph, graphStore, spanningTree);

        assertThat(mutatedRelationships()).containsExactlyInAnyOrder(
            relationship("a", "b"),
            relationship("b", "c")
        );
    }

    @Test
    void steinerTree() {
        var parent = parentArray("b", "a", "c", "b");
        parent.set(filteredId("a"), ShortestPathsSteinerAlgorithm.ROOT_NODE);
        var result = new SteinerTreeResult(parent, HugeDoubleArray.of(0, 1, 1), 2.0, 3, 1);

        new SteinerTreeMutateStep(MUTATE_TYPE, MUTATE_PROPERTY, idFunction.of("a"), mutateRelationshipService)
            .execute(filteredGraph, graphStore, result);

        assertThat(mutatedRelationships()).containsExactlyInAnyOrder(
            relationship("a", "b"),
            relationship("b", "c")
        );
    }

    @Test
    void prizeCollectingSteinerTree() {
        var parent = parentArray("b", "a", "c", "b");
        parent.set(filteredId("a"), PrizeCollectingSteinerTreeResult.ROOT);
        var result = new PrizeCollectingSteinerTreeResult(parent, HugeDoubleArray.of(0, 1, 1), 3, 2.0, 0.0);

        new PrizeCollectingSteinerTreeMutateStep(MUTATE_TYPE, MUTATE_PROPERTY, mutateRelationshipService)
            .execute(filteredGraph, graphStore, result);

        assertThat(mutatedRelationships()).containsExactlyInAnyOrder(
            relationship("a", "b"),
            relationship("b", "c")
        );
    }

    @Test
    void maxFlow() {
        var flow = HugeObjectArray.of(
            new FlowRelationship(filteredId("a"), filteredId("b"), 1.0),
            new FlowRelationship(filteredId("b"), filteredId("c"), 1.0)
        );

        new MaxFlowMutateStep(MUTATE_TYPE, MUTATE_PROPERTY, mutateRelationshipService)
            .execute(filteredGraph, graphStore, new FlowResult(flow, 1.0));

        assertThat(mutatedRelationships()).containsExactlyInAnyOrder(
            relationship("a", "b"),
            relationship("b", "c")
        );
    }

    @Test
    void shortestPath() {
        var path = new PathResult(
            0,
            filteredId("a"),
            filteredId("c"),
            new long[]{filteredId("a"), filteredId("b"), filteredId("c")},
            new long[0],
            new double[]{0.0, 1.0, 2.0}
        );

        new ShortestPathMutateStep(MUTATE_TYPE, mutateRelationshipService)
            .execute(filteredGraph, graphStore, new PathFindingResult(Stream.of(path)));

        assertThat(mutatedRelationships()).containsExactly(relationship("a", "c"));
    }

    @Test
    void search() {
        var result = HugeLongArray.of(filteredId("a"), filteredId("b"), filteredId("c"));

        new SearchMutateStep(mutateRelationshipService, MUTATE_TYPE)
            .execute(filteredGraph, graphStore, result);

        assertThat(mutatedRelationships()).containsExactlyInAnyOrder(
            relationship("a", "b"),
            relationship("b", "c")
        );
    }

    /**
     * Creates a parent array in the filtered id space from (child, parent) pairs.
     */
    private HugeLongArray parentArray(String... childParentPairs) {
        var parent = HugeLongArray.newArray(filteredGraph.nodeCount());
        parent.fill(-1L);
        for (int i = 0; i < childParentPairs.length; i += 2) {
            parent.set(filteredId(childParentPairs[i]), filteredId(childParentPairs[i + 1]));
        }
        return parent;
    }

    private long filteredId(String variable) {
        return filteredTranslator.toMappedNodeId(idFunction.of(variable));
    }

    private List<Long> relationship(String source, String target) {
        return List.of(idFunction.of(source), idFunction.of(target));
    }

    private Set<List<Long>> mutatedRelationships() {
        var graph = graphStore.getGraph(RelationshipType.of(MUTATE_TYPE));
        var nodeTranslator = graphStore.nodeTranslator();
        var relationships = new HashSet<List<Long>>();
        graph.forEachNode(nodeId -> {
            graph.forEachRelationship(nodeId, (source, target) -> {
                relationships.add(List.of(
                    nodeTranslator.toOriginalNodeId(source),
                    nodeTranslator.toOriginalNodeId(target)
                ));
                return true;
            });
            return true;
        });
        return relationships;
    }
}
