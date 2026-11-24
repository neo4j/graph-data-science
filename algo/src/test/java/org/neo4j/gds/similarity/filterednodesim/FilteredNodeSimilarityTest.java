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
package org.neo4j.gds.similarity.filterednodesim;

import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.gds.SimilarityAlgorithmTasks;
import org.neo4j.gds.TestGraph;
import org.neo4j.gds.TestProgressTrackerHelper;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.extension.GdlExtension;
import org.neo4j.gds.extension.GdlGraph;
import org.neo4j.gds.extension.IdFunction;
import org.neo4j.gds.extension.Inject;
import org.neo4j.gds.gdl.GdlFactory;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.similarity.FilteringParameters;
import org.neo4j.gds.similarity.filtering.NodeFilter;
import org.neo4j.gds.similarity.filtering.NodeIdNodeFilter;
import org.neo4j.gds.similarity.nodesim.NodeSimilarity;
import org.neo4j.gds.similarity.nodesim.NodeSimilarityParameters;
import org.neo4j.gds.similarity.nodesim.NodeSimilaritySpec;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.neo4j.gds.assertj.Extractors.removingThreadId;
import static org.neo4j.gds.compat.TestLog.INFO;

@GdlExtension
class FilteredNodeSimilarityTest {

    @GdlGraph
    private static final String DB_CYPHER = "CREATE" +
        "  (a:Person)" +
        ", (b:Person)" +
        ", (c:Person)" +
        ", (d:Person)" +
        ", (i1:Item)" +
        ", (i2:Item)" +
        ", (i3:Item)" +
        ", (i4:Item)" +
        ", (a)-[:LIKES {prop: 1.0}]->(i1)" +
        ", (a)-[:LIKES {prop: 1.0}]->(i2)" +
        ", (a)-[:LIKES {prop: 2.0}]->(i3)" +
        ", (b)-[:LIKES {prop: 1.0}]->(i1)" +
        ", (b)-[:LIKES {prop: 1.0}]->(i2)" +
        ", (c)-[:LIKES {prop: 1.0}]->(i3)" +
        ", (d)-[:LIKES {prop: 0.5}]->(i1)" +
        ", (d)-[:LIKES {prop: 1.0}]->(i2)" +
        ", (d)-[:LIKES {prop: 1.0}]->(i3)";

    @Inject
    private TestGraph graph;

    @Inject
    private IdFunction idFunction;

    @Inject
    private NodeTranslator nodeTranslator;

    @Test
    void should() {
        var sourceNodeFilter = Stream.of("a", "b", "c").map(idFunction::of).collect(Collectors.toSet());

        var nodeSimParams = createNodeSimParams(1, 10, false);
        var params = createFilteredNodeSimParams(sourceNodeFilter, nodeSimParams);

        var filteredNodeSimilarity = new NodeSimilarity(
            graph,
            params.nodeSimilarityParameters(),
            ProgressTracker.NULL_TRACKER,
            params.filteringParameters().sourceFilter(),
            params.filteringParameters().targetFilter(),
            TerminationFlag.RUNNING_TRUE
        );

        // no results for nodes that are not specified in the node filter -- nice
        var noOfResultsWithSourceNodeOutsideOfFilter = filteredNodeSimilarity.compute()
            .streamResult()
            .filter(res -> !sourceNodeFilter.contains(nodeTranslator.toOriginalNodeId(res.node1)))
            .count();
        assertThat(noOfResultsWithSourceNodeOutsideOfFilter).isEqualTo(0L);

        // nodes outside of the node filter are not present as target nodes either -- not nice
        var noOfResultsWithTargetNodeOutSideOfFilter = filteredNodeSimilarity.compute()
            .streamResult()
            .filter(res -> !sourceNodeFilter.contains(nodeTranslator.toOriginalNodeId(res.node2)))
            .count();
        assertThat(noOfResultsWithTargetNodeOutSideOfFilter).isGreaterThan(0);
    }


    @Test
    void shouldSurviveIoannisObjections() {
        var sourceNodeFilter = Set.of(idFunction.of("d"));

        var nodeSimParams = createNodeSimParams(1, 10, false);
        var params = createFilteredNodeSimParams(sourceNodeFilter, nodeSimParams);

        var filteredNodeSimilarity = new NodeSimilarity(
            graph,
            params.nodeSimilarityParameters(),
            ProgressTracker.NULL_TRACKER,
            params.filteringParameters().sourceFilter(),
            params.filteringParameters().targetFilter(),
            TerminationFlag.RUNNING_TRUE
        );

        // no results for nodes that are not specified in the node filter -- nice
        var noOfResultsWithSourceNodeOutsideOfFilter = filteredNodeSimilarity.compute()
            .streamResult()
            .filter(res -> !sourceNodeFilter.contains(nodeTranslator.toOriginalNodeId(res.node1)))
            .count();
        assertThat(noOfResultsWithSourceNodeOutsideOfFilter).isEqualTo(0L);

        // nodes outside of the node filter are not present as target nodes either -- not nice
        var noOfResultsWithTargetNodeOutSideOfFilter = filteredNodeSimilarity.compute()
            .streamResult()
            .filter(res -> !sourceNodeFilter.contains(nodeTranslator.toOriginalNodeId(res.node2)))
            .count();
        assertThat(noOfResultsWithTargetNodeOutSideOfFilter).isGreaterThan(0);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldSurviveIoannisFurtherObjections(boolean enableWcc) {
        var sourceNodeFilter = Set.of(idFunction.of("d"));

        var nodeSimParams = createNodeSimParams(1, 1, enableWcc);
        var params = createFilteredNodeSimParams(sourceNodeFilter, nodeSimParams);

        var filteredNodeSimilarity = new NodeSimilarity(
            graph,
            params.nodeSimilarityParameters(),
            ProgressTracker.NULL_TRACKER,
            params.filteringParameters().sourceFilter(),
            params.filteringParameters().targetFilter(),
            TerminationFlag.RUNNING_TRUE
        );

        // no results for nodes that are not specified in the node filter -- nice
        var noOfResultsWithSourceNodeOutsideOfFilter = filteredNodeSimilarity.compute()
            .streamResult()
            .filter(res -> !sourceNodeFilter.contains(nodeTranslator.toOriginalNodeId(res.node1)))
            .count();
        assertThat(noOfResultsWithSourceNodeOutsideOfFilter).isEqualTo(0L);

        // nodes outside of the node filter are not present as target nodes either -- not nice
        var noOfResultsWithTargetNodeOutSideOfFilter = filteredNodeSimilarity.compute()
            .streamResult()
            .filter(res -> !sourceNodeFilter.contains(nodeTranslator.toOriginalNodeId(res.node2)))
            .count();
        assertThat(noOfResultsWithTargetNodeOutSideOfFilter).isGreaterThan(0);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 4})
    void shouldReturnTargetNodesWithLowerIdOnTopK(int concurrency) {
        //This can occur in practice
        var gdl = GdlFactory.of("(a)-[:R]->(b)<-[:R]-(c)").build().getUnion();
        var params = mock(NodeSimilarityParameters.class);
        when(params.metricSpec()).thenReturn(NodeSimilaritySpec.JACCARD);
        when(params.computeToStream()).thenReturn(true);
        when(params.normalizedN()).thenReturn(1);
        when(params.hasTopN()).thenReturn(true);
        when(params.hasTopK()).thenReturn(true);
        when(params.normalizedK()).thenReturn(1);
        when(params.concurrency()).thenReturn(new Concurrency(concurrency));
        when(params.useComponents()).thenReturn(false);
        when(params.degreeCutoff()).thenReturn(0);
        when(params.upperDegreeCutoff()).thenReturn(100);
        var filteredNodeSimilarity = new NodeSimilarity(
            gdl,
            params,
            ProgressTracker.NULL_TRACKER,
            NodeFilter.ALLOW_EVERYTHING,
            value -> value==0,
            TerminationFlag.RUNNING_TRUE
        );

        var result = filteredNodeSimilarity.compute();

        //a is 0, c = 2
        assertThat(result.streamResult().toList()).hasSize(1);

    }

    @ParameterizedTest
    @ValueSource(ints = {1, 4})
    void shouldReturnTargetNodesWithLowerIdOnTopN(int concurrency) {
        //This situation cannot occur in practice
        var gdl = GdlFactory.of("(a)-[:R]->(b)<-[:R]-(c)").build().getUnion();
        var params = mock(NodeSimilarityParameters.class);
        when(params.metricSpec()).thenReturn(NodeSimilaritySpec.JACCARD);
        when(params.computeToStream()).thenReturn(true);
        when(params.normalizedN()).thenReturn(1);
        when(params.hasTopN()).thenReturn(true);
        when(params.concurrency()).thenReturn(new Concurrency(concurrency));
        when(params.useComponents()).thenReturn(false);
        when(params.degreeCutoff()).thenReturn(0);
        when(params.upperDegreeCutoff()).thenReturn(100);
        var filteredNodeSimilarity = new NodeSimilarity(
            gdl,
            params,
            ProgressTracker.NULL_TRACKER,
            NodeFilter.ALLOW_EVERYTHING,
            value -> value==0,
            TerminationFlag.RUNNING_TRUE
        );

        var result = filteredNodeSimilarity.compute();
        //a is 0, c = 2
        assertThat(result.streamResult().toList()).hasSize(1);

    }



    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void shouldLogProgressAccurately(int concurrencyValue) {
        var sourceNodeFilter = Set.of(idFunction.of("c"), idFunction.of("d"));

        var nodeSimParams = createNodeSimParams(concurrencyValue, 1, false);
        var params = createFilteredNodeSimParams(sourceNodeFilter, nodeSimParams);

        var progressTrackerWithLog = TestProgressTrackerHelper.create(
            SimilarityAlgorithmTasks.filteredNodeSimilarity(graph, params),
            new Concurrency(concurrencyValue)
        );

        var progressTracker = progressTrackerWithLog.progressTracker();
        var log = progressTrackerWithLog.log();

        var filteredNodeSimilarity = new NodeSimilarity(
            graph,
            params.nodeSimilarityParameters(),
            progressTracker,
            params.filteringParameters().sourceFilter(),
            NodeFilter.ALLOW_EVERYTHING,
            TerminationFlag.RUNNING_TRUE
        );

        filteredNodeSimilarity.compute();

        assertThat(log.getMessages(INFO))
            .extracting(removingThreadId())
            .containsExactly(
                "Filtered Node Similarity :: Start",
                "Filtered Node Similarity :: prepare :: Start",
                "Filtered Node Similarity :: prepare 33%",
                "Filtered Node Similarity :: prepare 55%",
                "Filtered Node Similarity :: prepare 66%",
                "Filtered Node Similarity :: prepare 100%",
                "Filtered Node Similarity :: prepare :: Finished",
                "Filtered Node Similarity :: compare node pairs :: Start",
                "Filtered Node Similarity :: compare node pairs 12%",
                "Filtered Node Similarity :: compare node pairs 25%",
                "Filtered Node Similarity :: compare node pairs 37%",
                "Filtered Node Similarity :: compare node pairs 50%",
                "Filtered Node Similarity :: compare node pairs 62%",
                "Filtered Node Similarity :: compare node pairs 75%",
                "Filtered Node Similarity :: compare node pairs 100%",
                "Filtered Node Similarity :: compare node pairs :: Finished",
                "Filtered Node Similarity :: Finished"
            );
    }

    private static @NonNull NodeSimilarityParameters createNodeSimParams(
        int value,
        int normalizedK,
        boolean useComponents
    ) {
        return new NodeSimilarityParameters(
            new Concurrency(value),
            NodeSimilaritySpec.JACCARD,
            1,
            Integer.MAX_VALUE,
            normalizedK,
            10,
            0,
            true,
            false,
            useComponents,
            null
        );
    }

    private @NonNull FilteredNodeSimilarityParameters createFilteredNodeSimParams(
        Set<Long> sourceNodeFilter,
        NodeSimilarityParameters nodeSimParams
    ) {
        var mappedSourceNodeFilter = sourceNodeFilter.stream()
            .map(nodeTranslator::toMappedNodeId)
            .collect(Collectors.toSet());
        NodeIdNodeFilter nodeIdNodeFilter = new NodeIdNodeFilter(mappedSourceNodeFilter);


        return new FilteredNodeSimilarityParameters(
            nodeSimParams,
            new FilteringParameters(
                nodeIdNodeFilter,
                NodeFilter.ALLOW_EVERYTHING
            )
        );
    }
}
