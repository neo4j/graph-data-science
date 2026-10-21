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
package org.neo4j.gds.leiden;

import org.assertj.core.data.Offset;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.neo4j.gds.Aggregation;
import org.neo4j.gds.CommunityAlgorithmTasks;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.Orientation;
import org.neo4j.gds.TestGraph;
import org.neo4j.gds.TestProgressTrackerHelper;
import org.neo4j.gds.api.schema.Direction;
import org.neo4j.gds.beta.generator.RandomGraphGenerator;
import org.neo4j.gds.beta.generator.RelationshipDistribution;
import org.neo4j.gds.collections.ha.HugeDoubleArray;
import org.neo4j.gds.collections.ha.HugeLongArray;
import org.neo4j.gds.compat.TestLog;
import org.neo4j.gds.config.RandomGraphGeneratorConfig;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.concurrency.ExecutorServiceUtil;
import org.neo4j.gds.extension.GdlExtension;
import org.neo4j.gds.extension.GdlGraph;
import org.neo4j.gds.extension.Inject;
import org.neo4j.gds.extension.MappedIdFunction;
import org.neo4j.gds.gdl.GdlFactory;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.AssertionsForClassTypes.assertThatThrownBy;
import static org.neo4j.gds.assertj.Extractors.removingThreadId;
import static org.neo4j.gds.assertj.Extractors.replaceTimings;
import static org.neo4j.gds.core.ProcedureConstants.TOLERANCE_DEFAULT;

@GdlExtension
class LeidenTest {

    @GdlGraph(orientation = Orientation.UNDIRECTED)
    private static final String DB_CYPHER =
        "CREATE " +
        "  (a0:Node {optimal: 5000, seed: 1, seed2:-1})," +
        "  (a1:Node {optimal: 4000,seed: 2})," +
        "  (a2:Node {optimal: 5000,seed: 2})," +
        "  (a3:Node {optimal: 5000})," +
        "  (a4:Node {optimal: 5000,seed: 5})," +
        "  (a5:Node {optimal: 4000,seed: 6})," +
        "  (a6:Node {optimal: 4000,seed: 7})," +
        "  (a7:Node {optimal: 4000,seed: 8})," +
        "  (a0)-[:R {weight: 1.0}]->(a1)," +
        "  (a0)-[:R {weight: 1.0}]->(a2)," +
        "  (a0)-[:R {weight: 1.0}]->(a3)," +
        "  (a0)-[:R {weight: 1.0}]->(a4)," +
        "  (a2)-[:R {weight: 1.0}]->(a3)," +
        "  (a2)-[:R {weight: 1.0}]->(a4)," +
        "  (a3)-[:R {weight: 1.0}]->(a4)," +
        "  (a1)-[:R {weight: 1.0}]->(a5)," +
        "  (a1)-[:R {weight: 1.0}]->(a6)," +
        "  (a1)-[:R {weight: 1.0}]->(a7)," +
        "  (a5)-[:R {weight: 1.0}]->(a6)," +
        "  (a5)-[:R {weight: 1.0}]->(a7)," +
        "  (a6)-[:R {weight: 1.0}]->(a7)";

    @Inject
    private TestGraph graph;

    @Inject
    private MappedIdFunction mappedIdFunction;

    @Test
    void leiden() {
        int maxLevels = 3;
        Leiden leiden = new Leiden(
            graph,
            maxLevels,
            LeidenParameters.DEFAULT_GAMMA,
            LeidenParameters.DEFAULT_THETA,
            LeidenParameters.DEFAULT_INTERMEDIATE_COMMUNITIES,
            19L,
            null,
            TOLERANCE_DEFAULT,
            new Concurrency(1),
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        );

        var leidenResult = leiden.compute();

        assertThat(leidenResult.ranLevels()).isLessThanOrEqualTo(maxLevels);
        assertThat(leidenResult.didConverge()).isTrue();

        var communities = leidenResult.communities();
        var communitiesMap = LongStream
            .range(0, graph.nodeCount())
            .mapToObj(v -> "a" + v)
            .collect(Collectors.groupingBy(v -> communities.get(mappedIdFunction.of(v))));

        assertThat(communitiesMap.values())
            .hasSize(2)
            .satisfiesExactlyInAnyOrder(
                community -> assertThat(community).containsExactlyInAnyOrder("a0", "a2", "a3", "a4"),
                community -> assertThat(community).containsExactlyInAnyOrder("a1", "a5", "a6", "a7")
            );
    }

    @Test
    void shouldWorkWithBestSeed() {
        int maxLevels = 3;
        Leiden leiden = new Leiden(
            graph,
            maxLevels,
            LeidenParameters.DEFAULT_GAMMA,
            LeidenParameters.DEFAULT_THETA,
            LeidenParameters.DEFAULT_INTERMEDIATE_COMMUNITIES,
            19L,
            graph.nodeProperties("optimal"),
            TOLERANCE_DEFAULT,
            new Concurrency(1),
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        );

        var leidenResult = leiden.compute();

        assertThat(leidenResult.ranLevels()).isEqualTo(1);
        assertThat(leidenResult.didConverge()).isTrue();

        var communities = leidenResult.communities();
        var communitiesMap = LongStream
            .range(0, graph.nodeCount())
            .mapToObj(v -> "a" + v)
            .collect(Collectors.groupingBy(v -> communities.get(mappedIdFunction.of(v))));

        assertThat(communitiesMap.values())
            .hasSize(2)
            .satisfiesExactlyInAnyOrder(
                community -> assertThat(community).containsExactlyInAnyOrder("a0", "a2", "a3", "a4"),
                community -> assertThat(community).containsExactlyInAnyOrder("a1", "a5", "a6", "a7")
            );
        assertThat(communitiesMap.keySet()).containsExactly(4000L, 5000L);

        assertThat(leidenResult.modularity()).isGreaterThan(0);
    }

    @Test
    void shouldWorkWithMissingSeed() {
        int maxLevels = 3;
        Leiden leiden = new Leiden(
            graph,
            maxLevels,
            LeidenParameters.DEFAULT_GAMMA,
            LeidenParameters.DEFAULT_THETA,
            LeidenParameters.DEFAULT_INTERMEDIATE_COMMUNITIES,
            19L,
            graph.nodeProperties("seed"),
            TOLERANCE_DEFAULT,
            new Concurrency(1),
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        );

        var leidenResult = leiden.compute();

        assertThat(leidenResult.ranLevels()).isEqualTo(1);
        assertThat(leidenResult.didConverge()).isTrue();

        var communities = leidenResult.communities();
        var communitiesMap = LongStream
            .range(0, graph.nodeCount())
            .mapToObj(v -> "a" + v)
            .collect(Collectors.groupingBy(v -> communities.get(mappedIdFunction.of(v))));

        assertThat(communitiesMap.values())
            .hasSize(2)
            .satisfiesExactlyInAnyOrder(
                community -> assertThat(community).containsExactlyInAnyOrder("a0", "a2", "a3", "a4"),
                community -> assertThat(community).containsExactlyInAnyOrder("a1", "a5", "a6", "a7")
            );
    }

    @Test
    void shouldThrowForNegativeSeed() {
        int maxLevels = 3;
        Leiden leiden = new Leiden(
            graph,
            maxLevels,
            LeidenParameters.DEFAULT_GAMMA,
            LeidenParameters.DEFAULT_THETA,
            LeidenParameters.DEFAULT_INTERMEDIATE_COMMUNITIES,
            19L,
            graph.nodeProperties("seed2"),
            TOLERANCE_DEFAULT,
            new Concurrency(1),
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        );

        assertThatThrownBy(leiden::compute).hasMessageContaining("non-negative");

    }

    @Test
    void shouldMaintainPartition() {
        var localCommunities = HugeLongArray.of(1, 1, 1, 3, 3, 3, 1, 3);
        var refinedCommunities = HugeLongArray.of(1, 1, 2, 3, 4, 3, 1, 3);
        var aggregationPhase = new GraphAggregationPhase(
            graph,
            Direction.UNDIRECTED,
            refinedCommunities,
            4,
            ExecutorServiceUtil.DEFAULT_SINGLE_THREAD_POOL,
            new Concurrency(1),
            TerminationFlag.RUNNING_TRUE,
            ProgressTracker.NULL_TRACKER
        );
        var nodeCount = graph.nodeCount();
        HugeDoubleArray refinedVolumes = HugeDoubleArray.newArray(nodeCount);
        var workingGraph = aggregationPhase.run();
        var nextCommunities = Leiden.maintainPartition(
            workingGraph,
            localCommunities,
            refinedVolumes,
            nodeCount
        ).seededCommunitiesForNextIteration;
        assertThat(nextCommunities.toArray()).containsExactly(0, 0, 2, 2);

    }

    @Test
    void seedManagerShouldWork() {
        var noSeed = SeedCommunityManager.create(false, HugeLongArray.of(0, 1, 2, 3, 4));
        var seededStart = HugeLongArray.of(200, 201, 201, 203, 203);
        var seed = SeedCommunityManager.create(true, seededStart);

        graph.forEachNode(nodeId -> {
            assertThat(noSeed.mapToSeed(nodeId)).isEqualTo(nodeId);
            return true;
        });

        assertThat(seededStart.toArray()).isEqualTo(new long[]{0, 1, 1, 3, 3});

        assertThat(seed.mapToSeed(3)).isEqualTo(203);
        assertThat(seed.mapToSeed(1)).isEqualTo(201);
        assertThat(seed.mapToSeed(0)).isEqualTo(200);

    }

    @Test
    void shouldComplyWithTolerance() {

        var myGraph = RandomGraphGenerator
            .builder()
            .nodeCount(200)
            .averageDegree(10)
            .relationshipDistribution(RelationshipDistribution.UNIFORM)
            .direction(Direction.UNDIRECTED)
            .allowSelfLoops(RandomGraphGeneratorConfig.AllowSelfLoops.NO)
            .aggregation(Aggregation.SINGLE)
            .seed(42)
            .build()
            .generate();

        // modularities default tolerance:
//[0.17948140340725127, 0.18614779451781124, 0.19087468397159016, 0.0, 0.0]
        var gamma = 1.0;
        Leiden leiden = new Leiden(
            myGraph,
            5,
            gamma,
            0.01,
            false,
            42,
            null,
            0.1,
            new Concurrency(1),
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        );
        var leidenResult = leiden.compute();
        assertThat(leidenResult.ranLevels()).isEqualTo(2);
        assertThat(leidenResult.modularity()).isCloseTo(0.186147, Offset.offset(1e-6));
    }

    @Test
    void shouldWorkIfStopAtFirstIteration() {

        var query = " CREATE\n" +
                    "          (c:C {id: 0}) \n" +
                    "        , (d:D {id: 1}) ";
        var empty = GdlFactory.of(query).build().getUnion();
        var result = new Leiden(
            empty,
            5,
            1,
            0.01,
            false,
            42,
            null,
            0.1,
            new Concurrency(1),
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        ).compute();
        var communities = result.communities();
        assertThat(communities.toArray()).isEqualTo(new long[]{0, 1});


    }

    @Test
    void shouldWorkIfSeedPropertyIsFiltered() {
        // Context:
        //      The initial seeding of Leiden assumes that if a seed property is provided,
        //      then at least one node has the value set.
        //
        // Edge case:
        //      If the seed property exist on a subset of the nodes, and we filter the
        //      graph such that none of the filtered nodes has the property, then we
        //      shouldn't crash.
        var graphStore = GdlFactory.of("(a0: NodeA {seed: 1}), (a1: NodeB)").build();
        var filteredGraph = graphStore.getGraph(NodeLabel.of("NodeB"));
        int maxLevels = 3;
        Leiden leiden = new Leiden(
            filteredGraph,
            maxLevels,
            LeidenParameters.DEFAULT_GAMMA,
            LeidenParameters.DEFAULT_THETA,
            LeidenParameters.DEFAULT_INTERMEDIATE_COMMUNITIES,
            19L,
            filteredGraph.nodeProperties("seed"),
            TOLERANCE_DEFAULT,
            new Concurrency(1),
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        );

        assertThatNoException().isThrownBy(() -> leiden.compute());
    }

    @Nested
    @GdlExtension
    class ProgressTrackingTest {

        @GdlGraph(orientation = Orientation.UNDIRECTED)
        private static final String DB_CYPHER =
            "CREATE " +
                "  (a0:Node {optimal: 5000, seed: 1, seed2:-1})," +
                "  (a1:Node {optimal: 4000,seed: 2})," +
                "  (a2:Node {optimal: 5000,seed: 2})," +
                "  (a3:Node {optimal: 5000})," +
                "  (a4:Node {optimal: 5000,seed: 5})," +
                "  (a5:Node {optimal: 4000,seed: 6})," +
                "  (a6:Node {optimal: 4000,seed: 7})," +
                "  (a7:Node {optimal: 4000,seed: 8})," +
                "  (a0)-[:R {weight: 1.0}]->(a1)," +
                "  (a0)-[:R {weight: 1.0}]->(a2)," +
                "  (a0)-[:R {weight: 1.0}]->(a3)," +
                "  (a0)-[:R {weight: 1.0}]->(a4)," +
                "  (a2)-[:R {weight: 1.0}]->(a3)," +
                "  (a2)-[:R {weight: 1.0}]->(a4)," +
                "  (a3)-[:R {weight: 1.0}]->(a4)," +
                "  (a1)-[:R {weight: 1.0}]->(a5)," +
                "  (a1)-[:R {weight: 1.0}]->(a6)," +
                "  (a1)-[:R {weight: 1.0}]->(a7)," +
                "  (a5)-[:R {weight: 1.0}]->(a6)," +
                "  (a5)-[:R {weight: 1.0}]->(a7)," +
                "  (a6)-[:R {weight: 1.0}]->(a7)";

        @Inject
        private TestGraph graph;

        @Test
        void shouldLogProgress() {
            var parameters = new LeidenParameters(
                new Concurrency(4),
                LeidenParameters.DEFAULT_TOLERANCE,
                null,
                3,
                LeidenParameters.DEFAULT_GAMMA,
                LeidenParameters.DEFAULT_GAMMA,
                LeidenParameters.DEFAULT_INTERMEDIATE_COMMUNITIES,
                Optional.of(19L)
            );
            var progressTrackerWithLog = TestProgressTrackerHelper.create(
                CommunityAlgorithmTasks.leiden(graph, parameters),
                new Concurrency(1)
            );

            var progressTracker = progressTrackerWithLog.progressTracker();
            var leiden = new Leiden(
                graph,
                parameters,
                null,
                progressTracker,
                TerminationFlag.RUNNING_TRUE
            );

            leiden.compute();

            var log = progressTrackerWithLog.log();
            assertThat(log.getMessages(TestLog.INFO))
                .extracting(removingThreadId())
                .extracting(replaceTimings())
                .containsExactly(
                    "Leiden :: Start",
                    "Leiden :: Initialization :: Start",
                    "Leiden :: Initialization 12%",
                    "Leiden :: Initialization 25%",
                    "Leiden :: Initialization 37%",
                    "Leiden :: Initialization 50%",
                    "Leiden :: Initialization 62%",
                    "Leiden :: Initialization 75%",
                    "Leiden :: Initialization 87%",
                    "Leiden :: Initialization 100%",
                    "Leiden :: Initialization :: Finished",
                    "Leiden :: Iteration :: Start",
                    "Leiden :: Iteration :: Local Move 1 of 3 :: Start",
                    "Leiden :: Iteration :: Local Move 1 of 3 100%",
                    "Leiden :: Iteration :: Local Move 1 of 3 :: Finished",
                    "Leiden :: Iteration :: Modularity Computation 1 of 3 :: Start",
                    "Leiden :: Iteration :: Modularity Computation 1 of 3 12%",
                    "Leiden :: Iteration :: Modularity Computation 1 of 3 25%",
                    "Leiden :: Iteration :: Modularity Computation 1 of 3 37%",
                    "Leiden :: Iteration :: Modularity Computation 1 of 3 50%",
                    "Leiden :: Iteration :: Modularity Computation 1 of 3 62%",
                    "Leiden :: Iteration :: Modularity Computation 1 of 3 75%",
                    "Leiden :: Iteration :: Modularity Computation 1 of 3 87%",
                    "Leiden :: Iteration :: Modularity Computation 1 of 3 100%",
                    "Leiden :: Iteration :: Modularity Computation 1 of 3 :: Finished",
                    "Leiden :: Iteration :: Refinement 1 of 3 :: Start",
                    "Leiden :: Iteration :: Refinement 1 of 3 12%",
                    "Leiden :: Iteration :: Refinement 1 of 3 25%",
                    "Leiden :: Iteration :: Refinement 1 of 3 37%",
                    "Leiden :: Iteration :: Refinement 1 of 3 50%",
                    "Leiden :: Iteration :: Refinement 1 of 3 62%",
                    "Leiden :: Iteration :: Refinement 1 of 3 75%",
                    "Leiden :: Iteration :: Refinement 1 of 3 87%",
                    "Leiden :: Iteration :: Refinement 1 of 3 100%",
                    "Leiden :: Iteration :: Refinement 1 of 3 :: Finished",
                    "Leiden :: Iteration :: Aggregation 1 of 3 :: Start",
                    "Leiden :: Iteration :: Aggregation 1 of 3 12%",
                    "Leiden :: Iteration :: Aggregation 1 of 3 25%",
                    "Leiden :: Iteration :: Aggregation 1 of 3 37%",
                    "Leiden :: Iteration :: Aggregation 1 of 3 50%",
                    "Leiden :: Iteration :: Aggregation 1 of 3 62%",
                    "Leiden :: Iteration :: Aggregation 1 of 3 75%",
                    "Leiden :: Iteration :: Aggregation 1 of 3 87%",
                    "Leiden :: Iteration :: Aggregation 1 of 3 100%",
                    "Leiden :: Iteration :: Aggregation 1 of 3 :: Finished",
                    "Leiden :: Iteration :: Local Move 2 of 3 :: Start",
                    "Leiden :: Iteration :: Local Move 2 of 3 100%",
                    "Leiden :: Iteration :: Local Move 2 of 3 :: Finished",
                    "Leiden :: Iteration :: Modularity Computation 2 of 3 :: Start",
                    "Leiden :: Iteration :: Modularity Computation 2 of 3 100%",
                    "Leiden :: Iteration :: Modularity Computation 2 of 3 :: Finished",
                    "Leiden :: Iteration :: Finished",
                    "Leiden :: Finished"
                );
        }
    }

}
