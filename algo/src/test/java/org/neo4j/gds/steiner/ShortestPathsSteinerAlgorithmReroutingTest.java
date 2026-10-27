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
package org.neo4j.gds.steiner;

import org.neo4j.gds.TranslatedInputNode;
import org.neo4j.gds.TranslatedListInputNodes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.neo4j.gds.Orientation;
import org.neo4j.gds.TestGraph;
import org.neo4j.gds.TestProgressTracker;
import org.neo4j.gds.compat.TestLog;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.concurrency.DefaultPool;
import org.neo4j.gds.core.utils.logging.LoggerForProgressTrackingAdapter;
import org.neo4j.gds.extension.GdlExtension;
import org.neo4j.gds.extension.GdlGraph;
import org.neo4j.gds.extension.Inject;
import org.neo4j.gds.extension.MappedIdFunction;
import org.neo4j.gds.logging.GdsTestLog;
import org.neo4j.gds.progress.registration.EmptyTaskRegistryFactory;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.gds.assertj.Extractors.removingThreadId;
import static org.neo4j.gds.assertj.Extractors.replaceTimings;

@GdlExtension
class ShortestPathsSteinerAlgorithmReroutingTest {

    static String getTwoReroutesQuery = "CREATE " +
                                        "  (a0:Node)," +
                                        "  (a1:Node)," +
                                        "  (a2:Node)," +
                                        "  (a3:Node)," +
                                        "  (a4:Node)," +
                                        "  (a5:Node)," +
                                        "  (a6:Node)," +
                                        "  (a7:Node)," +


                                        "  (a0)-[:R {weight: 1.0}]->(a1)," +
                                        "  (a0)-[:R {weight: 10.0}]->(a4)," +
                                        "  (a0)-[:R {weight: 10.0}]->(a7)," +

                                        "  (a1)-[:R {weight: 1.0}]->(a2)," +
                                        "  (a2)-[:R {weight: 1.0}]->(a3)," +

                                        "  (a4)-[:R {weight: 1.0}]->(a3)," +

                                        "  (a3)-[:R {weight: 1.0}]->(a5)," +
                                        "  (a5)-[:R {weight: 1.0}]->(a6)," +

                                        "  (a4)-[:R {weight: 1.0}]->(a6) ";

    static String getGraphQuery = "CREATE " +
                                  "  (a0:Node)," +
                                  "  (a1:Node)," +
                                  "  (a2:Node)," +
                                  "  (a3:Node)," +
                                  "  (a4:Node)," +
                                  " (a5:Node)," +

                                  "  (a0)-[:R {weight: 1.0}]->(a1)," +
                                  "  (a0)-[:R {weight: 4.0}]->(a4)," +

                                  "  (a1)-[:R {weight: 1.0}]->(a2)," +
                                  "  (a2)-[:R {weight: 1.0}]->(a3)," +

                                  "  (a4)-[:R {weight: 0.0}]->(a3)";

    static String getNoRerouteQuery = "CREATE " +
                                      "  (a0:Node)," +
                                      "  (a1:Node)," +
                                      "  (a2:Node)," +
                                      "  (a3:Node)," +
                                      "  (a0)-[:R {weight: 1.0}]->(a1)," +
                                      "  (a1)-[:R {weight: 1.0}]->(a2)," +
                                      "  (a2)-[:R {weight: 1.0}]->(a3)," +
                                      "  (a3)-[:R {weight: 0.5}]->(a1),";

    static String getCrossRoadQuery = "CREATE " +
                                      "  (a0:Node)," +
                                      "  (a1:Node)," +

                                      "  (a2:Node)," +
                                      "  (a3:Node)," +

                                      "  (a4:Node)," +
                                      "  (a5:Node)," +

                                      "  (a6:Node)," +

                                      "  (a0)-[:R {weight: 10.0}]->(a1)," +
                                      "  (a0)-[:R {weight: 100.0}]->(a6)," +

                                      "  (a1)-[:R {weight: 10.0}]->(a2)," +
                                      "  (a1)-[:R {weight: 20.0}]->(a4)," +

                                      "  (a2)-[:R {weight: 10.0}]->(a3)," +

                                      "  (a4)-[:R {weight: 20.0}]->(a5)," +

                                      "  (a6)-[:R {weight: 1.0}]->(a3)";

    static String getDocsExampleQuery = "CREATE (a0:Node)," +
                                        "(a1: Node)" +
                                        "(a2: Node)" +
                                        "(a3: Node)" +
                                        "(a4: Node)" +
                                        "(a5: Node)" +
                                        "(a0)-[:R {weight:10}]->(a5)," +
                                        "(a0)-[:R {weight:1}]->(a1)," +
                                        "(a0)-[:R {weight:7}]->(a4)," +
                                        "(a1)-[:R {weight:1}]->(a2)," +
                                        "(a2)-[:R {weight:4}]->(a3)," +
                                        "(a2)-[:R {weight:6}]->(a4)," +
                                        "(a5)-[:R {weight:3}]->(a3)";

    @GdlGraph(orientation = Orientation.NATURAL)
    private static final String DB_CYPHER = getGraphQuery;
    @Inject
    private TestGraph graph;

    @Inject
    private MappedIdFunction mappedIdFunction;

    @GdlGraph(orientation = Orientation.NATURAL, graphNamePrefix = "inv", indexInverse = true)
    private static final String invDB_CYPHER = getGraphQuery;
    @Inject
    private TestGraph invGraph;

    @Inject
    private MappedIdFunction invMappedIdFunction;
    //////////////
    @GdlGraph(graphNamePrefix = "noReroute")
    private static final String nodeCreateQuery = getNoRerouteQuery;
    @Inject
    private TestGraph noRerouteGraph;

    @Inject
    private MappedIdFunction noRerouteMappedIdFunction;

    @GdlGraph(graphNamePrefix = "invnoReroute", indexInverse = true)
    private static final String invnodeCreateQuery = getNoRerouteQuery;
    @Inject
    private TestGraph invnoRerouteGraph;

    @Inject
    private MappedIdFunction invnoRerouteMappedIdFunction;
    ///////////
    @GdlGraph(graphNamePrefix = "twoReroutes")
    private static final String twoReroutesQuery = getTwoReroutesQuery;
    @Inject
    private TestGraph twoReroutesGraph;

    @Inject
    private MappedIdFunction twoReroutesMappedIdFunction;

    @GdlGraph(graphNamePrefix = "invtwoReroutes", indexInverse = true)
    private static final String invtwoReroutesQuery = getTwoReroutesQuery;
    @Inject
    private TestGraph invtwoReroutesGraph;

    @Inject
    private MappedIdFunction invtwoReroutesMappedIdFunction;
    ////////

    @GdlGraph(graphNamePrefix = "crossRoad")
    private static final String crossRoadQuery = getCrossRoadQuery;
    @Inject
    private TestGraph crossRoadGraph;
    @GdlGraph(graphNamePrefix = "invcrossRoad", indexInverse = true)
    private static final String invcrossRoadQuery = getCrossRoadQuery;
    @Inject
    private TestGraph invcrossRoadGraph;

    @Inject
    private MappedIdFunction invcrossRoadMappedIdFunction;

    @GdlGraph(graphNamePrefix = "docs", indexInverse = true)
    private static final String docs = getDocsExampleQuery;
    @Inject
    private TestGraph docsGraph;

    @Inject
    private MappedIdFunction docsMappedIdFunction;

    @Test
    void shouldPruneUnusedIfRerouting() {
        var steinerResult = new ShortestPathsSteinerAlgorithm(
            graph,
            new TranslatedInputNode(mappedIdFunction.of("a0")),
            new TranslatedListInputNodes(List.of(mappedIdFunction.of("a3"), mappedIdFunction.of("a4"))),
            2.0,
            new Concurrency(1),
            false,
            DefaultPool.INSTANCE,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        ).compute();
        assertThat(steinerResult.totalCost()).isEqualTo(7.0);
        assertThat(steinerResult.effectiveNodeCount()).isEqualTo(5);
        assertThat(steinerResult.effectiveTargetNodesCount()).isEqualTo(2);

        var steinerResultWithReroute = new ShortestPathsSteinerAlgorithm(
            graph,
            new TranslatedInputNode(mappedIdFunction.of("a0")),
            new TranslatedListInputNodes(List.of(mappedIdFunction.of("a3"), mappedIdFunction.of("a4"))),
            2.0,
            new Concurrency(1),
            true,
            DefaultPool.INSTANCE,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        ).compute();
        assertThat(steinerResultWithReroute.totalCost()).isEqualTo(4.0);
        assertThat(steinerResultWithReroute.effectiveNodeCount()).isEqualTo(3);
        assertThat(steinerResultWithReroute.effectiveTargetNodesCount()).isEqualTo(2);

    }

    @Test
    void shouldPruneUnusedIfReroutingOnInvertedIndex() {
        var steinerResultWithReroute = new ShortestPathsSteinerAlgorithm(
            invGraph,
            new TranslatedInputNode(invMappedIdFunction.of("a0")),
            new TranslatedListInputNodes(List.of(invMappedIdFunction.of("a3"), invMappedIdFunction.of("a4"))),
            2.0,
            new Concurrency(1),
            true,
            DefaultPool.INSTANCE,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        ).compute();
        assertThat(steinerResultWithReroute.totalCost()).isEqualTo(4.0);
        assertThat(steinerResultWithReroute.effectiveNodeCount()).isEqualTo(3);
        assertThat(steinerResultWithReroute.effectiveTargetNodesCount()).isEqualTo(2);
    }

    @Test
    void rerouteShouldNotCreateLoops() {
        var steinerResult = new ShortestPathsSteinerAlgorithm(
            noRerouteGraph,
            new TranslatedInputNode(noRerouteMappedIdFunction.of("a0")),
            new TranslatedListInputNodes(List.of(noRerouteMappedIdFunction.of("a3"))),
            2.0,
            new Concurrency(1),
            true,
            DefaultPool.INSTANCE,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        ).compute();
        var parent = steinerResult.parentArray().toArray();

        assertThat(parent[(int) noRerouteMappedIdFunction.of("a0")]).isEqualTo(ShortestPathsSteinerAlgorithm.ROOT_NODE);
        assertThat(parent[(int) noRerouteMappedIdFunction.of("a1")]).isEqualTo(noRerouteMappedIdFunction.of("a0"));
        assertThat(parent[(int) noRerouteMappedIdFunction.of("a2")]).isEqualTo(noRerouteMappedIdFunction.of("a1"));
        assertThat(parent[(int) noRerouteMappedIdFunction.of("a3")]).isEqualTo(noRerouteMappedIdFunction.of("a2"));

        assertThat(steinerResult.totalCost()).isEqualTo(3);

    }

    @Test
    void rerouteShouldNotCreateLoopsOnInvertedIndex() {
        var steinerResult = new ShortestPathsSteinerAlgorithm(
            invnoRerouteGraph,
            new TranslatedInputNode(invnoRerouteMappedIdFunction.of("a0")),
            new TranslatedListInputNodes(List.of(invnoRerouteMappedIdFunction.of("a3"))),
            2.0,
            new Concurrency(1),
            true,
            DefaultPool.INSTANCE,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        ).compute();
        var parent = steinerResult.parentArray().toArray();

        assertThat(parent[(int) invnoRerouteMappedIdFunction.of("a0")]).isEqualTo(ShortestPathsSteinerAlgorithm.ROOT_NODE);
        assertThat(parent[(int) invnoRerouteMappedIdFunction.of("a1")]).isEqualTo(invnoRerouteMappedIdFunction.of("a0"));
        assertThat(parent[(int) invnoRerouteMappedIdFunction.of("a2")]).isEqualTo(invnoRerouteMappedIdFunction.of("a1"));
        assertThat(parent[(int) invnoRerouteMappedIdFunction.of("a3")]).isEqualTo(invnoRerouteMappedIdFunction.of("a2"));

        assertThat(steinerResult.totalCost()).isEqualTo(3);

    }

    @Test
    void shouldWorkForUnreachableAndReachableTerminals() {
        Assertions.assertDoesNotThrow(() -> {

            var steinerTreeResult = new ShortestPathsSteinerAlgorithm(
                graph,
                new TranslatedInputNode(mappedIdFunction.of("a0")),
                new TranslatedListInputNodes(List.of(mappedIdFunction.of("a3"), mappedIdFunction.of("a4"), mappedIdFunction.of("a5"))),
                2.0,
                new Concurrency(1),
                true,
                DefaultPool.INSTANCE,
                ProgressTracker.NULL_TRACKER,
                TerminationFlag.RUNNING_TRUE
            ).compute();
            assertThat(steinerTreeResult.effectiveTargetNodesCount()).isEqualTo(2);
        });

    }

    @Test
    void shouldWorkIfNoReachableTerminals() {
        Assertions.assertDoesNotThrow(() -> {

            var steinerTreeResult = new ShortestPathsSteinerAlgorithm(
                graph,
                new TranslatedInputNode(mappedIdFunction.of("a0")),
                new TranslatedListInputNodes(List.of(mappedIdFunction.of("a5"))),
                2.0,
                new Concurrency(1),
                true,
                DefaultPool.INSTANCE,
                ProgressTracker.NULL_TRACKER,
                TerminationFlag.RUNNING_TRUE
            ).compute();
            assertThat(steinerTreeResult.effectiveTargetNodesCount()).isEqualTo(0);
            assertThat(steinerTreeResult.effectiveNodeCount()).isEqualTo(1);

        });
    }

    @Test
    void shouldLogProgress() {
        var parameters = new SteinerTreeParameters(
            new Concurrency(4),
            new TranslatedInputNode(mappedIdFunction.of("a0")),
            new TranslatedListInputNodes(List.of(
                mappedIdFunction.of("a3"),
                mappedIdFunction.of("a4")
            )),
            2.0,
            false
        );

        var log = new GdsTestLog();
        var testTracker = TestProgressTracker.create(
            log,
            new LoggerForProgressTrackingAdapter(log),
            SteinerTreeProgressTask.create(parameters, graph.nodeCount()),
            new Concurrency(4),
            EmptyTaskRegistryFactory.INSTANCE
        );

        new ShortestPathsSteinerAlgorithm(
            graph,
            parameters.sourceNode(),
            parameters.targetNodes(),
            parameters.delta(),
            parameters.concurrency(),
            parameters.applyRerouting(),
            DefaultPool.INSTANCE,
            testTracker,
            TerminationFlag.RUNNING_TRUE
        ).compute();


        assertThat(log.getMessages(TestLog.INFO))
            .extracting(removingThreadId())
            .extracting(replaceTimings())
            .containsExactly(
                "SteinerTree :: Start",
                "SteinerTree :: Traverse :: Start",
                "SteinerTree :: Traverse 50%",
                "SteinerTree :: Traverse 100%",
                "SteinerTree :: Traverse :: Finished",
                "SteinerTree :: Finished"
            );
    }

    @Test
    void shouldLogProgressWithRerouting() {
        var parameters = new SteinerTreeParameters(
            new Concurrency(4),
            new TranslatedInputNode(mappedIdFunction.of("a0")),
            new TranslatedListInputNodes(List.of(
                mappedIdFunction.of("a3"),
                mappedIdFunction.of("a4")
            )),
            2.0,
            true
        );

        var log = new GdsTestLog();
        var testTracker = TestProgressTracker.create(
            log,
            new LoggerForProgressTrackingAdapter(log),
            SteinerTreeProgressTask.create(parameters, graph.nodeCount()),
            new Concurrency(4),
            EmptyTaskRegistryFactory.INSTANCE
        );

        new ShortestPathsSteinerAlgorithm(
            graph,
            parameters.sourceNode(),
            parameters.targetNodes(),
            parameters.delta(),
            parameters.concurrency(),
            parameters.applyRerouting(),
            DefaultPool.INSTANCE,
            testTracker,
            TerminationFlag.RUNNING_TRUE
        ).compute();

        assertThat(log.getMessages(TestLog.INFO))
            .extracting(removingThreadId())
            .extracting(replaceTimings())
            .containsExactly(
                "SteinerTree :: Start",
                "SteinerTree :: Traverse :: Start",
                "SteinerTree :: Traverse 50%",
                "SteinerTree :: Traverse 100%",
                "SteinerTree :: Traverse :: Finished",
                "SteinerTree :: Reroute :: Start",
                "SteinerTree :: Reroute 16%",
                "SteinerTree :: Reroute 33%",
                "SteinerTree :: Reroute 50%",
                "SteinerTree :: Reroute 66%",
                "SteinerTree :: Reroute 83%",
                "SteinerTree :: Reroute 100%",
                "SteinerTree :: Reroute :: Finished",
                "SteinerTree :: Finished"
            );
    }

    @Test
    void shouldLogProgressWithInverseRerouting() {
        var parameters = new SteinerTreeParameters(
            new Concurrency(4),
            new TranslatedInputNode(invMappedIdFunction.of("a0")),
            new TranslatedListInputNodes(List.of(
                invMappedIdFunction.of("a3"),
                invMappedIdFunction.of("a4")
            )),
            2.0,
            true
        );

        var log = new GdsTestLog();
        var testTracker = TestProgressTracker.create(
            log,
            new LoggerForProgressTrackingAdapter(log),
            SteinerTreeProgressTask.create(parameters, invGraph.nodeCount()),
            new Concurrency(4),
            EmptyTaskRegistryFactory.INSTANCE
        );

        new ShortestPathsSteinerAlgorithm(
            invGraph,
            parameters.sourceNode(),
            parameters.targetNodes(),
            parameters.delta(),
            parameters.concurrency(),
            parameters.applyRerouting(),
            DefaultPool.INSTANCE,
            testTracker,
            TerminationFlag.RUNNING_TRUE
        ).compute();

        assertThat(log.getMessages(TestLog.INFO))
            .extracting(removingThreadId())
            .extracting(replaceTimings())
            .containsExactly(
                "SteinerTree :: Start",
                "SteinerTree :: Traverse :: Start",
                "SteinerTree :: Traverse 50%",
                "SteinerTree :: Traverse 100%",
                "SteinerTree :: Traverse :: Finished",
                "SteinerTree :: Reroute :: Start",
                "SteinerTree :: Reroute 16%",
                "SteinerTree :: Reroute 33%",
                "SteinerTree :: Reroute 50%",
                "SteinerTree :: Reroute 66%",
                "SteinerTree :: Reroute 100%",
                "SteinerTree :: Reroute :: Finished",
                "SteinerTree :: Finished"
            );
    }

    @Test
    void shouldNotGetOptimalWithoutBetterRerouting() {
        var steinerResultWithReroute = new ShortestPathsSteinerAlgorithm(
            twoReroutesGraph,
            new TranslatedInputNode(twoReroutesMappedIdFunction.of("a0")),
            new TranslatedListInputNodes(List.of(
                twoReroutesMappedIdFunction.of("a3"),
                twoReroutesMappedIdFunction.of("a4"),
                twoReroutesMappedIdFunction.of("a6"),
                twoReroutesMappedIdFunction.of("a7")
            )),
            2.0,
            new Concurrency(1),
            true,
            DefaultPool.INSTANCE,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        ).compute();
        assertThat(steinerResultWithReroute.totalCost()).isEqualTo(25.0);
        assertThat(steinerResultWithReroute.effectiveNodeCount()).isEqualTo(8);
        assertThat(steinerResultWithReroute.effectiveTargetNodesCount()).isEqualTo(4);
    }

    @Test
    void shouldHandleMultiplePruningsOnSameTreeAndGetBetter() {
        var steinerResultWithReroute = new ShortestPathsSteinerAlgorithm(
            invtwoReroutesGraph,
            new TranslatedInputNode(invtwoReroutesMappedIdFunction.of("a0")),
            new TranslatedListInputNodes(List.of(
                invtwoReroutesMappedIdFunction.of("a3"),
                invtwoReroutesMappedIdFunction.of("a4"),
                invtwoReroutesMappedIdFunction.of("a6"),
                invtwoReroutesMappedIdFunction.of("a7")
            )),
            2.0,
            new Concurrency(1),
            true,
            DefaultPool.INSTANCE,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        ).compute();
        assertThat(steinerResultWithReroute.totalCost()).isEqualTo(22.0);
        assertThat(steinerResultWithReroute.effectiveNodeCount()).isEqualTo(5);
        assertThat(steinerResultWithReroute.effectiveTargetNodesCount()).isEqualTo(4);

    }

    @Test
    void shouldNotPruneUnprunableNodes() {
        var steinerResultWithReroute = new ShortestPathsSteinerAlgorithm(
            invcrossRoadGraph,
            new TranslatedInputNode(invcrossRoadMappedIdFunction.of("a0")),
            new TranslatedListInputNodes(List.of(
                invcrossRoadMappedIdFunction.of("a3"),
                invcrossRoadMappedIdFunction.of("a5"),
                invcrossRoadMappedIdFunction.of("a6")
            )),
            2.0,
            new Concurrency(1),
            true,
            DefaultPool.INSTANCE,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        ).compute();
        assertThat(steinerResultWithReroute.totalCost()).isEqualTo(170.0 - 19);
        assertThat(steinerResultWithReroute.effectiveNodeCount()).isEqualTo(6);
        assertThat(steinerResultWithReroute.effectiveTargetNodesCount()).isEqualTo(3);

    }

    @Test
    void shouldTakeAdvantageOfNewSingleParents() {
        var steinerResultWithReroute = new ShortestPathsSteinerAlgorithm(
            docsGraph,
            new TranslatedInputNode(docsMappedIdFunction.of("a0")),
            new TranslatedListInputNodes(List.of(
                docsMappedIdFunction.of("a3"),
                docsMappedIdFunction.of("a4"),
                docsMappedIdFunction.of("a5")
            )),
            2.0,
            new Concurrency(1),
            true,
            DefaultPool.INSTANCE,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        ).compute();
        assertThat(steinerResultWithReroute.totalCost()).isEqualTo(20);

    }

}
