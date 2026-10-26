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
package org.neo4j.gds.traversal;

import org.assertj.core.data.Offset;
import org.assertj.core.data.Percentage;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.gds.ListInputNodes;
import org.neo4j.gds.TestGraph;
import org.neo4j.gds.api.DatabaseId;
import org.neo4j.gds.TestProgressTracker;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.User;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.beta.generator.PropertyProducer;
import org.neo4j.gds.beta.generator.RandomGraphGeneratorBuilder;
import org.neo4j.gds.beta.generator.RelationshipDistribution;
import org.neo4j.gds.compat.TestLog;
import org.neo4j.gds.core.JobId;
import org.neo4j.gds.core.PlainSimpleRequestCorrelationId;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.concurrency.DefaultPool;
import org.neo4j.gds.core.utils.logging.LoggerForProgressTrackingAdapter;
import org.neo4j.gds.extension.GdlExtension;
import org.neo4j.gds.extension.GdlGraph;
import org.neo4j.gds.extension.IdFunction;
import org.neo4j.gds.extension.Inject;
import org.neo4j.gds.extension.MappedIdFunction;
import org.neo4j.gds.logging.GdsTestLog;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.progress.logging.LoggerForProgressTracking;
import org.neo4j.gds.progress.registration.PerDatabaseTaskStore;
import org.neo4j.gds.progress.registration.TaskRegistryFactory;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.progress.tracking.TaskProgressTracker;
import org.neo4j.gds.termination.TerminationFlag;

import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.neo4j.gds.GdlSupport.graphStoreFromGDL;
import static org.neo4j.gds.assertj.Extractors.removingThreadId;
import static org.neo4j.gds.assertj.Extractors.replaceTimings;
import static org.neo4j.gds.utils.StringFormatting.formatWithLocale;

@GdlExtension
class RandomWalkTest {

    @GdlGraph
    @GdlGraph(graphNamePrefix = "offset", idOffset = 42)
    private static final String GDL = "CREATE" +
        "  (a:Node1)" +
        ", (b:Node1)" +
        ", (c:Node2)" +
        ", (d:Isolated)" +
        ", (e:Isolated)" +
        ", (a)-[:REL1]->(b)" +
        ", (b)-[:REL1]->(a)" +
        ", (a)-[:REL1]->(c)" +
        ", (c)-[:REL2]->(a)" +
        ", (b)-[:REL2]->(c)" +
        ", (c)-[:REL2]->(b)";

    @GdlGraph(graphNamePrefix = "returnFactor", idOffset = 0)
    private static final String RETURN_FACTOR_GDL = "CREATE (a:Node)" +
        ", (a)-[:REL]->(b:Node)-[:REL]->(a)" +
        ", (b)-[:REL]->(c:Node)-[:REL]->(a)" +
        ", (c)-[:REL]->(d:Node)-[:REL]->(a)" +
        ", (d)-[:REL]->(e:Node)-[:REL]->(a)" +
        ", (e)-[:REL]->(f:Node)-[:REL]->(a)" +
        ", (f)-[:REL]->(g:Node)-[:REL]->(a)" +
        ", (g)-[:REL]->(h:Node)-[:REL]->(a)";

    @GdlGraph(graphNamePrefix = "largeInOut", idOffset = 0)
    private static final String LARGE_IN_OUT_GDL = "CREATE " +
        "  (a:Node)" +
        ", (b:Node)" +
        ", (c:Node)" +
        ", (d:Node)" +
        ", (e:Node)" +
        ", (f:Node)" +
        ", (a)-[:REL]->(b)" +
        ", (a)-[:REL]->(c)" +
        ", (a)-[:REL]->(d)" +
        ", (b)-[:REL]->(a)" +
        ", (b)-[:REL]->(e)" +
        ", (c)-[:REL]->(a)" +
        ", (c)-[:REL]->(d)" +
        ", (c)-[:REL]->(e)" +
        ", (d)-[:REL]->(a)" +
        ", (d)-[:REL]->(c)" +
        ", (d)-[:REL]->(e)" +
        ", (e)-[:REL]->(a)";

    @GdlGraph(graphNamePrefix = "weightedWalk", idOffset = 0)
    private static final String WEIGHTED_WALK_GDL = "  (a:Node)" +
        ", (b:Node)" +
        ", (c:Node)" +
        ", (a)-[:REL {weight: 100.0}]->(b)" +
        ", (a)-[:REL {weight: 1.0}]->(c)" +
        ", (b)-[:REL {weight: 1.0}]->(a)" +
        ", (c)-[:REL {weight: 1.0}]->(a)";

    @Inject
    private TestGraph graph;

    @Inject
    private NodeTranslator nodeTranslator;

    @Inject
    private MappedIdFunction mappedIdFunction;

    @Inject
    private TestGraph offsetGraph;

    @Inject
    private NodeTranslator offsetNodeTranslator;

    @Inject
    private IdFunction offsetIdFunction;

    @Inject
    private MappedIdFunction offsetMappedIdFunction;

    @Inject
    private Graph returnFactorGraph;

    @Inject
    private NodeTranslator returnFactorNodeTranslator;

    @Inject
    private Graph largeInOutGraph;

    @Inject
    private NodeTranslator largeInOutNodeTranslator;

    @Inject
    private Graph weightedWalkGraph;

    @Inject
    private NodeTranslator weightedWalkNodeTranslator;

    @Test
    void testWithDefaultConfig() {
        var walkParameters = new WalkParameters(10, 80, 1.0, 1.0);
        var randomWalk = RandomWalk.create(
            Log.noOpLog(),
            graph,
            nodeTranslator,
            new Concurrency(4),
            walkParameters,
            new ListInputNodes(List.of()).translate(graphStore.nodeTranslator(graph.rootNodeMapping())),
            1000,
            Optional.empty(),
            ProgressTracker.NULL_TRACKER,
            DefaultPool.INSTANCE,
            TerminationFlag.RUNNING_TRUE
        );

        List<long[]> result = randomWalk.compute().toList();

        int expectedNumberOfWalks = walkParameters.walksPerNode() * 3;
        assertEquals(expectedNumberOfWalks, result.size());
        long nodeZero = mappedIdFunction.of("a");
        long[] walkForNodeZero = result
            .stream()
            .filter(arr -> arr[0] == nodeZero)
            .findFirst()
            .orElse(new long[0]);
        int expectedStepsInWalkForNode0 = walkParameters.walkLength();
        assertEquals(expectedStepsInWalkForNode0, walkForNodeZero.length);
    }

    @Test
    void shouldBeDeterministic() {
        var concurrency = 4;
        var randomSeed = Optional.of(42L);
        var walkParameters = new WalkParameters(10, 80, 1.0, 1.0);
        var walkBufferSize = 1000;

        var sourceNodes = new ListInputNodes(List.<Long>of()).translate(nodeTranslator);
        var firstResult = RandomWalk.create(
            Log.noOpLog(),
            graph,
            nodeTranslator,
            new Concurrency(concurrency),
            walkParameters,
            sourceNodes,
            walkBufferSize,
            randomSeed,
            ProgressTracker.NULL_TRACKER,
            DefaultPool.INSTANCE,
            TerminationFlag.RUNNING_TRUE
        ).compute().toList();

        var secondResult = RandomWalk.create(
            Log.noOpLog(),
            graph,
            nodeTranslator,
            new Concurrency(concurrency),
            walkParameters,
            sourceNodes,
            walkBufferSize,
            randomSeed,
            ProgressTracker.NULL_TRACKER,
            DefaultPool.INSTANCE,
            TerminationFlag.RUNNING_TRUE
        ).compute().toList();

        var firstResultAsSet = new TreeSet<long[]>(Arrays::compare);
        firstResultAsSet.addAll(firstResult);
        assertThat(firstResultAsSet).hasSize(firstResult.size());

        var secondResultAsSet = new TreeSet<long[]>(Arrays::compare);
        secondResultAsSet.addAll(secondResult);
        assertThat(secondResultAsSet).hasSize(secondResult.size());

        assertThat(firstResultAsSet).isEqualTo(secondResultAsSet);
    }

    @Test
    void testSampleFromMultipleRelationshipTypes() {
        WalkParameters walkParameters = new WalkParameters(10, 80, 1.0, 1.0);
        RandomWalk randomWalk = RandomWalk.create(
            Log.noOpLog(),
            graph,
            nodeTranslator,
            new Concurrency(4),
            walkParameters,
            new ListInputNodes(List.of()).translate(graphStore.nodeTranslator(graph.rootNodeMapping())),
            1000,
            Optional.empty(),
            ProgressTracker.NULL_TRACKER,
            DefaultPool.INSTANCE,
            TerminationFlag.RUNNING_TRUE
        );

        int expectedNumberOfWalks = walkParameters.walksPerNode() * 3;
        List<long[]> result = randomWalk.compute().toList();
        assertEquals(expectedNumberOfWalks, result.size());
        long nodeZero = mappedIdFunction.of("a");
        long[] walkForNodeZero = result
            .stream()
            .filter(arr -> arr[0] == nodeZero)
            .findFirst()
            .orElse(new long[0]);
        int expectedStepsInWalkForNode0 = walkParameters.walkLength();
        assertEquals(expectedStepsInWalkForNode0, walkForNodeZero.length);
    }

    @Test
    void returnFactorShouldMakeWalksIncludeStartNodeMoreOften() {
        var walkParameters = new WalkParameters(100, 10, 0.01, 1.0);

        RandomWalk randomWalk = RandomWalk.create(
            Log.noOpLog(),
            returnFactorGraph,
            returnFactorNodeTranslator,
            new Concurrency(4),
            walkParameters,
            new ListInputNodes(List.of()).translate(nodeTranslator),
            1000,
            Optional.of(42L),
            ProgressTracker.NULL_TRACKER,
            DefaultPool.INSTANCE,
            TerminationFlag.RUNNING_TRUE
        );

        var nodeCounter = new HashMap<Long, Long>();
        randomWalk
            .compute()
            .filter(arr -> returnFactorNodeTranslator.toOriginalNodeId(arr[0]) == 0)
            .forEach(arr -> Arrays.stream(arr).forEach(n -> {
                long neo4jId = returnFactorNodeTranslator.toOriginalNodeId(n);
                nodeCounter.merge(neo4jId, 1L, Long::sum);
            })
            );

        // (a) and (b) have similar occurrences, since from (a) the only reachable node is (b)
        assertThat(Math.abs(nodeCounter.get(0L) - nodeCounter.get(1L)) <= 100)
            .withFailMessage("occurrences: %s", nodeCounter)
            .isTrue();

        // all other nodes should occur far less often because of the high return probability
        assertThat(nodeCounter.get(0L) > nodeCounter.getOrDefault(2L, 0L) * 40)
            .withFailMessage("occurrences: %s", nodeCounter)
            .isTrue();
    }

    @Test
    void largeInOutFactorShouldMakeTheWalkKeepTheSameDistance() {
        var walkParameters = new WalkParameters(1000, 10, 0.1, 100_000.0);

        RandomWalk randomWalk = RandomWalk.create(
            Log.noOpLog(),
            largeInOutGraph,
            largeInOutNodeTranslator,
            new Concurrency(4),
            walkParameters,
            new ListInputNodes(List.of()).translate(nodeTranslator),
            1000,
            Optional.of(87L),
            ProgressTracker.NULL_TRACKER,
            DefaultPool.INSTANCE,
            TerminationFlag.RUNNING_TRUE
        );

        var nodeCounter = new HashMap<Long, Long>();
        randomWalk
            .compute()
            .filter(arr -> largeInOutNodeTranslator.toOriginalNodeId(arr[0]) == 0)
            .forEach(arr -> Arrays.stream(arr).forEach(n -> {
                long neo4jId = largeInOutNodeTranslator.toOriginalNodeId(n);
                nodeCounter.merge(neo4jId, 1L, Long::sum);
            })
            );

        // (a), (b), (c), (d) should be much more common than (e)
        assertThat(nodeCounter.get(0L)).isNotCloseTo(nodeCounter.get(4L), Offset.offset(4000L));
        assertThat(nodeCounter.get(1L)).isNotCloseTo(nodeCounter.get(4L), Offset.offset(1200L));
        assertThat(nodeCounter.get(2L)).isNotCloseTo(nodeCounter.get(4L), Offset.offset(1200L));
        assertThat(nodeCounter.get(3L)).isNotCloseTo(nodeCounter.get(4L), Offset.offset(1200L));

        assertThat(nodeCounter.get(4L)).isLessThan(100);
    }


    @Test
    void shouldRespectRelationshipWeights() {
        var walkParameters = new WalkParameters(1, 1000, 1.0, 1.0);

        RandomWalk randomWalk = RandomWalk.create(
            Log.noOpLog(),
            weightedWalkGraph,
            weightedWalkNodeTranslator,
            new Concurrency(1),
            walkParameters,
            new ListInputNodes(List.of()).translate(nodeTranslator),
            100,
            Optional.of(23L),
            ProgressTracker.NULL_TRACKER,
            DefaultPool.INSTANCE,
            TerminationFlag.RUNNING_TRUE
        );

        var nodeCounter = new HashMap<Long, Long>();
        randomWalk
            .compute()
            .forEach(arr -> Arrays.stream(arr).forEach(n -> {
                long neo4jId = weightedWalkNodeTranslator.toOriginalNodeId(n);
                nodeCounter.merge(neo4jId, 1L, Long::sum);
            })
            );

        assertThat(nodeCounter.get(0L)).isCloseTo(1500, Percentage.withPercentage(10));
        assertThat(nodeCounter.get(1L)).isCloseTo(1500, Percentage.withPercentage(10));
        assertThat(nodeCounter.get(2L)).isCloseTo(1L, Offset.offset(50L));
    }

    @ParameterizedTest
    @ValueSource(doubles = {-1, Double.NaN})
    void failOnInvalidRelationshipWeights(double invalidWeight) {
        var graphStore = graphStoreFromGDL(formatWithLocale("(a)-[:REL {weight: %f}]->(b)", invalidWeight));
        var graph = graphStore.getUnion();

        var walkParameters = new WalkParameters(1, 1000, 1.0, 1.0);

        assertThatThrownBy(
            () -> RandomWalk.create(
                Log.noOpLog(),
                graph,
                graphStore.nodeTranslator(graph.rootNodeMapping()),
                new Concurrency(1),
                walkParameters,
                new ListInputNodes(List.of()).translate(graphStore.nodeTranslator(graph.rootNodeMapping())),
                100,
                Optional.of(23L),
                ProgressTracker.NULL_TRACKER,
                DefaultPool.INSTANCE,
                TerminationFlag.RUNNING_TRUE
            )
        ).isInstanceOf(RuntimeException.class)
            .hasMessage(
                formatWithLocale(
                    "Found an invalid relationship weight between nodes `0` and `1` with the property value of `%f`." +
                        " RandomWalk only supports non-negative weights.",
                    invalidWeight
                )
            );
    }

    @Test
    void parallelWeighted() {
        int nodeCount = 20_000;
        var graphStore = new RandomGraphGeneratorBuilder()
            .nodeCount(nodeCount)
            .averageDegree(10)
            .relationshipPropertyProducer(PropertyProducer.randomDouble("weight", 0, 0.1))
            .relationshipDistribution(RelationshipDistribution.POWER_LAW)
            .seed(24L)
            .build()
            .generateGraphstore(DatabaseId.random(), new Concurrency(4));
        var graph = graphStore.getUnion();

        int walksPerNode = 1;
        int walkLength = 10;
        var walkParameters = new WalkParameters(walksPerNode, walkLength, 1.0, 1.0);

        var randomWalk = RandomWalk.create(
            Log.noOpLog(),
            graph,
            graphStore.nodeTranslator(graph.rootNodeMapping()),
            new Concurrency(4),
            walkParameters,
            new ListInputNodes(List.of()).translate(graphStore.nodeTranslator(graph.rootNodeMapping())),
            100,
            Optional.of(23L),
            ProgressTracker.NULL_TRACKER,
            DefaultPool.INSTANCE,
            TerminationFlag.RUNNING_TRUE
        );
        var actual = randomWalk.compute().toList();

        assertThat(actual)
            .matches(walks -> walks.size() <= nodeCount * walksPerNode)
            .allMatch(walk -> walk.length <= walkLength);
    }

    @Test
    void testWithConfiguredOffsetStartNodes() {
        var aOriginalId = offsetIdFunction.of("a");
        var bOriginalId = offsetIdFunction.of("b");

        var aInternalId = offsetMappedIdFunction.of("a");
        var bInternalId = offsetMappedIdFunction.of("b");

        var sourceNodes = List.of(aOriginalId, bOriginalId);
        var walkParameters = new WalkParameters(1, 3, 1.0, 1.0);

        var randomWalk = RandomWalk.create(
            Log.noOpLog(),
            offsetGraph,
            offsetNodeTranslator,
            new Concurrency(4),
            walkParameters,
            new ListInputNodes(sourceNodes).translate(offsetGraphStore.nodeTranslator(offsetGraph.rootNodeMapping())),
            1000,
            Optional.empty(),
            ProgressTracker.NULL_TRACKER,
            DefaultPool.INSTANCE,
            TerminationFlag.RUNNING_TRUE
        );
        var actual = randomWalk.compute().toList();

        assertThat(actual)
            .matches(walks -> walks.size() == 2)
            .anyMatch(walk -> walk[0] == aInternalId)
            .anyMatch(walk -> walk[0] == bInternalId);
    }

    /**
     * Ensure that when termination flag is set externally, we terminate the walk
     */
    @Test
    void testSetTerminationFlagAndMultipleRuns() { // what is this supposed to test?
        for (int i = 0; i < 3; i++) {

            var terminationStatus = new AtomicBoolean(true);
            var terminationFlagWeCanControl = new TerminationFlag() {
                @Override
                public boolean running() {
                    return terminationStatus.get();
                }
            };

            var randomWalk = RandomWalk.create(
                Log.noOpLog(),
                graph,
                nodeTranslator,
                new Concurrency(4),
                new WalkParameters(10, 80, 1.0, 1.0),
                new ListInputNodes(List.of()).translate(graphStore.nodeTranslator(graph.rootNodeMapping())),
                1,
                Optional.empty(),
                ProgressTracker.NULL_TRACKER,
                DefaultPool.INSTANCE,
                terminationFlagWeCanControl
            );

            var stream = randomWalk.compute();
            var count = stream.limit(10).count(); // if you stream ten...

            terminationStatus.set(false); // this ends the algorithm, it will inexplicably hang otherwise

            assertEquals(10, count); // ... then you get ten :facepalm: this assertion is meaningless
        }
    }

    @Nested
    class ProgressTracking {

        @GdlGraph
        public static final String GDL = "CREATE " +
            "  (a:Node)" +
            ", (b:Node)" +
            ", (c:Node)" +
            ", (d:Node)" +
            ", (e:Node)" +
            ", (f:Node)" +
            ", (a)-[:REL]->(b)" +
            ", (a)-[:REL]->(c)" +
            ", (a)-[:REL]->(d)" +
            ", (b)-[:REL]->(a)" +
            ", (b)-[:REL]->(e)" +
            ", (c)-[:REL]->(a)" +
            ", (c)-[:REL]->(d)" +
            ", (c)-[:REL]->(e)" +
            ", (d)-[:REL]->(a)" +
            ", (d)-[:REL]->(c)" +
            ", (d)-[:REL]->(e)" +
            ", (e)-[:REL]->(a)";

        @Inject
        private TestGraph graph;

        @Inject
        private NodeTranslator nodeTranslator;

        @GdlGraph(graphNamePrefix = "weighted")
        public static final String WEIGHTED_GDL = "CREATE " +
            "  (a:Node)" +
            ", (b:Node)" +
            ", (c:Node)" +
            ", (d:Node)" +
            ", (e:Node)" +
            ", (f:Node)" +
            ", (a)-[:REL{w:10}]->(b)" +
            ", (a)-[:REL{w:10}]->(c)" +
            ", (a)-[:REL{w:5}]->(d)" +
            ", (b)-[:REL{w:5}]->(a)" +
            ", (b)-[:REL{w:5}]->(e)" +
            ", (c)-[:REL{w:5}]->(a)" +
            ", (c)-[:REL{w:5}]->(d)" +
            ", (c)-[:REL{w:5}]->(e)" +
            ", (d)-[:REL{w:5}]->(a)" +
            ", (d)-[:REL{w:5}]->(c)" +
            ", (d)-[:REL{w:5}]->(e)" +
            ", (e)-[:REL{w:5}]->(a)";

        @Inject
        private TestGraph weightedGraph;

        @Inject
        private NodeTranslator weightedNodeTranslator;

        @Test
        void progressLogging() {
            var log = new GdsTestLog();

            assertThatNoException().isThrownBy(() -> {
                var testTracker = TestProgressTracker.create(
                    log,
                    new LoggerForProgressTrackingAdapter(log),
                    RandomWalkProgressTask.create(graph, new Concurrency(4)),
                    new Concurrency(4),
                    TaskRegistryFactory.local(log, PerDatabaseTaskStore.create(Duration.ZERO), new User("rw", false))
                );

                var randomWalksStream = RandomWalk
                    .create(
                        Log.noOpLog(),
                        graph,
                        nodeTranslator,
                        new Concurrency(4),
                        new WalkParameters(1000, 10, 0.1, 100_000),
                        new ListInputNodes(List.of()).translate(graphStore.nodeTranslator(graph.rootNodeMapping())),
                        1000,
                        Optional.of(87L),
                        testTracker,
                        DefaultPool.INSTANCE,
                        TerminationFlag.RUNNING_TRUE
                    )
                    .compute();

                // Make sure to consume the stream...
                assertThat(randomWalksStream).hasSize(5000);
            });

            Awaitility.await()
                .atMost(25, TimeUnit.SECONDS)
                .untilAsserted(
                    () -> assertThat(log.getMessages(TestLog.INFO))
                        .extracting(removingThreadId())
                        .extracting(replaceTimings())
                        .containsExactly(
                            "RandomWalk :: Start",
                            "RandomWalk :: create walks :: Start",
                            "RandomWalk :: create walks 16%",
                            "RandomWalk :: create walks 33%",
                            "RandomWalk :: create walks 50%",
                            "RandomWalk :: create walks 66%",
                            "RandomWalk :: create walks 83%",
                            "RandomWalk :: create walks 100%",
                            "RandomWalk :: create walks :: Finished",
                            "RandomWalk :: Finished"
                        )
                );
        }

        @Test
        void shouldLogProgressOnWeightedGraph() {

            var log = new GdsTestLog();

            assertThatNoException().isThrownBy(() -> {
                var testTracker = TestProgressTracker.create(
                    log,
                    new LoggerForProgressTrackingAdapter(log),
                    RandomWalkProgressTask.create(weightedGraph, new Concurrency(4)),
                    new Concurrency(4),
                    TaskRegistryFactory.local(log, PerDatabaseTaskStore.create(Duration.ZERO), new User("rw", false))
                );

                var randomWalksStream = RandomWalk
                    .create(
                        Log.noOpLog(),
                        weightedGraph,
                        weightedNodeTranslator,
                        new Concurrency(4),
                        new WalkParameters(1000, 10, 0.1, 100_000),
                        new ListInputNodes(List.of())
                            .translate(weightedGraphStore.nodeTranslator(weightedGraph.rootNodeMapping())),
                        1000,
                        Optional.of(87L),
                        testTracker,
                        DefaultPool.INSTANCE,
                        TerminationFlag.RUNNING_TRUE
                    )
                    .compute();

                // Make sure to consume the stream...
                assertThat(randomWalksStream).hasSize(5000);
            });

            Awaitility.await()
                .atMost(25, TimeUnit.SECONDS)
                .untilAsserted(
                    () -> assertThat(log.getMessages(TestLog.INFO))
                        .extracting(removingThreadId())
                        .extracting(replaceTimings())
                        .containsExactly(
                            "RandomWalk :: Start",
                            "RandomWalk :: DegreeCentrality :: Start",
                            "RandomWalk :: DegreeCentrality 100%",
                            "RandomWalk :: DegreeCentrality :: Finished",
                            "RandomWalk :: create walks :: Start",
                            "RandomWalk :: create walks 16%",
                            "RandomWalk :: create walks 33%",
                            "RandomWalk :: create walks 50%",
                            "RandomWalk :: create walks 66%",
                            "RandomWalk :: create walks 83%",
                            "RandomWalk :: create walks 100%",
                            "RandomWalk :: create walks :: Finished",
                            "RandomWalk :: Finished"
                        )
                );
        }

        @Test
        void shouldLeaveNoOngoingTasksBehind() {
            var taskStore = PerDatabaseTaskStore.create(Duration.ZERO);

            var taskRegistryFactory = TaskRegistryFactory.local(Log.noOpLog(), taskStore, new User("rw", false));
            var taskRegistry = taskRegistryFactory.newInstance(new JobId());

            var testTracker = TaskProgressTracker.create(
                Log.noOpLog(),
                LoggerForProgressTracking.noOpLog(),
                RandomWalkProgressTask.create(graph, new Concurrency(4)),
                new Concurrency(4),
                PlainSimpleRequestCorrelationId.create(),
                taskRegistry
            );

            // run the algorithm and consume the result stream
            var result = RandomWalk
                .create(
                    Log.noOpLog(),
                    graph,
                    nodeTranslator,
                    new Concurrency(4),
                    new WalkParameters(10, 80, 1.0, 1.0),
                    new ListInputNodes(List.of()).translate(graphStore.nodeTranslator(graph.rootNodeMapping())),
                    1000,
                    Optional.empty(),
                    testTracker,
                    DefaultPool.INSTANCE,
                    TerminationFlag.RUNNING_TRUE
                )
                .compute();

            // Make sure to consume the stream...
            assertThat(result.count()).isNotNegative();

            Awaitility.await()
                .atMost(25, TimeUnit.SECONDS)
                .untilAsserted(() -> assertThat(taskStore.queryRunning()).isEmpty());
        }

    }
}
