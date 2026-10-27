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
package org.neo4j.gds.paths.delta;

import org.assertj.core.api.recursive.comparison.ComparingFields;
import org.assertj.core.data.Offset;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.gds.TranslatedInputNode;
import org.neo4j.gds.TestGraph;
import org.neo4j.gds.TestProgressTracker;
import org.neo4j.gds.TestSupport;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.schema.Direction;
import org.neo4j.gds.beta.generator.PropertyProducer;
import org.neo4j.gds.beta.generator.RandomGraphGeneratorBuilder;
import org.neo4j.gds.beta.generator.RelationshipDistribution;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.concurrency.DefaultPool;
import org.neo4j.gds.core.utils.logging.LoggerForProgressTrackingAdapter;
import org.neo4j.gds.extension.GdlExtension;
import org.neo4j.gds.extension.GdlGraph;
import org.neo4j.gds.extension.GdlGraphs;
import org.neo4j.gds.extension.Inject;
import org.neo4j.gds.extension.MappedIdFunction;
import org.neo4j.gds.gdl.GdlFactory;
import org.neo4j.gds.logging.GdsTestLog;
import org.neo4j.gds.paths.dijkstra.DijkstraFactory;
import org.neo4j.gds.progress.registration.EmptyTaskRegistryFactory;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.Optional;
import java.util.Set;
import java.util.stream.DoubleStream;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.gds.assertj.Extractors.removingThreadId;
import static org.neo4j.gds.compat.TestLog.INFO;
import static org.neo4j.gds.paths.PathTestUtil.expected;

final class DeltaSteppingTest {

    // delta X concurrency X id-supplier
    private static Stream<Arguments> testParameters() {
        return TestSupport.crossArguments(
            () -> TestSupport.crossArguments(
                () -> DoubleStream.of(0.25, 0.5, 1, 2, 8).mapToObj(Arguments::of),
                () -> IntStream.of(1, 4).mapToObj(Arguments::of)
            ),
            () -> Stream.of(0L, 42L).map(Arguments::of)
        );
    }


    @GdlExtension
    @Nested
    @TestInstance(value = TestInstance.Lifecycle.PER_CLASS)
    class Graph1 {

        // https://en.wikipedia.org/wiki/Shortest_path_problem#/media/File:Shortest_path_with_direct_weights.svg
        @GdlGraphs({@GdlGraph, @GdlGraph(graphNamePrefix = "offset", idOffset = 42)})
        private static final String DB_CYPHER = "CREATE" +
            "  (a:A)" +
            ", (b:B)" +
            ", (c:C)" +
            ", (d:D)" +
            ", (e:E)" +
            ", (f:F)" +

            ", (a)-[:TYPE {cost: 4}]->(b)" +
            ", (a)-[:TYPE {cost: 2}]->(c)" +
            ", (b)-[:TYPE {cost: 5}]->(c)" +
            ", (b)-[:TYPE {cost: 10}]->(d)" +
            ", (c)-[:TYPE {cost: 3}]->(e)" +
            ", (d)-[:TYPE {cost: 11}]->(f)" +
            ", (e)-[:TYPE {cost: 4}]->(d)";

        @Inject
        private Graph graph;

        @Inject
        private MappedIdFunction mappedIdFunction;

        @Inject
        private Graph offsetGraph;

        @Inject
        private MappedIdFunction offsetMappedIdFunction;

        @ParameterizedTest
        @MethodSource("org.neo4j.gds.paths.delta.DeltaSteppingTest#testParameters")
        void singleSource(double delta, int concurrency, long idOffset) {
            var graph = idOffset == 0 ? this.graph : offsetGraph;
            var idFunction = idOffset == 0 ? mappedIdFunction : offsetMappedIdFunction;

            var expected = Set.of(
                expected(idFunction::of, 0, new double[]{0.0}, "a"),
                expected(idFunction::of, 1, new double[]{0.0, 4.0}, "a", "b"),
                expected(idFunction::of, 2, new double[]{0.0, 2.0}, "a", "c"),
                expected(idFunction::of, 3, new double[]{0.0, 2.0, 5.0}, "a", "c", "e"),
                expected(idFunction::of, 4, new double[]{0.0, 2.0, 5.0, 9.0}, "a", "c", "e", "d"),
                expected(idFunction::of, 5, new double[]{0.0, 2.0, 5.0, 9.0, 20.0}, "a", "c", "e", "d", "f")
            );

            var sourceNode = idFunction.of("a");

            var config = new DeltaSteppingParameters(
                new TranslatedInputNode(sourceNode),
                delta,
                new Concurrency(concurrency)
            );

            var paths = DeltaStepping
                .of(graph, config, DefaultPool.INSTANCE, ProgressTracker.NULL_TRACKER, TerminationFlag.RUNNING_TRUE)
                .compute()
                .pathFindingResult()
                .pathSet();

            assertThat(paths)
                .usingRecursiveComparison()
                .withIntrospectionStrategy(ComparingFields.COMPARING_FIELDS)
                .ignoringFields("index")
                .isEqualTo(expected);
        }

        @ParameterizedTest
        @MethodSource("org.neo4j.gds.paths.delta.DeltaSteppingTest#testParameters")
        void singleSourceFromDisconnectedNode(double delta, int concurrency, long idOffset) {
            var graph = idOffset == 0 ? this.graph : offsetGraph;
            var idFunction = idOffset == 0 ? mappedIdFunction : offsetMappedIdFunction;

            var expected = Set.of(
                expected(idFunction::of, 0, new double[]{0.0}, "c"),
                expected(idFunction::of, 1, new double[]{0.0, 3.0}, "c", "e"),
                expected(idFunction::of, 2, new double[]{0.0, 3.0, 7.0}, "c", "e", "d"),
                expected(idFunction::of, 3, new double[]{0.0, 3.0, 7.0, 18.0}, "c", "e", "d", "f")
            );

            var sourceNode = idFunction.of("c");

            var paths = DeltaStepping
                .of(
                    graph,
                    new DeltaSteppingParameters(
                        new TranslatedInputNode(sourceNode),
                        delta,
                        new Concurrency(concurrency)
                    ),
                    DefaultPool.INSTANCE,
                    ProgressTracker.NULL_TRACKER,
                    TerminationFlag.RUNNING_TRUE
                )
                .compute()
                .pathFindingResult()
                .pathSet();

            assertThat(paths)
                .usingRecursiveComparison()
                .withIntrospectionStrategy(ComparingFields.COMPARING_FIELDS)
                .ignoringFields("index")
                .isEqualTo(expected);
        }

        @Test
        void shouldLogProgress() {
            var log = new GdsTestLog();

            var testTracker = TestProgressTracker.create(
                log,
                new LoggerForProgressTrackingAdapter(log),
                DeltaSteppingProgressTask.create(new Concurrency(4)),
                new Concurrency(4),
                EmptyTaskRegistryFactory.INSTANCE
            );

            DeltaStepping.of(
                graph,
                new DeltaSteppingParameters(
                    new TranslatedInputNode(mappedIdFunction.of("c")),
                    5,
                    new Concurrency(4)
                ),
                DefaultPool.INSTANCE,
                testTracker,
                TerminationFlag.RUNNING_TRUE
            )
                .compute()
                .pathFindingResult()
                .pathSet();

            assertThat(log.getMessages(INFO))
                // avoid asserting on the thread id
                .extracting(removingThreadId())
                .hasSize(20)
                .containsSequence(
                    "Delta Stepping :: Start",
                    "Delta Stepping :: RELAX 1 :: Start",
                    "Delta Stepping :: RELAX 1 100%",
                    "Delta Stepping :: RELAX 1 :: Finished",
                    "Delta Stepping :: SYNC 1 :: Start",
                    "Delta Stepping :: SYNC 1 100%",
                    "Delta Stepping :: SYNC 1 :: Finished"
                )
                .containsSequence(
                    "Delta Stepping :: RELAX 3 :: Start",
                    "Delta Stepping :: RELAX 3 100%",
                    "Delta Stepping :: RELAX 3 :: Finished",
                    "Delta Stepping :: SYNC 3 :: Start",
                    "Delta Stepping :: SYNC 3 100%",
                    "Delta Stepping :: SYNC 3 :: Finished",
                    "Delta Stepping :: Finished"
                );
        }
    }

    @GdlExtension
    @Nested
    class Graph2 {

        // https://www.cise.ufl.edu/~sahni/cop3530/slides/lec326.pdf without relationship id 14
        @GdlGraphs({@GdlGraph, @GdlGraph(graphNamePrefix = "offset", idOffset = 42)})
        private static final String DB_CYPHER2 = "CREATE" +
            "  (n1:Label)" +
            ", (n2:Label)" +
            ", (n3:Label)" +
            ", (n4:Label)" +
            ", (n5:Label)" +
            ", (n6:Label)" +
            ", (n7:Label)" +

            ", (n1)-[:TYPE {cost: 6}]->(n2)" +
            ", (n1)-[:TYPE {cost: 2}]->(n3)" +
            ", (n1)-[:TYPE {cost: 16}]->(n4)" +
            ", (n2)-[:TYPE {cost: 4}]->(n5)" +
            ", (n2)-[:TYPE {cost: 5}]->(n4)" +
            ", (n3)-[:TYPE {cost: 7}]->(n2)" +
            ", (n3)-[:TYPE {cost: 3}]->(n5)" +
            ", (n3)-[:TYPE {cost: 8}]->(n6)" +
            ", (n4)-[:TYPE {cost: 7}]->(n3)" +
            ", (n5)-[:TYPE {cost: 4}]->(n4)" +
            ", (n5)-[:TYPE {cost: 10}]->(n7)" +
            ", (n6)-[:TYPE {cost: 1}]->(n7)";

        @Inject
        private Graph graph;

        @Inject
        private MappedIdFunction mappedIdFunction;

        @Inject
        private Graph offsetGraph;

        @Inject
        private MappedIdFunction offsetMappedIdFunction;

        @ParameterizedTest
        @MethodSource("org.neo4j.gds.paths.delta.DeltaSteppingTest#testParameters")
        void singleSource(double delta, int concurrency, long idOffset) {
            var graph = idOffset == 0 ? this.graph : offsetGraph;
            var idFunction = idOffset == 0 ? mappedIdFunction : offsetMappedIdFunction;

            var expected = Set.of(
                expected(idFunction::of, 0, new double[]{0.0}, "n1"),
                expected(idFunction::of, 1, new double[]{0.0, 2.0}, "n1", "n3"),
                expected(idFunction::of, 2, new double[]{0.0, 2.0, 5.0}, "n1", "n3", "n5"),
                expected(idFunction::of, 3, new double[]{0.0, 6.0}, "n1", "n2"),
                expected(idFunction::of, 4, new double[]{0.0, 2.0, 5.0, 9.0}, "n1", "n3", "n5", "n4"),
                expected(idFunction::of, 5, new double[]{0.0, 2.0, 10.0}, "n1", "n3", "n6"),
                expected(idFunction::of, 6, new double[]{0.0, 2.0, 10.0, 11.0}, "n1", "n3", "n6", "n7")
            );

            var sourceNode = idFunction.of("n1");

            var paths = DeltaStepping
                .of(
                    graph,
                    new DeltaSteppingParameters(
                        new TranslatedInputNode(sourceNode),
                        delta,
                        new Concurrency(concurrency)
                    ),
                    DefaultPool.INSTANCE,
                    ProgressTracker.NULL_TRACKER,
                    TerminationFlag.RUNNING_TRUE
                )
                .compute()
                .pathFindingResult()
                .pathSet();

            assertThat(paths)
                .usingRecursiveComparison()
                .withIntrospectionStrategy(ComparingFields.COMPARING_FIELDS)
                .ignoringFields("index")
                .isEqualTo(expected);
        }
    }

    @GdlExtension
    @Nested
    @TestInstance(value = TestInstance.Lifecycle.PER_CLASS)
    class Graph3 {
        @GdlGraph
        private static final String DB_CYPHER = "CREATE" +
            "  (a:A)" +
            ", (b:B)" +
            ", (c:C)" +
            ", (d:D)" +
            ", (e:E)" +
            ", (f:F)" +

            ", (a)-[:TYPE]->(b)" +
            ", (a)-[:TYPE]->(c)" +
            ", (b)-[:TYPE]->(c)" +
            ", (b)-[:TYPE]->(d)" +
            ", (c)-[:TYPE]->(e)" +
            ", (d)-[:TYPE]->(f)" +
            ", (e)-[:TYPE]->(d)";

        @Inject
        private TestGraph graph;

        @Inject
        private MappedIdFunction mappedIdFunction;

        @ParameterizedTest
        @MethodSource("org.neo4j.gds.paths.delta.DeltaSteppingTest#testParameters")
        void singleSource(double delta, int concurrency, long idOffset) {
            var expected = Set.of(
                expected(mappedIdFunction::of, 0, new double[]{0.0}, "a"),
                expected(mappedIdFunction::of, 1, new double[]{0.0, 1.0}, "a", "b"),
                expected(mappedIdFunction::of, 2, new double[]{0.0, 1.0}, "a", "c"),
                expected(mappedIdFunction::of, 2, new double[]{0.0, 1.0, 2.0}, "a", "b", "d"),
                expected(mappedIdFunction::of, 3, new double[]{0.0, 1.0, 2.0}, "a", "c", "e"),
                expected(mappedIdFunction::of, 5, new double[]{0.0, 1.0, 2.0, 3.0}, "a", "b", "d", "f")
            );

            var sourceNode = mappedIdFunction.of("a");

            var paths = DeltaStepping
                .of(
                    graph,
                    new DeltaSteppingParameters(
                        new TranslatedInputNode(sourceNode),
                        delta,
                        new Concurrency(concurrency)
                    ),
                    DefaultPool.INSTANCE,
                    ProgressTracker.NULL_TRACKER,
                    TerminationFlag.RUNNING_TRUE
                )
                .compute()
                .pathFindingResult()
                .pathSet();

            assertThat(paths)
                .usingRecursiveComparison()
                .withIntrospectionStrategy(ComparingFields.COMPARING_FIELDS)
                .ignoringFields("index")
                .isEqualTo(expected);
        }
    }

    private DeltaSteppingTest() {
    }

    @Test
    void shouldGiveSameResultsAsDijkstra() {
        int nodeCount = 3_000;
        long seed = 42L;
        long start = 42;
        int concurrency = 4;
        var newGraph = new RandomGraphGeneratorBuilder()
            .direction(Direction.DIRECTED)
            .averageDegree(10)
            .relationshipDistribution(RelationshipDistribution.POWER_LAW)
            .relationshipPropertyProducer(PropertyProducer.randomDouble("foo", 1, 10))
            .nodeCount(nodeCount)
            .seed(seed)
            .build()
            .generate();

        var deltaStepping = DeltaStepping.of(
            newGraph,
            DeltaSteppingParameters.withDefaultDelta(new TranslatedInputNode(start), new Concurrency(concurrency)),
            DefaultPool.INSTANCE,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        ).compute();

        var dijkstraAlgo = DijkstraFactory
            .singleSource(
                newGraph,
                new TranslatedInputNode(start),
                true,
                Optional.empty(),
                ProgressTracker.NULL_TRACKER,
                TerminationFlag.RUNNING_TRUE
            )
            .compute();

        double[] delta = new double[nodeCount];
        double[] djikstra = new double[nodeCount];

        double deltaSum = 0;
        double dijkstraSum = 0;

        for (var path : deltaStepping.pathFindingResult().pathSet()) {
            delta[(int) path.targetNode()] = path.totalCost();
        }

        for (var path : dijkstraAlgo.pathSet()) {
            djikstra[(int) path.targetNode()] = path.totalCost();
        }
        for (int i = 0; i < nodeCount; ++i) {
            deltaSum += delta[i];
            dijkstraSum += djikstra[i];
            assertThat(djikstra[i]).isCloseTo(delta[i], Offset.offset(1e-5));

        }
        assertThat(deltaSum).isCloseTo(dijkstraSum, Offset.offset(1e-5));

    }

    @Test
    void shouldThrowForNegativeWeights() {
        var graph = GdlFactory.of("(a)-[R{w: -100}]->(b)").build().getUnion();

        var deltaStepping = DeltaStepping.of(
            graph,
            DeltaSteppingParameters.withDefaultDelta(new TranslatedInputNode(0), new Concurrency(1)),
            DefaultPool.INSTANCE,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        );

        assertThatThrownBy(() -> deltaStepping.compute().pathFindingResult().pathSet().stream().toList())
            .hasMessageContaining("negative");
    }

}
