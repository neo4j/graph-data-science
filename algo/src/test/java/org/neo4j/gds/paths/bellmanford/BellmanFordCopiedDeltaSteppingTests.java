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
package org.neo4j.gds.paths.bellmanford;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junitpioneer.jupiter.cartesian.CartesianTest;
import org.neo4j.gds.TranslatedInputNode;
import org.neo4j.gds.TestGraph;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.concurrency.DefaultPool;
import org.neo4j.gds.extension.GdlExtension;
import org.neo4j.gds.extension.GdlGraph;
import org.neo4j.gds.extension.GdlGraphs;
import org.neo4j.gds.extension.Inject;
import org.neo4j.gds.extension.MappedIdFunction;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.neo4j.gds.paths.PathTestUtil.expected;

final class BellmanFordCopiedDeltaSteppingTests {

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

            ", (a)-[:TYPE {cost:  4}]->(b)" +
            ", (a)-[:TYPE {cost:  2}]->(c)" +
            ", (b)-[:TYPE {cost:  5}]->(c)" +
            ", (b)-[:TYPE {cost: 10}]->(d)" +
            ", (c)-[:TYPE {cost:  3}]->(e)" +
            ", (d)-[:TYPE {cost: 11}]->(f)" +
            ", (e)-[:TYPE {cost:  4}]->(d)";

        @Inject
        private TestGraph graph;

        @Inject
        private MappedIdFunction mappedIdFunction;

        @Inject
        private TestGraph offsetGraph;

        @Inject
        private MappedIdFunction offsetMappedIdFunction;

        @CartesianTest
        void singleSource(
            @CartesianTest.Values(ints = {1, 4}) int concurrency,
            @CartesianTest.Values(longs = {0L, 42L}) long idOffset
        ) {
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
            var paths = new BellmanFord(
                graph,
                ProgressTracker.NULL_TRACKER,
                new TranslatedInputNode(sourceNode),
                true,
                true,
                new Concurrency(concurrency),
                DefaultPool.INSTANCE,
                TerminationFlag.RUNNING_TRUE
            )
                .compute()
                .shortestPaths()
                .pathSet();
            assertEquals(expected, paths);
        }

        @CartesianTest
        void singleSourceFromDisconnectedNode(
            @CartesianTest.Values(ints = {1, 4}) int concurrency,
            @CartesianTest.Values(longs = {0L, 42L}) long idOffset
        ) {
            var graph = idOffset == 0 ? this.graph : offsetGraph;
            var idFunction = idOffset == 0 ? mappedIdFunction : offsetMappedIdFunction;

            var expected = Set.of(
                expected(idFunction::of, 0, new double[]{0.0}, "c"),
                expected(idFunction::of, 1, new double[]{0.0, 3.0}, "c", "e"),
                expected(idFunction::of, 2, new double[]{0.0, 3.0, 7.0}, "c", "e", "d"),
                expected(idFunction::of, 3, new double[]{0.0, 3.0, 7.0, 18.0}, "c", "e", "d", "f")
            );

            var sourceNode = idFunction.of("c");
            var paths = new BellmanFord(
                graph,
                ProgressTracker.NULL_TRACKER,
                new TranslatedInputNode(sourceNode),
                true,
                true,
                new Concurrency(concurrency),
                DefaultPool.INSTANCE,
                TerminationFlag.RUNNING_TRUE
            )
                .compute()
                .shortestPaths()
                .pathSet();
            assertEquals(expected, paths);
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
        private TestGraph graph;

        @Inject
        private MappedIdFunction mappedIdFunction;

        @Inject
        private TestGraph offsetGraph;

        @Inject
        private MappedIdFunction offsetMappedIdFunction;

        @CartesianTest
        void singleSource(
            @CartesianTest.Values(ints = {1, 4}) int concurrency,
            @CartesianTest.Values(longs = {0L, 42L}) long idOffset
        ) {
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
            var paths = new BellmanFord(
                graph,
                ProgressTracker.NULL_TRACKER,
                new TranslatedInputNode(sourceNode),
                true,
                true,
                new Concurrency(concurrency),
                DefaultPool.INSTANCE,
                TerminationFlag.RUNNING_TRUE
            )
                .compute()
                .shortestPaths()
                .pathSet();
            assertEquals(expected, paths);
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
        @ValueSource(ints = {1, 4})
        void singleSource(int concurrency) {
            var expected = Set.of(
                expected(mappedIdFunction::of, 0, new double[]{0.0}, "a"),
                expected(mappedIdFunction::of, 1, new double[]{0.0, 1.0}, "a", "b"),
                expected(mappedIdFunction::of, 2, new double[]{0.0, 1.0}, "a", "c"),
                expected(mappedIdFunction::of, 2, new double[]{0.0, 1.0, 2.0}, "a", "b", "d"),
                expected(mappedIdFunction::of, 3, new double[]{0.0, 1.0, 2.0}, "a", "c", "e"),
                expected(mappedIdFunction::of, 5, new double[]{0.0, 1.0, 2.0, 3.0}, "a", "b", "d", "f")
            );
            var sourceNode = mappedIdFunction.of("a");

            var paths = new BellmanFord(
                graph,
                ProgressTracker.NULL_TRACKER,
                new TranslatedInputNode(sourceNode),
                true,
                true,
                new Concurrency(concurrency),
                DefaultPool.INSTANCE,
                TerminationFlag.RUNNING_TRUE
            )
                .compute()
                .shortestPaths()
                .pathSet();
            assertEquals(expected, paths);
        }
    }

    private BellmanFordCopiedDeltaSteppingTests() {
    }
}
