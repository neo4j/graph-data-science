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
package org.neo4j.gds.paths.dijkstra;

import org.neo4j.gds.TranslatedInputNodes;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.gds.TranslatedInputNode;
import org.neo4j.gds.TestGraph;
import org.neo4j.gds.extension.GdlExtension;
import org.neo4j.gds.extension.GdlGraph;
import org.neo4j.gds.extension.Inject;
import org.neo4j.gds.extension.MappedIdFunction;
import org.neo4j.gds.paths.PathResult;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.neo4j.gds.paths.PathTestUtil.expected;

@GdlExtension
final class DijkstraTest {

    @GdlGraph
    private static final String DUMMY = "()";

    @Nested
    @TestInstance(value = TestInstance.Lifecycle.PER_CLASS)
    class Graph1 {

        // https://en.wikipedia.org/wiki/Shortest_path_problem#/media/File:Shortest_path_with_direct_weights.svg
        @GdlGraph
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
        private TestGraph graph;

        @Inject
        private MappedIdFunction mappedIdFunction;

        @Test
        void nonExisting() {

            var paths = new Dijkstra(
                graph,
                new TranslatedInputNode(mappedIdFunction.of("f")),
                new SingleTarget(mappedIdFunction.of("a")),
                false,
                Optional.empty(),
                ProgressTracker.NULL_TRACKER,
                TerminationFlag.RUNNING_TRUE
            )
                .compute()
                .pathSet();

            assertThat(paths).isEmpty();
        }

        @Test
        void sourceTarget() {
            var expected = expected(
                mappedIdFunction::of,
                0,
                new double[]{0.0, 2.0, 5.0, 9.0, 20.0},
                "a",
                "c",
                "e",
                "d",
                "f"
            );

            var path = new Dijkstra(
                graph,
                new TranslatedInputNode(mappedIdFunction.of("a")),
                new SingleTarget(mappedIdFunction.of("f")),
                false,
                Optional.empty(),
                ProgressTracker.NULL_TRACKER,
                TerminationFlag.RUNNING_TRUE
            ).compute()
                .findFirst()
                .orElseThrow();

            assertEquals(expected, path);
        }

        @ParameterizedTest
        @MethodSource("predicatesAndPaths")
        void sourceTargetWithRelationshipFilter(
            Dijkstra.RelationshipFilter relationshipFilter,
            double[] expectedCosts,
            List<String> expectedPath
        ) {
            var expected = expected(mappedIdFunction::of, 0, expectedCosts, expectedPath.toArray(String[]::new));

            var dijkstra = new Dijkstra(
                graph,
                new TranslatedInputNode(mappedIdFunction.of(expectedPath.getFirst())),
                new SingleTarget(mappedIdFunction.of(expectedPath.getLast())),
                false,
                Optional.empty(),
                ProgressTracker.NULL_TRACKER,
                TerminationFlag.RUNNING_TRUE
            )
                .withRelationshipFilter(relationshipFilter);
            var paths = dijkstra
                .compute()
                .findFirst()
                .orElseThrow();

            assertEquals(expected, paths);
        }

        @Test
        void sourceTargetWithRelationshipIds() {
            var expected = PathResult.withRelationshipsIds(
                expected(mappedIdFunction::of, 0, new double[]{0.0, 2.0, 5.0, 9.0, 20.0}, "a", "c", "e", "d", "f"),
                new long[]{1, 0, 0, 0}
            );

            var path = new Dijkstra(
                graph,
                new TranslatedInputNode(mappedIdFunction.of("a")),
                new SingleTarget(mappedIdFunction.of("f")),
                true,
                Optional.empty(),
                ProgressTracker.NULL_TRACKER,
                TerminationFlag.RUNNING_TRUE
            )
                .compute()
                .findFirst()
                .orElseThrow();

            assertEquals(expected, path);
        }

        Stream<Arguments> predicatesAndPaths() {
            return Stream.of(
                Arguments.of(
                    (Dijkstra.RelationshipFilter) (source, target, relationshipId) -> source != mappedIdFunction
                        .of("c"),
                    new double[]{0.0, 4.0, 14.0, 25.0},
                    List.of("a", "b", "d", "f")
                ),
                Arguments.of(
                    (Dijkstra.RelationshipFilter) (
                        source,
                        target,
                        relationshipId
                    ) -> !((source == mappedIdFunction.of("a") && target == mappedIdFunction
                        .of("c")) || (source == mappedIdFunction.of("b") && target == mappedIdFunction.of("d"))),
                    new double[]{0.0, 4.0, 9.0, 12.0, 16.0, 27.0},
                    List.of("a", "b", "c", "e", "d", "f")
                )
            );
        }

        @Test
        void singleSource() {
            var expected = Set.of(
                expected(mappedIdFunction::of, 0, new double[]{0.0}, "a"),
                expected(mappedIdFunction::of, 1, new double[]{0.0, 2.0}, "a", "c"),
                expected(mappedIdFunction::of, 2, new double[]{0.0, 4.0}, "a", "b"),
                expected(mappedIdFunction::of, 3, new double[]{0.0, 2.0, 5.0}, "a", "c", "e"),
                expected(mappedIdFunction::of, 4, new double[]{0.0, 2.0, 5.0, 9.0}, "a", "c", "e", "d"),
                expected(mappedIdFunction::of, 5, new double[]{0.0, 2.0, 5.0, 9.0, 20.0}, "a", "c", "e", "d", "f")
            );

            var paths = new Dijkstra(
                graph,
                new TranslatedInputNode(mappedIdFunction.of("a")),
                new AllTargets(),
                false,
                Optional.empty(),
                ProgressTracker.NULL_TRACKER,
                TerminationFlag.RUNNING_TRUE
            ).compute()
                .pathSet();

            assertEquals(expected, paths);
        }

        @Test
        void singleSourceFromDisconnectedNode() {
            var expected = Set.of(
                expected(mappedIdFunction::of, 0, new double[]{0.0}, "c"),
                expected(mappedIdFunction::of, 1, new double[]{0.0, 3.0}, "c", "e"),
                expected(mappedIdFunction::of, 2, new double[]{0.0, 3.0, 7.0}, "c", "e", "d"),
                expected(mappedIdFunction::of, 3, new double[]{0.0, 3.0, 7.0, 18.0}, "c", "e", "d", "f")
            );

            var paths = new Dijkstra(
                graph,
                new TranslatedInputNode(mappedIdFunction.of("c")),
                new AllTargets(),
                false,
                Optional.empty(),
                ProgressTracker.NULL_TRACKER,
                TerminationFlag.RUNNING_TRUE
            )
                .compute()
                .pathSet();

            assertEquals(expected, paths);
        }
    }

    @Nested
    class Graph2 {

        // https://www.cise.ufl.edu/~sahni/cop3530/slides/lec326.pdf without relationship id 14
        @GdlGraph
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

        @Test
        void sourceTarget() {
            var expected = expected(
                mappedIdFunction::of,
                0,
                new double[]{0.0, 2.0, 10.0, 11.0},
                "n1",
                "n3",
                "n6",
                "n7"
            );

            var path = new Dijkstra(
                graph,
                new TranslatedInputNode(mappedIdFunction.of("n1")),
                new SingleTarget(mappedIdFunction.of("n7")),
                false,
                Optional.empty(),
                ProgressTracker.NULL_TRACKER,
                TerminationFlag.RUNNING_TRUE
            )
                .compute()
                .findFirst()
                .orElseThrow();

            assertEquals(expected, path);
        }

        @Test
        void sourceTargets() {

            var n6 = mappedIdFunction.of("n6");
            var n7 = mappedIdFunction.of("n7");

            var path = new Dijkstra(
                graph,
                new TranslatedInputNode(mappedIdFunction.of("n1")),
                Targets.of(TranslatedInputNodes.of(n6, n7)),
                false,
                Optional.empty(),
                ProgressTracker.NULL_TRACKER,
                TerminationFlag.RUNNING_TRUE
            )
                .compute()
                .pathSet()
                .stream()
                .map(PathResult::targetNode)
                .collect(Collectors.toList());

            assertThat(path).containsExactlyInAnyOrder(n6, n7);
        }

        @Test
        void singleSource() {
            var expected = Set.of(
                expected(mappedIdFunction::of, 0, new double[]{0.0}, "n1"),
                expected(mappedIdFunction::of, 1, new double[]{0.0, 2.0}, "n1", "n3"),
                expected(mappedIdFunction::of, 2, new double[]{0.0, 2.0, 5.0}, "n1", "n3", "n5"),
                expected(mappedIdFunction::of, 3, new double[]{0.0, 6.0}, "n1", "n2"),
                expected(mappedIdFunction::of, 4, new double[]{0.0, 2.0, 5.0, 9.0}, "n1", "n3", "n5", "n4"),
                expected(mappedIdFunction::of, 5, new double[]{0.0, 2.0, 10.0}, "n1", "n3", "n6"),
                expected(mappedIdFunction::of, 6, new double[]{0.0, 2.0, 10.0, 11.0}, "n1", "n3", "n6", "n7")
            );

            var paths = new Dijkstra(
                graph,
                new TranslatedInputNode(mappedIdFunction.of("n1")),
                new AllTargets(),
                false,
                Optional.empty(),
                ProgressTracker.NULL_TRACKER,
                TerminationFlag.RUNNING_TRUE
            ).compute().pathSet();

            assertEquals(expected, paths);
        }
    }

    @Nested
    class Graph3 {
        @GdlGraph
        private static final String DB_CYPHER = "CREATE" +
            "  (a:Label { distance: 1.0 })" +
            ", (b:Label { distance: 42.0 })" + // avoid visiting that node
            ", (c:Label { distance: 1.0 })" +
            ", (d:Label { distance: 1.0 })" +
            ", (e:Label { distance: 1.0 })" +
            ", (f:Label { distance: 0.0 })" +

            ", (a)-[:TYPE {cost: 4}]->(b)" +
            ", (a)-[:TYPE {cost: 2}]->(c)" +
            ", (b)-[:TYPE {cost: 5}]->(c)" +
            ", (b)-[:TYPE {cost: 10}]->(d)" +
            ", (c)-[:TYPE {cost: 3}]->(e)" +
            ", (d)-[:TYPE {cost: 11}]->(f)" +
            ", (e)-[:TYPE {cost: 4}]->(d)";

        @Inject
        private TestGraph graph;

        @Inject
        private MappedIdFunction mappedIdFunction;

        @Test
        void sourceTargetWithHeuristic() {
            var expected = expected(
                mappedIdFunction::of,
                0,
                new double[]{0.0, 2.0, 5.0, 9.0, 20.0},
                "a",
                "c",
                "e",
                "d",
                "f"
            );

            var heapComparisons = new ArrayList<Long>();

            Dijkstra.HeuristicFunction heuristicFunction = (nodeId) -> {
                heapComparisons.add(nodeId);
                return graph.nodeProperties("distance").doubleValue(nodeId);
            };

            var path = new Dijkstra(
                graph,
                new TranslatedInputNode(mappedIdFunction.of("a")),
                new SingleTarget(mappedIdFunction.of("f")),
                false,
                Optional.of(heuristicFunction),
                ProgressTracker.NULL_TRACKER,
                TerminationFlag.RUNNING_TRUE
            )
                .compute()
                .findFirst()
                .orElseThrow();

            assertEquals(List.of(2L, 1L, 4L, 1L, 3L, 1L, 5L, 1L), heapComparisons);
            assertEquals(expected, path);
        }
    }


}
