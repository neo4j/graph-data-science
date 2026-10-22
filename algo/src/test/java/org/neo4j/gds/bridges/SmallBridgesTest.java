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
package org.neo4j.gds.bridges;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.neo4j.gds.CentralityAlgorithmTasks;
import org.neo4j.gds.Orientation;
import org.neo4j.gds.TestGraph;
import org.neo4j.gds.TestProgressTrackerHelper;
import org.neo4j.gds.compat.TestLog;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.extension.GdlExtension;
import org.neo4j.gds.extension.GdlGraph;
import org.neo4j.gds.extension.Inject;
import org.neo4j.gds.extension.MappedIdFunction;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.termination.TerminationFlag;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.gds.assertj.Extractors.removingThreadId;
import static org.neo4j.gds.assertj.Extractors.replaceTimings;

@GdlExtension
class SmallBridgesTest {

    @GdlExtension
    @Nested
    class GraphWithBridges {
        @GdlGraph(orientation = Orientation.UNDIRECTED)
        private static final String GRAPH =
            """
                CREATE
                    (a:Node {id: 0}),
                    (b:Node {id: 1}),
                    (c:Node {id: 2}),
                    (d:Node {id: 3}),
                    (e:Node {id: 4}),
                    (a)-[:R]->(d),
                    (b)-[:R]->(a),
                    (c)-[:R]->(a),
                    (c)-[:R]->(b),
                    (d)-[:R]->(e)
                """;

        @Inject
        private TestGraph graph;

        @Inject
        private MappedIdFunction mappedIdFunction;


        @Test
        void shouldFindJustBridges() {
            var bridges = Bridges.create(
                graph,
                ProgressTracker.NULL_TRACKER,
                false,
                TerminationFlag.RUNNING_TRUE
            );
            var result = bridges.compute().bridges();

            assertThat(result)
                .isNotNull()
                .usingRecursiveFieldByFieldElementComparator()
                .containsExactlyInAnyOrder(
                    Bridge.create(mappedIdFunction.of("a"), mappedIdFunction.of("d"), null),
                    Bridge.create(mappedIdFunction.of("d"), mappedIdFunction.of("e"), null)
                );
        }



        @Test
        void shouldFindBridgesAndComponentSizes() {
            var bridges = Bridges.create(
                graph,
                ProgressTracker.NULL_TRACKER,
                true,
                TerminationFlag.RUNNING_TRUE
            );

            var result = bridges.compute().bridges();

            assertThat(result)
                .isNotNull()
                .usingRecursiveFieldByFieldElementComparator()
                .containsExactlyInAnyOrder(
                    Bridge.create(mappedIdFunction.of("a"), mappedIdFunction.of("d"), new long[]{3, 2}),
                    Bridge.create(mappedIdFunction.of("d"), mappedIdFunction.of("e"), new long[]{4, 1})
                );
        }

        @Test
        void shouldLogProgress(){

            var progressTrackerWithLog = TestProgressTrackerHelper.create(
                CentralityAlgorithmTasks.bridges(graph, new Concurrency(1)),
                new Concurrency(1)
            );

            var progressTracker = progressTrackerWithLog.progressTracker();
            var log = progressTrackerWithLog.log();

            var bridges = Bridges.create(
                graph,
                progressTracker,
                false,
                TerminationFlag.RUNNING_TRUE
            );

            bridges.compute();

            Assertions.assertThat(log.getMessages(TestLog.INFO))
                .extracting(removingThreadId())
                .extracting(replaceTimings())
                .containsExactly(
                    "Bridges :: Start",
                    "Bridges 20%",
                    "Bridges 40%",
                    "Bridges 60%",
                    "Bridges 80%",
                    "Bridges 100%",
                    "Bridges :: Finished"
                );
        }

    }

    @GdlExtension
    @Nested
    class GraphWithoutBridges {

        @GdlGraph(orientation = Orientation.UNDIRECTED)
        private static final String GRAPH =
            """
                CREATE
                    (a:Node {id: 0}),
                    (b:Node {id: 1}),
                    (c:Node {id: 2}),
                    (d:Node {id: 3}),
                    (e:Node {id: 4}),
                    (a)-[:R]->(d),
                    (a)-[:R]->(e),
                    (b)-[:R]->(a),
                    (c)-[:R]->(a),
                    (c)-[:R]->(b),
                    (d)-[:R]->(e)
                """;

        @Inject
        private TestGraph graph;


        @Test
        void shouldFindBridges() {
            var bridges = Bridges.create(
                graph,
                ProgressTracker.NULL_TRACKER,
                false,
                TerminationFlag.RUNNING_TRUE
            );

            var result = bridges.compute().bridges();

            assertThat(result)
                .isNotNull()
                .isEmpty();
        }
    }



}
