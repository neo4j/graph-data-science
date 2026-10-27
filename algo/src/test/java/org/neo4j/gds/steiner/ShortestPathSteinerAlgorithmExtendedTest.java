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
import com.carrotsearch.hppc.BitSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.gds.Orientation;
import org.neo4j.gds.TestGraph;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.concurrency.DefaultPool;
import org.neo4j.gds.extension.GdlExtension;
import org.neo4j.gds.extension.GdlGraph;
import org.neo4j.gds.extension.Inject;
import org.neo4j.gds.extension.MappedIdFunction;
import org.neo4j.gds.paths.PathResult;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;

@GdlExtension
class ShortestPathSteinerAlgorithmExtendedTest {

    @GdlGraph(orientation = Orientation.NATURAL)
    private static final String DB_CYPHER = "CREATE " +
        "  (a0:Node)," +
        "  (a1:Node)," +
        "  (a2:Node)," +
        "  (a3:Node)," +
        "  (a4:Node)," +
        "  (a5:Node)," +


        "  (a0)-[:R {weight: 1.0}]->(a1)," +
        "  (a0)-[:R {weight: 6.2}]->(a5)," +

        "  (a1)-[:R {weight: 1.0}]->(a2)," +

        "  (a2)-[:R {weight: 1.0}]->(a3)," +

        "  (a3)-[:R {weight: 1.0}]->(a4)," +

        "  (a4)-[:R {weight: 4.1}]->(a5)";

    @Inject
    private TestGraph graph;

    @Inject
    private MappedIdFunction mappedIdFunction;


    @GdlGraph(graphNamePrefix = "line", orientation = Orientation.NATURAL)
    private static final String lineQuery = "CREATE " +
        "  (a0:Node)," +
        "  (a1:Node)," +
        "  (a2:Node)," +
        "  (a3:Node)," +
        "  (a4:Node)," +


        "  (a0)-[:R {weight: 1.0}]->(a1)," +
        "  (a1)-[:R {weight: 1.0}]->(a2)," +

        "  (a2)-[:R {weight: 1.0}]->(a3)," +

        "  (a3)-[:R {weight: 1.0}]->(a4)";


    @Inject
    private TestGraph lineGraph;

    @Inject
    private MappedIdFunction lineMappedIdFunction;


    @GdlGraph(graphNamePrefix = "ext", orientation = Orientation.NATURAL)
    private static final String extQuery = "CREATE " +
        "  (a0:Node)," +
        "  (a1:Node)," +
        "  (a2:Node)," +
        "  (a3:Node)," +
        "  (a4:Node)," +
        "  (a5:Node)," +
        "  (a6:Node)," +


        "  (a0)-[:R {weight: 1.0}]->(a1)," +
        "  (a0)-[:R {weight: 10.0}]->(a3)," +
        "  (a1)-[:R {weight: 2.1}]->(a2)," +
        "  (a1)-[:R {weight: 1.0}]->(a4)," +
        "  (a4)-[:R {weight: 0.1}]->(a5)," +
        "  (a5)-[:R {weight: 0.1}]->(a6)," +
        "  (a6)-[:R {weight: 8.1}]->(a3)";


    @Inject
    private TestGraph extGraph;

    @Inject
    private MappedIdFunction extMappedIdFunction;

    @GdlGraph(graphNamePrefix = "triangle", orientation = Orientation.NATURAL)
    private static final String triangle = "CREATE " +
        "  (a0:Node)," +
        "  (a1:Node)," +
        "  (a2:Node)," +
        "  (a3:Node)," +

        "  (a0)-[:R {weight: 15.0}]->(a1)," +
        "  (a0)-[:R {weight: 10.0}]->(a2)," +
        "  (a1)-[:R {weight: 3.0}]->(a2)," +
        "  (a2)-[:R {weight: 6.0}]->(a3)";

    @Inject
    private TestGraph triangleGraph;

    @Inject
    private MappedIdFunction triangleMappedIdFunction;

    static Stream<Arguments> inputTuples() {
        return Stream.of(

            arguments(2.0, SteinerBasedDeltaStepping.BIN_SIZE_THRESHOLD), //default settings
            arguments(5.0, 0), //values in two buckets, can deduce lowest shortest without changing bucket
            arguments(100, 0) //everything in a single bucket, can likewise
        );
    }

    @ParameterizedTest
    @MethodSource("inputTuples")
    void shouldWorkCorrectly(double delta, int binSizeThreshold) {
        var a = SteinerTestUtils.getNodes(mappedIdFunction::of, 6);
        var steinerTreeResult = new ShortestPathsSteinerAlgorithm(
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE,
            graph,
            new TranslatedInputNode(a[0]),
            new TranslatedListInputNodes(List.of(a[2], a[5])),
            delta,
            new Concurrency(1),
            false,
            binSizeThreshold,
            //setting custom threshold for such a small graph allows to not examine everything in a single iteration
            DefaultPool.INSTANCE
        ).compute();

        long[] parentArray = new long[]{ShortestPathsSteinerAlgorithm.ROOT_NODE, a[0], a[1], a[2], a[3], a[4]};
        double[] parentCostArray = new double[]{0, 1.0, 1.0, 1.0, 1.0, 4.1};
        SteinerTestUtils.assertTreeIsCorrect(
            mappedIdFunction::of,
            steinerTreeResult,
            parentArray,
            parentCostArray,
            8.1
        );
    }

    @Test
    void shouldWorkCorrectlyWithLineGraph() {

        var a = SteinerTestUtils.getNodes(lineMappedIdFunction::of, 5);
        var steinerTreeResult = new ShortestPathsSteinerAlgorithm(
            lineGraph,
            new TranslatedInputNode(a[0]),
            new TranslatedListInputNodes(List.of(a[2], a[4])),
            2.0,
            new Concurrency(1),
            false,
            DefaultPool.INSTANCE,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        )
            .compute();

        long[] parentArray = new long[]{ShortestPathsSteinerAlgorithm.ROOT_NODE, a[0], a[1], a[2], a[3]};

        double[] parentCostArray = new double[]{0, 1, 1, 1, 1};

        SteinerTestUtils.assertTreeIsCorrect(
            lineMappedIdFunction::of,
            steinerTreeResult,
            parentArray,
            parentCostArray,
            4
        );
    }


    @Test
    void deltaSteppingShouldWorkCorrectly() {
        var a = SteinerTestUtils.getNodes(mappedIdFunction::of, 6);
        var isTerminal = new BitSet(graph.nodeCount());
        isTerminal.set(a[2]);
        isTerminal.set(a[5]);
        var deltaSteiner = new SteinerBasedDeltaStepping(
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE,
            graph,
            0,
            2.0,
            isTerminal,
            new Concurrency(1),
            SteinerBasedDeltaStepping.BIN_SIZE_THRESHOLD,
            DefaultPool.INSTANCE
        );
        var result = deltaSteiner.compute().pathSet();
        assertThat(result.size()).isEqualTo(2);
        long[][] paths = new long[6][];
        paths[(int) a[2]] = new long[]{a[0], a[1], a[2]};
        paths[(int) a[5]] = new long[]{a[2], a[3], a[4], a[5]};
        for (PathResult path : result) {
            long targetNode = path.targetNode();
            assertThat(targetNode).isIn(a[2], a[5]);
            assertThat(path.nodeIds()).isEqualTo(paths[(int) a[(int) targetNode]]);
        }

    }

    @Test
    void shouldWorkIfRevisitsVertices() {
        var a = SteinerTestUtils.getNodes(extMappedIdFunction::of, 7);
        var steinerTreeResult = new ShortestPathsSteinerAlgorithm(
            extGraph,
            new TranslatedInputNode(a[0]),
            new TranslatedListInputNodes(List.of(a[2], a[3])),
            2.0,
            new Concurrency(1),
            false,
            DefaultPool.INSTANCE,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        ).compute();

        long[] parentArray = new long[]{
            ShortestPathsSteinerAlgorithm.ROOT_NODE,
            a[0],
            a[1],
            a[6],
            a[1],
            a[4],
            a[5]
        };
        double[] parentCostArray = new double[]{0, 1, 2.1, 8.1, 1, 0.1, 0.1};

        SteinerTestUtils.assertTreeIsCorrect(
            extMappedIdFunction::of,
            steinerTreeResult,
            parentArray,
            parentCostArray,
            12.4
        );

    }

    @Test
    void shouldWorkOnTriangle() {
        var a = SteinerTestUtils.getNodes(triangleMappedIdFunction::of, 4);
        var steinerTreeResult = new ShortestPathsSteinerAlgorithm(
            triangleGraph,
            new TranslatedInputNode(a[0]),
            new TranslatedListInputNodes(List.of(a[1], a[3])),
            2.0,
            new Concurrency(1),
            false,
            DefaultPool.INSTANCE,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        ).compute();

        long[] parentArray = new long[]{ShortestPathsSteinerAlgorithm.ROOT_NODE, a[0], a[1], a[2]};
        double[] parentCostArray = new double[]{0, 15, 3, 6};

        SteinerTestUtils.assertTreeIsCorrect(
            triangleMappedIdFunction::of,
            steinerTreeResult,
            parentArray,
            parentCostArray,
            24
        );

    }

}
