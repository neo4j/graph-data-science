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
package org.neo4j.gds.hdbscan;

import org.junit.jupiter.api.Test;
import org.neo4j.gds.TestGraph;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.collections.ha.HugeObjectArray;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.extension.GdlExtension;
import org.neo4j.gds.extension.GdlGraph;
import org.neo4j.gds.extension.Inject;
import org.neo4j.gds.extension.MappedIdFunction;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@GdlExtension
class HDBScanTest {

    @GdlGraph
    private static final String DATA =
        """
            CREATE
                (a:Node {point: [1.0d, 1.0d]}),
                (b:Node {point: [1.0d, 5.0d]}),
                (c:Node {point: [1.0d, 6.0d]}),
                (d:Node {point: [2.0d, 2.0d]}),
                (e:Node {point: [8.0d, 2.0d]}),
                (f:Node {point: [10.0d, 1.0d]})
                (g:Node {point: [10.0d, 2.0d]})
                (h:Node {point: [12.0d, 3.0d]})
                (i:Node {point: [12.0d, 21.0d]})
            """;

    @Inject
    private TestGraph graph;

    @Inject
    private MappedIdFunction mappedIdFunction;

    @Test
    void shouldComputeCoresCorrectly() {

        var hdbscan = new HDBScan(
            graph, graph.nodeProperties("point"),
            new Concurrency(1),
            1,
            2,
            -1L,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        );

        var kdtree = hdbscan.buildKDTree(new DoubleArrayDistances(graph.nodeProperties("point")));

        var cores = hdbscan.computeCores(kdtree, graph.nodeCount()).createCoreArray();

        assertThat(cores.toArray())
            .usingComparatorWithPrecision(1e-4)
            .containsExactlyInAnyOrder(
                16.0,        //a -  d,b  (sqrt(16)
                10.0, //b -  c,d  (sqrt(1 + 9)=sqrt(10)
                17.0,  //c -  b,d  (sqrt(1 + 16) = sqrt(17)
                10.0, //d -  a,b
                5.0,   //e - g,f (sqrt(1 + 4) = sqrt(5)
                5.0, //f - g,e
                4.0,   //g - f,e (sqrt(4)
                8.0,  //h - g,f (sqrt( 4 + 4) = sqrt(8) = 2sqrt(2)
                346.0 //i - h, c (sqrt(11^2 + 15^2) = sqrt(346)
            );

    }

    @Test
    void shouldComputeMSTWithCoreValuesCorrectly() {

        var hdbscan = new HDBScan(
            graph, graph.nodeProperties("point"),
            new Concurrency(1),
            1,
            2,
            -1,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        );

        DoubleArrayDistances distances = new DoubleArrayDistances(graph.nodeProperties("point"));
        var kdtree = hdbscan.buildKDTree(distances);

        var result = hdbscan.boruvka(kdtree, hdbscan.computeCores(kdtree, graph.nodeCount()),distances);

        var expected = List.of(
            new Edge(mappedIdFunction.of("i"), mappedIdFunction.of("h"), Math.sqrt(346)),
            new Edge(mappedIdFunction.of("a"), mappedIdFunction.of("d"), 4.0),
            new Edge(mappedIdFunction.of("e"), mappedIdFunction.of("d"), 6.0),
            new Edge(mappedIdFunction.of("e"), mappedIdFunction.of("g"), Math.sqrt(5.0)),
            new Edge(mappedIdFunction.of("b"), mappedIdFunction.of("c"), Math.sqrt(17.0)),
            new Edge(mappedIdFunction.of("g"), mappedIdFunction.of("h"), Math.sqrt(8)),
            new Edge(mappedIdFunction.of("f"), mappedIdFunction.of("g"), Math.sqrt(5.0)),
            new Edge(mappedIdFunction.of("b"), mappedIdFunction.of("d"), Math.sqrt(10))
        );

        assertThat(result.edges().toArray())
            .usingElementComparator(new UndirectedEdgeComparator())
            .containsExactlyInAnyOrderElementsOf(expected);

        assertThat(result.totalDistance())
            .isEqualTo(expected.stream()
                .mapToDouble(Edge::distance)
                .sum()
            );
    }

    @Test
    void shouldComputeClusterHierarchyCorrectly() {
        HugeObjectArray<Edge> edges = HugeObjectArray.of(
            new Edge(0, 1, 5.),
            new Edge(1, 2, 3.)
        );

        var graphMock = mock(Graph.class);
        when(graphMock.nodeCount()).thenReturn(3L);

        var hdbscan = new HDBScan(
            graphMock,
            graph.nodeProperties("point"),
            new Concurrency(1),
            1,
            2,
            -1,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        );

        var mstResult = new GeometricMSTResult(edges, -1);

        var clusterHierarchy = hdbscan.createClusterHierarchy(mstResult);

        assertThat(clusterHierarchy.root()).isEqualTo(4L);

        assertThat(clusterHierarchy.left(4)).isEqualTo(0);
        assertThat(clusterHierarchy.right(4)).isEqualTo(3);
        assertThat(clusterHierarchy.lambda(4)).isEqualTo(5.);
        assertThat(clusterHierarchy.size(4)).isEqualTo(3);

        assertThat(clusterHierarchy.left(3)).isEqualTo(1);
        assertThat(clusterHierarchy.right(3)).isEqualTo(2);
        assertThat(clusterHierarchy.lambda(3)).isEqualTo(3.);
        assertThat(clusterHierarchy.size(3)).isEqualTo(2);

        assertThat(clusterHierarchy.size(0)).isEqualTo(1);

    }

}
