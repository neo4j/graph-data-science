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
package org.neo4j.gds.maxflow;

import com.carrotsearch.hppc.BitSet;
import org.junit.jupiter.api.Test;
import org.neo4j.gds.TestGraph;
import org.neo4j.gds.collections.ha.HugeDoubleArray;
import org.neo4j.gds.collections.ha.HugeLongArray;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.utils.paged.HugeLongArrayQueue;
import org.neo4j.gds.extension.GdlExtension;
import org.neo4j.gds.extension.GdlGraph;
import org.neo4j.gds.extension.Inject;
import org.neo4j.gds.extension.MappedIdFunction;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.HashSet;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

@GdlExtension
class SequentialDischargingTest {

    @GdlGraph
    private static final String GRAPH =
        """
            CREATE
                (a:Node {id: 0}),
                (b:Node {id: 1}),
                (c:Node {id: 2}),
                (d:Node {id: 3}),
                (e:Node {id: 4}),
                (c)-[:R {w: 2.0}]-> (a),
                (c)-[:R {w: 20.0}]->(b),
                (c)-[:R {w: 10.0}]->(d)
            """;

    @Inject
    private TestGraph graph;

    @Inject
    private MappedIdFunction mappedIdFunction;

    @Test
    void dischargeShouldRaiseLabelsToFulfillDemand() {
        var targetNode = mappedIdFunction.of("d");
        var source = new NodeWithValue(mappedIdFunction.of("e"), 100);
        var  target  = new NodeWithValue(targetNode,100);

        var flowGraph = new FlowGraphBuilder(
            graph,
            new NodeWithValue[]{source},
            new NodeWithValue[]{target},
            TerminationFlag.RUNNING_TRUE,
            new Concurrency(1)
        ).build();

        var excess = HugeDoubleArray.newArray(flowGraph.nodeCount());
        var label = HugeLongArray.newArray(flowGraph.nodeCount());
        var workingQueue = HugeLongArrayQueue.newQueue(flowGraph.nodeCount());
        var inWorkingQueue = new BitSet(flowGraph.nodeCount());
        var seqDischarging = new SequentialDischarging(
            flowGraph,
            excess,
            label,
            workingQueue,
            inWorkingQueue,
            null,
            new GapDetector.Noop(),
            1000,
            0,
            0,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        );


        //init excess
        excess.set(mappedIdFunction.of("c"), 10D);

        //init labels
        label.set(mappedIdFunction.of("c"), 1);
        label.set(mappedIdFunction.of("a"), 2); //should be raised above a, but not above b
        label.set(mappedIdFunction.of("b"), flowGraph.nodeCount());
        label.set(mappedIdFunction.of("d"), 3); //should be raised above d


        seqDischarging.discharge(mappedIdFunction.of("c"));
        flowGraph.forEachRelationship(
            mappedIdFunction.of("c"), (s, t, relIdx, residualCapacity, isReverse) -> {
                if (t == mappedIdFunction.of("a")) {
                assertThat(flowGraph.flow(relIdx)).isEqualTo(2D);
                } else if (t == mappedIdFunction.of("b")) {
                assertThat(flowGraph.flow(relIdx)).isEqualTo(0D);
                } else if (t == mappedIdFunction.of("d")) {
                assertThat(flowGraph.flow(relIdx)).isEqualTo(8D);
            }
            return true;
        });

        assertThat(label.get(mappedIdFunction.of("a"))).isEqualTo(2L);
        assertThat(label.get(mappedIdFunction.of("c"))).isEqualTo(4L);
        assertThat(label.get(mappedIdFunction.of("d"))).isEqualTo(3L);

        assertThat(excess.get(mappedIdFunction.of("a"))).isEqualTo(2D);
        assertThat(excess.get(mappedIdFunction.of("c"))).isEqualTo(0D);
        assertThat(excess.get(mappedIdFunction.of("d"))).isEqualTo(8D);

        assertThat(workingQueue.size()).isEqualTo(2L);
        Set<Long> set = new HashSet<>();
        set.add(workingQueue.remove());
        set.add(workingQueue.remove());
        assertThat(set).containsExactlyInAnyOrder(mappedIdFunction.of("d"), mappedIdFunction.of("a"));
    }

    @Test
    void dischargeShouldNotAlwaysNeedToRaiseLabels() {
        var targetNode = mappedIdFunction.of("d");
        var source = new NodeWithValue(mappedIdFunction.of("e"), 100);
        var  target  = new NodeWithValue(targetNode,100);

        var flowGraph = new FlowGraphBuilder(
            graph,
            new NodeWithValue[]{source},
            new NodeWithValue[]{target},
            TerminationFlag.RUNNING_TRUE,
            new Concurrency(1)
        ).build();

        var excess = HugeDoubleArray.newArray(flowGraph.nodeCount());
        var label = HugeLongArray.newArray(flowGraph.nodeCount());
        var workingQueue = HugeLongArrayQueue.newQueue(flowGraph.nodeCount());
        var inWorkingQueue = new BitSet(flowGraph.nodeCount());
        var seqDischarging = new SequentialDischarging(
            flowGraph,
            excess,
            label,
            workingQueue,
            inWorkingQueue,
            null,
            new GapDetector.Noop(),
            1000,
            0,
            0,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        );


        //init excess
        excess.set(mappedIdFunction.of("c"), 2D);

        //init labels
        label.set(mappedIdFunction.of("c"), 2);
        label.set(mappedIdFunction.of("a"), flowGraph.nodeCount());
        label.set(mappedIdFunction.of("b"), 3);
        label.set(mappedIdFunction.of("d"), 1); //should work here


        seqDischarging.discharge(mappedIdFunction.of("c"));
        flowGraph.forEachRelationship(
            mappedIdFunction.of("c"), (s, t, relIdx, residualCapacity, isReverse) -> {
                if (t == mappedIdFunction.of("d")) {
                assertThat(flowGraph.flow(relIdx)).isEqualTo(2D);
            }else{
                 assertThat(flowGraph.flow(relIdx)).isEqualTo(0D);

             }
            return true;
        });

        assertThat(label.get(mappedIdFunction.of("c"))).isEqualTo(2L);
        assertThat(label.get(mappedIdFunction.of("b"))).isEqualTo(3L);
        assertThat(label.get(mappedIdFunction.of("d"))).isEqualTo(1L);

        assertThat(excess.get(mappedIdFunction.of("c"))).isEqualTo(0D);
        assertThat(excess.get(mappedIdFunction.of("b"))).isEqualTo(0D);
        assertThat(excess.get(mappedIdFunction.of("d"))).isEqualTo(2D);

        assertThat(workingQueue.size()).isEqualTo(1L);
        assertThat(workingQueue.peek()).isEqualTo(mappedIdFunction.of("d"));
    }

}
