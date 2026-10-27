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
package org.neo4j.gds.spanningtree;

import org.neo4j.gds.TranslatedInputNode;
import com.carrotsearch.hppc.BitSet;
import org.neo4j.gds.Algorithm;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.collections.ha.HugeLongArray;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.core.utils.queue.HugeLongPriorityQueue;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.function.DoubleUnaryOperator;

/**
 * Sequential Single-Source minimum weight spanning tree algorithm (PRIM).
 * <p>
 * The algorithm computes the MST by traversing all nodes from a given
 * startNodeId. It aggregates all transitions into a MinPriorityQueue
 * and visits each (unvisited) connected node by following only the
 * cheapest transition and adding it to a specialized form of undirected tree.
 * <p>
 * The algorithm also computes the minimum, maximum and sum of all
 * weights in the MST.
 */
public class Prim implements Algorithm<SpanningTree> {
    private static final int EMPTY = -1;
    private final ProgressTracker progressTracker;

    private final TerminationFlag terminationFlag;
    private final Graph graph;
    private final DoubleUnaryOperator minMax;
    private final long startNodeId;

    private SpanningTree spanningTree;

    public Prim(
        Graph graph,
        DoubleUnaryOperator minMax,
        TranslatedInputNode startNodeId,
        ProgressTracker progressTracker,
        TerminationFlag terminationFlag
    ) {
        this.progressTracker = progressTracker;
        this.terminationFlag = terminationFlag;
        this.graph = graph;
        this.minMax = minMax;
        this.startNodeId = startNodeId.node();
    }

    @Override
    public SpanningTree compute() {
        progressTracker.beginSubTask(/*SpanningTree*/);
        HugeLongArray parent = HugeLongArray.newArray(graph.nodeCount());
        HugeLongPriorityQueue queue = HugeLongPriorityQueue.min(graph.nodeCount());
        BitSet visited = new BitSet(graph.nodeCount());
        parent.fill(EMPTY);
        double totalWeight = 0;
        queue.add(startNodeId, 0.0);
        long effectiveNodeCount = 0;
        while (!queue.isEmpty() && terminationFlag.running()) {
            long node = queue.top();
            double cost = queue.cost(node);
            totalWeight += cost;
            queue.pop();

            if (visited.get(node)) {
                continue;
            }
            effectiveNodeCount++;
            visited.set(node);
            graph.forEachRelationship(node, 1.0D, (s, t, w) -> {
                if (visited.get(t)) {
                    return true;
                }
                // invert weight to calculate maximum
                double weight = minMax.applyAsDouble(w);
                if (!queue.containsElement(t)) {
                    queue.add(t, weight);
                    parent.set(t, s);

                } else if (Double.compare(weight, queue.cost(t)) < 0) {
                    queue.set(t, weight);
                    parent.set(t, s);
                }

                return true;
            });
            progressTracker.onProgress(graph.degree(node));
        }
        this.spanningTree = new SpanningTree(
            startNodeId,
            graph.nodeCount(),
            effectiveNodeCount,
            parent,
            nodeId -> minMax.applyAsDouble(queue.cost(nodeId)),
            minMax.applyAsDouble(totalWeight)
        );
        progressTracker.endSubTask(/*SpanningTree*/);
        return this.spanningTree;
    }

    public SpanningTree getSpanningTree() {
        return spanningTree;
    }


}
