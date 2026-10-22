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
package org.neo4j.gds.graphsampling.samplers.rw;

import com.carrotsearch.hppc.LongHashSet;
import com.carrotsearch.hppc.LongSet;
import org.apache.commons.lang3.mutable.MutableDouble;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.collections.haa.HugeAtomicDoubleArray;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.graphsampling.samplers.SeenNodes;
import org.neo4j.gds.graphsampling.samplers.rw.rwr.RandomWalkWithRestarts;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.Optional;
import java.util.SplittableRandom;

public class Walker implements Runnable {

    private final SeenNodes seenNodes;
    private final Optional<HugeAtomicDoubleArray> totalWeights;
    private final double qualityThreshold;
    private final WalkQualities walkQualities;
    protected final SplittableRandom rng;
    protected final Graph inputGraph;
    private final NodeTranslator nodeTranslator;
    private final double restartProbability;
    protected final ProgressTracker progressTracker;
    private final TerminationFlag terminationFlag;

    private final LongSet startNodesUsed;

    private final NextNodeStrategy nextNodeStrategy;

    public Walker(
        SeenNodes seenNodes,
        Optional<HugeAtomicDoubleArray> totalWeights,
        double qualityThreshold,
        WalkQualities walkQualities,
        SplittableRandom rng,
        Graph inputGraph,
        NodeTranslator nodeTranslator,
        double restartProbability,
        ProgressTracker progressTracker,
        TerminationFlag terminationFlag,
        NextNodeStrategy nextNodeStrategy
    ) {
        this.seenNodes = seenNodes;
        this.totalWeights = totalWeights;
        this.qualityThreshold = qualityThreshold;
        this.walkQualities = walkQualities;
        this.rng = rng;
        this.inputGraph = inputGraph;
        this.nodeTranslator = nodeTranslator;
        this.restartProbability = restartProbability;
        this.progressTracker = progressTracker;
        this.terminationFlag = terminationFlag;
        this.startNodesUsed = new LongHashSet();
        this.nextNodeStrategy = nextNodeStrategy;
    }

    @Override
    public void run() {
        int currentStartNodePosition = rng.nextInt(walkQualities.size());
        long currentNode = walkQualities.nodeId(currentStartNodePosition);
        startNodesUsed.add(nodeTranslator.toOriginalNodeId(currentNode));
        int addedNodes = 0;
        int nodesConsidered = 1;
        int walksLeft = (int) Math.round(walkQualities.nodeQuality(currentStartNodePosition) * RandomWalkWithRestarts.MAX_WALKS_PER_START);

        while (!seenNodes.hasSeenEnough() && terminationFlag.running()) {
            if (seenNodes.addNode(currentNode)) {
                addedNodes++;
            }

            // walk a step
            double degree = computeDegree(currentNode);
            if (degree == 0.0 || rng.nextDouble() < restartProbability) {
                progressTracker.onSteps(addedNodes);

                double walkQuality = ((double) addedNodes) / nodesConsidered;
                walkQualities.updateNodeQuality(currentStartNodePosition, walkQuality);
                addedNodes = 0;
                nodesConsidered = 1;

                if (walksLeft-- > 0 && walkQualities.nodeQuality(currentStartNodePosition) > qualityThreshold) {
                    currentNode = walkQualities.nodeId(currentStartNodePosition);
                    continue;
                }

                if (walkQualities.nodeQuality(currentStartNodePosition) < 1.0 / RandomWalkWithRestarts.MAX_WALKS_PER_START) {
                    walkQualities.removeNode(currentStartNodePosition);
                }

                if (walkQualities.expectedQuality() < qualityThreshold) {
                    long newNode;
                    do {
                        newNode = rng.nextLong(inputGraph.nodeCount());
                    } while (!walkQualities.addNode(newNode));
                }

                currentStartNodePosition = rng.nextInt(walkQualities.size());
                currentNode = walkQualities.nodeId(currentStartNodePosition);
                startNodesUsed.add(nodeTranslator.toOriginalNodeId(currentNode));
                walksLeft = (int) Math.round(walkQualities.nodeQuality(currentStartNodePosition) * RandomWalkWithRestarts.MAX_WALKS_PER_START);
            } else {
                currentNode = nextNodeStrategy.getNextNode(currentNode);
                nodesConsidered++;
            }
        }
        terminationFlag.assertRunning();
    }

    private double computeDegree(long currentNode) {
        if (totalWeights.isEmpty()) {
            return inputGraph.degree(currentNode);
        }

        var presentTotalWeights = totalWeights.get();
        if (presentTotalWeights.get(currentNode) == RandomWalkCompanion.TOTAL_WEIGHT_MISSING) {
            var degree = new MutableDouble(0.0);
            inputGraph.forEachRelationship(currentNode, 0.0, (src, trg, weight) -> {
                degree.add(weight);
                return true;
            });
            presentTotalWeights.set(currentNode, degree.doubleValue());
        }

        return presentTotalWeights.get(currentNode);
    }


    public LongSet startNodesUsed() {
        return startNodesUsed;
    }
}
