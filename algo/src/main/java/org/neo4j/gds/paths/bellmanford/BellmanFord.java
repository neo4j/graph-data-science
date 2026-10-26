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

import org.neo4j.gds.TranslatedInputNode;
import com.carrotsearch.hppc.DoubleArrayDeque;
import com.carrotsearch.hppc.LongArrayDeque;
import org.apache.commons.lang3.mutable.MutableDouble;
import org.apache.commons.lang3.mutable.MutableLong;
import org.neo4j.gds.Algorithm;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.properties.relationships.RelationshipIterator;
import org.neo4j.gds.collections.ha.HugeLongArray;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.concurrency.ParallelUtil;
import org.neo4j.gds.core.concurrency.RunWithConcurrency;
import org.neo4j.gds.core.utils.paged.HugeAtomicBitSet;
import org.neo4j.gds.core.utils.partition.PartitionUtils;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.paths.PathResult;
import org.neo4j.gds.paths.PathResultBuilder;
import org.neo4j.gds.paths.dijkstra.PathFindingResult;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.ArrayList;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static org.neo4j.gds.paths.delta.DistanceAndPredecessors.NO_PREDECESSOR;

public class BellmanFord implements Algorithm<BellmanFordResult> {
    private final ProgressTracker progressTracker;
    private final TerminationFlag terminationFlag;
    private final long sourceNode;
    private final Graph graph;
    private final boolean trackNegativeCycles;
    private final boolean trackPaths;
    private final Concurrency concurrency;
    private final ExecutorService executorService;

    public BellmanFord(
        Graph graph,
        ProgressTracker progressTracker,
        TranslatedInputNode sourceNode,
        boolean trackNegativeCycles,
        boolean trackPaths,
        Concurrency concurrency,
        ExecutorService executorService,
        TerminationFlag terminationFlag
    ) {
        this.progressTracker = progressTracker;
        this.terminationFlag = terminationFlag;
        this.graph = graph;
        this.sourceNode = sourceNode.node();
        this.trackNegativeCycles = trackNegativeCycles;
        this.trackPaths = trackPaths;
        this.concurrency = concurrency;
        this.executorService = executorService;
    }

    BellmanFord(
        Graph graph,
        ProgressTracker progressTracker,
        BellmanFordParameters parameters,
        ExecutorService executorService,
        TerminationFlag terminationFlag
    ) {
        this(
            graph,
            progressTracker,
            parameters.sourceNode(),
            parameters.trackNegativeCycles(),
            parameters.trackPaths(),
            parameters.concurrency(),
            executorService,
            terminationFlag
        );
    }

    @Override
    public BellmanFordResult compute() {
        progressTracker.beginSubTask();
        var frontier = HugeLongArray.newArray(graph.nodeCount());
        var frontierIndex = new AtomicLong();
        var frontierSize = new AtomicLong();

        var validBitset = HugeAtomicBitSet.create(graph.nodeCount());
        var distances = DistanceTracker.create(
            graph.nodeCount(),
            concurrency
        );
        var negativeCycles = NegativeCycles.create(graph.nodeCount(), trackNegativeCycles);
        var tasks = new ArrayList<BellmanFordTask>();

        for (int i = 0; i < concurrency.value(); ++i) {
            tasks.add(
                new BellmanFordTask(
                    graph.concurrentCopy(),
                    distances,
                    frontier,
                    frontierIndex,
                    frontierSize,
                    validBitset,
                    negativeCycles
                )
            );
        }

        frontier.set(0, sourceNode);
        frontierSize.incrementAndGet();
        distances.set(sourceNode, -1, 0, 1);
        validBitset.set(sourceNode);

        while (frontierSize.get() > 0) {
            progressTracker.beginSubTask();
            frontierIndex.set(0); // exhaust global queue
            RunWithConcurrency.builder()
                .tasks(tasks)
                .concurrency(concurrency)
                .executor(executorService)
                .terminationFlag(terminationFlag)
                .run();

            progressTracker.endSubTask();
            progressTracker.beginSubTask();
            frontierSize.set(0); // fill global queue again
            RunWithConcurrency.builder()
                .tasks(tasks)
                .concurrency(concurrency)
                .executor(executorService)
                .terminationFlag(terminationFlag)
                .run();
            progressTracker.endSubTask();
        }
        progressTracker.endSubTask();
        boolean containsNegativeCycle = negativeCycles.containsNegativeCycles();
        return produceResult(
            containsNegativeCycle,
            negativeCycles.negativeCycles(),
            negativeCycles.numberOfNegativeCycles(),
            distances
        );
    }

    private BellmanFordResult produceResult(
        boolean containsNegativeCycle,
        HugeLongArray negativeCyclesVertices,
        long numberOfNegativeCycles,
        DistanceTracker distanceTracker
    ) {
        Stream<PathResult> paths = (containsNegativeCycle || !trackPaths)
            ? Stream.empty()
            : pathResults(
                distanceTracker,
                sourceNode,
                concurrency
            );

        Stream<PathResult> negativeCycles = Stream.empty();
        if (trackNegativeCycles) {
            negativeCycles = negativeCyclesResults(
                graph,
                distanceTracker,
                numberOfNegativeCycles,
                negativeCyclesVertices,
                graph.nodeCount(),
                concurrency
            );
        }

        return new BellmanFordResult(
            new PathFindingResult(paths),
            new PathFindingResult(negativeCycles),
            containsNegativeCycle
        );
    }

    private static Stream<PathResult> negativeCyclesResults(
        Graph graph,
        DistanceTracker tentativeDistances,
        long numberOfNegativeCycles,
        HugeLongArray negativeCycleVertices,
        long nodeCount,
        Concurrency concurrency
    ) {

        AtomicLong cycleIndex = new AtomicLong();

        var partitions = PartitionUtils.rangePartition(
            concurrency,
            numberOfNegativeCycles,
            partition -> partition,
            Optional.of(1 + (int) numberOfNegativeCycles / concurrency.value())
        );

        HugeAtomicBitSet alreadyEmitted = HugeAtomicBitSet.create(graph.nodeCount());
        return ParallelUtil.parallelStream(
            partitions.stream(),
            concurrency,
            parallelStream -> parallelStream.flatMap(partition -> {

                var localGraph = graph.concurrentCopy();
                return LongStream
                    .range(partition.startNode(), partition.startNode() + partition.nodeCount())
                    .mapToObj(
                        indexId -> negativeCycleResult(
                            cycleIndex,
                            negativeCycleVertices.get(indexId),
                            tentativeDistances,
                            localGraph,
                            nodeCount,
                            alreadyEmitted
                        )
                    )
                    .filter(cycle -> cycle != PathResult.EMPTY);
            })
        );
    }

    private static Stream<PathResult> pathResults(
        DistanceTracker tentativeDistances,
        long sourceNode,
        Concurrency concurrency
    ) {

        var pathIndex = new AtomicLong(0L);

        var partitions = PartitionUtils.rangePartition(
            concurrency,
            tentativeDistances.size(),
            partition -> partition,
            Optional.empty()
        );

        return ParallelUtil.parallelStream(
            partitions.stream(),
            concurrency,
            parallelStream -> parallelStream.flatMap(partition -> {
                var localPathIndex = new MutableLong(pathIndex.getAndAdd(partition.nodeCount()));
                var pathResultBuilder = PathResultBuilder.builder();
                pathResultBuilder.sourceNode(sourceNode);

                return LongStream
                    .range(partition.startNode(), partition.startNode() + partition.nodeCount())
                    .filter(target -> tentativeDistances.predecessor(target) != NO_PREDECESSOR)
                    .mapToObj(
                        targetNode -> pathResult(
                            pathResultBuilder,
                            localPathIndex.getAndIncrement(),
                            sourceNode,
                            targetNode,
                            tentativeDistances
                        )
                    );
            })
        );
    }

    private static final long[] EMPTY_ARRAY = new long[0];

    private static PathResult pathResult(
        PathResultBuilder pathResultBuilder,
        long pathIndex,
        long sourceNode,
        long targetNode,
        DistanceTracker tentativeDistances
    ) {
        // TODO: use LongArrayList and then ArrayUtils.reverse
        var pathNodeIds = new LongArrayDeque();
        var costs = new DoubleArrayDeque();

        // We backtrack until we reach the source node.
        var lastNode = targetNode;

        while (true) {
            pathNodeIds.addFirst(lastNode);
            costs.addFirst(tentativeDistances.distance(lastNode));

            // Break if we reach the end by hitting the source node.
            if (lastNode == sourceNode) {
                break;
            }

            lastNode = tentativeDistances.predecessor(lastNode);
        }

        return pathResultBuilder
            .index(pathIndex)
            .targetNode(targetNode)
            .nodeIds(pathNodeIds.toArray())
            .relationshipIds(EMPTY_ARRAY)
            .costs(costs.toArray())
            .build();
    }

    private static PathResult negativeCycleResult(
        AtomicLong cycleIndex,
        long startNode,
        DistanceTracker tentativeDistances,
        RelationshipIterator localGraph,
        long nodeCount,
        HugeAtomicBitSet alreadyEmitted
    ) {
        var pathNodeIds = new LongArrayDeque();
        pathNodeIds.addFirst(startNode);
        long currentNode = tentativeDistances.predecessor(startNode);
        long length = 0;
        boolean shouldAdd = true;
        while (currentNode != startNode) {
            pathNodeIds.addFirst(currentNode);
            long predecessor = tentativeDistances.predecessor(currentNode);
            //this is an edge-case where start node is in a negative cycle originally, but gets updated by
            //a non-cycle edge(that leads back to  sourceNode), and all its cycle neighbors have been moved to
            //other cyclesp
            if (predecessor == -1) {
                return PathResult.EMPTY;
            }
            length++;
            currentNode = predecessor;

            if (length == nodeCount + 1) {
                shouldAdd = false;
                break;
            }
        }
        if (!shouldAdd) {
            return PathResult.EMPTY;
        }
        return createNegativeCycleResult(
            localGraph,
            startNode,
            pathNodeIds,
            tentativeDistances,
            cycleIndex,
            alreadyEmitted
        );
    }

    private static PathResult createNegativeCycleResult(
        RelationshipIterator localGraph,
        long startNodeId,
        LongArrayDeque pathNodeIds,
        DistanceTracker tentativeDistances,
        AtomicLong cycleIndex,
        HugeAtomicBitSet alreadyEmitted
    ) {
        pathNodeIds.addFirst(startNodeId);
        var pathArray = pathNodeIds.toArray();
        var min = startNodeId;
        //some cycles might be located from different starting nodes with nodes in different order
        //note that since the `previous` relationship defines an 1-out graph, any node is contained in max one cycle
        //hence, we can use the minimum element to identify if the path has been output before
        for (long pathElement : pathArray) {
            if (min > pathElement) {
                min = pathElement;
            }
        }
        if (alreadyEmitted.getAndSet(min)) {
            return PathResult.EMPTY;
        }
        var pathLength = pathArray.length;
        var costs = new double[pathLength];

        var endNodeId = pathArray[1];
        costs[1] = findMinimumCostBetweenNodes(localGraph, startNodeId, endNodeId);

        for (int j = 2; j < pathLength; ++j) {
            long node = pathArray[j];
            long previous = pathArray[j - 1];
            double currentDist = tentativeDistances.distance(node) - tentativeDistances.distance(previous);
            //it can be the case that `previous` is included in multiple cycles, and updated to reach the same length
            //as `node` which is not updated afterwards. In such cases, let us find the explicit min-edge.
            if (tentativeDistances.length(node) <= tentativeDistances.length(previous)) {
                currentDist = findMinimumCostBetweenNodes(localGraph, previous, node);
            }
            costs[j] = costs[j - 1] + currentDist;
        }

        return new PathResult(
            cycleIndex.getAndIncrement(),
            startNodeId,
            startNodeId,
            pathArray,
            EMPTY_ARRAY,
            costs
        );
    }

    private static double findMinimumCostBetweenNodes(
        RelationshipIterator localGraph,
        long startNode,
        long endNodeId
    ) {
        var minimumCost = new MutableDouble(Double.MAX_VALUE);
        localGraph.forEachRelationship(
            startNode,
            1.0,
            (sourceNodeId, targetNodeId, cost) -> {
                if (targetNodeId == endNodeId && minimumCost.doubleValue() > cost) {
                    minimumCost.setValue(cost);
                }
                return true;
            }
        );
        return minimumCost.doubleValue();
    }
}
