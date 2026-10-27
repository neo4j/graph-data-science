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
package org.neo4j.gds.paths.yens;

import org.neo4j.gds.TranslatedInputNode;
import com.carrotsearch.hppc.BitSet;
import org.eclipse.collections.api.block.function.primitive.LongToBooleanFunction;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.nodes.IdMap;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.collections.ha.HugeObjectArray;
import org.neo4j.gds.collections.haa.ValueTransformers;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.concurrency.DefaultPool;
import org.neo4j.gds.core.concurrency.ParallelUtil;
import org.neo4j.gds.core.loading.construction.GraphFactory;
import org.neo4j.gds.core.loading.construction.RelationshipsBuilder;
import org.neo4j.gds.core.utils.paged.HugeSerialObjectMergeSort;
import org.neo4j.gds.core.utils.partition.PartitionUtils;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.paths.PathResult;
import org.neo4j.gds.paths.delta.DeltaStepping;
import org.neo4j.gds.paths.delta.DistanceAndPredecessors;
import org.neo4j.gds.paths.dijkstra.PathFindingResult;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.LongPredicate;
import java.util.function.LongToDoubleFunction;

public final class PeekPruning {
    private PeekPruning() {
    }

    public record NodePathCost(
        double value,
        long nodeId
    ) {
    }

    public record FoundPathCosts(
        long count,
        HugeObjectArray<NodePathCost> paths
    ) {
    }

    public record PathsAndReachability(
        BitSet reachable,
        DistanceAndPredecessors forward,
        DistanceAndPredecessors backward
    ) {
    }

    public static FoundPathCosts sortedCombinedPathCosts(
        long nodeCount,
        long reachableCount,
        LongToBooleanFunction reachable,
        LongToDoubleFunction forwardCost,
        LongToDoubleFunction backwardCost
    ) {
        var result = HugeObjectArray.newArray(NodePathCost.class, reachableCount);
        long next = 0;
        for (long n = 0; n < nodeCount; n++) {
            if (reachable.valueOf(n)) {
                double cost = forwardCost.applyAsDouble(n) + backwardCost.applyAsDouble(n);
                result.set(next, new NodePathCost(cost, n));
                next++;
            }
        }
        sortPathCosts(result, reachableCount);
        return new FoundPathCosts(reachableCount, result);
    }

    private static void sortPathCosts(HugeObjectArray<NodePathCost> pathCosts, long size) {
        HugeSerialObjectMergeSort.sort(NodePathCost.class, pathCosts, size, NodePathCost::value);
    }

    public static PathsAndReachability pathsAndReachability(
        Graph graph,
        long sourceNode,
        long targetNode,
        BiFunction<Graph, Long, DistanceAndPredecessors> deltaStep
    ) {
        long nodeCount = graph.nodeCount();
        Graph reverseGraph = graph.characteristics().isUndirected() ? graph : new YensReversedGraph(graph);
        var forwardPaths = deltaStep.apply(graph, sourceNode);
        var backwardPaths = deltaStep.apply(reverseGraph, targetNode);
        var reachable = new BitSet(nodeCount);
        reachable.set(0, nodeCount);
        clearUnreachable(nodeCount, reachable, forwardPaths::predecessor);
        clearUnreachable(nodeCount, reachable, backwardPaths::predecessor);
        return new PathsAndReachability(reachable, forwardPaths, backwardPaths);
    }

    private static void clearUnreachable(
        long nodeCount,
        BitSet reachable,
        ValueTransformers.LongToLongFunction predecessors
    ) {
        for (long n = 0; n < nodeCount; n++) {
            long predecessor = predecessors.apply(n);
            if (predecessor == DistanceAndPredecessors.NO_PREDECESSOR) {
                reachable.clear(n);
            }
        }
    }

    public static BitSet nodeFilter(
        ProgressTracker progressTracker,
        long nodeCount,
        FoundPathCosts found,
        double cutoff
    ) {
        BitSet nodeIncluded = new BitSet(nodeCount);
        for (long n = 0; n < found.count; n++) {
            progressTracker.onProgress();
            var cd = found.paths.get(n);
            if (cd.value <= cutoff) {
                nodeIncluded.set(cd.nodeId);
            }
        }
        return nodeIncluded;
    }

    private static void forEachNodeInPath(
        Consumer<Long> func,
        ValueTransformers.LongToLongFunction predecessor,
        long source,
        long target
    ) {
        long node = target;
        while (node != source) {
            func.accept(node);
            node = predecessor.apply(node);
        }
        func.accept(node);
    }

    public static double validPathCostCutoff(
        int k,
        long nodeCount,
        long source,
        long target,
        FoundPathCosts found,
        ValueTransformers.LongToLongFunction forwardPredecessor,
        ValueTransformers.LongToLongFunction backwardPredecessor
    ) {
        BitSet partOfValidPath = new BitSet(nodeCount);
        BitSet visited = new BitSet(nodeCount);
        AtomicBoolean falsePath = new AtomicBoolean(false);
        Consumer<Long> visitNodes = (id) -> {
            if (visited.get(id)) {
                falsePath.set(true);
            }
            visited.set(id);
        };

        double result = 0.0;
        long added = 0;
        long j = 0;
        while (added < k && j < found.count) {
            var nodePathCost = found.paths.get(j);
            var node = nodePathCost.nodeId;
            if (!partOfValidPath.get(node) && node != target) {
                visited.clear();
                falsePath.set(false);
                forEachNodeInPath(visitNodes, forwardPredecessor, source, node);
                // we've already visited the first node, so skip it
                // backward predecessor only valid when node != target
                forEachNodeInPath(visitNodes, backwardPredecessor, target, backwardPredecessor.apply(node));
                if (!falsePath.get()) {
                    result = nodePathCost.value;
                    added++;
                    forEachNodeInPath(partOfValidPath::set, forwardPredecessor, source, node);
                    forEachNodeInPath(partOfValidPath::set, backwardPredecessor, target, node);
                }
            }
            j++;
        }
        return result;
    }

    public record PrunedGraph(Graph graph, IdMap idMap) {}

    public static PrunedGraph createPrunedGraph(
        Graph graph,
        long sourceNode,
        double cutoff,
        LongToDoubleFunction sourceCost,
        LongToDoubleFunction targetCost,
        LongPredicate nodeIncluded,
        Concurrency concurrency,
        ProgressTracker progressTracker,
        TerminationFlag terminationFlag
    ) {
        var nodesBuilder = GraphFactory.initNodesBuilder()
            .maxOriginalId(graph.nodeCount())
            .concurrency(concurrency)
            .build();

        ParallelUtil.parallelForEachNode(
            graph.nodeCount(),
            concurrency,
            terminationFlag,
            nodeId -> {
                if (nodeIncluded.test(nodeId)) {
                    nodesBuilder.addNode(nodeId);
                }
            }
        );

        IdMap idMap = nodesBuilder.build().idMap();
        RelationshipsBuilder relationshipsBuilder = GraphFactory.initRelationshipsBuilder()
            .nodes(idMap)
            .relationshipType(RelationshipType.of("_IGNORED_"))
            .propertyConfigs(List.of(new GraphFactory.PropertyConfig("property")))
            .build();

        var relationshipCreators = PartitionUtils.degreePartition(
            graph,
            concurrency,
            partition -> new RelationshipPruningTask(
                graph.concurrentCopy(),
                sourceNode,
                sourceCost,
                targetCost,
                nodeIncluded,
                cutoff,
                partition,
                relationshipsBuilder,
                progressTracker
            ),
            Optional.empty()
        );

        ParallelUtil.run(relationshipCreators, DefaultPool.INSTANCE);

        return new PrunedGraph(GraphFactory.create(idMap, relationshipsBuilder.build()), idMap);
    }

    public static PathFindingResult mapToOriginalGraph(NodeTranslator prunedNodeTranslator, PathFindingResult paths) {
        return new PathFindingResult(
            paths.mapPaths(
                path -> new PathResult(
                    path.index(),
                    prunedNodeTranslator.toOriginalNodeId(path.sourceNode()),
                    prunedNodeTranslator.toOriginalNodeId(path.targetNode()),
                    Arrays.stream(path.nodeIds()).map(prunedNodeTranslator::toOriginalNodeId).toArray(),
                    new long[0],
                    path.costs()
                )
            )
        );
    }

    public static BiFunction<Graph, Long, DistanceAndPredecessors> deltaStep(
        Concurrency concurrency,
        ExecutorService executorService,
        ProgressTracker progressTracker,
        TerminationFlag terminationFlag
    ) {
        double delta = 2.0;
        return (graph, sourceNode) -> new DeltaStepping(
            graph,
            new TranslatedInputNode(sourceNode),
            delta,
            concurrency,
            executorService,
            progressTracker,
            terminationFlag
        ).compute().tentativeDistances();
    }
}
