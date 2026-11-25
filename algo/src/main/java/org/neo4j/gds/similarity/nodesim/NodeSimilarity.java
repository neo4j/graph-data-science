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
package org.neo4j.gds.similarity.nodesim;

import com.carrotsearch.hppc.BitSet;
import org.neo4j.gds.Algorithm;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.properties.nodes.NodePropertyValues;
import org.neo4j.gds.api.properties.relationships.RelationshipConsumer;
import org.neo4j.gds.collections.ha.HugeLongArray;
import org.neo4j.gds.collections.ha.HugeObjectArray;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.concurrency.ParallelUtil;
import org.neo4j.gds.core.utils.SetBitsIterable;
import org.neo4j.gds.core.utils.paged.HugeLongLongMap;
import org.neo4j.gds.progress.logging.Constants;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.similarity.SimilarityResult;
import org.neo4j.gds.similarity.filtering.NodeFilter;
import org.neo4j.gds.similarity.nodesim.metrics.MetricSimilarityComputer;
import org.neo4j.gds.similarity.nodesim.metrics.MetricSimilarityComputerFactory;
import org.neo4j.gds.termination.TerminationFlag;
import org.neo4j.gds.wcc.WccParameters;
import org.neo4j.gds.wcc.WccStub;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.LongUnaryOperator;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

public class NodeSimilarity implements Algorithm<NodeSimilarityResult> {

    private final ProgressTracker progressTracker;
    private final TerminationFlag terminationFlag;
    private final Graph graph;
    private final NodeSimilarityParameters parameters;
    private final boolean sortVectors;
    private final boolean weighted;

    private final BitSet sourceNodes;
    private final BitSet targetNodes;
    private final NodeFilter sourceNodeFilter;
    private final NodeFilter targetNodeFilter;

    private final Concurrency concurrency;
    private final MetricSimilarityComputer similarityComputer;

    private HugeObjectArray<long[]> neighbors;
    private HugeObjectArray<double[]> weights;
    private LongUnaryOperator components;
    private Function<Long, LongStream> sourceNodesStream;
    private BiFunction<Long, Long, LongStream> targetNodesStream;


    public NodeSimilarity(
        Graph graph,
        NodeSimilarityParameters parameters,
        ProgressTracker progressTracker,
        NodeFilter sourceNodeFilter,
        NodeFilter targetNodeFilter,
        TerminationFlag terminationFlag
    ) {
        this.progressTracker = progressTracker;
        this.terminationFlag = terminationFlag;
        this.graph = graph;
        this.sortVectors = graph.schema().relationshipSchema().availableTypes().size() > 1;
        this.sourceNodeFilter = sourceNodeFilter;
        this.targetNodeFilter = targetNodeFilter;
        this.concurrency = parameters.concurrency();
        this.parameters = parameters;
        this.similarityComputer = MetricSimilarityComputerFactory.create(
            parameters.metricSpec(),
            parameters.similarityCutoff()
        );
        this.sourceNodes = new BitSet(graph.nodeCount());
        this.targetNodes = new BitSet(graph.nodeCount());
        this.weighted = this.parameters.hasRelationshipWeightProperty();
    }

    @Override
    public NodeSimilarityResult compute() {
        progressTracker.beginSubTask();

        prepare();

        if (parameters.computeToStream()) {
            var computeToStream = computeToStream();
            progressTracker.endSubTask();
            return computeToStream;
        } else {
            var computeToGraph = computeToGraph();
            progressTracker.endSubTask();
            return computeToGraph;
        }
    }

    private NodeSimilarityResult computeToStream() {
        // Create a filter for which nodes to compare and calculate the neighborhood for each node
        terminationFlag.assertRunning();

        // Compute similarities
        if (parameters.hasTopN() && !parameters.hasTopK()) {
            // Special case: compute topN without topK.
            // This can not happen when algo is called from proc.
            // Ignore parallelism, always run single threaded,
            // but run on primitives.
            var stream = computeTopN();
            return NodeSimilarityResult.create(stream,sourceNodes.cardinality());
        } else {
            var stream = concurrency.value() > 1
                ? computeParallel()
                : computeSimilarityResultStream();
            return NodeSimilarityResult.create(stream,sourceNodes.cardinality());

        }
    }

    NodeSimilarityResult computeToGraph() {

        if (parameters.hasTopK() && !parameters.hasTopN()) {
            terminationFlag.assertRunning();

            TopKMap topKMap = concurrency.value() > 1
                ? computeTopKMapParallel()
                : computeTopKMap();

            return NodeSimilarityResult.create(topKMap,sourceNodes.cardinality());
        }
        return computeToStream();

    }

    private void prepare() {
        progressTracker.beginSubTask();

        components = initComponents();

        if (parameters.runWCC()){
            prepareAsChildTask();
        }else{
            prepareAsLeaf();
        }

        progressTracker.endSubTask();
    }

    private  void prepareAsLeaf(){
        setUpNodesAndFilters();
    }

    private  void prepareAsChildTask(){
        progressTracker.beginSubTask();
        setUpNodesAndFilters();
        progressTracker.endSubTask();
    }

    private void setUpNodesAndFilters(){
        initNodeSpecificFields();
        sourceNodesStream = initSourceNodesStream();
        targetNodesStream = initTargetNodesStream();
    }

    private Stream<SimilarityResult> computeSimilarityResultStream() {
        if (parameters.hasTopK()) {
            var topKMap = computeTopKMap();
            return parameters.hasTopN() ? computeTopN(topKMap) : topKMap.stream();
        } else {
            return computeAll();
        }
    }

    private Stream<SimilarityResult> computeParallel() {
        if (parameters.hasTopK()) {
            var topKMap = computeTopKMapParallel();
            return parameters.hasTopN() ? computeTopN(topKMap) : topKMap.stream();
        } else {
            return computeAllParallel();
        }
    }

    private LongUnaryOperator initComponents() {
        if (!parameters.useComponents()) {
            // considering everything as within the same component
            return n -> 0;
        }

        if (parameters.componentProperty() != null) {
            // extract component info from property
            NodePropertyValues nodeProperties = graph.nodeProperties(parameters.componentProperty());
            return initComponentIdMapping(graph, nodeProperties::longValue);
        }
        var wccStub = new WccStub(terminationFlag);
        // run WCC to determine components
        var wccParameters = new WccParameters(0D, concurrency);
        var disjointSets = wccStub.wcc(graph, wccParameters, progressTracker);
        return disjointSets::setIdOf;
    }

    private void initNodeSpecificFields() {
        neighbors = HugeObjectArray.newArray(long[].class, graph.nodeCount());
        if (weighted) {
            weights = HugeObjectArray.newArray(double[].class, graph.nodeCount());
        }

        DegreeComputer degreeComputer = new DegreeComputer();
        VectorComputer vectorComputer = VectorComputer.of(graph, weighted);
        DegreeFilter degreeFilter = new DegreeFilter(parameters.degreeCutoff(), parameters.upperDegreeCutoff());
        neighbors.setAll(node -> {
            graph.forEachRelationship(node, degreeComputer);
            int degree = degreeComputer.degree;
            degreeComputer.reset();
            vectorComputer.reset(degree);

            progressTracker.onProgress(graph.degree(node));
            if (degreeFilter.apply(degree)) {
                if (sourceNodeFilter.test(node)) {
                    sourceNodes.set(node);
                }
                if (targetNodeFilter.test(node)) {
                    targetNodes.set(node);
                }

                // TODO: we don't need to do the rest of the prepare for a node that isn't going to be used in the computation
                vectorComputer.forEachRelationship(node);

                if (sortVectors) {
                    vectorComputer.sortTargetIds();
                }
                if (weighted) {
                    weights.set(node, vectorComputer.getWeights());
                }
                return vectorComputer.targetIds.buffer;
            }
            return null;
        });
    }

    private Stream<SimilarityResult> computeAll() {
        progressTracker.beginSubTask(calculateWorkload());

        var similarityResultStream = loggableAndTerminableSourceNodeStream()
            .boxed()
            .flatMap(this::computeSimilaritiesForNode);
        progressTracker.endSubTask();
        return similarityResultStream;
    }

    private Stream<SimilarityResult> computeAllParallel() {
        return ParallelUtil.parallelStream(
            loggableAndTerminableSourceNodeStream(), concurrency, stream -> stream
                .boxed()
                .flatMap(this::computeSimilaritiesForNode)
        );
    }

    private TopKMap computeTopKMap() {
        progressTracker.beginSubTask(calculateWorkload());

        var comparator = parameters.normalizedK() > 0
            ? SimilarityResult.DESCENDING
            : SimilarityResult.ASCENDING;
        var topKMap = new TopKMap(neighbors.size(), sourceNodes, Math.abs(parameters.normalizedK()), comparator);
        double[] buffer = new double[2]; //this is used with concurrency 1 so its fine to define once
        loggableAndTerminableSourceNodeStream()
            .forEach(sourceNodeId -> {
                if (sourceNodeFilter.equals(NodeFilter.ALLOW_EVERYTHING) && targetNodes.equals(NodeFilter.ALLOW_EVERYTHING)) {
                    targetNodesStream.apply(components.applyAsLong(sourceNodeId), sourceNodeId + 1)
                        .forEach(targetNodeId -> computePairSimilarityFor(
                            sourceNodeId,
                            targetNodeId,
                            buffer,
                            (source, target, similarity) -> {
                                if (!Double.isNaN(similarity[0])) { //put the nan-check inside
                                    topKMap.put(source, target, similarity[0]);
                                }
                                if (!Double.isNaN(similarity[1])) { //put the nan-check inside
                                    topKMap.put(target, source, similarity[1]);
                                }
                            }
                        ));
                } else {
                    targetNodesStream.apply(components.applyAsLong(sourceNodeId), 0L)
                        .filter(targetNodeId -> sourceNodeId != targetNodeId)
                        .forEach(targetNodeId -> computeSimilarityFor(sourceNodeId, targetNodeId, topKMap::put));
                }
            });
        progressTracker.endSubTask();
        return topKMap;
    }

    private TopKMap computeTopKMapParallel() {
        progressTracker.beginSubTask(calculateWorkload());

        var comparator = parameters.normalizedK() > 0
            ? SimilarityResult.DESCENDING
            : SimilarityResult.ASCENDING;
        var topKMap = new TopKMap(neighbors.size(), sourceNodes, Math.abs(parameters.normalizedK()), comparator);

        ParallelUtil.parallelStreamConsume(
            loggableAndTerminableSourceNodeStream(),
            concurrency,
            terminationFlag,
            stream -> stream
                .forEach(sourceNodeId ->
                    // We deliberately compute the full matrix (except the diagonal).
                    // The parallel workload is partitioned based on the outer stream.
                    // The TopKMap stores a priority queue for each node. Writing
                    // into these queues is not considered to be thread-safe.
                    // Hence, we need to ensure that down the stream, exactly one queue
                    // within the TopKMap processes all pairs for a single node.
                    targetNodesStream.apply(components.applyAsLong(sourceNodeId), 0L)
                        .filter(targetNodeId -> sourceNodeId != targetNodeId)
                        .forEach(targetNodeId -> computeSimilarityFor(sourceNodeId, targetNodeId, topKMap::put))
                )
        );

        progressTracker.endSubTask();
        return topKMap;
    }

    private Stream<SimilarityResult> computeTopN() {
        progressTracker.beginSubTask(calculateWorkload());
        /*
         *  this one:
         *  case-2: S filtered ==> add to  topN  for each (s,t) pair  where s in S, t in T
         *    if a,b belong to S,T both: we add both (a,b) and (b,a)
         *  case-1: S unfiltered ==> add top topN
         *          for each (s,t) where s in n, t in T and t > s
         *   if a,b belong both to T, we only add one of (a,b) or (b,a)
         *
         */
        var topNList = new TopNList(parameters.normalizedN());
        var buffer = new double[2]; //this is used with concurrency 1 so its fine to define once
        loggableAndTerminableSourceNodeStream()
            .forEach(sourceNodeId -> {
                if (sourceNodeFilter.equals(NodeFilter.ALLOW_EVERYTHING) && targetNodes.equals(NodeFilter.ALLOW_EVERYTHING)) {
                    targetNodesStream.apply(components.applyAsLong(sourceNodeId), sourceNodeId + 1)
                        .forEach(targetNodeId -> {
                            computePairSimilarityFor(sourceNodeId, targetNodeId, buffer,
                                (source, target, similarity) -> {
                                    if (!Double.isNaN(similarity[0])) { //put the nan-check inside
                                        topNList.add(source, target, similarity[0]);
                                    }
                                    if (!Double.isNaN(similarity[1])) { //put the nan-check inside
                                        topNList.add(target, source, similarity[1]);
                                    }
                                }
                            );
                        });
                } else {
                    targetNodesStream.apply(components.applyAsLong(sourceNodeId), 0L)
                        .filter(targetNodeId -> sourceNodeId != targetNodeId)
                        .forEach(targetNodeId -> computeSimilarityFor(sourceNodeId, targetNodeId, topNList::add));
                }
            });

        progressTracker.endSubTask();
        return topNList.stream();
    }

    private Stream<SimilarityResult> computeTopN(TopKMap topKMap) {
        var topNList = new TopNList(parameters.normalizedN());
        topKMap.forEach(topNList::add);
        return topNList.stream();
    }

    private Function<Long, LongStream> initSourceNodesStream() {
        return offset -> new SetBitsIterable(sourceNodes, offset).stream();
    }

    private BiFunction<Long, Long, LongStream> initTargetNodesStream() {
        if (!parameters.useComponents()) {
            return (componentId, offset) -> new SetBitsIterable(targetNodes, offset).stream();
        }

        var componentNodes = ComponentNodes.create(components, targetNodes::get, graph.nodeCount(), concurrency);
        return (componentId, offset) -> StreamSupport
            .longStream(componentNodes.spliterator(componentId, offset), false);
    }

    private LongStream loggableAndTerminableSourceNodeStream() {
        return checkProgress(sourceNodesStream.apply(0L));
    }

    private Stream<SimilarityResult> computeSimilaritiesForNode(long sourceNodeId) {
        return targetNodesStream.apply(components.applyAsLong(sourceNodeId), sourceNodeId + 1)
            .mapToObj(targetNodeId -> {
                var resultHolder = new SimilarityResult[]{null};
                computeSimilarityFor(
                    sourceNodeId,
                    targetNodeId,
                    (source, target, similarity) -> resultHolder[0] = new SimilarityResult(source, target, similarity)
                );
                return resultHolder[0];
            })
            .filter(Objects::nonNull);
    }

    private static LongUnaryOperator initComponentIdMapping(Graph graph, LongUnaryOperator originComponentIdMapper) {
        var componentIdMappings = new HugeLongLongMap();
        var mappedComponentId = new AtomicLong(0L);
        var mappedComponentIdPerNode = HugeLongArray.newArray(graph.nodeCount());
        graph.forEachNode(n -> {
            long originComponentIdForNode = originComponentIdMapper.applyAsLong(n);
            long mappedComponentIdForNode = componentIdMappings.getOrDefault(originComponentIdMapper.applyAsLong(n),
                mappedComponentId.getAndIncrement());

            if (!componentIdMappings.containsKey(originComponentIdForNode)) {
                componentIdMappings.put(originComponentIdForNode, mappedComponentIdForNode);
            }
            mappedComponentIdPerNode.set(n, mappedComponentIdForNode);
            return true;
        });

        return mappedComponentIdPerNode::get;
    }

    interface SimilarityConsumer {
        void accept(long sourceNodeId, long targetNodeId, double similarity);
    }

    //This guy is only used for topk update with `conc=1`
    interface SimilarityPairConsumer {
        void accept(long sourceNodeId, long targetNodeId, double[] similarity);
    }

    private void computePairSimilarityFor(long sourceNodeId, long targetNodeId, double[] buffer, SimilarityPairConsumer consumer) {
        double[] similarity;
        var sourceNodeNeighbors = neighbors.get(sourceNodeId);
        var targetNodeNeighbors = neighbors.get(targetNodeId);
        if (weighted) {
            similarity = computeWeightedPairSimilarity(
                sourceNodeNeighbors,
                targetNodeNeighbors,
                weights.get(sourceNodeId),
                weights.get(targetNodeId),
                buffer
            );
        } else {
            similarity = computePairSimilarity(sourceNodeNeighbors, targetNodeNeighbors,buffer);
        }

        consumer.accept(sourceNodeId, targetNodeId, similarity);

    }

    private void computeSimilarityFor(long sourceNodeId, long targetNodeId, SimilarityConsumer consumer) {
        double similarity;
        var sourceNodeNeighbors = neighbors.get(sourceNodeId);
        var targetNodeNeighbors = neighbors.get(targetNodeId);
        if (weighted) {
            similarity = computeWeightedSimilarity(
                sourceNodeNeighbors, targetNodeNeighbors, weights.get(sourceNodeId), weights.get(targetNodeId)
            );
        } else {
            similarity = computeSimilarity(sourceNodeNeighbors, targetNodeNeighbors);
        }
        if (!Double.isNaN(similarity)) {
            consumer.accept(sourceNodeId, targetNodeId, similarity);
        }
    }

    private double computeWeightedSimilarity(
        long[] sourceNodeNeighbors,
        long[] targetNodeNeighbors,
        double[] sourceNodeWeights,
        double[] targetNodeWeights
    ) {
        double similarity = similarityComputer.computeWeightedSimilarity(
            sourceNodeNeighbors,
            targetNodeNeighbors,
            sourceNodeWeights,
            targetNodeWeights
        );
        progressTracker.onProgress();
        return similarity;
    }

    private double computeSimilarity(long[] sourceNodeNeighbors, long[] targetNodeNeighbors) {
        double similarity = similarityComputer.computeSimilarity(sourceNodeNeighbors, targetNodeNeighbors);
        progressTracker.onProgress();
        return similarity;
    }

    private double[] computeWeightedPairSimilarity(
        long[] sourceNodeNeighbors,
        long[] targetNodeNeighbors,
        double[] sourceNodeWeights,
        double[] targetNodeWeights,
        double[] buffer
    ) {
        var similarity = similarityComputer.computeWeightedPairSimilarity(
            sourceNodeNeighbors,
            targetNodeNeighbors,
            sourceNodeWeights,
            targetNodeWeights,
            buffer
        );
        progressTracker.onProgress();
        return similarity;
    }

    private double[] computePairSimilarity(long[] sourceNodeNeighbors, long[] targetNodeNeighbors, double[] buffer) {
        var similarity = similarityComputer.computePairSimilarity(sourceNodeNeighbors, targetNodeNeighbors,buffer);
        progressTracker.onProgress();
        return similarity;
    }


    private LongStream checkProgress(LongStream stream) {
        return stream.peek(node -> {
            if ((node & Constants.MAXIMUM_LOG_INTERVAL) == 0) {
                terminationFlag.assertRunning();
            }
        });
    }

    private long calculateWorkload() {
        //for each source node, examine all their target nodes
        //if no filter then sourceNodes == targetNodes
        long workload = sourceNodes.cardinality() * targetNodes.cardinality();

        //when on concurrency of 1 on not-filtered similarity,  we only compare nodeId with greater indexed nodes
        // so work is halved. This does not hold for filtered similarity, since the targetNodes might be lesser indexed.
        boolean isNotFiltered = sourceNodeFilter.equals(NodeFilter.ALLOW_EVERYTHING) && targetNodeFilter.equals(
            NodeFilter.ALLOW_EVERYTHING);
        if (concurrency.value() == 1 && isNotFiltered) {
            workload = workload / 2;
        }
        return workload;
    }

    private static final class DegreeComputer implements RelationshipConsumer {

        long lastTarget = -1;
        int degree = 0;

        @Override
        public boolean accept(long source, long target) {
            if (source != target && lastTarget != target) {
                degree++;
            }
            lastTarget = target;
            return true;
        }

        void reset() {
            lastTarget = -1;
            degree = 0;
        }
    }
}
