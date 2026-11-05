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
package org.neo4j.gds.similarity.knn;

import com.carrotsearch.hppc.LongArrayList;
import org.jetbrains.annotations.TestOnly;
import org.neo4j.gds.Algorithm;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.collections.ha.HugeObjectArray;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.concurrency.DefaultPool;
import org.neo4j.gds.core.concurrency.ParallelUtil;
import org.neo4j.gds.core.concurrency.RunWithConcurrency;
import org.neo4j.gds.core.utils.partition.PartitionUtils;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.similarity.knn.metrics.SimilarityComputer;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.Optional;
import java.util.SplittableRandom;

public final class Knn implements Algorithm<KnnResult> {
    private final ProgressTracker progressTracker;
    private final TerminationFlag terminationFlag;
    private final Graph graph;
    private final Concurrency concurrency;
    private final int maxIterations;
    private final double similarityCutoff;
    private final int minBatchSize;
    private final NeighborFilterFactory neighborFilterFactory;
    private final KnnSampler.Factory samplerFactory;
    private final JoinNeighbors.Factory joinNeighborsFactory;
    private final GenerateRandomNeighbors.Factory generateRandomNeighborsFactory;
    private final SplitOldAndNewNeighbors.Factory splitOldAndNewNeighborsFactory;
    private final long updateThreshold;

    private Knn(
        Graph graph,
        ProgressTracker progressTracker,
        K k,
        Concurrency concurrency,
        int minBatchSize,
        int maxIterations,
        double similarityCutoff,
        double perturbationRate,
        int randomJoins,
        Optional<Long> randomSeed,
        KnnSampler.SamplerType initialSamplerType,
        SimilarityFunction similarityFunction,
        NeighborFilterFactory neighborFilterFactory,
        NeighbourConsumers neighborConsumers,
        TerminationFlag terminationFlag
    ) {
        this.progressTracker = progressTracker;
        this.terminationFlag = terminationFlag;
        this.graph = graph;
        this.concurrency = concurrency;
        this.maxIterations = maxIterations;
        this.similarityCutoff = similarityCutoff;
        this.minBatchSize = minBatchSize;
        this.neighborFilterFactory = neighborFilterFactory;

        this.updateThreshold = k.updateThreshold();

        var splittableRandom = randomSeed.map(SplittableRandom::new).orElseGet(SplittableRandom::new);
        this.samplerFactory = switch (initialSamplerType) {
            case UNIFORM -> new UniformKnnSampler.Factory(graph.nodeCount(), splittableRandom);
            case RANDOMWALK -> new RandomWalkKnnSampler.Factory(
                graph,
                randomSeed,
                k.value(),
                splittableRandom
            );
        };
        this.generateRandomNeighborsFactory = new GenerateRandomNeighbors.Factory(
            similarityFunction,
            neighborConsumers,
            k.value(),
            splittableRandom,
            progressTracker
        );
        this.splitOldAndNewNeighborsFactory = new SplitOldAndNewNeighbors.Factory(
            k.sampledValue(),
            splittableRandom,
            progressTracker
        );
        this.joinNeighborsFactory = new JoinNeighbors.Factory(
            similarityFunction,
            k.sampledValue(),
            perturbationRate,
            randomJoins,
            splittableRandom,
            progressTracker
        );
    }

    public static Knn create(Graph graph, NodeTranslator nodeTranslator, KnnParameters parameters) {
        return create(graph, nodeTranslator, parameters, ProgressTracker.NULL_TRACKER, TerminationFlag.RUNNING_TRUE);
    }

    public static Knn create(
        Graph graph,
        NodeTranslator nodeTranslator,
        KnnParameters parameters,
        ProgressTracker progressTracker,
        TerminationFlag terminationFlag
    ) {
        var similarityComputer = SimilarityComputer.ofProperties(graph, nodeTranslator, parameters.nodePropertySpecs());
        var similarityFunction = new SimilarityFunction(similarityComputer);

        var neighborFilterFactory = new KnnNeighborFilterFactory(graph.nodeCount());
        return create(graph, parameters, similarityFunction, neighborFilterFactory, Optional.empty(), progressTracker, terminationFlag);
    }

    @TestOnly
    public static Knn create(
        Graph graph,
        KnnParameters parameters,
        SimilarityFunction similarityFunction
    ) {
        var neighborFilterFactory = new KnnNeighborFilterFactory(graph.nodeCount());
        return create(graph, parameters, similarityFunction, neighborFilterFactory, ProgressTracker.NULL_TRACKER, TerminationFlag.RUNNING_TRUE);
    }

    public static Knn create(
        Graph graph,
        KnnParameters parameters,
        SimilarityFunction similarityFunction,
        NeighborFilterFactory neighborFilterFactory,
        ProgressTracker progressTracker,
        TerminationFlag terminationFlag
    ) {
        return create(graph, parameters, similarityFunction, neighborFilterFactory, Optional.empty(), progressTracker, terminationFlag);
    }

    public static Knn create(
        Graph graph,
        KnnParameters parameters,
        SimilarityFunction similarityFunction,
        NeighborFilterFactory neighborFilterFactory,
        Optional<NeighbourConsumers> neighbourConsumers,
        TerminationFlag terminationFlag
    ) {
        return create(graph, parameters, similarityFunction, neighborFilterFactory, neighbourConsumers, ProgressTracker.NULL_TRACKER, terminationFlag);
    }

    public static Knn create(
        Graph graph,
        KnnParameters parameters,
        SimilarityFunction similarityFunction,
        NeighborFilterFactory neighborFilterFactory,
        Optional<NeighbourConsumers> neighbourConsumers,
        ProgressTracker progressTracker,
        TerminationFlag terminationFlag
    ) {
        return new Knn(
            graph,
            progressTracker,
            parameters.kHolder(),
            parameters.concurrency(),
            parameters.minBatchSize(),
            parameters.maxIterations(),
            parameters.similarityCutoff(),
            parameters.perturbationRate(),
            parameters.randomJoins(),
            parameters.randomSeed(),
            parameters.samplerType(),
            similarityFunction,
            neighborFilterFactory,
            neighbourConsumers.orElse(NeighbourConsumers.no_op),
            terminationFlag
        );
    }

    @Override
    public KnnResult compute() {
        if (graph.nodeCount() < 2) {
            return KnnResult.EMPTY;
        }
        progressTracker.beginSubTask();
        progressTracker.beginSubTask();
        var neighbors = initializeRandomNeighbors();
        progressTracker.endSubTask();

        long updateCount;
        int iteration = 0;
        boolean didConverge = false;

        progressTracker.beginSubTask();
        for (; iteration < maxIterations; iteration++) {
            updateCount = iteration(neighbors);
            if (updateCount <= updateThreshold) {
                iteration++;
                didConverge = true;
                break;
            }
        }
        if (similarityCutoff > 0) {
            var neighborFilterTasks = PartitionUtils.rangePartition(
                concurrency,
                neighbors.size(),
                partition -> (Runnable) () -> partition.consume(
                    nodeId -> neighbors.filterHighSimilarityResult(nodeId, similarityCutoff)
                ),
                Optional.of(minBatchSize)
            );
            RunWithConcurrency.builder()
                .concurrency(concurrency)
                .tasks(neighborFilterTasks)
                .terminationFlag(terminationFlag)
                .run();
        }
        progressTracker.endSubTask();

        progressTracker.endSubTask();
        return new KnnResult(
            neighbors.data(),
            iteration,
            didConverge,
            neighbors.neighborsFound() + neighbors.joinCounter(),
            graph.nodeCount()
        );
    }

    private Neighbors initializeRandomNeighbors() {
        var neighbors = new Neighbors(graph.nodeCount());

        var randomNeighborGenerators = PartitionUtils.rangePartition(
            concurrency,
            graph.nodeCount(),
            partition -> generateRandomNeighborsFactory.create(
                partition,
                neighbors,
                samplerFactory.create(),
                neighborFilterFactory.create()
            ),
            Optional.of(minBatchSize)
        );

        RunWithConcurrency.builder()
            .concurrency(concurrency)
            .tasks(randomNeighborGenerators)
            .terminationFlag(terminationFlag)
            .run();

        return neighbors;
    }

    private long iteration(Neighbors neighbors) {
        var nodeCount = graph.nodeCount();

        // TODO: init in ctor and reuse - benchmark against new allocations
        var allOldNeighbors = HugeObjectArray.newArray(LongArrayList.class, nodeCount);
        var allNewNeighbors = HugeObjectArray.newArray(LongArrayList.class, nodeCount);

        progressTracker.beginSubTask();
        ParallelUtil.readParallel(concurrency, nodeCount, DefaultPool.INSTANCE, splitOldAndNewNeighborsFactory.create(
            neighbors,
            allOldNeighbors,
            allNewNeighbors
        ));
        progressTracker.endSubTask();

        // TODO: init in ctor and reuse - benchmark against new allocations
        var reverseOldNeighbors = HugeObjectArray.newArray(LongArrayList.class, nodeCount);
        var reverseNewNeighbors = HugeObjectArray.newArray(LongArrayList.class, nodeCount);

        progressTracker.beginSubTask();
        reverseOldAndNewNeighbors(
            allOldNeighbors,
            allNewNeighbors,
            reverseOldNeighbors,
            reverseNewNeighbors,
            concurrency,
            minBatchSize,
            progressTracker
        );
        progressTracker.endSubTask();

        var neighborsJoiners = PartitionUtils.rangePartition(
            concurrency,
            nodeCount,
            partition -> joinNeighborsFactory.create(
                partition,
                neighbors,
                allOldNeighbors,
                allNewNeighbors,
                reverseOldNeighbors,
                reverseNewNeighbors,
                neighborFilterFactory.create()
            ),
            Optional.of(minBatchSize)
        );

        progressTracker.beginSubTask();
        RunWithConcurrency.builder()
            .concurrency(concurrency)
            .tasks(neighborsJoiners)
            .terminationFlag(terminationFlag)
            .run();
        progressTracker.endSubTask();

        return neighborsJoiners.stream().mapToLong(JoinNeighbors::updateCount).sum();
    }

    private static void reverseOldAndNewNeighbors(
        HugeObjectArray<LongArrayList> allOldNeighbors,
        HugeObjectArray<LongArrayList> allNewNeighbors,
        HugeObjectArray<LongArrayList> reverseOldNeighbors,
        HugeObjectArray<LongArrayList> reverseNewNeighbors,
        Concurrency concurrency,
        int minBatchSize,
        ProgressTracker progressTracker
    ) {
        long nodeCount = allNewNeighbors.size();
        long logBatchSize = ParallelUtil.adjustedBatchSize(nodeCount, concurrency, minBatchSize);

        // TODO: cursors
        for (long nodeId = 0; nodeId < nodeCount; nodeId++) {
            reverseNeighbors(nodeId, allOldNeighbors, reverseOldNeighbors);
            reverseNeighbors(nodeId, allNewNeighbors, reverseNewNeighbors);

            if ((nodeId + 1) % logBatchSize == 0) {
                progressTracker.onProgress(logBatchSize);
            }
        }
    }

    static void reverseNeighbors(
        long nodeId,
        HugeObjectArray<LongArrayList> allNeighbors,
        HugeObjectArray<LongArrayList> reverseNeighbors
    ) {
        // adding nodeId to the neighbors of its neighbors (reversing the neighbors direction)
        var neighbors = allNeighbors.get(nodeId);
        if (neighbors != null) {
            for (var neighbor : neighbors) {
                assert neighbor.value != nodeId;
                var oldReverse = reverseNeighbors.get(neighbor.value);
                if (oldReverse == null) {
                    oldReverse = new LongArrayList();
                    reverseNeighbors.set(neighbor.value, oldReverse);
                }
                oldReverse.add(nodeId);
            }
        }
    }

}
