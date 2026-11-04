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
package org.neo4j.gds.graphsampling.samplers.rw.rwr;

import com.carrotsearch.hppc.LongHashSet;
import com.carrotsearch.hppc.LongSet;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.collections.haa.HugeAtomicDoubleArray;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.concurrency.ParallelUtil;
import org.neo4j.gds.core.concurrency.RunWithConcurrency;
import org.neo4j.gds.core.utils.paged.HugeAtomicBitSet;
import org.neo4j.gds.graphsampling.RandomWalkBasedNodesSampler;
import org.neo4j.gds.graphsampling.config.RandomWalkWithRestartsConfig;
import org.neo4j.gds.graphsampling.samplers.SeenNodes;
import org.neo4j.gds.graphsampling.samplers.rw.InitialStartQualities;
import org.neo4j.gds.graphsampling.samplers.rw.RandomWalkCompanion;
import org.neo4j.gds.graphsampling.samplers.rw.WalkQualities;
import org.neo4j.gds.graphsampling.samplers.rw.Walker;
import org.neo4j.gds.graphsampling.samplers.rw.WalkerProducer;
import org.neo4j.gds.progress.tasks.Task;
import org.neo4j.gds.progress.tasks.Tasks;
import org.neo4j.gds.progress.tracking.ProgressTracker;

import java.util.Optional;
import java.util.SplittableRandom;

public class RandomWalkWithRestarts extends RandomWalkBasedNodesSampler {
    public static final double QUALITY_MOMENTUM = 0.9;
    private static final double QUALITY_THRESHOLD_BASE = 0.05;
    public static final int MAX_WALKS_PER_START = 100;
    protected static final long INVALID_NODE_ID = -1;

    private final RandomWalkWithRestartsConfig config;
    private final Concurrency concurrency;
    private LongHashSet startNodesUsed;
    private final WalkerProducer walkerProducer;

    public RandomWalkWithRestarts(RandomWalkWithRestartsConfig config) {
        this.config = config;
        this.concurrency = config.concurrency();
        this.walkerProducer = WalkerProducer.RWRWalkerProducer();
    }

    @Override
    public HugeAtomicBitSet compute(Graph inputGraph, NodeTranslator nodeTranslator, ProgressTracker progressTracker) {
        assert inputGraph.hasRelationshipProperty() == config.hasRelationshipWeightProperty();

        progressTracker.beginSubTask(/*Sample nodes*/);

        var seenNodes = SeenNodes.create(
            inputGraph.labelInformation(),
            progressTracker,
            terminationFlag,
            config.nodeLabelStratification(),
            concurrency,
            config.samplingRatio()
        );

        if (seenNodes.totalExpectedNodes() == 0) {
            progressTracker.endSubTask(/*Sample nodes*/);
            return seenNodes.sampledNodes();
        }

        progressTracker.beginSubTaskWithSteps(/*Do random walks*/seenNodes.totalExpectedNodes());

        startNodesUsed = new LongHashSet();

        var translatedStartNodes = config.startNodes().translate(nodeTranslator);
        var rng = new SplittableRandom(config.randomSeed().orElseGet(() -> new SplittableRandom().nextLong()));
        var initialStartQualities = InitialStartQualities.init(inputGraph.nodeCount(), rng, translatedStartNodes);
        Optional<HugeAtomicDoubleArray> totalWeights = RandomWalkCompanion.initializeTotalWeights(
            config,
            inputGraph.nodeCount()
        );

        var tasks = ParallelUtil.tasks(
            concurrency,
            () -> walkerProducer.getWalker(
                seenNodes,
                totalWeights,
                QUALITY_THRESHOLD_BASE / concurrency.squared(),
                new WalkQualities(initialStartQualities),
                rng.split(),
                inputGraph.concurrentCopy(),
                nodeTranslator,
                config,
                progressTracker,
                terminationFlag
            )
        );

        RunWithConcurrency.builder()
            .concurrency(concurrency)
            .tasks(tasks)
            .run();

        tasks.forEach(task -> startNodesUsed.addAll(((Walker) task).startNodesUsed()));

        progressTracker.endSubTask(/*Do random walks*/);

        progressTracker.endSubTask(/*Sample nodes*/);

        return seenNodes.sampledNodes();
    }

    @Override
    public Task progressTask(GraphStore graphStore) {
        long sampledNodes = 10 * Math.round(graphStore.nodeCount() * config.samplingRatio());
        if (config.nodeLabelStratification()) {
            return Tasks.task(
                "Sample nodes",
                concurrency,
                Tasks.leaf("Count node labels", concurrency, graphStore.nodeCount()),
                Tasks.leaf("Do random walks", concurrency, sampledNodes)
            );
        } else {
            return Tasks.task(
                "Sample nodes",
                concurrency,
                Tasks.leaf("Do random walks", concurrency, sampledNodes)
            );
        }
    }

    @Override
    public String progressTaskName() {
        return "Random walk with restarts sampling";
    }


    public LongSet startNodesUsed() {
        return startNodesUsed;
    }

    @Override
    public long startNodesCount() {
        return startNodesUsed.size();
    }

}
