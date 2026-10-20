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
package org.neo4j.gds.embeddings.hashgnn;

import org.apache.commons.lang3.mutable.MutableLong;
import org.neo4j.gds.api.nodes.NodeSeeder;
import org.neo4j.gds.collections.ha.HugeObjectArray;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.concurrency.RunWithConcurrency;
import org.neo4j.gds.core.utils.paged.HugeAtomicBitSet;
import org.neo4j.gds.core.utils.partition.Partition;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.Collection;
import java.util.Random;
import java.util.stream.Collectors;

final class GenerateFeaturesTask implements Runnable {
    private final Partition partition;
    private final HugeObjectArray<HugeAtomicBitSet> output;
    private final NodeSeeder nodeSeeder;
    private final Random rng;
    private final GenerateParameters generateParameters;
    private final ProgressTracker progressTracker;
    private final long randomSeed;
    private long totalFeatureCount = 0;

    private GenerateFeaturesTask(
        Partition partition,
        NodeSeeder nodeSeeder,
        long randomSeed,
        GenerateParameters generateParameters,
        HugeObjectArray<HugeAtomicBitSet> output,
        ProgressTracker progressTracker
    ) {
        this.partition = partition;
        this.nodeSeeder = nodeSeeder;
        this.rng = new Random();
        this.randomSeed = randomSeed;
        this.generateParameters = generateParameters;
        this.output = output;
        this.progressTracker = progressTracker;
    }

    static HugeObjectArray<HugeAtomicBitSet> compute(
        GenerateParameters generateParameters,
        long nodeCount,
        NodeSeeder nodeSeeder,
        Collection<Partition> partition,
        Concurrency concurrency,
        long randomSeed,
        ProgressTracker progressTracker,
        TerminationFlag terminationFlag,
        MutableLong totalFeatureCountOutput
    ) {
        progressTracker.beginSubTask(/*Generate base node property features*/);

        var output = HugeObjectArray.newArray(HugeAtomicBitSet.class, nodeCount);

        var tasks = partition.stream()
            .map(p -> new GenerateFeaturesTask(
                p,
                nodeSeeder,
                randomSeed,
                generateParameters,
                output,
                progressTracker
            ))
            .collect(Collectors.toList());
        RunWithConcurrency.builder()
            .concurrency(concurrency)
            .tasks(tasks)
            .terminationFlag(terminationFlag)
            .run();

        totalFeatureCountOutput.add(tasks.stream().mapToLong(GenerateFeaturesTask::totalFeatureCount).sum());

        progressTracker.endSubTask(/*Generate base node property features*/);

        return output;
    }

    @Override
    public void run() {
        int dimension = generateParameters.dimension();
        int densityLevel = generateParameters.densityLevel();

        partition.consume(nodeId -> {
            var generatedFeatures = HugeAtomicBitSet.create(dimension);

            rng.setSeed(this.randomSeed ^ nodeSeeder.seedValue(nodeId));

            var randomInts = rng.ints(densityLevel, 0, dimension);
            randomInts.forEach(generatedFeatures::set);

            totalFeatureCount += generatedFeatures.cardinality();

            output.set(nodeId, generatedFeatures);
        });

        progressTracker.onProgress(partition.nodeCount());
    }

    public long totalFeatureCount() {
        return totalFeatureCount;
    }
}
