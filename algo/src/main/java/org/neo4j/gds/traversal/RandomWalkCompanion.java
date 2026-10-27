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
package org.neo4j.gds.traversal;

import org.neo4j.gds.Orientation;
import org.neo4j.gds.TranslatedInputNodes;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.concurrency.ParallelUtil;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.degree.DegreeCentrality;
import org.neo4j.gds.degree.DegreeFunction;
import org.neo4j.gds.ml.core.samplers.RandomWalkSampler;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.concurrent.ExecutorService;

public final class RandomWalkCompanion {

    public static RandomWalkSampler.CumulativeWeightSupplier cumulativeWeights(
        Graph graph,
        Concurrency concurrency,
        ExecutorService executorsService,
        ProgressTracker progressTracker,
        TerminationFlag terminationFlag
    ) {
        return graph.hasRelationshipProperty()
            ? cumulativeWeightsFromProperty(graph, concurrency, executorsService, progressTracker, terminationFlag)::get
            : graph::degree;
    }

    private static DegreeFunction cumulativeWeightsFromProperty(
        Graph graph,
        Concurrency concurrency,
        ExecutorService executorService,
        ProgressTracker progressTracker,
        TerminationFlag terminationFlag
    ) {
        return new DegreeCentrality(
            graph,
            executorService,
            concurrency,
            Orientation.NATURAL,
            true,
            ParallelUtil.DEFAULT_BATCH_SIZE,
            progressTracker,
            terminationFlag
        ).compute().degreeFunction();

    }

    public static NextNodeSupplier nextNodeSupplier(long nodeCount, TranslatedInputNodes sourceNodes) {
        return sourceNodes.size() < 1
            ? new NextNodeSupplier.GraphNodeSupplier(nodeCount)
            : new NextNodeSupplier.ListNodeSupplier(sourceNodes);
    }

    private RandomWalkCompanion() {
    }
}
