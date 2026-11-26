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
package org.neo4j.gds.applications.algorithms.similarity;

import org.neo4j.gds.SimilarityAlgorithmTasks;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.applications.algorithms.execution.ConfigurationProducts;
import org.neo4j.gds.applications.algorithms.machinery.ProgressTrackerCreator;
import org.neo4j.gds.applications.algorithms.machinery.ProgressTrackerManager;
import org.neo4j.gds.similarity.filteredknn.FilteredKnnParameters;
import org.neo4j.gds.similarity.filteredknn.FilteredKnnResult;
import org.neo4j.gds.similarity.filterednodesim.FilteredNodeSimilarityParameters;
import org.neo4j.gds.similarity.knn.KnnMemoryEstimationParametersBuilder;
import org.neo4j.gds.similarity.knn.KnnParameters;
import org.neo4j.gds.similarity.knn.KnnResult;
import org.neo4j.gds.similarity.nodesim.NodeSimilarityEstimateParameters;
import org.neo4j.gds.similarity.nodesim.NodeSimilarityParameters;
import org.neo4j.gds.similarity.nodesim.NodeSimilarityResult;

class TrackedSimilarityAlgorithms {
    private final ProgressTrackerManager progressTrackerManager = new ProgressTrackerManager();

    private final SimilarityAlgorithms similarityAlgorithms;
    private final ProgressTrackerCreator progressTrackerCreator;

    TrackedSimilarityAlgorithms(
        SimilarityAlgorithms similarityAlgorithms,
        ProgressTrackerCreator progressTrackerCreator
    ) {
        this.similarityAlgorithms = similarityAlgorithms;
        this.progressTrackerCreator = progressTrackerCreator;
    }

    FilteredKnnResult filteredKnn(
        Graph graph,
        NodeTranslator nodeTranslator,
        ConfigurationProducts<FilteredKnnParameters, KnnMemoryEstimationParametersBuilder> configurationProducts
    ) {
        var parameters = configurationProducts.parameters(nodeTranslator, graph);

        var task = SimilarityAlgorithmTasks.filteredKnn(graph, parameters);
        var progressTracker = progressTrackerCreator.create(task, configurationProducts.requestConfiguration());

        return progressTrackerManager.runAlgorithmAndManageProgressTracker(
            () -> similarityAlgorithms.filteredKnn(graph, nodeTranslator, parameters, progressTracker),
            progressTracker,
            true
        );
    }

    public NodeSimilarityResult filteredNodeSimilarity(
        Graph graph,
        NodeTranslator nodeTranslator,
        ConfigurationProducts<FilteredNodeSimilarityParameters, NodeSimilarityEstimateParameters> configurationProducts
    ) {
        var parameters = configurationProducts.parameters(nodeTranslator, graph);

        var task = SimilarityAlgorithmTasks.filteredNodeSimilarity(graph, parameters);
        var progressTracker = progressTrackerCreator.create(task, configurationProducts.requestConfiguration());

        return progressTrackerManager.runAlgorithmAndManageProgressTracker(
            () -> similarityAlgorithms.filteredNodeSimilarity(graph, parameters, progressTracker),
            progressTracker,
            true
        );
    }

    KnnResult knn(
        Graph graph,
        NodeTranslator nodeTranslator,
        ConfigurationProducts<KnnParameters, KnnMemoryEstimationParametersBuilder> configurationProducts
    ) {
        var parameters = configurationProducts.parameters(nodeTranslator, graph);

        var task = SimilarityAlgorithmTasks.knn(graph, parameters);
        var progressTracker = progressTrackerCreator.create(task, configurationProducts.requestConfiguration());

        return progressTrackerManager.runAlgorithmAndManageProgressTracker(
            () -> similarityAlgorithms.knn(graph, nodeTranslator, parameters, progressTracker),
            progressTracker,
            true
        );
    }

    public NodeSimilarityResult nodeSimilarity(
        Graph graph,
        NodeTranslator nodeTranslator,
        ConfigurationProducts<NodeSimilarityParameters, NodeSimilarityEstimateParameters> configurationProducts
    ) {
        var parameters = configurationProducts.parameters(nodeTranslator, graph);

        var task = SimilarityAlgorithmTasks.nodeSimilarity(graph, parameters);
        var progressTracker = progressTrackerCreator.create(task, configurationProducts.requestConfiguration());

        return progressTrackerManager.runAlgorithmAndManageProgressTracker(
            () -> similarityAlgorithms.nodeSimilarity(graph, parameters, progressTracker),
            progressTracker,
            true
        );
    }
}
