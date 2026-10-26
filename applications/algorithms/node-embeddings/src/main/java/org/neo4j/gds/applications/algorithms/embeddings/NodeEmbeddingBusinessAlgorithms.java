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
package org.neo4j.gds.applications.algorithms.embeddings;

import org.neo4j.gds.NodeEmbeddingsAlgorithmTasks;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.applications.algorithms.machinery.ProgressTrackerManager;
import org.neo4j.gds.applications.algorithms.machinery.ProgressTrackerCreator;
import org.neo4j.gds.core.loading.GraphResources;
import org.neo4j.gds.core.model.CustomInfo;
import org.neo4j.gds.core.model.TypedModel;
import org.neo4j.gds.embeddings.graphsage.ModelData;
import org.neo4j.gds.embeddings.graphsage.TrainConfigTransformer;
import org.neo4j.gds.embeddings.graphsage.algo.GraphSageBaseConfig;
import org.neo4j.gds.embeddings.graphsage.algo.GraphSageResult;
import org.neo4j.gds.embeddings.graphsage.algo.GraphSageTrainConfig;
import org.neo4j.gds.embeddings.node2vec.Node2VecBaseConfig;
import org.neo4j.gds.embeddings.node2vec.Node2VecConfigTransformer;
import org.neo4j.gds.embeddings.node2vec.Node2VecResult;

public class NodeEmbeddingBusinessAlgorithms {
    private final ProgressTrackerManager progressTrackerManager = new ProgressTrackerManager();

    private final NodeEmbeddingAlgorithms algorithms;
    private final ProgressTrackerCreator progressTrackerCreator;

    public NodeEmbeddingBusinessAlgorithms(
        NodeEmbeddingAlgorithms algorithms,
        ProgressTrackerCreator progressTrackerCreator
    ) {
        this.algorithms = algorithms;
        this.progressTrackerCreator = progressTrackerCreator;
    }

    Node2VecResult node2Vec(GraphResources graphResources, Node2VecBaseConfig configuration) {
        var params = Node2VecConfigTransformer.toParameters(configuration, graphResources.nodeTranslator());

        var task = NodeEmbeddingsAlgorithmTasks.node2Vec(graphResources.graph(), params);
        var progressTracker = progressTrackerCreator.create(task, configuration);

        return progressTrackerManager.runAlgorithmAndManageProgressTracker(
            () -> algorithms.node2Vec(
                graphResources.graph(),
                graphResources.nodeSeeder(),
                graphResources.nodeTranslator(),
                params,
                progressTracker
            ),
            progressTracker,
            true
        );
    }

    public TypedModel<ModelData, GraphSageTrainConfig, CustomInfo> graphSageTrain(
        Graph graph,
        NodeTranslator nodeTranslator,
        GraphSageTrainConfig configuration
    ) {
        var params = TrainConfigTransformer.toParameters(configuration);

        var task = NodeEmbeddingsAlgorithmTasks.graphSageTrain(graph, params);
        var progressTracker = progressTrackerCreator.create(task, configuration);

        return progressTrackerManager.runAlgorithmAndManageProgressTracker(
            () -> algorithms.graphSageTrain(graph, nodeTranslator, params, configuration, progressTracker),
            progressTracker,
            true
        );
    }

    public GraphSageResult graphSage(Graph graph, NodeTranslator nodeTranslator, GraphSageBaseConfig configuration) {
        var task = NodeEmbeddingsAlgorithmTasks.graphSage(graph, configuration.concurrency());
        var progressTracker = progressTrackerCreator.create(task, configuration);

        return progressTrackerManager.runAlgorithmAndManageProgressTracker(
            () -> algorithms.graphSage(graph, nodeTranslator, configuration.toParameters(), progressTracker),
            progressTracker,
            true
        );
    }
}
