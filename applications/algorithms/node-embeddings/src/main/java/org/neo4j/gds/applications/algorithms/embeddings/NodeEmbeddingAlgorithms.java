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

import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.nodes.NodeSeeder;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.core.concurrency.DefaultPool;
import org.neo4j.gds.core.model.CustomInfo;
import org.neo4j.gds.core.model.TypedModel;
import org.neo4j.gds.embeddings.fastrp.FastRP;
import org.neo4j.gds.embeddings.fastrp.FastRPParameters;
import org.neo4j.gds.embeddings.fastrp.FastRPResult;
import org.neo4j.gds.embeddings.graphsage.ModelData;
import org.neo4j.gds.embeddings.graphsage.algo.GraphSage;
import org.neo4j.gds.embeddings.graphsage.algo.GraphSageParameters;
import org.neo4j.gds.embeddings.graphsage.algo.GraphSageResult;
import org.neo4j.gds.embeddings.graphsage.algo.GraphSageTrainConfig;
import org.neo4j.gds.embeddings.graphsage.algo.GraphSageTrainParameters;
import org.neo4j.gds.embeddings.hashgnn.HashGNN;
import org.neo4j.gds.embeddings.hashgnn.HashGNNParameters;
import org.neo4j.gds.embeddings.hashgnn.HashGNNResult;
import org.neo4j.gds.embeddings.node2vec.Node2Vec;
import org.neo4j.gds.embeddings.node2vec.Node2VecParameters;
import org.neo4j.gds.embeddings.node2vec.Node2VecResult;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.ml.core.features.FeatureExtraction;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.termination.TerminationFlag;

public class NodeEmbeddingAlgorithms {
    private final Log log;
    private final GraphSageModelCatalog graphSageModelCatalog;
    private final GraphSageTrainAlgorithmFactory graphSageTrainAlgorithmFactory;
    private final TerminationFlag terminationFlag;

    public NodeEmbeddingAlgorithms(
        Log log,
        GraphSageModelCatalog graphSageModelCatalog,
        GraphSageTrainAlgorithmFactory graphSageTrainAlgorithmFactory,
        TerminationFlag terminationFlag
    ) {
        this.log = log;
        this.graphSageModelCatalog = graphSageModelCatalog;
        this.graphSageTrainAlgorithmFactory = graphSageTrainAlgorithmFactory;
        this.terminationFlag = terminationFlag;
    }

    public FastRPResult fastRP(
        Graph graph,
        NodeSeeder nodeSeeder,
        NodeTranslator nodeTranslator,
        FastRPParameters parameters,
        ProgressTracker progressTracker
    ) {

        var featureExtractors = FeatureExtraction
            .propertyExtractors(graph, nodeTranslator, parameters.featureProperties());

        var algorithm = new FastRP(
            graph,
            nodeSeeder,
            nodeTranslator,
            parameters,
            10_000,
            featureExtractors,
            progressTracker,
            terminationFlag
        );

        return algorithm.compute();
    }


    public GraphSageResult graphSage(
        Graph graph,
        NodeTranslator nodeTranslator,
        GraphSageParameters parameters,
        ProgressTracker progressTracker
    ) {
        var modeParameters = parameters.modeParameters();
        var model = graphSageModelCatalog.get(
            modeParameters.username(),
            modeParameters.modelName()
        );

        var algorithm = new GraphSage(
            graph,
            nodeTranslator,
            model,
            parameters.algorithmParameters().concurrency(),
            parameters.algorithmParameters().batchSize(),
            DefaultPool.INSTANCE,
            progressTracker,
            terminationFlag
        );

        return algorithm.compute();
    }


    public TypedModel<ModelData, GraphSageTrainConfig, CustomInfo> graphSageTrain(
        Graph graph,
        NodeTranslator nodeTranslator,
        GraphSageTrainParameters parameters,
        GraphSageTrainConfig config,
        ProgressTracker progressTracker
    ) {
        var algorithm = graphSageTrainAlgorithmFactory.create(
            graph,
            nodeTranslator,
            config,
            parameters,
            progressTracker,
            terminationFlag
        );

        return algorithm.compute();
    }

    public HashGNNResult hashGnn(
        Graph graph,
        NodeSeeder nodeSeeder,
        NodeTranslator nodeTranslator,
        HashGNNParameters parameters,
        ProgressTracker progressTracker
    ) {
        var algorithm = new HashGNN(
            log,
            graph,
            nodeSeeder,
            nodeTranslator,
            parameters,
            progressTracker,
            terminationFlag
        );

        return algorithm.compute();
    }

    Node2VecResult node2Vec(
        Graph graph,
        NodeSeeder nodeSeeder,
        NodeTranslator nodeTranslator,
        Node2VecParameters parameters,
        ProgressTracker progressTracker
    ) {
        var algorithm = Node2Vec.create(
            log,
            graph,
            nodeSeeder,
            nodeTranslator,
            parameters,
            progressTracker,
            terminationFlag
        );

        return algorithm.compute();
    }
}
