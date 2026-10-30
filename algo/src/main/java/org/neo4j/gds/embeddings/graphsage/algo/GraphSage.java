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
package org.neo4j.gds.embeddings.graphsage.algo;

import org.neo4j.gds.Algorithm;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.collections.ha.HugeObjectArray;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.model.CustomInfo;
import org.neo4j.gds.core.model.ModelType;
import org.neo4j.gds.core.model.TypedModel;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.embeddings.graphsage.GraphSageEmbeddingsGenerator;
import org.neo4j.gds.embeddings.graphsage.GraphSageHelper;
import org.neo4j.gds.embeddings.graphsage.Layer;
import org.neo4j.gds.embeddings.graphsage.ModelData;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.concurrent.ExecutorService;

import static org.neo4j.gds.embeddings.graphsage.GraphSageHelper.initializeMultiLabelFeatures;
import static org.neo4j.gds.embeddings.graphsage.GraphSageHelper.initializeSingleLabelFeatures;

public class GraphSage implements Algorithm<GraphSageResult> {

    public static final ModelType MODEL_TYPE = ModelType.GraphSage;
    private final ProgressTracker progressTracker;
    private final TerminationFlag terminationFlag;

    private final Graph graph;
    private final NodeTranslator nodeTranslator;
    private final TypedModel<ModelData, GraphSageTrainConfig, CustomInfo> model;
    private final ExecutorService executor;
    private final Concurrency concurrency;
    private final int batchSize;

    public GraphSage(
        Graph graph,
        NodeTranslator nodeTranslator,
        TypedModel<ModelData, GraphSageTrainConfig, CustomInfo> model,
        Concurrency concurrency,
        int batchSize,
        ExecutorService executor,
        ProgressTracker progressTracker,
        TerminationFlag terminationFlag
    ) {
        this.progressTracker = progressTracker;
        this.terminationFlag = terminationFlag;
        this.graph = graph;
        this.nodeTranslator = nodeTranslator;
        this.concurrency = concurrency;
        this.batchSize = batchSize;
        this.model = model;
        this.executor = executor;
    }

    @Override
    public GraphSageResult compute() {
        Layer[] layers = model.data().layers();

        var embeddingsGenerator = new GraphSageEmbeddingsGenerator(
            layers,
            batchSize,
            concurrency,
            model.data().featureFunction(),
            model.trainConfig().randomSeed(),
            executor,
            progressTracker,
            terminationFlag
        );

        GraphSageTrainConfig trainConfig = model.trainConfig();

        var features = trainConfig.isMultiLabel()
            ? initializeMultiLabelFeatures(
                graph,
                GraphSageHelper.multiLabelFeatureExtractors(graph, nodeTranslator, trainConfig.featureProperties())
            )
            : initializeSingleLabelFeatures(graph, nodeTranslator, trainConfig.featureProperties());

        HugeObjectArray<double[]> embeddings = embeddingsGenerator.makeEmbeddings(
            graph,
            features
        );
        return new GraphSageResult(embeddings, trainConfig.embeddingDimension());
    }
}
