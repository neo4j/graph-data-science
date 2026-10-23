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

import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.core.model.CustomInfo;
import org.neo4j.gds.core.model.TypedModel;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.embeddings.graphsage.GraphSageHelper;
import org.neo4j.gds.embeddings.graphsage.GraphSageModelTrainer;
import org.neo4j.gds.embeddings.graphsage.ModelData;
import org.neo4j.gds.embeddings.graphsage.MultiLabelFeatureFunction;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.ml.core.functions.Weights;
import org.neo4j.gds.ml.core.tensor.Matrix;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;

import static org.neo4j.gds.embeddings.graphsage.GraphSageHelper.initializeMultiLabelFeatures;
import static org.neo4j.gds.embeddings.graphsage.LayerFactory.generateWeights;

public class MultiLabelGraphSageTrain extends GraphSageTrain {
    private static final double WEIGHT_BOUND = 1.0D;

    private final Log log;
    private final ProgressTracker progressTracker;
    private final TerminationFlag terminationFlag;
    private final Graph graph;
    private final NodeTranslator nodeTranslator;
    private final GraphSageTrainParameters parameters;
    private final int featureDimension;
    private final ExecutorService executor;
    private final String gdsVersion;
    private final GraphSageTrainConfig config;

    public MultiLabelGraphSageTrain(
        Log log,
        ProgressTracker progressTracker,
        TerminationFlag terminationFlag,
        Graph graph,
        NodeTranslator nodeTranslator,
        GraphSageTrainParameters parameters,
        int projectedFeatureDimension,
        ExecutorService executor,
        String gdsVersion,
        GraphSageTrainConfig config
    ) {
        this.log = log;
        this.progressTracker = progressTracker;
        this.terminationFlag = terminationFlag;
        this.graph = graph;
        this.nodeTranslator = nodeTranslator;
        this.featureDimension = projectedFeatureDimension;
        this.parameters = parameters;
        this.executor = executor;
        this.gdsVersion = gdsVersion;
        this.config = config;
    }

    @Override
    public TypedModel<ModelData, GraphSageTrainConfig, CustomInfo> compute() {
        progressTracker.beginSubTask(/*GraphSageTrain*/);
        terminationFlag.assertRunning();
        var multiLabelFeatureExtractors = GraphSageHelper.multiLabelFeatureExtractors(
            graph,
            nodeTranslator,
            parameters.featureProperties()
        );
        var weightsByLabel = makeWeightsByLabel(parameters.randomSeed(), featureDimension, multiLabelFeatureExtractors);
        var multiLabelFeatureFunction = new MultiLabelFeatureFunction(weightsByLabel, featureDimension);
        var trainer = new GraphSageModelTrainer(
            log,
            parameters,
            executor,
            progressTracker,
            terminationFlag,
            multiLabelFeatureFunction,
            multiLabelFeatureFunction.weightsByLabel().values(),
            featureDimension
        );

        var trainResult = trainer.train(
            graph,
            initializeMultiLabelFeatures(graph, multiLabelFeatureExtractors)
        );

        progressTracker.endSubTask(/*GraphSageTrain*/);

        var data = ModelData.of(trainResult.layers(), multiLabelFeatureFunction);
        return TypedModel.trained(gdsVersion, GraphSage.MODEL_TYPE, graph.schema(), data, config, trainResult.metrics());
    }

    private static Map<NodeLabel, Weights<Matrix>> makeWeightsByLabel(
        Optional<Long> randomSeed,
        int projectedFeatureDimension,
        MultiLabelFeatureExtractors multiLabelFeatureExtractors
    ) {
        return multiLabelFeatureExtractors.featureCountPerLabel()
            .entrySet()
            .stream()
            .collect(Collectors.toMap(
                Map.Entry::getKey,
                //TODO: how should we initialize the values in the matrix?
                e -> generateWeights(
                    projectedFeatureDimension,
                    e.getValue(),
                    WEIGHT_BOUND,
                    randomSeed.orElseGet(() -> ThreadLocalRandom.current().nextLong())
                )
            ));
    }
}
