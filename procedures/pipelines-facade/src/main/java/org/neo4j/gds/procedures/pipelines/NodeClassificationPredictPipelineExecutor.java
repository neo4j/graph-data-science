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
package org.neo4j.gds.procedures.pipelines;


import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.model.ModelCatalog;
import org.neo4j.gds.core.model.TypedModel;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.progress.tasks.Task;
import org.neo4j.gds.progress.tasks.Tasks;
import org.neo4j.gds.executor.ExecutionContext;
import org.neo4j.gds.mem.MemoryEstimation;
import org.neo4j.gds.ml.core.subgraph.LocalIdMap;
import org.neo4j.gds.ml.models.Classifier;
import org.neo4j.gds.ml.models.ClassifierFactory;
import org.neo4j.gds.ml.models.FeaturesFactory;
import org.neo4j.gds.ml.nodeClassification.NodeClassificationPredict;
import org.neo4j.gds.ml.pipeline.NodePropertyStepExecutor;
import org.neo4j.gds.ml.pipeline.PipelineGraphFilter;
import org.neo4j.gds.ml.pipeline.PredictPipelineExecutor;
import org.neo4j.gds.ml.pipeline.nodePipeline.NodePropertyPredictPipeline;
import org.neo4j.gds.ml.pipeline.nodePipeline.classification.train.NodeClassificationPipelineModelInfo;
import org.neo4j.gds.ml.pipeline.nodePipeline.classification.train.NodeClassificationPipelineTrainConfig;
import org.neo4j.gds.procedures.algorithms.AlgorithmsProcedureFacade;
import org.neo4j.gds.termination.TerminationFlag;
import org.neo4j.gds.utils.StringJoining;

import static org.neo4j.gds.utils.StringFormatting.formatWithLocale;

public class NodeClassificationPredictPipelineExecutor extends PredictPipelineExecutor<
    NodeClassificationPredictPipelineBaseConfig,
    NodePropertyPredictPipeline,
    NodeClassificationPipelineResult
    > {
    private final Classifier.ClassifierData modelData;
    private final LocalIdMap classIdMap;
    private final PipelineGraphFilter predictGraphFilter;
    private final ProgressTracker progressTracker;
    private final TerminationFlag terminationFlag;

    public NodeClassificationPredictPipelineExecutor(
        ProgressTracker progressTracker,
        TerminationFlag terminationFlag,
        NodePropertyPredictPipeline pipeline,
        NodeClassificationPredictPipelineBaseConfig config,
        ExecutionContext executionContext,
        GraphStore graphStore,
        Classifier.ClassifierData modelData,
        LocalIdMap classIdMap
    ) {
        super(progressTracker, pipeline, config, executionContext, graphStore);
        this.progressTracker = progressTracker;
        this.terminationFlag = terminationFlag;
        this.modelData = modelData;
        this.classIdMap = classIdMap;
        this.predictGraphFilter = new PipelineGraphFilter(
            config.nodeLabelIdentifiers(graphStore),
            config.internalRelationshipTypes(graphStore)
        );
    }

    public static Task progressTask(
        String taskName,
        Concurrency concurrency,
        NodePropertyPredictPipeline pipeline, GraphStore graphStore
    ) {
        return Tasks.task(
            taskName,
            concurrency,
            NodePropertyStepExecutor.tasks(concurrency, pipeline.nodePropertySteps(), graphStore.nodeCount()),
            NodeClassificationPredict.progressTask(concurrency, graphStore.nodeCount())
        );
    }

    public static MemoryEstimation estimate(
        TypedModel<Classifier.ClassifierData, NodeClassificationPipelineTrainConfig, NodeClassificationPipelineModelInfo> model,
        NodeClassificationPredictPipelineBaseConfig configuration,
        ModelCatalog modelCatalog,
        AlgorithmsProcedureFacade algorithmsProcedureFacade
    ) {
        var estimator = new NodeClassificationPredictPipelineEstimator(modelCatalog, algorithmsProcedureFacade);

        return estimator.estimate(model, configuration);
    }

    @Override
    public PipelineGraphFilter nodePropertyStepFilter() {
        return predictGraphFilter;
    }

    @Override
    protected NodeClassificationPipelineResult execute() {
        var nodesGraph = graphStore.getGraph(predictGraphFilter.nodeLabels());
        var features = FeaturesFactory.extractLazyFeatures(
            nodesGraph,
            graphStore.nodeTranslator(nodesGraph.rootNodeMapping()),
            pipeline.featureProperties()
        );

        if (features.featureDimension() != modelData.featureDimension()) {
            throw new IllegalArgumentException(formatWithLocale(
                "Model expected features %s to have a total dimension of `%d`, but got `%d`.",
                StringJoining.join(pipeline.featureProperties()),
                modelData.featureDimension(),
                features.featureDimension()
            ));
        }

        var nodeClassificationResult = new NodeClassificationPredict(
            ClassifierFactory.create(modelData),
            features,
            NodeClassificationPredictPipelineConstants.MIN_BATCH_SIZE,
            config.concurrency(),
            config.includePredictedProbabilities(),
            progressTracker,
            terminationFlag
        ).compute();

        return NodeClassificationPipelineResult.of(nodeClassificationResult, classIdMap);
    }
}
