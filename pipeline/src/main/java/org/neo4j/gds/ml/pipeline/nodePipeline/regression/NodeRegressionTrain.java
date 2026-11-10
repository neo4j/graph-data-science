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
package org.neo4j.gds.ml.pipeline.nodePipeline.regression;

import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.concurrency.ParallelUtil;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.termination.TerminationFlag;
import org.neo4j.gds.collections.ha.HugeDoubleArray;
import org.neo4j.gds.core.utils.paged.ReadOnlyHugeLongArray;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.progress.tasks.Task;
import org.neo4j.gds.progress.tasks.Tasks;
import org.neo4j.gds.ml.metrics.MetricConsumer;
import org.neo4j.gds.ml.metrics.regression.RegressionMetrics;
import org.neo4j.gds.ml.models.RegressorTrainer;
import org.neo4j.gds.ml.models.Features;
import org.neo4j.gds.ml.models.RegressionTrainerFactory;
import org.neo4j.gds.ml.models.Regressor;
import org.neo4j.gds.ml.models.TrainerConfig;
import org.neo4j.gds.ml.models.automl.RandomSearch;
import org.neo4j.gds.ml.nodePropertyPrediction.NodeSplitter;
import org.neo4j.gds.ml.pipeline.NodePropertyStepExecutor;
import org.neo4j.gds.ml.pipeline.PipelineTrainer;
import org.neo4j.gds.ml.pipeline.nodePipeline.NodeFeatureProducer;
import org.neo4j.gds.ml.pipeline.nodePipeline.NodePropertyTrainingPipeline;
import org.neo4j.gds.ml.splitting.TrainingExamplesSplit;
import org.neo4j.gds.ml.training.CrossValidation;
import org.neo4j.gds.ml.training.TrainingStatistics;

import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;

import static org.neo4j.gds.utils.StringFormatting.formatWithLocale;

public final class NodeRegressionTrain implements PipelineTrainer<NodeRegressionTrainResult> {
    private final Log log;

    private final HugeDoubleArray targets;
    private final NodeTranslator nodeTranslator;
    private final Concurrency concurrency;
    private final NodeRegressionTrainingPipeline pipeline;

    private final List<RegressionMetrics> metrics;
    private final NodeRegressionPipelineTrainConfig trainConfig;
    private final NodeFeatureProducer<NodeRegressionPipelineTrainConfig> nodeFeatureProducer;
    private final ProgressTracker progressTracker;
    private final TerminationFlag terminationFlag;

    public static Task progressTask(
        NodePropertyTrainingPipeline pipeline,
        Concurrency concurrency,
        long nodeCount
    ) {
        var splitConfig = pipeline.splitConfig();
        long trainSetSize = splitConfig.trainSetSize(nodeCount);
        int validationFolds = splitConfig.validationFolds();

        var tasks = new ArrayList<Task>();
        tasks.add(NodePropertyStepExecutor.tasks(concurrency, pipeline.nodePropertySteps(), nodeCount));
        tasks.addAll(CrossValidation.progressTasks(
            concurrency, validationFolds,
            pipeline.numberOfModelSelectionTrials(),
            trainSetSize
        ));
        tasks.add(RegressorTrainer.progressTask("Train best model", concurrency, RegressorTrainer.trainingVolume(trainSetSize)));
        // both the train set and the test set are evaluated for the final model
        tasks.add(Tasks.leaf("Evaluate on test data", concurrency, nodeCount));
        tasks.add(RegressorTrainer.progressTask("Retrain best model", concurrency, RegressorTrainer.trainingVolume(nodeCount)));

        return Tasks.task("Node Regression Train Pipeline", concurrency, tasks);
    }

    private static HugeDoubleArray createTargets(Graph graph, NodeTranslator nodeTranslator, String targetProperty) {
        var targetNodeProperty = graph.nodeProperties(targetProperty);
        HugeDoubleArray targets = HugeDoubleArray.newArray(graph.nodeCount());

        for (long i = 0; i < graph.nodeCount(); i++) {
            double value = targetNodeProperty.doubleValue(i);
            if (Double.isNaN(value)) {
                throw new IllegalArgumentException(formatWithLocale(
                    "Node with id %d has `%s` target property value `NaN`",
                    nodeTranslator.toOriginalNodeId(i),
                    targetProperty
                ));
            }
            if (Double.isInfinite(value)) {
                throw new IllegalArgumentException(formatWithLocale(
                    "Node with id %d has infinite `%s` target property value",
                    nodeTranslator.toOriginalNodeId(i),
                    targetProperty
                ));
            }
            targets.set(i, value);
        }

        return targets;
    }

    public static NodeRegressionTrain create(
        Log log,
        GraphStore graphStore,
        NodeRegressionTrainingPipeline pipeline,
        NodeRegressionPipelineTrainConfig config,
        NodeFeatureProducer<NodeRegressionPipelineTrainConfig> nodeFeatureProducer,
        ProgressTracker progressTracker,
        TerminationFlag terminationFlag
    ) {
        var nodesGraph = graphStore.getGraph(config.targetNodeLabelIdentifiers(graphStore));
        var nodeTranslator = graphStore.nodeTranslator(nodesGraph.rootNodeMapping());
        pipeline.splitConfig().validateMinNumNodesInSplitSets(nodesGraph);

        return new NodeRegressionTrain(
            log,
            config.concurrency(),
            pipeline,
            config,
            nodeFeatureProducer,
            createTargets(nodesGraph, nodeTranslator, config.targetProperty()),
            nodeTranslator,
            config.metrics(),
            progressTracker,
            terminationFlag
        );
    }

    NodeRegressionTrain(
        Log log,
        Concurrency concurrency,
        NodeRegressionTrainingPipeline pipeline,
        NodeRegressionPipelineTrainConfig trainConfig,
        NodeFeatureProducer<NodeRegressionPipelineTrainConfig> nodeFeatureProducer,
        HugeDoubleArray targets,
        NodeTranslator nodeTranslator,
        List<RegressionMetrics> metrics,
        ProgressTracker progressTracker,
        TerminationFlag terminationFlag
    ) {
        this.log = log;
        this.concurrency = concurrency;
        this.pipeline = pipeline;
        this.trainConfig = trainConfig;
        this.nodeFeatureProducer = nodeFeatureProducer;
        this.nodeTranslator = nodeTranslator;
        this.metrics = metrics;
        this.progressTracker = progressTracker;
        this.targets = targets;
        this.terminationFlag = terminationFlag;
    }

    @Override
    public NodeRegressionTrainResult run() {
        progressTracker.beginSubTask();
        var splitConfig = pipeline.splitConfig();
        var splits = new NodeSplitter(
            log,
            trainConfig.concurrency(),
            nodeTranslator.nodeCount(),
            nodeTranslator::toOriginalNodeId,
            nodeTranslator::toMappedNodeId
        ).split(
            splitConfig.testFraction(),
            splitConfig.validationFolds(),
            trainConfig.randomSeed()
        );

        terminationFlag.assertRunning();

        var trainingStatistics = new TrainingStatistics(metrics);

        var features = nodeFeatureProducer.procedureFeatures(pipeline);

        findBestModelCandidate(splits.outerSplit().trainSet(), metrics, features, trainingStatistics);

        evaluateBestModel(splits.outerSplit(), features, trainingStatistics);

        var retrainedModel = retrainBestModel(
            splits.allTrainingExamples(),
            features,
            trainingStatistics.bestParameters()
        );

        progressTracker.endSubTask();
        return new NodeRegressionTrainResult(retrainedModel, trainingStatistics);
    }

    private void findBestModelCandidate(
        ReadOnlyHugeLongArray trainNodeIds,
        List<RegressionMetrics> metrics,
        Features features,
        TrainingStatistics trainingStatistics
    ) {
        var crossValidation = new CrossValidation<>(
            log,
            progressTracker,
            terminationFlag,
            metrics,
            pipeline.splitConfig().validationFolds(),
            trainConfig.randomSeed(),
            (trainSet, config, metricsHandler, foldProgressTracker) -> trainModel(
                trainSet,
                config,
                features,
                foldProgressTracker
            ),
            (evaluationSet, regressor, scoreConsumer) -> registerMetricScores(
                evaluationSet,
                regressor,
                features,
                scoreConsumer,
                ProgressTracker.NULL_TRACKER
            )

        );

        var modelCandidates = new RandomSearch(
            pipeline.trainingParameterSpace(),
            pipeline.autoTuningConfig().maxTrials(),
            trainConfig.randomSeed()
        );

        crossValidation.selectModel(
            trainNodeIds,
            id -> 0L,
            new TreeSet<>(List.of(0L)),
            trainingStatistics,
            modelCandidates
        );
    }

    private void registerMetricScores(
        ReadOnlyHugeLongArray evaluationSet,
        Regressor regressor,
        Features features,
        MetricConsumer scoreConsumer,
        ProgressTracker evaluationProgressTracker
    ) {
        var localPredictions = HugeDoubleArray.newArray(evaluationSet.size());
        ParallelUtil.parallelForEachNode(
            evaluationSet.size(),
            concurrency,
            terminationFlag,
            idx -> {
                localPredictions.set(idx, regressor.predict(features.get(evaluationSet.get(idx))));
                evaluationProgressTracker.onProgress(1);
            }
        );

        terminationFlag.assertRunning();

        HugeDoubleArray localTargets = HugeDoubleArray.newArray(evaluationSet.size());
        ParallelUtil.parallelForEachNode(
            evaluationSet.size(),
            concurrency,
            terminationFlag,
            idx -> localTargets.set(idx, targets.get(evaluationSet.get(idx)))
        );

        metrics.forEach(metric -> scoreConsumer.consume(metric, metric.compute(localTargets, localPredictions)));
    }

    private void evaluateBestModel(
        TrainingExamplesSplit outerSplit,
        Features features,
        TrainingStatistics trainingStatistics
    ) {
        progressTracker.beginSubTask(/*Train best model*/);
        var bestRegressor = trainModel(
            outerSplit.trainSet(),
            trainingStatistics.bestParameters(),
            features,
            progressTracker
        );
        progressTracker.endSubTask(/*Train best model*/);

        progressTracker.beginSubTask(/*Evaluate on test data*/);

        registerMetricScores(
            outerSplit.trainSet(),
            bestRegressor,
            features,
            trainingStatistics::addOuterTrainScore,
            progressTracker
        );
        var outerTrainMetrics = trainingStatistics.winningModelOuterTrainMetrics();
        log.info(formatWithLocale("Final model metrics on full train set: %s", outerTrainMetrics));

        registerMetricScores(
            outerSplit.testSet(),
            bestRegressor,
            features,
            trainingStatistics::addTestScore,
            progressTracker
        );
        var testMetrics = trainingStatistics.winningModelTestMetrics();
        log.info(formatWithLocale("Final model metrics on test set: %s", testMetrics));

        progressTracker.endSubTask(/*Evaluate on test data*/);
    }

    private Regressor retrainBestModel(
        ReadOnlyHugeLongArray trainSet,
        Features features,
        TrainerConfig bestParameters
    ) {
        progressTracker.beginSubTask(/*Retrain best model*/);
        var retrainedRegressor = trainModel(trainSet, bestParameters, features, progressTracker);
        progressTracker.endSubTask(/*Retrain best model*/);

        return retrainedRegressor;
    }

    private Regressor trainModel(
        ReadOnlyHugeLongArray trainSet,
        TrainerConfig trainerConfig,
        Features features,
        ProgressTracker progressTracker
    ) {
        var trainer = RegressionTrainerFactory.create(
            log,
            trainerConfig,
            terminationFlag,
            progressTracker,
            concurrency,
            trainConfig.randomSeed()
        );

        return trainer.train(features, targets, trainSet);
    }

}
