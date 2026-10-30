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
package org.neo4j.gds.ml.pipeline.linkPipeline.train;

import org.jetbrains.annotations.NotNull;
import org.neo4j.gds.ElementProjection;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodes.IdMap;
import org.neo4j.gds.api.nodes.RootNodeMapping;
import org.neo4j.gds.config.ElementTypeValidator;
import org.neo4j.gds.core.GraphDimensions;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.termination.TerminationFlag;
import org.neo4j.gds.mem.MemoryEstimation;
import org.neo4j.gds.mem.MemoryEstimations;
import org.neo4j.gds.mem.MemoryRange;
import org.neo4j.gds.progress.tasks.LeafTask;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.progress.tasks.Tasks;
import org.neo4j.gds.ml.negativeSampling.NegativeSampler;
import org.neo4j.gds.ml.pipeline.linkPipeline.ExpectedSetSizes;
import org.neo4j.gds.ml.pipeline.linkPipeline.LinkPredictionSplitConfig;
import org.neo4j.gds.ml.splitting.EdgeSplitter;
import org.neo4j.gds.ml.splitting.UndirectedEdgeSplitter;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

import static org.neo4j.gds.ml.pipeline.NonEmptySetValidation.MIN_SET_SIZE;
import static org.neo4j.gds.ml.pipeline.NonEmptySetValidation.MIN_TEST_COMPLEMENT_SET_SIZE;
import static org.neo4j.gds.ml.pipeline.NonEmptySetValidation.MIN_TRAIN_SET_SIZE;
import static org.neo4j.gds.ml.pipeline.NonEmptySetValidation.validateRelSetSize;
import static org.neo4j.gds.utils.StringFormatting.formatWithLocale;

public class LinkPredictionRelationshipSampler {
    private final Log log;

    private final LinkPredictionSplitConfig splitConfig;
    private final LinkPredictionTrainConfig trainConfig;
    private final ProgressTracker progressTracker;

    private final TerminationFlag terminationFlag;

    private final GraphStore graphStore;

    public LinkPredictionRelationshipSampler(
        Log log,
        GraphStore graphStore,
        LinkPredictionSplitConfig splitConfig,
        LinkPredictionTrainConfig trainConfig,
        ProgressTracker progressTracker,
        TerminationFlag terminationFlag
    ) {
        this.log = log;
        this.graphStore = graphStore;
        this.splitConfig = splitConfig;
        this.trainConfig = trainConfig;
        this.progressTracker = progressTracker;
        this.terminationFlag = terminationFlag;
    }

    @NotNull
    static LeafTask progressTask(Concurrency concurrency, ExpectedSetSizes sizes) {
        return Tasks.leaf(
            "Split relationships",
            concurrency,
            sizes.trainSize() + sizes.featureInputSize() + sizes.testSize() + sizes.testComplementSize()
        );
    }

    public void splitAndSampleRelationships(
        Optional<String> relationshipWeightProperty
    ) {
        progressTracker.beginSubTask(/*Split relationships*/);

        splitConfig.validateAgainstGraphStore(graphStore, trainConfig.internalTargetRelationshipType());

        if (trainConfig.sourceNodeLabel().equals(ElementProjection.PROJECT_ALL) || trainConfig.targetNodeLabel()
            .equals(ElementProjection.PROJECT_ALL)) {
            log.warn(
                formatWithLocale(
                    "Using %s for the `sourceNodeLabel` or `targetNodeLabel` results in not ideal negative link sampling.",
                    ElementProjection.PROJECT_ALL
                )
            );
        }

        var testComplementRelationshipType = splitConfig.testComplementRelationshipType();

        var sourceLabels = ElementTypeValidator.resolve(graphStore, List.of(trainConfig.sourceNodeLabel()));
        var targetLabels = ElementTypeValidator.resolve(graphStore, List.of(trainConfig.targetNodeLabel()));
        var sourceNodes = graphStore.getGraph(sourceLabels).rootNodeMapping();
        var targetNodes = graphStore.getGraph(targetLabels).rootNodeMapping();
        Collection<NodeLabel> sourceAndTargetNodeLabels = trainConfig.nodeLabelIdentifiers(graphStore);
        var graph = graphStore.getGraph(
            sourceAndTargetNodeLabels,
            trainConfig.internalRelationshipTypes(graphStore),
            relationshipWeightProperty
        );

        // Relationship sets: test, train, feature-input, test-complement. The nodes are always the same.
        // 1. Split base graph into test, test-complement
        terminationFlag.assertRunning();
        var testSplitResult = split(
            sourceNodes,
            targetNodes,
            graph,
            relationshipWeightProperty,
            splitConfig.testRelationshipType(),
            splitConfig.testComplementRelationshipType(),
            splitConfig.testFraction()
        );
        // 2. Split test-complement into (labeled) train and feature-input.
        var testComplementGraph = graphStore.getGraph(
            sourceAndTargetNodeLabels,
            List.of(splitConfig.testComplementRelationshipType()),
            relationshipWeightProperty
        );

        terminationFlag.assertRunning();
        var trainSplitResult = split(
            sourceNodes,
            targetNodes,
            testComplementGraph,
            relationshipWeightProperty,
            splitConfig.trainRelationshipType(),
            splitConfig.featureInputRelationshipType(),
            splitConfig.trainFraction()
        );

        // 3. add negative examples to test and train
        NegativeSampler negativeSampler = NegativeSampler.of(
            graphStore,
            graph,
            sourceAndTargetNodeLabels,
            splitConfig.negativeRelationshipType(),
            splitConfig.negativeSamplingRatio(),
            testSplitResult.selectedRelCount(),
            trainSplitResult.selectedRelCount(),
            sourceNodes,
            targetNodes,
            sourceLabels,
            targetLabels,
            trainConfig.randomSeed()
        );

        terminationFlag.assertRunning();
        negativeSampler.produceNegativeSamples(testSplitResult.selectedRels(), trainSplitResult.selectedRels());

        // 4. Update graphStore with (positive+negative) 'TEST' and 'TRAIN' edges
        graphStore.addRelationshipType(testSplitResult.selectedRels().build());
        graphStore.addRelationshipType(trainSplitResult.selectedRels().build());

        validateTestSplit(graphStore);
        validateTrainSplit(graphStore);
        graphStore.deleteRelationships(testComplementRelationshipType);

        progressTracker.endSubTask(/*Split relationships*/);
    }

    private EdgeSplitter.SplitResult split(
        RootNodeMapping sourceNodes,
        RootNodeMapping targetNodes,
        Graph graph,
        Optional<String> relationshipWeightProperty,
        RelationshipType selectedRelType,
        RelationshipType remainingRelType,
        double selectedFraction
    ) {
        if (!graph.schema().isUndirected()) {
            throw new IllegalArgumentException("EdgeSplitter requires graph to be UNDIRECTED");
        }
        var splitter = new UndirectedEdgeSplitter(
            trainConfig.randomSeed(),
            graphStore.nodeCount(),
            sourceNodes,
            targetNodes,
            selectedRelType,
            remainingRelType,
            trainConfig.concurrency()
        );

        var splitResult = splitter.splitPositiveExamples(
            graph,
            selectedFraction,
            relationshipWeightProperty
        );

        var remainingRels = splitResult.remainingRels().build();
        graphStore.addRelationshipType(remainingRels);

        return splitResult;
    }


    private void validateTestSplit(GraphStore graphStore) {
        validateRelSetSize(
            graphStore.relationshipCount(splitConfig.testRelationshipType()),
            MIN_SET_SIZE,
            "test",
            "`testFraction` is too low"
        );
        validateRelSetSize(
            graphStore.relationshipCount(splitConfig.testComplementRelationshipType()),
            MIN_TEST_COMPLEMENT_SET_SIZE,
            "test-complement",
            "`testFraction` is too high"
        );
    }

    private void validateTrainSplit(GraphStore graphStore) {
        // needs to validate these here as the filter can reduce the actual set size from the expected set size
        validateRelSetSize(
            graphStore.relationshipCount(splitConfig.trainRelationshipType()),
            MIN_TRAIN_SET_SIZE,
            "train",
            "`trainFraction` is too low"
        );
        validateRelSetSize(
            graphStore.relationshipCount(splitConfig.featureInputRelationshipType()),
            MIN_SET_SIZE,
            "feature-input",
            "`trainFraction` is too high"
        );
        validateRelSetSize(
            graphStore.relationshipCount(splitConfig.trainRelationshipType()) / splitConfig.validationFolds(),
            MIN_SET_SIZE,
            "validation",
            "`validationFolds` is too high or the `trainFraction` too low"
        );
    }

    static MemoryEstimation splitEstimation(
        LinkPredictionSplitConfig splitConfig,
        String targetRelationshipType,
        Optional<String> relationshipWeight
    ) {
        var checkTargetRelType = targetRelationshipType.equals(ElementProjection.PROJECT_ALL)
            ? RelationshipType.ALL_RELATIONSHIPS
            : RelationshipType.of(targetRelationshipType);

        return MemoryEstimations.builder("Split relationships")
            .add(
                estimatePositiveRelations(
                    checkTargetRelType,
                    splitConfig.testFraction(),
                    splitConfig.trainFraction(),
                    relationshipWeight
                )
            )
            .add(
                estimateNegativeSampling(
                    checkTargetRelType,
                    splitConfig.testFraction(),
                    splitConfig.trainFraction(),
                    splitConfig.negativeSamplingRatio(),
                    splitConfig.negativeRelationshipType().map(RelationshipType::of)
                )
            )
            .build();
    }

    private static MemoryEstimation estimatePositiveRelations(
        RelationshipType relationshipType,
        double testFraction,
        double trainFraction,
        Optional<String> relationshipWeight
    ) {
        var pessimisticSizePerRel = relationshipWeight.isPresent()
            ? Double.BYTES + 2 * Long.BYTES
            : 2 * Long.BYTES;

        return MemoryEstimations.builder("Relationship splitter")
            .perGraphDimension("Test and train positive relationships", (graphDimensions, threads) -> {
                var testAndTrainRelCount = (long) (graphDimensions.estimatedRelCount(
                    List.of(relationshipType)
                ) * (testFraction + trainFraction - testFraction * trainFraction));
                //selectedRelBuilders are directed
                return MemoryRange.of(testAndTrainRelCount / 2).times(pessimisticSizePerRel);
            })
            .perGraphDimension("Feature input relationships", (graphDimensions, threads) -> {
                var featureInputRelCount = (long) (graphDimensions
                    .estimatedRelCount(List.of(relationshipType)) * (1 - testFraction) * (1 - trainFraction));
                //remainingRelBuilder is undirected
                return MemoryRange.of(featureInputRelCount).times(pessimisticSizePerRel);
            })
            .build();
    }


    private static MemoryEstimation estimateNegativeSampling(
        RelationshipType relationshipType,
        double testFraction,
        double trainFraction,
        double negativeSamplingRatio,
        Optional<RelationshipType> negativeRelationshipType
    ) {
        var sizePerRel = Double.BYTES + 2 * Long.BYTES;

        return MemoryEstimations.builder("Relationship splitter")
            .perGraphDimension("Negative relationships", (graphDimensions, threads) -> {
                var negativeRelCount = estimateNegativeRelCount(
                    graphDimensions,
                    relationshipType,
                    testFraction,
                    trainFraction,
                    negativeSamplingRatio,
                    negativeRelationshipType
                );
                //selectedRelBuilders are directed
                return MemoryRange.of(negativeRelCount / 2).times(sizePerRel);
            })
            .build();
    }

    private static long estimateNegativeRelCount(
        GraphDimensions graphDimensions,
        RelationshipType relationshipType,
        double testFraction,
        double trainFraction,
        double negativeSamplingRatio,
        Optional<RelationshipType> negativeRelationshipType
    ) {
        if (negativeRelationshipType.isPresent()) {
            return graphDimensions.estimatedRelCount(List.of(negativeRelationshipType.get()));
        } else {
            var testAndTrainPositiveRelCount = graphDimensions.estimatedRelCount(
                List.of(relationshipType)
            ) * (testFraction + trainFraction - testFraction * trainFraction);
            return (long) (testAndTrainPositiveRelCount * negativeSamplingRatio);
        }
    }
}
