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

import org.neo4j.gds.Aggregation;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.ResultStoreEntry;
import org.neo4j.gds.api.nodes.RootNodeMapping;
import org.neo4j.gds.applications.algorithms.machinery.WriteStep;
import org.neo4j.gds.applications.algorithms.metadata.RelationshipsWritten;
import org.neo4j.gds.core.JobId;
import org.neo4j.gds.core.concurrency.ParallelUtil;
import org.neo4j.gds.core.huge.SingleTypeRelationshipIterator;
import org.neo4j.gds.core.loading.GraphResources;
import org.neo4j.gds.core.loading.construction.GraphFactory;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.ml.linkmodels.LinkPredictionResult;

import java.util.List;

class LinkPredictionPipelineWriteToResultStoreStep implements
    WriteStep<LinkPredictionResult, LinkPredictionPredictWriteMetadata> {
    private final Log log;
    private final LinkPredictionPredictPipelineWriteConfig configuration;
    private final org.neo4j.gds.termination.TerminationFlag terminationFlag;
    private final TrainedLPPipelineModel trainedLPPipelineModel;

    LinkPredictionPipelineWriteToResultStoreStep(
        Log log,
        LinkPredictionPredictPipelineWriteConfig configuration,
        org.neo4j.gds.termination.TerminationFlag terminationFlag,
        TrainedLPPipelineModel trainedLPPipelineModel
    ) {
        this.log = log;
        this.configuration = configuration;
        this.terminationFlag = terminationFlag;
        this.trainedLPPipelineModel = trainedLPPipelineModel;
    }

    @Override
    public LinkPredictionPredictWriteMetadata execute(
        GraphResources graphResources,
        LinkPredictionResult result,
        JobId jobId
    ) {
        var model = trainedLPPipelineModel.get(
            configuration.modelName(),
            configuration.username()
        );

        var lpGraphStoreFilter = LPGraphStoreFilterFactory.generate(
            log,
            model.trainConfig(),
            configuration,
            graphResources.graphStore()
        );

        var filteredGraph = graphResources.graphStore().getGraph(lpGraphStoreFilter.predictNodeLabels());
        var rootNodeMapping = filteredGraph.rootNodeMapping();
        var relationshipsBuilder = GraphFactory.initRelationshipsBuilder()
            .nodeCount(rootNodeMapping.rootNodeCount())
            .relationshipType(RelationshipType.of(configuration.writeRelationshipType()))
            .propertyConfigs(List.of(new GraphFactory.PropertyConfig(configuration.writeProperty(), Aggregation.NONE)))
            .concurrency(configuration.concurrency())
            .build();

        var histogram = readyHistogram(true);

        ParallelUtil.parallelStreamConsume(
            result.stream(),
            configuration.concurrency(),
            terminationFlag,
            stream -> stream.forEach(predictedLink -> {
                relationshipsBuilder.addFromInternal(
                    rootNodeMapping.toRootNodeId(predictedLink.sourceId()),
                    rootNodeMapping.toRootNodeId(predictedLink.targetId()),
                    predictedLink.probability()
                );
                histogram.onPredictedLink(predictedLink.probability());
            })
        );

        var relationships = relationshipsBuilder.build();

        graphResources.resultStore()
            .add(
                jobId,
                new ResultStoreEntry.RelationshipsFromGraph(
                    configuration.writeRelationshipType(),
                    configuration.writeProperty(),
                    // the predicted relationships use root node ids
                    SingleTypeRelationshipIterator.exportRelationships(
                        relationships,
                        RootNodeMapping.identity(rootNodeMapping.rootNodeCount())
                    ),
                    graphResources.graphStore().nodeTranslator()
                )
            );

        return new LinkPredictionPredictWriteMetadata(
            new RelationshipsWritten(relationships.count()),
            histogram.finalise()
        );
    }

    private GdsHistogram readyHistogram(boolean shouldProduceHistogram) {
        if (shouldProduceHistogram) return new HdrBackedGdsHistogram();

        return GdsHistogram.DISABLED;
    }
}
