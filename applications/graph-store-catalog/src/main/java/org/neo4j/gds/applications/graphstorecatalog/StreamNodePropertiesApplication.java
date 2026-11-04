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
package org.neo4j.gds.applications.graphstorecatalog;

import org.apache.commons.lang3.tuple.Pair;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodes.LabelInformation;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.api.properties.nodes.NodePropertyValues;
import org.neo4j.gds.applications.algorithms.machinery.RequestScopedDependencies;
import org.neo4j.gds.progress.logging.LoggerForProgressTracking;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.progress.tracking.TaskProgressTracker;
import org.neo4j.gds.progress.tasks.Tasks;
import org.neo4j.gds.logging.Log;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;

public class StreamNodePropertiesApplication {
    private final Log log;
    private final LoggerForProgressTracking loggerForProgressTracking;

    protected StreamNodePropertiesApplication(Log log, LoggerForProgressTracking loggerForProgressTracking) {
        this.log = log;
        this.loggerForProgressTracking = loggerForProgressTracking;
    }

    /*
     * Handy-ish interface for caller, and we just do some intrinsic parameter extraction,
     * then call again to a more specific method. Complexity hiding.
     */
    <T> Stream<T> compute(
        RequestScopedDependencies requestScopedDependencies,
        GraphStore graphStore,
        GraphExportNodePropertiesConfig configuration,
        boolean usesPropertyNameColumn,
        GraphStreamNodePropertyOrPropertiesResultProducer<T> outputMarshaller
    ) {
        var nodeLabels = configuration.validNodeLabels(graphStore);

        var subGraph = graphStore.getGraph(nodeLabels, graphStore.relationshipTypes(), Optional.empty());
        var nodeTranslator = graphStore.nodeTranslator(subGraph.rootNodeMapping());

        var nodePropertyKeysAndValues = configuration.nodeProperties()
            .stream()
            .map(propertyKey -> Pair.of(propertyKey, subGraph.nodeProperties(propertyKey)))
            .collect(Collectors.toList());

        return _compute(
            requestScopedDependencies,
            configuration,
            subGraph.labelInformation(),
            nodeTranslator,
            nodePropertyKeysAndValues,
            usesPropertyNameColumn,
            outputMarshaller
        );
    }

    private <T> Stream<T> _compute(
        RequestScopedDependencies requestScopedDependencies,
        GraphExportNodePropertiesConfig configuration,
        LabelInformation nodeLabels,
        NodeTranslator nodeTranslator,
        Collection<Pair<String, NodePropertyValues>> nodePropertyKeysAndValues,
        boolean usesPropertyNameColumn,
        GraphStreamNodePropertyOrPropertiesResultProducer<T> outputMarshaller
    ) {
        var task = Tasks.leaf(
            "Graph :: NodeProperties :: Stream",
            configuration.concurrency(),
            nodeTranslator.nodeCount() * nodePropertyKeysAndValues.size()
        );

        var jobId = configuration.jobId();
        var taskRegistry = requestScopedDependencies.taskRegistryFactory().newInstance(jobId);

        var progressTracker = TaskProgressTracker.create(
            log,
            loggerForProgressTracking,
            task,
            configuration.concurrency(),
            requestScopedDependencies.correlationId(),
            taskRegistry
        );

        return computeWithProgressTracking(
            configuration,
            nodeLabels,
            nodeTranslator,
            nodePropertyKeysAndValues,
            usesPropertyNameColumn,
            progressTracker,
            outputMarshaller
        );
    }

    <T> Stream<T> computeWithProgressTracking(
        GraphExportNodePropertiesConfig configuration,
        LabelInformation nodeLabels,
        NodeTranslator nodeTranslator,
        Collection<Pair<String, NodePropertyValues>> nodePropertyKeysAndValues,
        boolean usesPropertyNameColumn,
        ProgressTracker progressTracker,
        GraphStreamNodePropertyOrPropertiesResultProducer<T> outputMarshaller
    ) {
        // matches the onclose later - we keep this pair in same scope
        progressTracker.beginSubTask();


        return computeNodePropertyStream(
            configuration,
            nodeLabels,
            nodeTranslator,
            nodePropertyKeysAndValues,
            usesPropertyNameColumn,
            progressTracker,
            outputMarshaller
        ).onClose(progressTracker::endSubTask);
    }

    <T> Stream<T> computeNodePropertyStream(
        GraphExportNodePropertiesConfig configuration,
        LabelInformation nodeLabels,
        NodeTranslator nodeTranslator,
        Collection<Pair<String, NodePropertyValues>> nodePropertyKeysAndValues,
        boolean usesPropertyNameColumn,
        ProgressTracker progressTracker,
        GraphStreamNodePropertyOrPropertiesResultProducer<T> outputMarshaller
    ) {
        Function<Long, List<String>> nodeLabelsFn = configuration.listNodeLabels()
            ? nodeId -> nodeLabels.nodeLabelsForNodeId(nodeId)
                .stream()
                .map(NodeLabel::name)
                .collect(Collectors.toList())
            : __ -> Collections.emptyList();

        return LongStream.range(0, nodeTranslator.nodeCount())
            .boxed()
            .flatMap(nodeId -> {
                var originalId = nodeTranslator.toOriginalNodeId(nodeId);

                return nodePropertyKeysAndValues.stream().map(propertyKeyAndValues -> {
                    progressTracker.onProgress();

                    return outputMarshaller.produce(
                        originalId,
                        usesPropertyNameColumn ? propertyKeyAndValues.getKey() : null,
                        propertyKeyAndValues.getValue().getObject(nodeId),
                        nodeLabelsFn.apply(nodeId)
                    );
                }
                );
            }
            );
    }
}
