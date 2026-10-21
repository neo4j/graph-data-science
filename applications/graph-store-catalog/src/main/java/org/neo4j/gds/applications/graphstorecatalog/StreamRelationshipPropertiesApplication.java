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

import org.apache.commons.lang3.tuple.Triple;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodeproperties.ValueType;
import org.neo4j.gds.applications.algorithms.machinery.RequestScopedDependencies;
import org.neo4j.gds.progress.logging.LoggerForProgressTracking;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.progress.tracking.TaskProgressTracker;
import org.neo4j.gds.progress.tasks.Tasks;
import org.neo4j.gds.logging.Log;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.function.DoubleFunction;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;

public class StreamRelationshipPropertiesApplication {
    private final Log log;
    private final LoggerForProgressTracking loggerForProgressTracking;

    protected StreamRelationshipPropertiesApplication(Log log, LoggerForProgressTracking loggerForProgressTracking) {
        this.log = log;
        this.loggerForProgressTracking = loggerForProgressTracking;
    }

    <T> Stream<T> compute(
        RequestScopedDependencies requestScopedDependencies,
        GraphStore graphStore,
        GraphStreamRelationshipPropertiesConfig configuration,
        boolean usesPropertyNameColumn,
        GraphStreamRelationshipPropertyOrPropertiesResultProducer<T> outputMarshaller
    ) {
        Collection<RelationshipType> validRelationshipTypes = configuration.validRelationshipTypes(graphStore);

        var relationshipPropertyKeysAndValues = validRelationshipTypes
            .stream()
            .flatMap(relType -> configuration.relationshipProperties()
                .stream()
                .filter(propertyKey -> graphStore.hasRelationshipProperty(relType, propertyKey))
                .map(propertyKey -> Triple.of(
                    relType,
                    propertyKey,
                    graphStore.getGraph(relType, Optional.of(propertyKey))
                ))
            )
            .collect(Collectors.toList());

        var task = Tasks.leaf(
            "Graph :: RelationshipProperties :: Stream",
            configuration.concurrency(),
            graphStore.nodeCount() * relationshipPropertyKeysAndValues.size()
        );

        var jobId = configuration.jobId();
        var taskRegistry = requestScopedDependencies.taskRegistryFactory().newInstance(jobId);

        var taskProgressTracker = TaskProgressTracker.create(
            log,
            loggerForProgressTracking,
            task,
            configuration.concurrency(),
            requestScopedDependencies.correlationId(),
            taskRegistry
        );

        return computeWithProgressTracking(
            graphStore,
            usesPropertyNameColumn,
            outputMarshaller,
            taskProgressTracker,
            relationshipPropertyKeysAndValues
        );
    }

    <T> Stream<T> computeWithProgressTracking(
        GraphStore graphStore,
        boolean usesPropertyNameColumn,
        GraphStreamRelationshipPropertyOrPropertiesResultProducer<T> outputMarshaller,
        ProgressTracker taskProgressTracker,
        List<Triple<RelationshipType, String, Graph>> relationshipPropertyKeysAndValues
    ) {
        taskProgressTracker.beginSubTask();

        return computeRelationshipPropertyStream(
            graphStore,
            usesPropertyNameColumn,
            outputMarshaller,
            relationshipPropertyKeysAndValues
        ).onClose(taskProgressTracker::endSubTask);
    }

    <T> Stream<T> computeRelationshipPropertyStream(
        GraphStore graphStore,
        boolean usesPropertyNameColumn,
        GraphStreamRelationshipPropertyOrPropertiesResultProducer<T> outputMarshaller,
        List<Triple<RelationshipType, String, Graph>> relationshipPropertyKeysAndValues
    ) {
        return LongStream
            .range(0, graphStore.nodeCount())
            .mapToObj(nodeId -> relationshipPropertyKeysAndValues.stream().flatMap(relTypeAndPropertyKeyAndValues -> {
                ValueType valueType = graphStore.relationshipPropertyType(relTypeAndPropertyKeyAndValues.getMiddle());
                DoubleFunction<Number> convertProperty = valueType == ValueType.DOUBLE
                    ? property -> property
                    : property -> (long) property;

                var relationshipType = relTypeAndPropertyKeyAndValues.getLeft().name();
                var propertyName = usesPropertyNameColumn ? relTypeAndPropertyKeyAndValues.getMiddle() : null;

                var graph = relTypeAndPropertyKeyAndValues.getRight();
                var nodeTranslator = graphStore.nodeTranslator(graph.rootNodeMapping());
                var originalSourceId = nodeTranslator.toOriginalNodeId(nodeId);
                return graph
                    .streamRelationships(nodeId, Double.NaN)
                    .map(relationshipCursor -> {
                        var originalTargetId = nodeTranslator.toOriginalNodeId(relationshipCursor.targetId());
                        Number propertyValue = convertProperty.apply(relationshipCursor.property());
                        return outputMarshaller.produce(
                            originalSourceId,
                            originalTargetId,
                            relationshipType,
                            propertyName,
                            propertyValue
                        );
                    });
            })).flatMap(Function.identity());
    }
}
