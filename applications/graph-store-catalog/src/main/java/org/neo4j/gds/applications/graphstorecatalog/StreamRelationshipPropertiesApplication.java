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

import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodeproperties.ValueType;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.applications.algorithms.machinery.RequestScopedDependencies;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.progress.logging.LoggerForProgressTracking;
import org.neo4j.gds.progress.tasks.Tasks;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.progress.tracking.TaskProgressTracker;

import java.util.Collection;
import java.util.Optional;
import java.util.function.DoubleFunction;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;

public class StreamRelationshipPropertiesApplication {
    private final Log log;
    private final LoggerForProgressTracking loggerForProgressTracking;

    record RelationshipPropertyGraph(
        String relationshipType,
        String relationshipProperty,
        DoubleFunction<Number> convertPropertyFn,
        Graph graph,
        NodeTranslator nodeTranslator
    ) {
    }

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

        var relationshipPropertyGraphs = validRelationshipTypes
            .stream()
            .flatMap(relType -> configuration.relationshipProperties()
                .stream()
                .filter(propertyKey -> graphStore.hasRelationshipProperty(relType, propertyKey))
                .map(propertyKey -> {
                        var graph = graphStore.getGraph(relType, Optional.of(propertyKey));
                        var nodeTranslator = graphStore.nodeTranslator(graph.rootNodeMapping());
                        DoubleFunction<Number> convertPropertyFn = graphStore.relationshipPropertyType(propertyKey) == ValueType.DOUBLE
                            ? property -> property
                            : property -> (long) property;

                        return new RelationshipPropertyGraph(
                            relType.name(),
                            propertyKey,
                            convertPropertyFn,
                            graph,
                            nodeTranslator
                        );
                    }
                )
            )
            .collect(Collectors.toList());

        var task = Tasks.leaf(
            "Graph :: RelationshipProperties :: Stream",
            configuration.concurrency(),
            graphStore.nodeCount() * relationshipPropertyGraphs.size()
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
            relationshipPropertyGraphs
        );
    }

    <T> Stream<T> computeWithProgressTracking(
        GraphStore graphStore,
        boolean usesPropertyNameColumn,
        GraphStreamRelationshipPropertyOrPropertiesResultProducer<T> outputMarshaller,
        ProgressTracker taskProgressTracker,
        Collection<RelationshipPropertyGraph> relationshipPropertyGraphs
    ) {
        taskProgressTracker.beginSubTask();

        return computeRelationshipPropertyStream(
            graphStore,
            usesPropertyNameColumn,
            outputMarshaller,
            relationshipPropertyGraphs
        ).onClose(taskProgressTracker::endSubTask);
    }

    <T> Stream<T> computeRelationshipPropertyStream(
        GraphStore graphStore,
        boolean usesPropertyNameColumn,
        GraphStreamRelationshipPropertyOrPropertiesResultProducer<T> outputMarshaller,
        Collection<RelationshipPropertyGraph> relationshipPropertyGraphs
    ) {
        return LongStream
            .range(0, graphStore.nodeCount())
            .mapToObj(nodeId -> relationshipPropertyGraphs.stream().flatMap(relationshipPropertyGraph -> {
                var relationshipType = relationshipPropertyGraph.relationshipType();
                var propertyName = usesPropertyNameColumn ? relationshipPropertyGraph.relationshipProperty() : null;
                var convertPropertyFn = relationshipPropertyGraph.convertPropertyFn();

                var graph = relationshipPropertyGraph.graph();
                var nodeTranslator = relationshipPropertyGraph.nodeTranslator();

                var originalSourceId = nodeTranslator.toOriginalNodeId(nodeId);
                return graph
                    .streamRelationships(nodeId, Double.NaN)
                    .map(relationshipCursor -> {
                        var originalTargetId = nodeTranslator.toOriginalNodeId(relationshipCursor.targetId());
                        var propertyValue = convertPropertyFn.apply(relationshipCursor.property());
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
