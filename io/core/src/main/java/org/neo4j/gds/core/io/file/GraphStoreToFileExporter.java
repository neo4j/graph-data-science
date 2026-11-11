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
package org.neo4j.gds.core.io.file;

import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.Input;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.api.nodes.OriginalIdSpace;
import org.neo4j.gds.core.JobId;
import org.neo4j.gds.core.RequestCorrelationId;
import org.neo4j.gds.core.concurrency.ParallelUtil;
import org.neo4j.gds.core.concurrency.RunWithConcurrency;
import org.neo4j.gds.core.io.GraphStoreExporter;
import org.neo4j.gds.core.io.GraphStoreInput;
import org.neo4j.gds.core.io.IdentifierMapper;
import org.neo4j.gds.core.io.NeoNodeProperties;
import org.neo4j.gds.core.io.schema.NodeSchemaVisitor;
import org.neo4j.gds.core.io.schema.RelationshipSchemaVisitor;
import org.neo4j.gds.core.io.schema.SimpleVisitor;
import org.neo4j.gds.core.loading.Capabilities;
import org.neo4j.gds.progress.registration.TaskRegistryFactory;
import org.neo4j.gds.progress.logging.LoggerForProgressTracking;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.progress.tasks.Task;
import org.neo4j.gds.progress.tracking.TaskProgressTracker;
import org.neo4j.gds.progress.tasks.Tasks;
import org.neo4j.gds.logging.Log;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

public class GraphStoreToFileExporter extends GraphStoreExporter {
    private final Log log;
    private final LoggerForProgressTracking loggerForProgressTracking;
    private final GraphStoreToFileExporterParameters parameters;
    private final VisitorProducer<NodeVisitor> nodeVisitorSupplier;
    private final VisitorProducer<RelationshipVisitor> relationshipVisitorSupplier;

    private final Supplier<SingleRowVisitor<String>> userInfoVisitorSupplier;
    private final Supplier<SingleRowVisitor<GraphInfo>> graphInfoVisitorSupplier;
    private final Supplier<NodeSchemaVisitor> nodeSchemaVisitorSupplier;
    private final Supplier<SimpleVisitor<Map.Entry<NodeLabel, String>>> labelMappingVisitorSupplier;
    private final Supplier<SimpleVisitor<Map.Entry<RelationshipType, String>>> typeMappingVisitorSupplier;

    private final Supplier<RelationshipSchemaVisitor> relationshipSchemaVisitorSupplier;
    private final Supplier<SimpleWriter<Capabilities>> graphCapabilitiesWriterSupplier;

    private final RequestCorrelationId requestCorrelationId;
    private final JobId jobId;
    private final TaskRegistryFactory taskRegistryFactory;
    private final String rootTaskName;

    public GraphStoreToFileExporter(
        Log log,
        LoggerForProgressTracking loggerForProgressTracking,
        GraphStore graphStore,
        GraphStoreToFileExporterParameters parameters,
        Optional<NeoNodeProperties> neoNodeProperties,
        IdentifierMapper<NodeLabel> nodeLabelMapping,
        IdentifierMapper<RelationshipType> relationshipTypeMapping,
        Supplier<SingleRowVisitor<String>> userInfoVisitorSupplier,
        Supplier<SingleRowVisitor<GraphInfo>> graphInfoVisitorSupplier,
        Supplier<NodeSchemaVisitor> nodeSchemaVisitorSupplier,
        Supplier<SimpleVisitor<Map.Entry<NodeLabel, String>>> labelMappingVisitorSupplier,
        Supplier<SimpleVisitor<Map.Entry<RelationshipType, String>>> typeMappingVisitorSupplier,
        Supplier<RelationshipSchemaVisitor> relationshipSchemaVisitorSupplier,
        Supplier<SimpleWriter<Capabilities>> graphCapabilitiesWriterSupplier,
        VisitorProducer<NodeVisitor> nodeVisitorSupplier,
        VisitorProducer<RelationshipVisitor> relationshipVisitorSupplier,
        RequestCorrelationId requestCorrelationId,
        JobId jobId,
        TaskRegistryFactory taskRegistryFactory,
        String rootTaskName
    ) {
        super(
            graphStore,
            neoNodeProperties,
            nodeLabelMapping,
            relationshipTypeMapping,
            parameters.defaultRelationshipType(),
            parameters.concurrency(),
            parameters.batchSize()
        );
        this.log = log;
        this.loggerForProgressTracking = loggerForProgressTracking;
        this.parameters = parameters;
        this.nodeVisitorSupplier = nodeVisitorSupplier;
        this.relationshipVisitorSupplier = relationshipVisitorSupplier;
        this.userInfoVisitorSupplier = userInfoVisitorSupplier;
        this.graphInfoVisitorSupplier = graphInfoVisitorSupplier;
        this.nodeSchemaVisitorSupplier = nodeSchemaVisitorSupplier;
        this.labelMappingVisitorSupplier = labelMappingVisitorSupplier;
        this.typeMappingVisitorSupplier = typeMappingVisitorSupplier;
        this.relationshipSchemaVisitorSupplier = relationshipSchemaVisitorSupplier;
        this.graphCapabilitiesWriterSupplier = graphCapabilitiesWriterSupplier;
        this.requestCorrelationId = requestCorrelationId;
        this.jobId = jobId;
        this.taskRegistryFactory = taskRegistryFactory;
        this.rootTaskName = rootTaskName;
    }

    @Override
    protected void export(GraphStoreInput graphStoreInput) {
        var progressTracker = createProgressTracker(graphStoreInput);
        var pbiInput = graphStoreInput.toInput();
        try {
            progressTracker.beginSubTask(/*Csv export*/);
            exportUserName();
            exportGraphInfo(graphStoreInput);
            exportNodeSchema(graphStoreInput);
            exportRelationshipSchema(graphStoreInput);
            exportGraphCapabilities(graphStoreInput);
            exportNodeLabelMapping(graphStoreInput);
            exportRelationshipTypeMapping(graphStoreInput);
            exportNodes(pbiInput, progressTracker);
            exportRelationships(pbiInput, progressTracker);
        } catch (Exception e) {
            // as the tracker is created in this method
            progressTracker.endSubTaskWithFailure();
            throw e;
        }
        progressTracker.endSubTask();
    }

    @Override
    protected IdExportMapping idExportMapping(GraphStore graphStore) {
        return OriginalIdExportMapping.of(graphStore.nodeTranslator(), graphStore.originalIdSpace());
    }

    private ProgressTracker createProgressTracker(GraphStoreInput graphStoreInput) {
        var graphInfo = graphStoreInput.metaDataStore().graphInfo();

        var importTasks = new ArrayList<Task>();
        importTasks.add(Tasks.leaf("Export nodes", concurrency, graphInfo.nodeCount()));
        importTasks.add(Tasks.leaf(
            "Export relationships",
            concurrency, graphInfo.relationshipTypeCounts().values().stream().mapToLong(Long::longValue).sum()
        ));

        var task = Tasks.task(rootTaskName + " export", concurrency, importTasks);

        var taskRegistry = taskRegistryFactory.newInstance(jobId);

        return TaskProgressTracker.create(
            log,
            loggerForProgressTracking,
            task,
            concurrency,
            requestCorrelationId,
            taskRegistry
        );
    }

    private void exportNodes(
        Input graphStoreInput,
        ProgressTracker progressTracker
    ) {
        progressTracker.beginSubTask();
        var nodeInput = graphStoreInput.nodes(Collector.EMPTY);
        var nodeInputIterator = nodeInput.iterator();

        var tasks = ParallelUtil.tasks(
            concurrency,
            (index) -> new ElementImportRunner<>(nodeVisitorSupplier.apply(index), nodeInputIterator, progressTracker)
        );

        RunWithConcurrency.builder()
            .concurrency(concurrency)
            .tasks(tasks)
            .run();
        progressTracker.endSubTask();
    }

    private void exportRelationships(
        Input graphStoreInput,
        ProgressTracker progressTracker
    ) {
        progressTracker.beginSubTask();
        var relationshipInput = graphStoreInput.relationships(Collector.EMPTY);
        var relationshipInputIterator = relationshipInput.iterator();

        var tasks = ParallelUtil.tasks(
            concurrency,
            (index) -> new ElementImportRunner<>(
                relationshipVisitorSupplier.apply(index),
                relationshipInputIterator,
                progressTracker
            )
        );

        RunWithConcurrency.builder()
            .concurrency(concurrency)
            .tasks(tasks)
            .mayInterruptIfRunning(false)
            .run();
        progressTracker.endSubTask();
    }

    private void exportUserName() {
        try (var userInfoVisitor = userInfoVisitorSupplier.get()) {
            userInfoVisitor.export(parameters.username());
        }
    }

    private void exportGraphInfo(GraphStoreInput graphStoreInput) {
        GraphInfo graphInfo = graphStoreInput.metaDataStore().graphInfo();
        try (var graphInfoVisitor = graphInfoVisitorSupplier.get()) {
            graphInfoVisitor.export(graphInfo);
        }
    }

    private void exportNodeSchema(GraphStoreInput graphStoreInput) {
        var nodeSchema = graphStoreInput.metaDataStore().nodeSchema();
        try (var nodeSchemaVisitor = nodeSchemaVisitorSupplier.get()) {
            nodeSchema.entries().forEach((nodeLabel, propertySchemas) -> {
               if (propertySchemas.isEmpty()) {
                   nodeSchemaVisitor.nodeLabel(nodeLabel);
                   nodeSchemaVisitor.endOfEntity();
               } else {
                   for (var propertySchema : propertySchemas) {
                       nodeSchemaVisitor.nodeLabel(nodeLabel);
                       nodeSchemaVisitor.key(propertySchema.key());
                       nodeSchemaVisitor.defaultValue(propertySchema.defaultValue());
                       nodeSchemaVisitor.valueType(propertySchema.valueType());
                       nodeSchemaVisitor.state(propertySchema.state());
                       nodeSchemaVisitor.dimension(propertySchema.dimension());
                       nodeSchemaVisitor.endOfEntity();
                   }
               }
            });
        }
    }

    private void exportNodeLabelMapping(GraphStoreInput graphStoreInput) {
        var labelMapping = graphStoreInput.labelMapping();
        try (var labelMappingVisitor = labelMappingVisitorSupplier.get()) {
            labelMapping.forEach((label, identifier) -> labelMappingVisitor.export(Map.entry(label, identifier)));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void exportRelationshipTypeMapping(GraphStoreInput graphStoreInput) {
        var labelMapping = graphStoreInput.typeMapping();
        try (var typeMappingVisitor = typeMappingVisitorSupplier.get()) {
            labelMapping.forEach((label, identifier) -> typeMappingVisitor.export(Map.entry(label, identifier)));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }


    private void exportRelationshipSchema(GraphStoreInput graphStoreInput) {
        var relationshipSchema = graphStoreInput.metaDataStore().relationshipSchema();
        try (var relationshipSchemaVisitor = relationshipSchemaVisitorSupplier.get()) {
            relationshipSchema.entries().forEach(relationshipEntry -> {
                if (relationshipEntry.properties().isEmpty()) {
                    relationshipSchemaVisitor.relationshipType(relationshipEntry.identifier());
                    relationshipSchemaVisitor.direction(relationshipEntry.direction());
                    relationshipSchemaVisitor.endOfEntity();
                } else {
                    relationshipEntry.properties().forEach((propertyKey, propertySchema) -> {
                        relationshipSchemaVisitor.relationshipType(relationshipEntry.identifier());
                        relationshipSchemaVisitor.direction(relationshipEntry.direction());
                        relationshipSchemaVisitor.key(propertyKey);
                        relationshipSchemaVisitor.defaultValue(propertySchema.defaultValue());
                        relationshipSchemaVisitor.valueType(propertySchema.valueType());
                        relationshipSchemaVisitor.aggregation(propertySchema.aggregation());
                        relationshipSchemaVisitor.state(propertySchema.state());
                        relationshipSchemaVisitor.endOfEntity();
                    });
                }
            });
        }
    }

    private void exportGraphCapabilities(GraphStoreInput graphStoreInput) {
        var capabilitiesMapper = graphCapabilitiesWriterSupplier.get();
        try {
            capabilitiesMapper.write(graphStoreInput.capabilities());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static class OriginalIdExportMapping implements IdExportMapping {
        private NodeTranslator nodeTranslator;
        private OriginalIdSpace originalIdspace;

        static OriginalIdExportMapping of(NodeTranslator nodeTranslator, OriginalIdSpace originalIdSpace) {
            return new OriginalIdExportMapping(nodeTranslator, originalIdSpace);
        }

        private OriginalIdExportMapping(NodeTranslator nodeTranslator, OriginalIdSpace originalIdSpace) {
            this.nodeTranslator = nodeTranslator;
            this.originalIdspace = originalIdSpace;
        }

        @Override
        public long getId(long rootId) {
            return this.nodeTranslator.toOriginalNodeId(rootId);
        }

        @Override
        public long highestExportedId() {
            return this.originalIdspace.highestOriginalId();
        }

        @Override
        public boolean contains(long id) {
            return nodeTranslator.containsOriginalId(id);
        }
    }
}
