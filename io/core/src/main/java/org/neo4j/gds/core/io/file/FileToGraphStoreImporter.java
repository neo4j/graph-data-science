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

import org.neo4j.common.Validator;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.DatabaseInfo;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodes.NodeStore;
import org.neo4j.gds.api.schema.MutableGraphSchemaBuilder;
import org.neo4j.gds.core.JobId;
import org.neo4j.gds.core.RequestCorrelationId;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.concurrency.DefaultPool;
import org.neo4j.gds.core.concurrency.ParallelUtil;
import org.neo4j.gds.core.io.GraphStoreRelationshipVisitor;
import org.neo4j.gds.core.loading.CSRGraphStore;
import org.neo4j.gds.core.loading.Capabilities;
import org.neo4j.gds.core.loading.RelationshipImportResult;
import org.neo4j.gds.core.loading.RelationshipImportResultBuilder;
import org.neo4j.gds.core.loading.construction.GraphFactory;
import org.neo4j.gds.core.loading.construction.NodesBuilder;
import org.neo4j.gds.core.loading.construction.RelationshipsBuilder;
import org.neo4j.gds.core.utils.logging.LoggerForProgressTrackingAdapter;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.progress.registration.TaskRegistryFactory;
import org.neo4j.gds.progress.tasks.Task;
import org.neo4j.gds.progress.tasks.Tasks;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.progress.tracking.TaskProgressTracker;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public abstract class FileToGraphStoreImporter {

    private final GraphStoreNodeVisitor.Builder nodeVisitorBuilder;
    private final GraphStoreRelationshipVisitor.Builder relationshipVisitorBuilder;
    private final Path importPath;
    private final Concurrency concurrency;

    private final MutableGraphSchemaBuilder graphSchemaBuilder;
    private final Log log;
    private final RequestCorrelationId requestCorrelationId;
    private final TaskRegistryFactory taskRegistryFactory;
    private final JobId jobId;

    private ProgressTracker progressTracker;

    protected FileToGraphStoreImporter(
        Concurrency concurrency,
        Path importPath,
        Log log,
        RequestCorrelationId requestCorrelationId,
        TaskRegistryFactory taskRegistryFactory,
        JobId jobId
    ) {
        this.requestCorrelationId = requestCorrelationId;
        this.nodeVisitorBuilder = new GraphStoreNodeVisitor.Builder();
        this.relationshipVisitorBuilder = new GraphStoreRelationshipVisitor.Builder();
        this.concurrency = concurrency;
        this.importPath = importPath;
        this.graphSchemaBuilder = MutableGraphSchemaBuilder.builder();
        this.log = log;
        this.taskRegistryFactory = taskRegistryFactory;
        this.jobId = jobId;
    }

    protected abstract FileInput fileInput(Path importPath);

    protected abstract String rootTaskName();

    private record PartialGraphStoreInputs(
        DatabaseInfo databaseInfo,
        Capabilities capabilities,
        org.neo4j.gds.core.loading.Nodes nodes,
        RelationshipImportResult relationshipImportResult
    ) {
    }

    public record UserGraphStore(
        String userName,
        GraphStore graphStore
    ) {
    }

    public UserGraphStore run() {
        var fileInput = fileInput(importPath);
        this.progressTracker = createProgressTracker(fileInput);

        try {
            progressTracker.beginSubTask();
            var inputs = importGraphStore(fileInput);
            var schema = graphSchemaBuilder.build();
            var graphStore = CSRGraphStore.of(
                inputs.databaseInfo,
                inputs.capabilities,
                schema,
                inputs.nodes,
                inputs.relationshipImportResult,
                concurrency
            );
            var userGraphStore = new UserGraphStore(fileInput.userName(), graphStore);
            progressTracker.endSubTask();

            return userGraphStore;
        } catch (Exception e) {
            progressTracker.endSubTaskWithFailure();

            throw e;
        }
    }

    public static RelationshipImportResult relationshipImportResult(
        Map<String, RelationshipsBuilder> relationshipBuildersByType
    ) {
        var builder = RelationshipImportResultBuilder.builder();
        relationshipBuildersByType.forEach(
            (type, relationshipBuilder) -> builder
                .addImportResults(RelationshipType.of(type), relationshipBuilder.build())
        );
        return builder.build();
    }

    private PartialGraphStoreInputs importGraphStore(FileInput fileInput) {
        var databaseInfo = fileInput.graphInfo().databaseInfo();
        var capabilities = fileInput.capabilities();

        var nodes = importNodes(fileInput);
        var relationshipImportResults = importRelationships(fileInput, nodes.idMap());
        return new PartialGraphStoreInputs(databaseInfo, capabilities, nodes, relationshipImportResults);
    }

    private ProgressTracker createProgressTracker(FileInput fileInput) {
        var graphInfo = fileInput.graphInfo();
        var nodeCount = graphInfo.nodeCount();

        var importTasks = new ArrayList<Task>();
        importTasks.add(Tasks.leaf("Import nodes", concurrency, nodeCount));

        var relationshipTaskVolume = graphInfo.relationshipTypeCounts().isEmpty()
            ? Task.UNKNOWN_VOLUME
            : graphInfo.relationshipTypeCounts().values().stream().mapToLong(Long::longValue).sum();
        importTasks.add(Tasks.leaf("Import relationships", concurrency, relationshipTaskVolume));

        var taskRegistry = taskRegistryFactory.newInstance(jobId);

        return TaskProgressTracker.create(
            log,
            new LoggerForProgressTrackingAdapter(log),
            Tasks.task(rootTaskName() + " import", concurrency, importTasks),
            concurrency,
            requestCorrelationId,
            taskRegistry
        );
    }

    private org.neo4j.gds.core.loading.Nodes importNodes(FileInput fileInput) {
        progressTracker.beginSubTask();
        var nodeSchema = fileInput.nodeSchema();
        nodeSchema.entries()
            .keySet()
            .forEach(nodeLabel -> log.info("Imported node label schema: %s", nodeLabel.name()));
        graphSchemaBuilder.nodeSchema(nodeSchema);
        var labelMapping = fileInput.labelMapping();
        if (labelMapping.isPresent()) {
            labelMapping.get()
                .forEach((key, value) -> log.info("Label mapping: %s -> %s", key, value));
        } else {
            log.info("Label mapping file was not found, continuing import without label mapping");
        }

        NodesBuilder nodesBuilder = GraphFactory.initNodesBuilder()
            .nodeSchema(nodeSchema)
            .maxOriginalId(fileInput.graphInfo().maxOriginalId())
            .concurrency(concurrency)
            .nodeCount(fileInput.graphInfo().nodeCount())
            .deduplicateIds(false)
            .idMapBuilderType(fileInput.graphInfo().idMapBuilderType())
            .build();
        nodeVisitorBuilder.withNodeSchema(nodeSchema);
        nodeVisitorBuilder.withNodesBuilder(nodesBuilder);

        var nodesIterator = fileInput.nodes().iterator();
        Collection<Runnable> tasks = ParallelUtil.tasks(
            concurrency,
            (index) -> new ElementImportRunner<>(nodeVisitorBuilder.build(), nodesIterator, progressTracker)
        );

        ParallelUtil.run(tasks, DefaultPool.INSTANCE);

        var nodes = nodesBuilder.build();

        this.progressTracker.endSubTask();

        return nodes;
    }

    private RelationshipImportResult importRelationships(FileInput fileInput, NodeStore nodes) {
        progressTracker.beginSubTask();
        var relationshipBuildersByType = new ConcurrentHashMap<String, RelationshipsBuilder>();
        var relationshipSchema = fileInput.relationshipSchema();
        graphSchemaBuilder.relationshipSchema(relationshipSchema);

        this.relationshipVisitorBuilder
            .withRelationshipSchema(relationshipSchema)
            .withNodes(nodes)
            .withConcurrency(concurrency)
            .withAllocationTracker()
            .withRelationshipBuildersToTypeResultMap(relationshipBuildersByType)
            .withInverseIndexedRelationshipTypes(fileInput.graphInfo().inverseIndexedRelationshipTypes());

        var relationshipsIterator = fileInput.relationships().iterator();
        Collection<Runnable> tasks = ParallelUtil.tasks(
            concurrency,
            (
                index
            ) -> new ElementImportRunner<>(relationshipVisitorBuilder.build(), relationshipsIterator, progressTracker)
        );

        ParallelUtil.run(tasks, DefaultPool.INSTANCE);

        var relationshipImportResult = relationshipImportResult(relationshipBuildersByType);

        progressTracker.endSubTask();
        return relationshipImportResult;
    }

    public static final Validator<Path> DIRECTORY_IS_READABLE = value -> {
        Files.exists(value);
        if (!Files.isDirectory(value)) {
            throw new IllegalArgumentException("'" + value + "' is not a directory");
        }
        if (!Files.isReadable(value)) {
            throw new IllegalArgumentException("Directory '" + value + "' not readable");
        }
    };
}
