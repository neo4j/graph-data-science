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
package org.neo4j.gds.projection;

import org.jetbrains.annotations.Nullable;
import org.neo4j.gds.ElementProjection;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.DatabaseInfo;
import org.neo4j.gds.api.DefaultValue;
import org.neo4j.gds.api.GraphName;
import org.neo4j.gds.api.PartialNodeTranslator;
import org.neo4j.gds.api.PropertyState;
import org.neo4j.gds.api.User;
import org.neo4j.gds.api.schema.MutableGraphSchema;
import org.neo4j.gds.api.schema.MutableGraphSchemaBuilder;
import org.neo4j.gds.api.schema.MutableRelationshipSchema;
import org.neo4j.gds.api.schema.RelationshipSchema;
import org.neo4j.gds.compression.api.AdjacencyCompressor;
import org.neo4j.gds.config.GraphProjectConfig;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.loading.CSRGraphStore;
import org.neo4j.gds.core.loading.Capabilities;
import org.neo4j.gds.core.loading.GraphStoreCatalogService;
import org.neo4j.gds.core.loading.LazyByteArrayNodeTranslatorBuilder;
import org.neo4j.gds.core.loading.LazyIdMapBuilder;
import org.neo4j.gds.core.loading.Nodes;
import org.neo4j.gds.core.loading.RecordsBatchBuffer;
import org.neo4j.gds.core.loading.RelationshipImportResult;
import org.neo4j.gds.core.loading.RelationshipImportResultBuilder;
import org.neo4j.gds.core.loading.construction.GraphFactory;
import org.neo4j.gds.core.loading.construction.NodeLabelToken;
import org.neo4j.gds.core.loading.construction.PropertyValues;
import org.neo4j.gds.core.loading.construction.RelationshipsBuilder;
import org.neo4j.gds.core.utils.ProgressTimer;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.progress.tasks.Task;
import org.neo4j.gds.progress.tasks.Tasks;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.utils.StringFormatting;
import org.neo4j.gds.utils.StringJoining;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import static java.util.stream.Collectors.toMap;
import static org.neo4j.gds.Orientation.NATURAL;
import static org.neo4j.gds.Orientation.UNDIRECTED;

public final class GraphImporter {
    public static final int NO_TARGET_NODE = -1;

    private final Log log;
    private final GraphProjectConfig config;
    private final List<String> undirectedRelationshipTypes;
    private final List<String> inverseIndexedRelationshipTypes;
    private final LazyIdMapBuilder idMapBuilder;
    private volatile @Nullable LazyByteArrayNodeTranslatorBuilder byteArrayIdMapBuilder;
    private final Capabilities.WriteMode writeMode;
    private final String query;

    private final GraphStoreCatalogService graphStoreCatalogService;
    private final ProgressTracker progressTracker;
    private final Map<RelationshipType, RelationshipsBuilder> relImporters;
    private final MutableGraphSchemaBuilder graphSchemaBuilder;
    private final int relationshipBufferSize;

    private final Set<ThreadLocalBatches> threadLocalBatches;
    private volatile @Nullable GraphImporter.ThreadLocalBatches defaultSession;

    public static Task graphImporterTask(Concurrency concurrency, int taskVolume) {
        return Tasks.task(
            "Graph aggregation",
            concurrency,
            Tasks.leaf("Update aggregation", concurrency, taskVolume),
            Tasks.task(
                "Build graph store",
                concurrency,
                Tasks.leaf("Nodes", concurrency, 1),
                Tasks.leaf("Relationships", concurrency, 1)
            )
        );
    }

    public GraphImporter(
        Log log,
        GraphProjectConfig config,
        List<String> undirectedRelationshipTypes,
        List<String> inverseIndexedRelationshipTypes,
        Capabilities.WriteMode writeMode,
        String query,
        GraphStoreCatalogService graphStoreCatalogService,
        ProgressTracker progressTracker
    ) {
        this(
            log,
            config,
            undirectedRelationshipTypes,
            inverseIndexedRelationshipTypes,
            writeMode,
            query,
            graphStoreCatalogService,
            progressTracker,
            RecordsBatchBuffer.DEFAULT_BUFFER_SIZE
        );
    }

    /**
     * @param relationshipBufferSize capacity of each pooled relationships batch buffer, in relationships;
     *                               see
     *                               {@link org.neo4j.gds.core.loading.construction.RelationshipsBuilderBuilder#bufferSize(int)}
     */
    public GraphImporter(
        Log log,
        GraphProjectConfig config,
        List<String> undirectedRelationshipTypes,
        List<String> inverseIndexedRelationshipTypes,
        Capabilities.WriteMode writeMode,
        String query,
        GraphStoreCatalogService graphStoreCatalogService,
        ProgressTracker progressTracker,
        int relationshipBufferSize
    ) {
        this.log = log;
        this.config = config;
        this.undirectedRelationshipTypes = undirectedRelationshipTypes;
        this.inverseIndexedRelationshipTypes = inverseIndexedRelationshipTypes;
        this.idMapBuilder = new LazyIdMapBuilder(
            config.readConcurrency(),
            true,
            true,
            propertyState(writeMode)
        );
        this.writeMode = writeMode;
        this.query = query;
        this.graphStoreCatalogService = graphStoreCatalogService;
        this.progressTracker = progressTracker;
        this.relationshipBufferSize = relationshipBufferSize;
        this.relImporters = new ConcurrentHashMap<>();
        this.graphSchemaBuilder = MutableGraphSchema.builder();
        this.threadLocalBatches = ConcurrentHashMap.newKeySet();

        progressTracker.beginSubTask(/*Graph aggregation*/);
        progressTracker.beginSubTask(/*Update aggregation*/);
    }

    private static PropertyState propertyState(Capabilities.WriteMode writeMode) {
        return writeMode == Capabilities.WriteMode.REMOTE
            ? PropertyState.REMOTE
            : PropertyState.PERSISTENT;
    }

    public ThreadLocalBatches newThreadLocalBatches() {
        var threadLocalBatches = new ThreadLocalBatches();
        this.threadLocalBatches.add(threadLocalBatches);
        return threadLocalBatches;
    }

    /**
     * Single-session convenience for callers that drive the import from one
     * thread (tests, benchmarks). It holds one pooled
     * builder claim per relationship type for the whole import instead of
     * paying claim/release per row; the claim is released in {@link #result}.
     */
    public void update(
        long sourceNode,
        long targetNode,
        @Nullable PropertyValues sourceNodePropertyValues,
        @Nullable PropertyValues targetNodePropertyValues,
        NodeLabelToken sourceNodeLabels,
        NodeLabelToken targetNodeLabels,
        RelationshipType relationshipType,
        @Nullable PropertyValues relationshipProperties
    ) {
        update(
            defaultSession(),
            sourceNode,
            targetNode,
            sourceNodePropertyValues,
            targetNodePropertyValues,
            sourceNodeLabels,
            targetNodeLabels,
            relationshipType,
            relationshipProperties
        );
    }

    private ThreadLocalBatches defaultSession() {
        var session = this.defaultSession;
        if (session == null) {
            synchronized (this) {
                if (this.defaultSession == null) {
                    this.defaultSession = newThreadLocalBatches();
                }
                session = this.defaultSession;
            }
        }
        return session;
    }

    public void update(
        ThreadLocalBatches threadLocalBatches,
        long sourceNode,
        long targetNode,
        @Nullable PropertyValues sourceNodePropertyValues,
        @Nullable PropertyValues targetNodePropertyValues,
        NodeLabelToken sourceNodeLabels,
        NodeLabelToken targetNodeLabels,
        RelationshipType relationshipType,
        @Nullable PropertyValues relationshipProperties
    ) {

        var intermediateSourceId = loadNode(sourceNode, sourceNodeLabels, sourceNodePropertyValues);

        if (targetNode != NO_TARGET_NODE) {
            var intermediateTargetId = loadNode(targetNode, targetNodeLabels, targetNodePropertyValues);

            addRelationship(
                threadLocalBatches,
                relationshipType,
                relationshipProperties,
                intermediateSourceId,
                intermediateTargetId
            );
        }

        progressTracker.onProgress();
    }

    public void update(
        ThreadLocalBatches threadLocalBatches,
        byte[] sourceNode,
        @Nullable byte[] targetNode,
        @Nullable PropertyValues sourceNodePropertyValues,
        @Nullable PropertyValues targetNodePropertyValues,
        NodeLabelToken sourceNodeLabels,
        NodeLabelToken targetNodeLabels,
        RelationshipType relationshipType,
        @Nullable PropertyValues relationshipProperties
    ) {
        var intermediateSourceId = loadNode(sourceNode, sourceNodeLabels, sourceNodePropertyValues);

        if (targetNode != null) {
            var intermediateTargetId = loadNode(targetNode, targetNodeLabels, targetNodePropertyValues);

            addRelationship(
                threadLocalBatches,
                relationshipType,
                relationshipProperties,
                intermediateSourceId,
                intermediateTargetId
            );
        }

        progressTracker.onProgress();
    }

    private void addRelationship(
        ThreadLocalBatches threadLocalBatches,
        RelationshipType relationshipType,
        @Nullable PropertyValues relationshipProperties,
        long intermediateSourceId,
        long intermediateTargetId
    ) {
        RelationshipsBuilder relImporter;
        // we do the check before to avoid having to create a new lambda instance on every call
        if (this.relImporters.containsKey(relationshipType)) {
            relImporter = this.relImporters.get(relationshipType);
        } else {
            relImporter = this.relImporters.computeIfAbsent(
                relationshipType,
                type -> newRelImporter(type, relationshipProperties)
            );
        }

        var batch = threadLocalBatches.batchBuilderFor(relationshipType, relImporter);
        if (relationshipProperties != null) {
            var propertyCount = relationshipProperties.size();
            validateRelationshipProperties(relationshipProperties, propertyCount, relImporter);

            if (propertyCount == 1) {
                var property = RelationshipPropertyExtractor.extractValue(
                    relationshipProperties.getSingle(),
                    DefaultValue.DOUBLE_DEFAULT_FALLBACK
                );
                batch.addFromInternal(intermediateSourceId, intermediateTargetId, property);
            } else {
                var propertyValues = new double[relationshipProperties.size()];
                int[] index = {0};
                relationshipProperties.forEach((key, value) -> {
                    var property = RelationshipPropertyExtractor.extractValue(
                        value,
                        DefaultValue.DOUBLE_DEFAULT_FALLBACK
                    );
                    var i = index[0]++;
                    propertyValues[i] = property;
                });
                batch.addFromInternal(intermediateSourceId, intermediateTargetId, propertyValues);
            }
        } else {
            batch.addFromInternal(intermediateSourceId, intermediateTargetId);
        }
    }

    private static void validateRelationshipProperties(
        PropertyValues relationshipProperties,
        int propertyCount,
        RelationshipsBuilder relImporter
    ) {
        // only checking for size to avoid costly comparisons
        if (relImporter.propertyConfigs().size() != propertyCount) {
            throw new IllegalArgumentException(
                String.format(
                    Locale.US,
                    "Unexpected relationship properties for relationships type `%s`. " +
                        "Expected %s, but got %s.",
                    relImporter.relationshipType().name,
                    StringJoining.join(
                        relImporter.propertyConfigs()
                            .stream()
                            .map(GraphFactory.PropertyConfig::propertyKey)
                    ),
                    StringJoining.join(
                        StreamSupport.stream(relationshipProperties.propertyKeys().spliterator(), false)
                    )
                )
            );
        }
    }

    public ProjectionResult result(
        DatabaseInfo databaseInfo,
        ProgressTimer timer,
        boolean hasSeenArbitraryId
    ) {
        progressTracker.endSubTask(/*Update aggregation*/);

        // Release all pooled builder claims before building — a leaked claim would
        // otherwise block pool.shutdown() inside build() for up to the claim timeout.
        this.threadLocalBatches.forEach(ThreadLocalBatches::close);
        this.threadLocalBatches.clear();

        progressTracker.beginSubTask(/*Build graph store*/);
        progressTracker.beginSubTask(/*Nodes*/);
        var graphName = config.graphName();

        if (graphStoreCatalogService.graphExists(
            new User(config.username(), false),
            databaseInfo.databaseId(),
            GraphName.parse(graphName)
        )) {
            throw new IllegalArgumentException("Graph " + graphName + " already exists");
        }

        this.idMapBuilder.prepareForFlush();
        var byteArrayIdMapBuilder = this.byteArrayIdMapBuilder;
        if (byteArrayIdMapBuilder != null) {
            byteArrayIdMapBuilder.prepareForFlush();
        }

        var writeMode = hasSeenArbitraryId
            ? Capabilities.WriteMode.NONE
            : this.writeMode;

        var nodes = buildNodesWithProperties();
        progressTracker.endSubTask(/*Nodes*/);

        progressTracker.beginSubTask(/*Relationships*/);
        var relationshipImportResults = buildRelationshipsWithProperties();

        var graphStore = CSRGraphStore.of(
            databaseInfo,
            new Capabilities(writeMode),
            this.graphSchemaBuilder.build(),
            nodes,
            relationshipImportResults,
            this.config.readConcurrency()
        );

        validateRelTypes(graphStore.schema().relationshipSchema());
        progressTracker.endSubTask(/*Relationships*/);

        log.info(
            StringFormatting.formatWithLocale(
                "Imported Graph: {nodes: {count: %d, propertyCount: %d, labelCount: %d}, relationships: {count: %d, typeCount: %d, propertyCount: %d}}'",
                graphStore.nodeCount(),
                graphStore.nodePropertyKeys().size(),
                graphStore.nodeLabels().size(),
                graphStore.relationshipCount(),
                graphStore.relationshipTypes().size(),
                graphStore.relationshipPropertyKeys().size()
            )
        );

        graphStoreCatalogService.set(this.config, graphStore);

        var projectMillis = timer.stop().getDuration();

        progressTracker.endSubTask(/*Build graph store*/);
        progressTracker.endSubTask(/*Graph aggregation*/);

        return ProjectionResultBuilder.builder()
            .graphName(graphName)
            .nodeCount(graphStore.nodeCount())
            .relationshipCount(graphStore.relationshipCount())
            .projectMillis(projectMillis)
            .configuration(
                this.config.asProcedureResultConfigurationField()
                    .entrySet()
                    .stream()
                    .filter(e -> e.getValue() != null)
                    .collect(toMap(Map.Entry::getKey, Map.Entry::getValue))
            )
            .query(this.query)
            .build();
    }

    private void validateRelTypes(RelationshipSchema relationshipSchema) {
        var unusedUndirectedTypes = notProjectedRelationshipTypes(relationshipSchema, undirectedRelationshipTypes);
        if (!unusedUndirectedTypes.isEmpty()) {
            throw new IllegalArgumentException(
                String.format(
                    Locale.US,
                    "Specified undirectedRelationshipTypes `%s` were not projected in the graph. " +
                        "Projected types are: `%s`.",
                    unusedUndirectedTypes,
                    StringJoining.join(relationshipSchema.availableTypes().stream().map(RelationshipType::name))
                )
            );
        }
        var unusedInverseTypes = notProjectedRelationshipTypes(relationshipSchema, inverseIndexedRelationshipTypes);
        if (!unusedInverseTypes.isEmpty()) {
            throw new IllegalArgumentException(
                String.format(
                    Locale.US,
                    "Specified inverseIndexedRelationshipTypes `%s` were not projected in the graph. " +
                        "Projected types are: `%s`.",
                    unusedInverseTypes,
                    StringJoining.join(relationshipSchema.availableTypes().stream().map(RelationshipType::name))
                )
            );
        }
    }

    private List<String> notProjectedRelationshipTypes(RelationshipSchema schema, List<String> givenRelationshipTypes) {
        if (givenRelationshipTypes.contains(ElementProjection.PROJECT_ALL)) {
            return List.of();
        }

        Set<String> typesInSchema = schema.availableTypes()
            .stream()
            .map(RelationshipType::name)
            .collect(Collectors.toSet());

        return givenRelationshipTypes.stream()
            .filter(type -> !typesInSchema.contains(type))
            .toList();
    }

    private RelationshipsBuilder newRelImporter(RelationshipType relType, @Nullable PropertyValues properties) {
        var orientation = this.undirectedRelationshipTypes.contains(relType.name) || this.undirectedRelationshipTypes
            .contains(
                "*"
            )
                ? UNDIRECTED
                : NATURAL;

        boolean indexInverse = inverseIndexedRelationshipTypes.contains(relType.name) || inverseIndexedRelationshipTypes
            .contains("*");

        var propertyConfigs = new ArrayList<GraphFactory.PropertyConfig>();
        if (properties != null) {
            for (String propertyKey : properties.propertyKeys()) {
                propertyConfigs.add(new GraphFactory.PropertyConfig(propertyKey));
            }
        }
        return GraphFactory.initRelationshipsBuilder()
            .nodes(partialNodeTranslator())
            .relationshipType(relType)
            .orientation(orientation)
            .indexInverse(indexInverse)
            .concurrency(this.config.readConcurrency())
            .usePooledBuilderProvider(true)
            .bufferSize(this.relationshipBufferSize)
            .propertyConfigs(propertyConfigs)
            .build();
    }

    /**
     * Adds the given node to the internal nodes builder and returns
     * the intermediate node id which can be used for relationships.
     *
     * @return intermediate node id
     */
    private long loadNode(
        long node,
        NodeLabelToken nodeLabels,
        @Nullable PropertyValues nodeProperties
    ) {
        return nodeProperties == null
            ? this.idMapBuilder.addNode(node, nodeLabels)
            : this.idMapBuilder.addNodeWithProperties(
                node,
                nodeProperties,
                nodeLabels
            );
    }

    private long loadNode(
        byte[] node,
        NodeLabelToken nodeLabels,
        @Nullable PropertyValues nodeProperties
    ) {
        var builder = byteArrayIdMapBuilder();
        return nodeProperties == null
            ? builder.addNode(node, nodeLabels)
            : builder.addNodeWithProperties(node, nodeProperties, nodeLabels);
    }

    private LazyByteArrayNodeTranslatorBuilder byteArrayIdMapBuilder() {
        var builder = this.byteArrayIdMapBuilder;
        if (builder == null) {
            synchronized (this) {
                if (this.byteArrayIdMapBuilder == null) {
                    this.byteArrayIdMapBuilder = new LazyByteArrayNodeTranslatorBuilder(
                        this.config.readConcurrency(),
                        true,
                        true,
                        propertyState(writeMode)
                    );
                }
                builder = this.byteArrayIdMapBuilder;
            }
        }
        return builder;
    }

    private PartialNodeTranslator partialNodeTranslator() {
        var builder = this.byteArrayIdMapBuilder;
        return builder != null ? builder : this.idMapBuilder;
    }

    private LazyIdMapBuilder.NodeStoreAndProperties buildNodeStoreAndProperties() {
        var longNodes = this.idMapBuilder.build();
        var builder = this.byteArrayIdMapBuilder;
        if (builder == null) {
            return longNodes;
        }
        if (longNodes.nodeStore().nodeCount() > 0) {
            throw new IllegalArgumentException("Cannot import long and string node ids into the same graph.");
        }
        return builder.build();
    }

    private Nodes buildNodesWithProperties() {
        var nodeStoreAndProperties = buildNodeStoreAndProperties();

        var nodeStore = nodeStoreAndProperties.nodeStore();
        var nodeSchema = nodeStoreAndProperties.schema();

        this.graphSchemaBuilder.nodeSchema(nodeSchema);

        return new Nodes(nodeSchema, nodeStore, nodeStoreAndProperties.propertyStore());
    }

    private RelationshipImportResult buildRelationshipsWithProperties() {
        var builder = RelationshipImportResultBuilder.builder();

        // Relationships are added using their intermediate node ids, which equal the
        // mapped ids for the ShardedIdMap, so we map them through the identity function.
        var valueMapper = AdjacencyCompressor.ValueMapper.Identity.INSTANCE;

        var relationshipSchema = MutableRelationshipSchema.empty();
        this.relImporters.forEach((relationshipType, relImporter) -> {
            var relationships = relImporter.build(Optional.of(valueMapper), Optional.empty());
            relationshipSchema.set(relationships.relationshipSchemaEntry());
            builder.addImportResults(relationshipType, relationships);
        });

        this.graphSchemaBuilder.relationshipSchema(relationshipSchema);

        // release all references to the builders
        // we are only be called once and don't support double invocations of `result` building
        this.relImporters.clear();
        return builder.build();
    }

    /**
     * Per-updater holder of pooled {@link RelationshipsBuilder.Batch} objects.
     * Used by a single thread at a time (the owning aggregation updater);
     * {@link #close()} may additionally be called from another thread (result/close).
     */
    public static final class ThreadLocalBatches implements AutoCloseable {

        private final Map<RelationshipType, RelationshipsBuilder.Batch> batchBuildersPerType;
        private final AtomicBoolean closed;

        ThreadLocalBatches() {
            this.batchBuildersPerType = new ConcurrentHashMap<>();
            this.closed = new AtomicBoolean(false);
        }

        RelationshipsBuilder.Batch batchBuilderFor(
            RelationshipType relationshipType,
            RelationshipsBuilder relationshipsBuilder
        ) {
            if (closed.get()) {
                throw new IllegalStateException("Batch session is already closed");
            }
            var batchBuilder = batchBuildersPerType.get(relationshipType);
            if (batchBuilder == null) {
                batchBuilder = relationshipsBuilder.tryNewBatch();
                if (batchBuilder == null) {
                    // To avoid deadlocks we release all held builders before blocking
                    releaseBatches();
                    batchBuilder = relationshipsBuilder.newBatch();
                }
                batchBuildersPerType.put(relationshipType, batchBuilder);
            }
            return batchBuilder;
        }

        public void releaseBatches() {
            batchBuildersPerType.values().forEach(RelationshipsBuilder.Batch::close);
            batchBuildersPerType.clear();
        }

        /**
         * Terminal, idempotent release; safe from any thread.
         * <p>
         * Residual race: if the owner thread passes the closed check in
         * {@link #batchBuilderFor} while another thread drains the batches here, the
         * owner may add a batch that nobody releases. Under the kernel contract
         * (result/close only run after all morsels are done) this is unreachable;
         * the pooled-builder claim timeout is the backstop.
         */
        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                releaseBatches();
            }
        }
    }
}
