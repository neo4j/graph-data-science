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
package org.neo4j.gds.gdl;

import org.immutables.builder.Builder;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.CSRGraphStoreFactory;
import org.neo4j.gds.api.DatabaseId;
import org.neo4j.gds.api.DatabaseInfo;
import org.neo4j.gds.api.DatabaseInfo.DatabaseLocation;
import org.neo4j.gds.api.DefaultValue;
import org.neo4j.gds.api.nodeproperties.ValueType;
import org.neo4j.gds.api.nodes.NodeStore;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.api.schema.Direction;
import org.neo4j.gds.api.schema.MutableGraphSchema;
import org.neo4j.gds.api.schema.MutableRelationshipSchema;
import org.neo4j.gds.core.DimensionsMap;
import org.neo4j.gds.core.GraphDimensions;
import org.neo4j.gds.core.NodeCount;
import org.neo4j.gds.core.PlainSimpleRequestCorrelationId;
import org.neo4j.gds.core.RelationshipCount;
import org.neo4j.gds.core.RequestCorrelationId;
import org.neo4j.gds.core.Username;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.loading.CSRGraphStore;
import org.neo4j.gds.core.loading.Capabilities;
import org.neo4j.gds.core.loading.RelationshipImportResult;
import org.neo4j.gds.core.loading.RelationshipImportResultBuilder;
import org.neo4j.gds.core.loading.ShardedByteArrayNodeTranslator;
import org.neo4j.gds.core.loading.construction.GraphFactory;
import org.neo4j.gds.core.loading.LazyByteArrayNodeTranslatorBuilder;
import org.neo4j.gds.core.loading.construction.NodeLabelToken;
import org.neo4j.gds.core.loading.construction.NodeLabelTokens;
import org.neo4j.gds.core.loading.construction.PropertyValues;
import org.neo4j.gds.core.loading.construction.RelationshipsBuilder;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.mem.MemoryEstimation;
import org.neo4j.gds.mem.MemoryEstimations;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.transaction.EmptyTransactionContext;
import org.neo4j.gds.values.GdsValue;
import org.neo4j.gds.values.primitive.PrimitiveValues;
import org.s1ck.gdl.GDLHandler;
import org.s1ck.gdl.model.Edge;
import org.s1ck.gdl.model.Element;
import org.s1ck.gdl.model.Vertex;
import org.s1ck.gdl.model.values.DoubleVectorLiteral;
import org.s1ck.gdl.model.values.FloatVectorLiteral;
import org.s1ck.gdl.model.values.VectorLiteral;
import org.s1ck.gdl.utils.ContinuousId;

import java.lang.reflect.Array;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

import static org.neo4j.gds.utils.StringFormatting.formatWithLocale;

public final class GdlFactory extends CSRGraphStoreFactory<GraphProjectFromGdlConfig> {

    private final GDLHandler gdlHandler;
    private final DatabaseInfo databaseInfo;
    private final String idMapBuilderType;
    private final Map<Long, String> vertexVariables;

    public static GdlFactory of(String gdlGraph) {
        return builder().gdlGraph(gdlGraph).build();
    }

    public static GdlFactoryBuilder builder() {
        return new GdlFactoryBuilder();
    }

    @Builder.Factory
    static GdlFactory gdlFactory(
        Optional<Log> log,
        Optional<RequestCorrelationId> requestCorrelationId,
        Optional<String> gdlGraph,
        Optional<DatabaseId> databaseId,
        Optional<DatabaseLocation> databaseLocation,
        Optional<DatabaseId> remoteDatabaseId,
        Optional<String> userName,
        Optional<String> graphName,
        Optional<GraphProjectFromGdlConfig> graphProjectConfig,
        Optional<LongSupplier> nodeIdFunction,
        Optional<Capabilities> graphCapabilities,
        Optional<String> idMapBuilderType
    ) {
        var idMapType = idMapBuilderType.orElse(NodeTranslator.NO_TYPE);
        if (nodeIdFunction.isPresent() && usesStringIds(idMapType)) {
            throw new IllegalArgumentException(
                "A node id function cannot be combined with string node ids. String ids are the variable names of the GDL graph."
            );
        }

        var config = graphProjectConfig.orElseGet(
            () -> GraphProjectFromGdlConfigImpl.builder()
                .username(userName.orElse(Username.EMPTY_USERNAME.username()))
                .graphName(graphName.orElse("graph"))
                .gdlGraph(gdlGraph.orElse(""))
                .build()
        );

        var nextVertexId = nodeIdFunction
            .map(supplier -> (Function<Optional<String>, Long>) (ignored) -> supplier.getAsLong())
            .orElseGet(ContinuousId::new);

        var gdlHandler = new GDLHandler.Builder()
            .setNextVertexId(nextVertexId)
            .setDefaultVertexLabel(NodeLabel.ALL_NODES.name)
            .setDefaultEdgeLabel(RelationshipType.ALL_RELATIONSHIPS.name)
            .buildFromString(config.gdlGraph());

        var graphDimensions = GraphDimensionsGdlReader.of(gdlHandler);

        // NOTE: We don't really have a database, but GDL is for testing to work as if we had a database
        var capabilities = graphCapabilities.orElseGet(() -> new Capabilities(Capabilities.WriteMode.LOCAL));

        var databaseInfo = DatabaseInfo.create(
            databaseId.orElse(DatabaseId.of("GDL")),
            databaseLocation.orElse(DatabaseLocation.LOCAL),
            remoteDatabaseId
        );

        return new GdlFactory(
            log.orElse(Log.noOpLog()),
            requestCorrelationId.orElse(PlainSimpleRequestCorrelationId.create()),
            gdlHandler,
            config,
            graphDimensions,
            databaseInfo,
            capabilities,
            idMapType
        );
    }

    private GdlFactory(
        Log log,
        RequestCorrelationId requestCorrelationId,
        GDLHandler gdlHandler,
        GraphProjectFromGdlConfig graphProjectConfig,
        GraphDimensions graphDimensions,
        DatabaseInfo databaseInfo,
        Capabilities capabilities,
        String idMapBuilderType
    ) {
        super(
            graphProjectConfig,
            capabilities,
            EmptyTransactionContext.INSTANCE,
            DatabaseId.EMPTY,
            graphDimensions,
            log,
            requestCorrelationId
        );
        this.gdlHandler = gdlHandler;
        this.databaseInfo = databaseInfo;

        this.idMapBuilderType = idMapBuilderType;
        this.vertexVariables = new HashMap<>();
        if (usesStringIds(idMapBuilderType)) {
            gdlHandler.getVertexCache(true, true)
                .forEach((variable, vertex) -> this.vertexVariables.put(vertex.getId(), variable));
        }
    }

    public static boolean usesStringIds(String idMapBuilderType) {
        return ShardedByteArrayNodeTranslator.ID.equals(idMapBuilderType);
    }

    public long nodeId(String variable) {
        return gdlHandler.getVertexCache().get(variable).getId();
    }

    @Override
    public MemoryEstimation estimateMemoryUsageDuringLoading() {
        return MemoryEstimations.empty();
    }

    @Override
    public MemoryEstimation estimateMemoryUsageAfterLoading() {
        return MemoryEstimations.empty();
    }

    @Override
    public CSRGraphStore build() {
        var nodes = loadNodes();
        var relationshipImportResult = loadRelationships(nodes.nodeStore());
        var schema = MutableGraphSchema.of(
            nodes.schema(),
            relationshipImportResult.relationshipSchema()
        );

        return CSRGraphStore.of(
            databaseInfo,
            capabilities,
            schema,
            nodes,
            relationshipImportResult,
            new Concurrency(1)
        );
    }

    private org.neo4j.gds.core.loading.Nodes loadNodes() {
        if (usesStringIds(idMapBuilderType)) {
            return loadNodesWithStringIds();
        } else {
            return loadNodesWithLongIds();
        }
    }

    private org.neo4j.gds.core.loading.Nodes loadNodesWithLongIds() {
        var nodesBuilder = GraphFactory.initNodesBuilder()
            .maxOriginalId(dimensions.highestNodeId().orElseThrow())
            .nodeCount(gdlHandler.getVertices().size())
            .hasLabelInformation(true)
            .deduplicateIds(false)
            .idMapBuilderType(this.idMapBuilderType)
            .propertyInfo(GraphFactory.PropertyInfo.withState(graphProjectConfig.propertyState()))
            .build();

        gdlHandler.getVertices()
            .forEach(
                vertex -> nodesBuilder.addNode(
                    vertex.getId(),
                    nodeLabels(vertex),
                    nodeProperties(vertex)
                )
            );

        return nodesBuilder.build();
    }

    private org.neo4j.gds.core.loading.Nodes loadNodesWithStringIds() {
        var nodesBuilder = new LazyByteArrayNodeTranslatorBuilder(
            new Concurrency(1),
            true,
            true,
            graphProjectConfig.propertyState()
        );

        gdlHandler.getVertexCache(true, true)
            .forEach(
                (variable, vertex) -> nodesBuilder.addNodeWithProperties(
                    variable.getBytes(StandardCharsets.UTF_8),
                    nodeProperties(vertex),
                    nodeLabels(vertex)
                )
            );

        var result = nodesBuilder.build();
        return new org.neo4j.gds.core.loading.Nodes(result.schema(), result.nodeStore(), result.propertyStore());
    }

    private static NodeLabelToken nodeLabels(Vertex vertex) {
        var labels = vertex.getLabels();
        if (labels.contains(NodeLabel.ALL_NODES.name())) {
            labels = labels
                .stream()
                .filter(label -> !NodeLabel.ALL_NODES.name().equals(label))
                .collect(Collectors.toList());
        }
        return NodeLabelTokens.of(labels);
    }

    private static PropertyValues nodeProperties(Vertex vertex) {
        Map<String, GdsValue> propertyValues = new HashMap<>();
        vertex.getProperties()
            .forEach((propertyKey, propertyValue) -> propertyValues.put(propertyKey, convertProperty(propertyValue)));
        return PropertyValues.of(propertyValues);
    }

    @NotNull
    private static GdsValue convertProperty(@Nullable Object propertyValue) {
        return switch (propertyValue) {
            case VectorLiteral vectorLiteral -> convertVectorProperty(vectorLiteral);
            case List<?> list -> convertListProperty(list);
            case null, default -> PrimitiveValues.create(propertyValue);
        };
    }

    @NotNull
    private static GdsValue convertListProperty(List<?> list) {
        var firstType = list.getFirst().getClass();

        var isLong = firstType.equals(Long.class);
        var isDouble = firstType.equals(Double.class);
        var isFloat = firstType.equals(Float.class);

        if (!isLong && !isDouble && !isFloat) {
            throw incompatibleTypeException("List", firstType);
        }

        var sameType = list.stream().allMatch(firstType::isInstance);
        if (!sameType) {
            throw new IllegalArgumentException(
                formatWithLocale(
                    "List property contains mixed types: %s",
                    list
                        .stream()
                        .map(Object::getClass)
                        .map(Class::getSimpleName)
                        .collect(Collectors.joining(", ", "[", "]"))
                )
            );
        }

        var array = Array.newInstance(firstType, list.size());
        for (int i = 0; i < list.size(); i++) {
            Array.set(array, i, firstType.cast(list.get(i)));
        }
        return PrimitiveValues.create(array);
    }

    @NotNull
    private static GdsValue convertVectorProperty(VectorLiteral vectorLiteral) {
        return switch (vectorLiteral) {
            case FloatVectorLiteral floatVector -> PrimitiveValues.floatVector(toFloatArray(floatVector.getValue()));
            case DoubleVectorLiteral doubleVector -> PrimitiveValues
                .doubleVector(toDoubleArray(doubleVector.getValue()));
            default -> throw incompatibleTypeException("Vector", vectorLiteral.getElementType());
        };
    }

    private static IllegalArgumentException incompatibleTypeException(String propertyKind, Class<?> elementType) {
        return new IllegalArgumentException(
            formatWithLocale(
                "%s property contains in-compatible type: %s.",
                propertyKind,
                elementType.getSimpleName()
            )
        );
    }

    private static float[] toFloatArray(List<Float> values) {
        var array = new float[values.size()];
        for (int i = 0; i < array.length; i++) {
            array[i] = values.get(i);
        }
        return array;
    }

    private static double[] toDoubleArray(List<Double> values) {
        var array = new double[values.size()];
        for (int i = 0; i < array.length; i++) {
            array[i] = values.get(i);
        }
        return array;
    }

    private RelationshipImportResult loadRelationships(NodeStore nodeStore) {
        var propertyKeysByRelType = propertyKeysByRelType();
        var relationshipBuilders = createRelationshipBuilders(nodeStore, propertyKeysByRelType);

        if (usesStringIds(idMapBuilderType)) {
            importRelationshipsWithStringIds(propertyKeysByRelType, relationshipBuilders, nodeStore);
        } else {
            importRelationshipsWithLongIds(propertyKeysByRelType, relationshipBuilders);
        }

        var builder = RelationshipImportResultBuilder.builder();
        relationshipBuilders.forEach(
            (relationshipType, relationshipsBuilder) -> builder
                .addImportResults(relationshipType, relationshipsBuilder.build())
        );

        return builder.build();
    }

    @NotNull
    private HashMap<RelationshipType, List<String>> propertyKeysByRelType() {
        var propertyKeysByRelType = new HashMap<RelationshipType, List<String>>();

        Direction orientation = Direction.fromOrientation(graphProjectConfig.orientation());
        var relationshipSchema = MutableRelationshipSchema.empty();
        gdlHandler.getEdges().forEach(edge -> {
            var relType = RelationshipType.of(edge.getLabel());
            var entry = relationshipSchema.getOrCreateRelationshipType(relType, orientation);
            edge.getProperties()
                .keySet()
                .forEach(
                    propertyKey -> entry.addProperty(propertyKey, ValueType.DOUBLE, graphProjectConfig.propertyState())
                );
        });

        relationshipSchema
            .availableTypes()
            .forEach(
                relType -> propertyKeysByRelType.put(
                    relType,
                    new ArrayList<>(relationshipSchema.allProperties(relType))
                )
            );

        return propertyKeysByRelType;
    }

    private void importRelationshipsWithLongIds(
        Map<RelationshipType, List<String>> propertyKeysByRelType,
        Map<RelationshipType, RelationshipsBuilder> relationshipBuilders
    ) {
        gdlHandler.getEdges()
            .forEach(edge -> {
                var relType = RelationshipType.of(edge.getLabel());
                var relationshipsBuilder = relationshipBuilders.get(relType);
                var propertyKeys = propertyKeysByRelType.get(relType);
                var source = edge.getSourceVertexId();
                var target = edge.getTargetVertexId();

                if (propertyKeys.isEmpty()) {
                    relationshipsBuilder.add(source, target);
                } else if (propertyKeys.size() == 1) {
                    relationshipsBuilder.add(source, target, relationshipProperty(edge, propertyKeys.get(0)));
                } else {
                    relationshipsBuilder.add(source, target, relationshipProperties(edge, propertyKeys));
                }
            });
    }

    private void importRelationshipsWithStringIds(
        Map<RelationshipType, List<String>> propertyKeysByRelType,
        Map<RelationshipType, RelationshipsBuilder> relationshipBuilders,
        NodeStore nodeStore
    ) {
        gdlHandler.getEdges()
            .forEach(edge -> {
                var relType = RelationshipType.of(edge.getLabel());
                var relationshipsBuilder = relationshipBuilders.get(relType);
                var propertyKeys = propertyKeysByRelType.get(relType);
                var source = mappedNodeId(nodeStore, edge.getSourceVertexId());
                var target = mappedNodeId(nodeStore, edge.getTargetVertexId());

                if (propertyKeys.isEmpty()) {
                    relationshipsBuilder.addFromInternal(source, target);
                } else if (propertyKeys.size() == 1) {
                    relationshipsBuilder
                        .addFromInternal(source, target, relationshipProperty(edge, propertyKeys.get(0)));
                } else {
                    relationshipsBuilder.addFromInternal(source, target, relationshipProperties(edge, propertyKeys));
                }
            });
    }

    private double relationshipProperty(Edge edge, String propertyKey) {
        return gdsValue(edge, propertyKey, edge.getProperties().get(propertyKey));
    }

    private double[] relationshipProperties(Edge edge, List<String> propertyKeys) {
        return propertyKeys
            .stream()
            .mapToDouble(key -> relationshipProperty(edge, key))
            .toArray();
    }

    private long mappedNodeId(NodeStore nodeStore, long vertexId) {
        return nodeStore.nodeTranslator()
            .toMappedNodeId(vertexVariables.get(vertexId).getBytes(StandardCharsets.UTF_8));
    }

    @NotNull
    private Map<RelationshipType, RelationshipsBuilder> createRelationshipBuilders(
        NodeStore nodeStore,
        Map<RelationshipType, List<String>> propertyKeysByRelType
    ) {
        return propertyKeysByRelType.entrySet()
            .stream()
            .collect(
                Collectors.toMap(
                    Map.Entry::getKey,
                    relTypeAndProperty -> {
                        var propertyKeys = relTypeAndProperty.getValue();
                        var propertyConfigs = propertyKeys
                            .stream()
                            .map(
                                propertyKey -> new GraphFactory.PropertyConfig(
                                    propertyKey,
                                    graphProjectConfig.aggregation(),
                                    DefaultValue.forDouble(),
                                    graphProjectConfig.propertyState()
                                )
                            )
                            .toList();

                        return GraphFactory.initRelationshipsBuilder()
                            .nodes(nodeStore)
                            .relationshipType(relTypeAndProperty.getKey())
                            .orientation(graphProjectConfig.orientation())
                            .globalAggregation(graphProjectConfig.aggregation())
                            .indexInverse(graphProjectConfig.indexInverse())
                            .propertyConfigs(propertyConfigs)
                            .build();
                    }
                )
            );
    }

    private double gdsValue(Element element, String propertyKey, Object gdlValue) {
        return switch (gdlValue) {
            case null -> DefaultValue.forDouble().doubleValue();
            case Number number -> number.doubleValue();
            case String s when gdlValue.equals("NaN") -> Double.NaN;
            default -> throw new IllegalArgumentException(
                String.format(
                    Locale.ENGLISH,
                    "%s property '%s' must be of type Number, but was %s for %s.",
                    element.getClass().getTypeName(),
                    propertyKey,
                    gdlValue.getClass(),
                    element
                )
            );
        };
    }

    @Override
    protected ProgressTracker progressTracker() {
        return ProgressTracker.NULL_TRACKER;
    }

    private static final class GraphDimensionsGdlReader {

        static GraphDimensions of(GDLHandler gdlHandler) {
            var nodeCount = gdlHandler.getVertices().size();
            var highestId = gdlHandler
                .getVertices()
                .stream()
                .map(Vertex::getId)
                .max(Long::compareTo)
                .orElse((long) nodeCount - 1);
            var relCount = gdlHandler.getEdges().size();

            var nodePropertyDimensions = new HashMap<String, Optional<Integer>>();
            gdlHandler.getVertices().forEach(v -> v.getProperties().forEach((propertyKey, propertyValue) -> {
                if (propertyValue instanceof List<?> propertyList) {
                    nodePropertyDimensions.put(
                        propertyKey,
                        Optional.of(propertyList.size())
                    );
                } else {
                    nodePropertyDimensions.put(propertyKey, Optional.of(1));
                }
            }));

            return GraphDimensions.builder()
                .nodeCount(NodeCount.fromSingleValue(nodeCount))
                .highestNodeId(highestId)
                .relationshipCount(RelationshipCount.fromUpperBound(relCount))
                .nodePropertyDimensions(new DimensionsMap(nodePropertyDimensions))
                .build();
        }
    }
}
