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
package org.neo4j.gds.core.io.json;

import org.neo4j.gds.ElementIdentifier;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.DatabaseId;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodes.NodeStore;
import org.neo4j.gds.api.nodes.OriginalIdSpace;
import org.neo4j.gds.api.schema.PropertySchema;
import org.neo4j.gds.core.loading.Capabilities;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

public final class GraphStoreMetadataFactory {
    private GraphStoreMetadataFactory() {
    }

    public static GraphStoreMetadata fromGraphStore(GraphStore graphStore, Config config) {
        var databaseInfo = toDatabaseInfo(graphStore.databaseInfo());
        var writeMode = toWriteMode(graphStore.capabilities().writeMode());
        var idMapInfo = toIdMapInfo(graphStore.nodes(), graphStore.originalIdSpace());
        var relationshipInfo = toRelationshipInfo(graphStore, config.relationships);
        var nodeSchema = toNodeSchema(graphStore.schema().nodeSchema(), config.nodeProperties);
        var relationshipSchema = toRelationshipSchema(graphStore.schema().relationshipSchema(), config.relationships);

        return new GraphStoreMetadata(
            databaseInfo,
            writeMode,
            idMapInfo,
            relationshipInfo,
            nodeSchema,
            relationshipSchema
        );
    }

    static DatabaseInfo toDatabaseInfo(org.neo4j.gds.api.DatabaseInfo databaseInfo) {
        return new DatabaseInfo(
            databaseInfo.databaseId().databaseName(),
            toDatabaseLocation(databaseInfo.databaseLocation()),
            databaseInfo.remoteDatabaseId().map(DatabaseId::databaseName)
        );
    }

    static DatabaseInfo.DatabaseLocation toDatabaseLocation(
        org.neo4j.gds.api.DatabaseInfo.DatabaseLocation databaseLocation
    ) {
        return switch (databaseLocation) {
            case LOCAL -> DatabaseInfo.DatabaseLocation.LOCAL;
            case REMOTE -> DatabaseInfo.DatabaseLocation.REMOTE;
            case NONE -> DatabaseInfo.DatabaseLocation.NONE;
        };
    }

    static WriteMode toWriteMode(Capabilities.WriteMode writeMode) {
        return switch (writeMode) {
            case LOCAL -> WriteMode.LOCAL;
            case REMOTE -> WriteMode.REMOTE;
            case NONE -> WriteMode.NONE;
        };
    }

    static IdMapInfo toIdMapInfo(NodeStore nodeStore, OriginalIdSpace originalIdSpace) {
        return new IdMapInfo(
            nodeStore.nodeTranslator().typeId(),
            nodeStore.nodeCount(),
            nodeStore.nodeTranslator().highestOriginalId(),
            originalIdSpace.highestOriginalId(),
            nodeStore.labelInformation()
                .availableNodeLabels()
                .stream()
                .collect(
                    Collectors.toMap(
                        ElementIdentifier::name,
                        nodeStore.labelInformation()::nodeCountForLabel
                    )
                )
        );
    }

    static Map<String, RelationshipInfo> toRelationshipInfo(
        GraphStore graphStore,
        Map<RelationshipType, Set<String>> relationships
    ) {
        var inverseIndexedRelationshipTypes = graphStore.inverseIndexedRelationshipTypes();

        return graphStore.relationshipTypes()
            .stream()
            .filter(relationshipType -> relationships.containsKey(relationshipType))
            .collect(
                Collectors.toMap(
                    RelationshipType::name,
                    relationshipType -> {
                        var relationshipCount = graphStore.relationshipCount(relationshipType);
                        var isInverseIndexed = inverseIndexedRelationshipTypes.contains(relationshipType);
                        var properties = relationships.get(relationshipType);
                        var propertyCount = graphStore.relationshipPropertyKeys(relationshipType)
                            .stream()
                            .filter(property -> properties.contains(property))
                            .collect(Collectors.toSet())
                            .size();

                        return new RelationshipInfo(relationshipCount, isInverseIndexed, propertyCount);
                    }
                )
            );
    }

    static Map<String, NodeSchema> toNodeSchema(
        org.neo4j.gds.api.schema.NodeSchema nodeSchema,
        Set<String> nodeProperties
    ) {
        var result = new HashMap<String, NodeSchema>();

        for (var entry : nodeSchema.entries().entrySet()) {
            var labelName = entry.getKey().name();
            var propertySchemas = entry.getValue();

            if (propertySchemas.isEmpty()) {
                result.put(labelName, new NodeSchema(Collections.emptyMap()));

            } else {
                var properties = propertySchemas.stream()
                    .filter(propertySchema -> nodeProperties.contains(propertySchema.key()))
                    .collect(
                        Collectors.toMap(
                            PropertySchema::key,
                            (propertySchema -> new org.neo4j.gds.core.io.json.NodePropertySchema(
                                toValueType(propertySchema.valueType()),
                                toDefaultValue(propertySchema.defaultValue()),
                                toPropertyState(propertySchema.state()),
                                propertySchema.dimension().isPresent()
                                    ? propertySchema.dimension().getAsInt()
                                    : null
                            ))
                        )
                    );
                result.put(labelName, new NodeSchema(properties));
            }
        }
        return result;
    }

    static Map<String, RelationshipSchema> toRelationshipSchema(
        org.neo4j.gds.api.schema.RelationshipSchema relationshipSchema,
        Map<RelationshipType, Set<String>> relationships
    ) {
        return relationshipSchema.availableTypes()
            .stream()
            .filter(relationshipType -> relationships.containsKey(relationshipType))
            .collect(
                Collectors.toMap(
                    RelationshipType::name,
                    relationshipType -> {
                        var direction = toDirection(relationshipSchema, relationshipType);
                        var properties = relationships.get(relationshipType);
                        var propertySchemas = relationshipSchema.propertySchemasFor(relationshipType)
                            .stream()
                            .filter(propertySchema -> properties.contains(propertySchema.key()))
                            .collect(
                                Collectors.toMap(
                                    PropertySchema::key,
                                    propertySchema -> {
                                        var valueType = toValueType(propertySchema.valueType());
                                        var defaultValue = toDefaultValue(propertySchema.defaultValue());
                                        var propertyState = toPropertyState(propertySchema.state());
                                        var aggregation = toAggregation(propertySchema.aggregation());

                                        return new RelationshipPropertySchema(
                                            valueType,
                                            defaultValue,
                                            propertyState,
                                            aggregation
                                        );

                                    }
                                )
                            );

                        return new RelationshipSchema(direction, propertySchemas);
                    }
                )
            );
    }

    private static DefaultValue toDefaultValue(org.neo4j.gds.api.DefaultValue defaultValue) {
        return new DefaultValue(defaultValue.getObject(), defaultValue.isUserDefined());
    }

    private static ValueType toValueType(org.neo4j.gds.api.nodeproperties.ValueType valueType) {
        return switch (valueType) {
            case LONG -> ValueType.LONG;
            case DOUBLE -> ValueType.DOUBLE;
            case DOUBLE_ARRAY -> ValueType.DOUBLE_ARRAY;
            case FLOAT_ARRAY -> ValueType.FLOAT_ARRAY;
            case LONG_ARRAY -> ValueType.LONG_ARRAY;
            case STRING -> throw new IllegalArgumentException(
                "String value type is not supported in graph store metadata"
            );
            case UNTYPED_ARRAY -> throw new IllegalArgumentException(
                "Untyped array value type is not supported in graph store metadata"
            );
            case FLOAT_VECTOR -> ValueType.FLOAT_VECTOR;
            case DOUBLE_VECTOR -> ValueType.DOUBLE_VECTOR;
            case UNKNOWN -> throw new IllegalArgumentException(
                "Unknown value type is not supported in graph store metadata"
            );
        };
    }

    private static PropertyState toPropertyState(org.neo4j.gds.api.PropertyState propertyState) {
        return switch (propertyState) {
            case PERSISTENT -> PropertyState.PERSISTENT;
            case TRANSIENT -> PropertyState.TRANSIENT;
            case REMOTE -> PropertyState.REMOTE;
        };
    }

    private static Direction toDirection(
        org.neo4j.gds.api.schema.RelationshipSchema relationshipSchema,
        RelationshipType relationshipType
    ) {
        return relationshipSchema.isUndirected(relationshipType) ? Direction.UNDIRECTED : Direction.DIRECTED;
    }

    private static Aggregation toAggregation(org.neo4j.gds.Aggregation aggregation) {
        return switch (aggregation) {
            case NONE -> Aggregation.NONE;
            case SINGLE -> Aggregation.SINGLE;
            case SUM -> Aggregation.SUM;
            case MIN -> Aggregation.MIN;
            case MAX -> Aggregation.MAX;
            case COUNT -> Aggregation.COUNT;
            case DEFAULT -> throw new IllegalArgumentException(
                "Default aggregation is not supported in graph store metadata"
            );
        };
    }

    public static record Config(
        Set<String> nodeProperties,
        Map<RelationshipType, Set<String>> relationships
    ) {
    }
}
