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
package org.neo4j.gds.core.loading;

import org.jetbrains.annotations.NotNull;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.DatabaseId;
import org.neo4j.gds.api.DatabaseInfo;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.nodeproperties.ValueType;
import org.neo4j.gds.api.nodes.LabelInformation;
import org.neo4j.gds.api.nodes.NodeStore;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.api.properties.nodes.NodeProperty;
import org.neo4j.gds.api.properties.nodes.NodePropertyStore;
import org.neo4j.gds.api.properties.nodes.NodePropertyValues;
import org.neo4j.gds.api.properties.relationships.Properties;
import org.neo4j.gds.api.properties.relationships.RelationshipProperty;
import org.neo4j.gds.api.properties.relationships.RelationshipPropertyStore;
import org.neo4j.gds.api.schema.MutableGraphSchema;
import org.neo4j.gds.api.schema.NodeSchema;
import org.neo4j.gds.api.schema.RelationshipPropertySchema;
import org.neo4j.gds.api.schema.RelationshipSchema;
import org.neo4j.gds.core.IdentityNodeTranslator;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.huge.HugeGraph;
import org.neo4j.gds.utils.StringJoining;

import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

import static org.neo4j.gds.utils.StringFormatting.formatWithLocale;

public final class CSRGraphStoreUtil {

    private CSRGraphStoreUtil() {
    }

    public static CSRGraphStore createFromGraph(
        DatabaseId databaseId,
        HugeGraph graph,
        Optional<String> relationshipPropertyKey,
        Concurrency concurrency
    ) {
        return createFromGraph(
            databaseId,
            graph,
            new IdentityNodeTranslator(graph.nodeCount()),
            relationshipPropertyKey,
            concurrency
        );
    }

    public static CSRGraphStore createFromGraph(
        DatabaseId databaseId,
        HugeGraph graph,
        NodeTranslator nodeTranslator,
        Optional<String> relationshipPropertyKey,
        Concurrency concurrency
    ) {
        relationshipPropertyKey.ifPresent(property -> {
            if (!graph.hasRelationshipProperty()) {
                throw new IllegalArgumentException(
                    formatWithLocale("Expected relationship property '%s', but graph has none.", property)
                );
            }
        });

        var schema = MutableGraphSchema.from(graph.schema());
        var relationshipSchema = schema.relationshipSchema();

        if (relationshipSchema.availableTypes().size() > 1) {
            throw new IllegalArgumentException(
                formatWithLocale(
                    "The supplied graph has more than one relationship type: %s",
                    StringJoining.join(relationshipSchema.availableTypes().stream().map(e -> e.name))
                )
            );
        }

        return createFromSchema(
            databaseId,
            schema,
            nodeTranslator,
            graph.labelInformation(),
            graph::nodeProperties,
            (relType) -> singleTypeRelationshipsFromGraph(graph, relationshipSchema, relType, relationshipPropertyKey),
            concurrency
        );
    }

    public static CSRGraphStore createFromSchema(
        DatabaseId databaseId,
        MutableGraphSchema mutableGraphSchema,
        NodeTranslator nodeTranslator,
        LabelInformation labelInformation,
        Function<String, NodePropertyValues> valuesFunction,
        Function<RelationshipType, SingleTypeRelationships> singleTypeRelationshipsSupplier,
        Concurrency concurrency
    ) {
        var nodeSchema = mutableGraphSchema.nodeSchema();
        var nodeProperties = constructNodePropertiesFromSchemaAndProperties(nodeSchema, valuesFunction);
        var relationshipSchema = mutableGraphSchema.relationshipSchema();

        var builder = RelationshipImportResultBuilder.builder();
        if (!relationshipSchema.availableTypes().isEmpty()) {
            var relationshipType = relationshipSchema.availableTypes().iterator().next();
            builder.addImportResults(relationshipType, singleTypeRelationshipsSupplier.apply(relationshipType));
        }

        var databaseInfo = DatabaseInfo.create(databaseId, DatabaseInfo.DatabaseLocation.LOCAL);
        var nodeStore = NodeStore.of(nodeTranslator, labelInformation);

        return CSRGraphStore.of(
            databaseInfo,
            new Capabilities(Capabilities.WriteMode.NONE),
            mutableGraphSchema,
            new Nodes(nodeSchema, nodeStore, nodeProperties),
            builder.build(),
            concurrency
        );
    }

    private static SingleTypeRelationships singleTypeRelationshipsFromGraph(
        HugeGraph graph,
        RelationshipSchema relationshipSchema,
        RelationshipType relationshipType,
        Optional<String> relationshipPropertyKey
    ) {
        var relationshipProperties = constructRelationshipPropertiesFromGraph(
            graph,
            relationshipType,
            relationshipPropertyKey,
            graph.relationshipProperties()
        );

        return SingleTypeRelationshipsBuilder.builder()
            .relationshipSchemaEntry(relationshipSchema.get(relationshipType))
            .topology(graph.relationshipTopology())
            .properties(relationshipProperties)
            .build();
    }

    private static NodePropertyStore constructNodePropertiesFromSchemaAndProperties(
        NodeSchema nodeSchema,
        Function<String, NodePropertyValues> valuesFunction
    ) {
        return nodeSchema.allProperties()
            .stream()
            .collect(
                NodePropertyStore::builder,
                (builder, propertySchema) -> builder.putIfAbsent(
                    propertySchema.key(),
                    NodeProperty.of(
                        propertySchema.key(),
                        propertySchema.state(),
                        valuesFunction.apply(propertySchema.key()),
                        propertySchema.defaultValue()
                    )
                ),
                NodePropertyStore.Builder::addAll
            )
            .build();
    }

    @NotNull
    private static Optional<RelationshipPropertyStore> constructRelationshipPropertiesFromGraph(
        Graph graph,
        RelationshipType relationshipType,
        Optional<String> relationshipPropertyKey,
        Optional<Properties> relationshipProperties
    ) {
        if (relationshipPropertyKey.isEmpty() || relationshipProperties.isEmpty()) {
            return Optional.empty();
        }

        Map<String, RelationshipPropertySchema> relationshipPropertySchemas = graph
            .schema()
            .relationshipSchema()
            .get(relationshipType)
            .properties();

        if (relationshipPropertySchemas.size() != 1) {
            throw new IllegalStateException(
                formatWithLocale(
                    "Relationship schema is expected to have exactly one property but had %s",
                    relationshipPropertySchemas.size()
                )
            );
        }

        RelationshipPropertySchema relationshipPropertySchema = relationshipPropertySchemas
            .values()
            .stream()
            .findFirst()
            .orElseThrow();

        String propertyKey = relationshipPropertyKey.get();

        var schema = RelationshipPropertySchema.of(
            propertyKey,
            ValueType.DOUBLE,
            relationshipPropertySchema.defaultValue().isUserDefined()
                ? relationshipPropertySchema.defaultValue()
                : ValueType.DOUBLE.fallbackValue(),
            relationshipPropertySchema.state(),
            relationshipPropertySchema.aggregation()
        );
        var relationshipProperty = new RelationshipProperty(relationshipProperties.orElseThrow(), schema);
        var relationshipPropertyStore = new RelationshipPropertyStore(propertyKey, relationshipProperty);
        return Optional.of(relationshipPropertyStore);
    }
}
