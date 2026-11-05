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
package org.neo4j.gds.legacycypherprojection;

import org.eclipse.collections.impl.map.mutable.primitive.ObjectDoubleHashMap;
import org.neo4j.common.DependencyResolver;
import org.neo4j.gds.Aggregation;
import org.neo4j.gds.PropertyMapping;
import org.neo4j.gds.PropertyMapping.Key;
import org.neo4j.gds.PropertyMappings;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.DefaultValue;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.core.loading.RelationshipImportResult;
import org.neo4j.gds.core.loading.RelationshipImportResultBuilder;
import org.neo4j.gds.core.loading.construction.GraphFactory;
import org.neo4j.gds.core.loading.construction.RelationshipsBuilder;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.kernel.impl.coreapi.InternalTransaction;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

class CypherRelationshipLoader extends CypherRecordLoader<RelationshipImportResult> {

    private final NodeTranslator nodeTranslator;
    private final Context loaderContext;
    private final ProgressTracker progressTracker;

    private ObjectDoubleHashMap<String> propertyDefaultValueByName;
    private boolean initializedFromResult;
    private List<GraphFactory.PropertyConfig> propertyConfigs;

    CypherRelationshipLoader(
        String relationshipQuery,
        NodeTranslator nodeTranslator,
        GraphProjectFromCypherConfig config,
        DependencyResolver dependencyResolver,
        ProgressTracker progressTracker
    ) {
        super(relationshipQuery, nodeTranslator.nodeCount(), config, dependencyResolver);
        this.nodeTranslator = nodeTranslator;
        this.progressTracker = progressTracker;
        this.loaderContext = new Context();
    }

    private void initFromPropertyMappings(PropertyMappings propertyMappings) {
        propertyDefaultValueByName = new ObjectDoubleHashMap<>(propertyMappings.count());
        propertyMappings
            .stream()
            .forEach(
                mapping -> propertyDefaultValueByName.put(
                    mapping.externalPropertyKey(),
                    mapping.defaultValue().doubleValue()
                )
            );

        propertyConfigs = propertyMappings
            .stream()
            .map(
                mapping -> new GraphFactory.PropertyConfig(
                    mapping.externalPropertyKey(),
                    mapping.aggregation(),
                    mapping.defaultValue()
                )
            )
            .collect(Collectors.toList());
    }

    @Override
    BatchLoadResult loadSingleBatch(InternalTransaction tx, int bufferSize) {
        progressTracker.beginSubTask(/*Relationships*/);

        var subscriber = new RelationshipSubscriber(
            nodeTranslator,
            loaderContext,
            cypherConfig.validateRelationships(),
            progressTracker
        );
        var subscription = runLoadingQuery(tx, subscriber);

        if (!initializedFromResult) {
            List<PropertyMapping> propertyMappings = getPropertyColumns(subscription)
                .stream()
                .map(
                    propertyColumn -> PropertyMapping.of(
                        Key.simple(propertyColumn),
                        DefaultValue.forDouble(),
                        Aggregation.NONE
                    )
                )
                .collect(Collectors.toList());

            initFromPropertyMappings(PropertyMappings.of(propertyMappings));

            initializedFromResult = true;
        }
        subscriber.initialize(subscription.fieldNames(), propertyDefaultValueByName);
        CypherLoadingUtils.consume(subscription);
        subscriber.error().ifPresent(e -> {
            throw e;
        });
        progressTracker.endSubTask(/*Relationships*/);
        return new BatchLoadResult(subscriber.rows(), -1L);
    }

    @Override
    void updateCounts(BatchLoadResult result) {
    }

    @Override
    RelationshipImportResult result() {
        var builder = RelationshipImportResultBuilder.builder();
        loaderContext.relationshipBuildersByType.forEach(
            ((relationshipType, relationshipsBuilder) -> builder
                .addImportResults(relationshipType, relationshipsBuilder.build()))
        );
        return builder.build();
    }

    @Override
    Set<String> getMandatoryColumns() {
        return RelationshipSubscriber.REQUIRED_COLUMNS;
    }

    @Override
    Set<String> getReservedColumns() {
        return RelationshipSubscriber.RESERVED_COLUMNS;
    }

    @Override
    QueryType queryType() {
        return QueryType.RELATIONSHIP;
    }

    class Context {

        private final Map<RelationshipType, RelationshipsBuilder> relationshipBuildersByType;

        Context() {
            this.relationshipBuildersByType = new HashMap<>();
        }

        RelationshipsBuilder getOrCreateRelationshipsBuilder(RelationshipType relationshipType) {
            return relationshipBuildersByType.computeIfAbsent(relationshipType, this::createRelationshipsBuilder);
        }

        private RelationshipsBuilder createRelationshipsBuilder(RelationshipType relationshipType) {
            return GraphFactory.initRelationshipsBuilder()
                .nodes(nodeTranslator)
                .relationshipType(relationshipType)
                .concurrency(cypherConfig.readConcurrency())
                .propertyConfigs(propertyConfigs)
                .skipDanglingRelationships(!cypherConfig.validateRelationships())
                .build();
        }
    }
}
