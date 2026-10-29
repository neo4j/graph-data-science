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
package org.neo4j.gds.core.huge;

import org.jetbrains.annotations.Nullable;
import org.neo4j.gds.api.AdjacencyCursor;
import org.neo4j.gds.api.AdjacencyList;
import org.neo4j.gds.api.AdjacencyProperties;
import org.neo4j.gds.api.ExportRelationships;
import org.neo4j.gds.api.Topology;
import org.neo4j.gds.api.nodes.RootNodeMapping;
import org.neo4j.gds.api.properties.relationships.Properties;
import org.neo4j.gds.api.properties.relationships.PropertyCursor;
import org.neo4j.gds.api.properties.relationships.RelationshipConsumer;
import org.neo4j.gds.api.properties.relationships.RelationshipCursor;
import org.neo4j.gds.api.properties.relationships.RelationshipIterator;
import org.neo4j.gds.api.properties.relationships.RelationshipPropertyStore;
import org.neo4j.gds.api.properties.relationships.RelationshipWithPropertyConsumer;
import org.neo4j.gds.core.loading.SingleTypeRelationships;

import java.util.Optional;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Iterates the relationships of a {@link SingleTypeRelationships} without
 * wrapping them in a {@link org.neo4j.gds.api.Graph}, and therefore without
 * an id map. Node ids are those the relationships were built with.
 * <p>
 * Instances reuse their cursors and must not be shared between threads;
 * use {@link #concurrentCopy()} instead.
 */
public final class SingleTypeRelationshipIterator implements RelationshipIterator {

    private final AdjacencyList adjacency;
    private final @Nullable AdjacencyList inverseAdjacency;
    private final @Nullable AdjacencyProperties properties;
    private final @Nullable AdjacencyProperties inverseProperties;
    private final double defaultPropertyValue;

    private final AdjacencyCursor adjacencyCursorCache;
    private final @Nullable AdjacencyCursor inverseAdjacencyCursorCache;
    private final @Nullable PropertyCursor propertyCursorCache;
    private final @Nullable PropertyCursor inversePropertyCursorCache;

    public static SingleTypeRelationshipIterator of(SingleTypeRelationships relationships) {
        var properties = singleProperty(relationships.properties());
        return new SingleTypeRelationshipIterator(
            relationships.adjacencyList(),
            relationships.inverseTopology().map(Topology::adjacencyList).orElse(null),
            properties.map(Properties::propertiesList).orElse(null),
            singleProperty(relationships.inverseProperties()).map(Properties::propertiesList).orElse(null),
            properties.map(Properties::defaultPropertyValue).orElse(Double.NaN)
        );
    }

    /**
     * Describes the given relationships for exporting them.
     *
     * @param rootNodeMapping maps the node ids the relationships were built with to the root id space
     */
    public static ExportRelationships exportRelationships(
        SingleTypeRelationships relationships,
        RootNodeMapping rootNodeMapping
    ) {
        return new ExportRelationships(
            of(relationships),
            relationships.count(),
            rootNodeMapping,
            relationships.relationshipSchemaEntry().direction(),
            relationships.properties().isPresent()
        );
    }

    private static Optional<Properties> singleProperty(Optional<RelationshipPropertyStore> propertyStore) {
        return propertyStore.map(store -> {
            assert store.values().size() == 1 : "Cannot iterate relationships with more than one relationship property.";
            return store.values().iterator().next().values();
        });
    }

    private SingleTypeRelationshipIterator(
        AdjacencyList adjacency,
        @Nullable AdjacencyList inverseAdjacency,
        @Nullable AdjacencyProperties properties,
        @Nullable AdjacencyProperties inverseProperties,
        double defaultPropertyValue
    ) {
        this.adjacency = adjacency;
        this.inverseAdjacency = inverseAdjacency;
        this.properties = properties;
        this.inverseProperties = inverseProperties;
        this.defaultPropertyValue = defaultPropertyValue;

        this.adjacencyCursorCache = adjacency.rawAdjacencyCursor();
        this.inverseAdjacencyCursorCache = inverseAdjacency != null ? inverseAdjacency.rawAdjacencyCursor() : null;
        this.propertyCursorCache = properties != null ? properties.rawPropertyCursor() : null;
        this.inversePropertyCursorCache = inverseProperties != null ? inverseProperties.rawPropertyCursor() : null;
    }

    @Override
    public void forEachRelationship(long nodeId, RelationshipConsumer consumer) {
        consumeAdjacentNodes(nodeId, adjacency.adjacencyCursor(adjacencyCursorCache, nodeId), consumer);
    }

    @Override
    public void forEachRelationship(long nodeId, double fallbackValue, RelationshipWithPropertyConsumer consumer) {
        if (properties == null) {
            forEachRelationship(nodeId, (s, t) -> consumer.accept(s, t, fallbackValue));
        } else {
            consumeAdjacentNodesWithProperty(
                nodeId,
                adjacency.adjacencyCursor(adjacencyCursorCache, nodeId),
                propertyCursor(nodeId),
                consumer
            );
        }
    }

    @Override
    public void forEachInverseRelationship(long nodeId, RelationshipConsumer consumer) {
        consumeAdjacentNodes(nodeId, inverseAdjacencyCursor(nodeId), consumer);
    }

    @Override
    public void forEachInverseRelationship(
        long nodeId,
        double fallbackValue,
        RelationshipWithPropertyConsumer consumer
    ) {
        if (properties == null) {
            forEachInverseRelationship(nodeId, (s, t) -> consumer.accept(s, t, fallbackValue));
        } else {
            consumeAdjacentNodesWithProperty(
                nodeId,
                inverseAdjacencyCursor(nodeId),
                inversePropertyCursor(nodeId),
                consumer
            );
        }
    }

    @Override
    public Stream<RelationshipCursor> streamRelationships(long nodeId, double fallbackValue) {
        var adjacencyCursor = adjacency.adjacencyCursor(adjacencyCursorCache, nodeId);
        var spliterator = properties == null
            ? AdjacencySpliterator.of(adjacencyCursor, nodeId, fallbackValue)
            : AdjacencySpliterator.of(adjacencyCursor, propertyCursor(nodeId), nodeId);

        return StreamSupport.stream(spliterator, false);
    }

    /**
     * O(n) !
     */
    @Override
    public boolean exists(long sourceNodeId, long targetNodeId) {
        var cursor = adjacency.adjacencyCursor(adjacencyCursorCache, sourceNodeId);
        return cursor.advance(targetNodeId) == targetNodeId;
    }

    @Override
    public SingleTypeRelationshipIterator concurrentCopy() {
        return new SingleTypeRelationshipIterator(
            adjacency,
            inverseAdjacency,
            properties,
            inverseProperties,
            defaultPropertyValue
        );
    }

    private PropertyCursor propertyCursor(long nodeId) {
        return properties.propertyCursor(propertyCursorCache, nodeId, defaultPropertyValue);
    }

    private AdjacencyCursor inverseAdjacencyCursor(long nodeId) {
        if (inverseAdjacency == null) {
            throw new UnsupportedOperationException(
                "Cannot create adjacency cursor on relationships without inverse index"
            );
        }
        return inverseAdjacency.adjacencyCursor(inverseAdjacencyCursorCache, nodeId);
    }

    private PropertyCursor inversePropertyCursor(long nodeId) {
        if (inverseProperties == null) {
            throw new UnsupportedOperationException(
                "Cannot create property cursor on relationships without inverse property"
            );
        }
        return inverseProperties.propertyCursor(inversePropertyCursorCache, nodeId, defaultPropertyValue);
    }

    private static void consumeAdjacentNodes(
        long sourceId,
        AdjacencyCursor adjacencyCursor,
        RelationshipConsumer consumer
    ) {
        while (adjacencyCursor.hasNextVLong()) {
            if (!consumer.accept(sourceId, adjacencyCursor.nextVLong())) {
                break;
            }
        }
    }

    private static void consumeAdjacentNodesWithProperty(
        long sourceId,
        AdjacencyCursor adjacencyCursor,
        PropertyCursor propertyCursor,
        RelationshipWithPropertyConsumer consumer
    ) {
        while (adjacencyCursor.hasNextVLong()) {
            long targetId = adjacencyCursor.nextVLong();
            double property = Double.longBitsToDouble(propertyCursor.nextLong());
            if (!consumer.accept(sourceId, targetId, property)) {
                break;
            }
        }
    }
}
