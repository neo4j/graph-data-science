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

import org.junit.jupiter.api.Test;
import org.neo4j.gds.Orientation;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.nodes.RootNodeMapping;
import org.neo4j.gds.api.properties.relationships.RelationshipCursor;
import org.neo4j.gds.api.properties.relationships.RelationshipIterator;
import org.neo4j.gds.api.schema.Direction;
import org.neo4j.gds.core.loading.SingleTypeRelationships;
import org.neo4j.gds.core.loading.construction.GraphFactory;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SingleTypeRelationshipIteratorTest {

    private static final long NODE_COUNT = 4;

    @Test
    void shouldIterateRelationshipsWithProperty() {
        var iterator = SingleTypeRelationshipIterator.of(relationships(true, false, Orientation.NATURAL));

        assertThat(withProperties(iterator, 0)).containsExactly(List.of(0.0, 1.0, 1.0), List.of(0.0, 2.0, 2.0));
        assertThat(withProperties(iterator, 2)).containsExactly(List.of(2.0, 3.0, 3.0));
        assertThat(withProperties(iterator, 3)).isEmpty();
    }

    @Test
    void shouldUseFallbackValueWithoutProperty() {
        var iterator = SingleTypeRelationshipIterator.of(relationships(false, false, Orientation.NATURAL));

        assertThat(withProperties(iterator, 0)).containsExactly(List.of(0.0, 1.0, 42.0), List.of(0.0, 2.0, 42.0));
        assertThat(targets(iterator, 0)).containsExactly(1L, 2L);
    }

    @Test
    void shouldIterateInverseRelationships() {
        var iterator = SingleTypeRelationshipIterator.of(relationships(true, true, Orientation.NATURAL));

        var inverse = new ArrayList<List<Double>>();
        iterator.forEachInverseRelationship(2, Double.NaN, (source, target, property) -> {
            inverse.add(List.of((double) source, (double) target, property));
            return true;
        });
        assertThat(inverse).containsExactly(List.of(2.0, 0.0, 2.0));
    }

    @Test
    void shouldFailOnInverseRelationshipsWithoutInverseIndex() {
        var iterator = SingleTypeRelationshipIterator.of(relationships(true, false, Orientation.NATURAL));

        assertThatThrownBy(() -> iterator.forEachInverseRelationship(2, (source, target) -> true))
            .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void shouldStreamRelationshipsAndCheckExistence() {
        var iterator = SingleTypeRelationshipIterator.of(relationships(true, false, Orientation.NATURAL));

        assertThat(iterator.streamRelationships(0, Double.NaN).map(RelationshipCursor::property).toList())
            .containsExactly(1.0, 2.0);
        assertThat(iterator.exists(0, 2)).isTrue();
        assertThat(iterator.exists(2, 0)).isFalse();
    }

    @Test
    void shouldStopWhenConsumerReturnsFalse() {
        var iterator = SingleTypeRelationshipIterator.of(relationships(true, false, Orientation.NATURAL));

        var targets = new ArrayList<Long>();
        iterator.forEachRelationship(0, (source, target) -> {
            targets.add(target);
            return false;
        });
        assertThat(targets).containsExactly(1L);
    }

    @Test
    void concurrentCopiesShouldIterateIndependently() {
        var iterator = SingleTypeRelationshipIterator.of(relationships(true, false, Orientation.NATURAL));
        var copy = iterator.concurrentCopy();

        var targets = new ArrayList<Long>();
        iterator.forEachRelationship(0, (source, target) -> {
            // a nested iteration on the copy must not disturb the outer cursor
            targets.addAll(targets(copy, 2));
            targets.add(target);
            return true;
        });
        assertThat(copy).isNotSameAs(iterator);
        assertThat(targets).containsExactly(3L, 1L, 3L, 2L);
    }

    @Test
    void shouldDescribeRelationshipsForExport() {
        var relationships = relationships(true, false, Orientation.UNDIRECTED);
        var rootNodeMapping = RootNodeMapping.identity(NODE_COUNT);

        var exportRelationships = SingleTypeRelationshipIterator.exportRelationships(relationships, rootNodeMapping);

        assertThat(exportRelationships.relationshipCount()).isEqualTo(6);
        assertThat(exportRelationships.nodeCount()).isEqualTo(NODE_COUNT);
        assertThat(exportRelationships.rootNodeMapping()).isSameAs(rootNodeMapping);
        assertThat(exportRelationships.direction()).isEqualTo(Direction.UNDIRECTED);
        assertThat(exportRelationships.hasRelationshipProperty()).isTrue();
        assertThat(withProperties(exportRelationships.relationshipIterator(), 2))
            .containsExactly(List.of(2.0, 0.0, 2.0), List.of(2.0, 3.0, 3.0));
    }

    private static SingleTypeRelationships relationships(boolean withProperty, boolean indexInverse, Orientation orientation) {
        var builder = GraphFactory.initRelationshipsBuilder()
            .nodeCount(NODE_COUNT)
            .relationshipType(RelationshipType.of("REL"))
            .orientation(orientation)
            .indexInverse(indexInverse);
        if (withProperty) {
            builder.propertyConfigs(List.of(new GraphFactory.PropertyConfig("weight")));
        }
        var relationshipsBuilder = builder.build();

        if (withProperty) {
            relationshipsBuilder.addFromInternal(0, 1, 1.0);
            relationshipsBuilder.addFromInternal(0, 2, 2.0);
            relationshipsBuilder.addFromInternal(2, 3, 3.0);
        } else {
            relationshipsBuilder.addFromInternal(0, 1);
            relationshipsBuilder.addFromInternal(0, 2);
            relationshipsBuilder.addFromInternal(2, 3);
        }
        return relationshipsBuilder.build();
    }

    private static List<List<Double>> withProperties(
        RelationshipIterator iterator,
        long nodeId
    ) {
        var relationships = new ArrayList<List<Double>>();
        iterator.forEachRelationship(nodeId, 42.0, (source, target, property) -> {
            relationships.add(List.of((double) source, (double) target, property));
            return true;
        });
        return relationships;
    }

    private static List<Long> targets(
        RelationshipIterator iterator,
        long nodeId
    ) {
        var targets = new ArrayList<Long>();
        iterator.forEachRelationship(nodeId, (source, target) -> {
            targets.add(target);
            return true;
        });
        return targets;
    }
}
