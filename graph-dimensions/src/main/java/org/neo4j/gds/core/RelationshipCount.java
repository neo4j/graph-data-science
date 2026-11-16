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
package org.neo4j.gds.core;

import org.neo4j.gds.RelationshipType;

import java.util.Map;

/**
 * Relationship count component of a {@code GraphDimensions} instance.
 * @param upperBound Upper bound for highest possible relationship count.
 * @param byType Relationship count recorded per relationship type.
 * @param highestId Highest relationship id from the source system.
 */
public record RelationshipCount(long upperBound, Map<RelationshipType, Long> byType, long highestId) {
    public static RelationshipCount of(Map<RelationshipType, Long> byType) {
        var sum = byType.values().stream().mapToLong(l -> l).sum();
        return new RelationshipCount(sum, byType, sum);
    }

    public static RelationshipCount of(Map<RelationshipType, Long> byType, long upperBound) {
        return new RelationshipCount(upperBound, byType, upperBound);
    }

    /**
     * From a single total relationship upper bound. Unlike {@code all}, this does not create a mapping for "ALL_RELATIONSHIPS" type.
     * @param upperBound
     * @return
     */
    public static RelationshipCount fromUpperBound(long upperBound) {
        return new RelationshipCount(upperBound, Map.of(), upperBound);
    }

    /**
     * From a single total relationship count, creates an instance with a "by type" mapping for the "ALL_RELATIONSHIPS" type to this count.
     * @param count
     * @return
     */
    public static RelationshipCount all(long count) {
        return of(Map.of(RelationshipType.ALL_RELATIONSHIPS, count), count);
    }

    public long upperBoundFor(RelationshipType type) {
        return byType.getOrDefault(type, upperBound);
    }
}
