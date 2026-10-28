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
package org.neo4j.gds.api;

import org.neo4j.gds.api.nodes.RootNodeMapping;
import org.neo4j.gds.api.properties.relationships.RelationshipIterator;
import org.neo4j.gds.api.schema.Direction;

/**
 * The relationships of a graph that are exported, without the graph itself.
 * Node ids are those of the {@link #rootNodeMapping()}'s mapped id space,
 * which maps them to the root id space of the graph store.
 */
public record ExportRelationships(
    RelationshipIterator relationshipIterator,
    long relationshipCount,
    RootNodeMapping rootNodeMapping,
    Direction direction,
    boolean hasRelationshipProperty
) {

    public long nodeCount() {
        return rootNodeMapping.nodeCount();
    }

    public static ExportRelationships of(Graph graph) {
        return new ExportRelationships(
            graph,
            graph.relationshipCount(),
            graph.rootNodeMapping(),
            graph.characteristics().isUndirected() ? Direction.UNDIRECTED : Direction.DIRECTED,
            graph.hasRelationshipProperty()
        );
    }
}
