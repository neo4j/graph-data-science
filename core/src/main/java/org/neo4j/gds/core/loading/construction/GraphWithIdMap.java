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
package org.neo4j.gds.core.loading.construction;

import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.nodes.NodeStore;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.core.loading.SingleTypeRelationships;

/**
 * A graph built without a graph store, together with the id map it was built from.
 * Use {@link #nodeTranslator()} to translate between the graph's node ids and
 * the original ids the nodes were added with.
 */
public record GraphWithIdMap(
    Graph graph,
    NodeStore nodeStore
) {

    public static GraphWithIdMap create(NodeStore nodeStore, SingleTypeRelationships relationships) {
        return new GraphWithIdMap(GraphFactory.create(nodeStore, relationships), nodeStore);
    }

    public NodeTranslator nodeTranslator() {
        return nodeStore.nodeTranslator();
    }
}
