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

import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.ResultStore;
import org.neo4j.gds.api.nodes.NodeSeeder;
import org.neo4j.gds.api.nodes.NodeTranslator;

public record GraphResources(GraphStore graphStore, Graph graph, ResultStore resultStore) {

    /**
     * Translates between original node ids and the internal node ids of {@link #graph()}.
     */
    public NodeTranslator nodeTranslator() {
        return graphStore.nodeTranslator(graph.rootNodeMapping());
    }

    /**
     * Creates stable seed values for the mapped node ids of {@link #graph()}.
     */
    public NodeSeeder nodeSeeder() {
        return graphStore.nodeSeeder(graph.rootNodeMapping());
    }
}
