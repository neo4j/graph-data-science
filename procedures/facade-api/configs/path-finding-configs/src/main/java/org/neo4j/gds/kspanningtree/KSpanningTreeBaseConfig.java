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
package org.neo4j.gds.kspanningtree;

import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.annotation.Configuration;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.spanningtree.SpanningTreeBaseConfig;

import java.util.Collection;
import java.util.Set;

@Configuration
public interface KSpanningTreeBaseConfig extends SpanningTreeBaseConfig {
    long k();


    @Configuration.GraphStoreValidationCheck
    default void validateUndirectedGraph(
        GraphStore graphStore,
        Collection<NodeLabel> ignored,
        Collection<RelationshipType> selectedRelationshipTypes
    ) {
        if (!graphStore.schema().filterRelationshipTypes(Set.copyOf(selectedRelationshipTypes)).isUndirected()) {
            throw new IllegalArgumentException(
                "The K-Spanning Tree algorithm works only with undirected graphs. Please orient the edges properly"
            );
        }
    }

    @Configuration.Ignore
    default KSpanningTreeParameters toKSpanningTreeParameters(NodeTranslator nodeTranslator) {
        return new KSpanningTreeParameters(
            objective(),
            sourceNode().translate(nodeTranslator),
            k(),
            concurrency()
        );
    }
}
