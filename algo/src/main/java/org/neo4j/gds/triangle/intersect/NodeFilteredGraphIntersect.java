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
package org.neo4j.gds.triangle.intersect;

import org.neo4j.annotations.service.ServiceProvider;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.IntersectionConsumer;
import org.neo4j.gds.api.RelationshipIntersect;
import org.neo4j.gds.api.nodes.RootNodeMapping;
import org.neo4j.gds.core.huge.NodeFilteredGraph;
import org.neo4j.gds.triangle.LabelFilterChecker;

/**
 * An instance of this is not thread-safe; Iteration/Intersection on multiple threads will
 * throw misleading {@link NullPointerException}s.
 * Instances are however safe to use concurrently with other {@link org.neo4j.gds.api.properties.relationships.RelationshipIterator}s.
 */

public final class NodeFilteredGraphIntersect implements RelationshipIntersect {

    private final RootNodeMapping rootNodeMapping;
    private final RelationshipIntersect wrappedRelationshipIntersect;

    private NodeFilteredGraphIntersect(
        RootNodeMapping rootNodeMapping,
        RelationshipIntersect wrappedRelationshipIntersect
    ) {
        this.rootNodeMapping = rootNodeMapping;
        this.wrappedRelationshipIntersect = wrappedRelationshipIntersect;
    }

    @Override
    public void intersectAll(long nodeIdA, IntersectionConsumer consumer) {
        wrappedRelationshipIntersect.intersectAll(
            rootNodeMapping.toRootNodeId(nodeIdA), (a, b, c) -> {
                if (rootNodeMapping.containsRootNodeId(a) && rootNodeMapping.containsRootNodeId(b) && rootNodeMapping.containsRootNodeId(
                    c)) {
                    consumer.accept(
                        rootNodeMapping.fromRootNodeId(a),
                        rootNodeMapping.fromRootNodeId(b),
                        rootNodeMapping.fromRootNodeId(c)
                    );
                }
            }
        );
    }

    @ServiceProvider
    public static final class NodeFilteredGraphIntersectFactory implements RelationshipIntersectFactory {

        @Override
        public boolean canLoad(Graph graph) {
            return graph instanceof NodeFilteredGraph;
        }

        @Override
        public RelationshipIntersect load(
            Graph graph,
            long maxDegree,
            LabelFilterChecker labelFilterChecker
        ) {
            assert graph instanceof NodeFilteredGraph;
            var nodeFilteredGraph = (NodeFilteredGraph) graph;
            var innerGraph = nodeFilteredGraph.graph();

            var relationshipIntersect = RelationshipIntersectFactoryLocator
                .lookup(innerGraph)
                .orElseThrow(() -> new IllegalArgumentException("No intersect factory found for graph type " + innerGraph.getClass()))
                .load(innerGraph, maxDegree, labelFilterChecker);

            return new NodeFilteredGraphIntersect(nodeFilteredGraph.rootNodeMapping(), relationshipIntersect);
        }
    }
}
