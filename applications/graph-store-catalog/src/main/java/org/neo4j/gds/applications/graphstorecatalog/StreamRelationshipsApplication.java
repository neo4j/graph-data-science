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
package org.neo4j.gds.applications.graphstorecatalog;

import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.core.concurrency.ParallelUtil;

import java.util.function.Function;
import java.util.stream.LongStream;
import java.util.stream.Stream;

class StreamRelationshipsApplication {

    private record RelationshipGraph(
        String relationshipType,
        Graph graph,
        NodeTranslator nodeTranslator
    ) {
    }

    Stream<TopologyResult> compute(GraphStore graphStore, GraphStreamRelationshipsConfig configuration) {
        var relationshipGraphs = configuration.relationshipTypeIdentifiers(graphStore).stream()
            .map(relationshipType -> {
                var graph = graphStore.getGraph(relationshipType);
                return new RelationshipGraph(
                    relationshipType.name(),
                    graph,
                    graphStore.nodeTranslator(graph.rootNodeMapping())
                );
            })
            .toList();

        return ParallelUtil.parallelStream(
            LongStream.range(0, graphStore.nodeCount()),
            configuration.concurrency(),
            nodeStream -> nodeStream
                .mapToObj(nodeId -> relationshipGraphs.stream().flatMap(relationshipGraph -> {
                    var relationshipType = relationshipGraph.relationshipType();
                    var graph = relationshipGraph.graph();
                    var nodeTranslator = relationshipGraph.nodeTranslator();
                    var originalSourceId = nodeTranslator.toOriginalNodeId(nodeId);

                    return graph
                        .streamRelationships(nodeId, Double.NaN)
                        .map(relationshipCursor -> new TopologyResult(
                            originalSourceId,
                            nodeTranslator.toOriginalNodeId(relationshipCursor.targetId()),
                            relationshipType
                        ));
                })).flatMap(Function.identity())
        );
    }
}
