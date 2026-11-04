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
package org.neo4j.gds.similarity;

import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.nodes.LabelInformation;
import org.neo4j.gds.core.loading.construction.GraphFactory;

public final class SimilarityGraphTestSupport {

    private SimilarityGraphTestSupport() {
    }

    /**
     * Materializes the similarity relationships as a graph for assertions.
     */
    public static Graph asGraph(SimilarityGraph similarityGraph, long nodeCount, LabelInformation nodeLabels) {
        return asGraph(similarityGraph, nodeCount, nodeLabels, "REL");
    }

    public static Graph asGraph(
        SimilarityGraph similarityGraph,
        long nodeCount,
        LabelInformation nodeLabels,
        String relationshipType
    ) {
        return GraphFactory.create(nodeCount, nodeLabels, similarityGraph.relationships(relationshipType, "property"));
    }
}
