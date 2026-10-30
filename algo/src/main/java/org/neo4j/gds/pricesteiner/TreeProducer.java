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
package org.neo4j.gds.pricesteiner;

import org.neo4j.gds.Orientation;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.AdjacencyCursor;
import org.neo4j.gds.api.AdjacencyList;
import org.neo4j.gds.api.AdjacencyProperties;
import org.neo4j.gds.api.properties.relationships.PropertyCursor;
import org.neo4j.gds.api.properties.relationships.RelationshipWithPropertyConsumer;
import org.neo4j.gds.collections.ha.HugeIntArray;
import org.neo4j.gds.core.loading.SingleTypeRelationships;
import org.neo4j.gds.core.loading.construction.GraphFactory;
import org.neo4j.gds.progress.tracking.ProgressTracker;

import java.util.List;
import java.util.function.LongPredicate;

public final class TreeProducer {

    private static final String WEIGHT_PROPERTY = "weight";

    private TreeProducer() {
    }

    static TreeStructure createTree(
        GrowthResult growthResult,
        long nodeCount,
        ProgressTracker progressTracker
    ) {
        progressTracker.beginSubTask(/*Tree Creation*/);

        var treeEdges = growthResult.treeEdges();
        var numberOfTreeEdges = growthResult.numberOfTreeEdges();
        LongPredicate activePredicate = growthResult.activeOriginalNodes()::get;
        var edgeParts = growthResult.edgeParts();
        var edgeCosts = growthResult.edgeCosts();

        var degrees = HugeIntArray.newArray(nodeCount);

        var relationshipsBuilder = GraphFactory.initRelationshipsBuilder()
            .nodeCount(nodeCount)
            .relationshipType(RelationshipType.of("TREE"))
            .orientation(Orientation.UNDIRECTED)
            .propertyConfigs(List.of(new GraphFactory.PropertyConfig(WEIGHT_PROPERTY)))
            .build();

        for (long i = 0; i < numberOfTreeEdges; ++i) {
            var edgeId = treeEdges.get(i);
            var u = Math.abs(edgeParts.get(2 * edgeId));
            var v = Math.abs(edgeParts.get(2 * edgeId + 1));
            if (activePredicate.test(u) && activePredicate.test(v)) {
                degrees.addTo(u, 1);
                degrees.addTo(v, 1);
                relationshipsBuilder.addFromInternal(u, v, edgeCosts.get(edgeId));
                progressTracker.onProgress();
            }
        }

        var tree = new Tree(relationshipsBuilder.build());

        progressTracker.endSubTask(/*Tree Creation*/);

        return new TreeStructure(tree, degrees, nodeCount);
    }

    /**
     * Reuses a single adjacency and property cursor across calls, so
     * {@link #forEachNeighbor} must neither be called concurrently nor
     * from within a consumer passed to it.
     */
    static final class Tree implements TreeAdjacency {

        private final AdjacencyList adjacencyList;
        private final AdjacencyProperties propertiesList;
        private final AdjacencyCursor reuseAdjacencyCursor;
        private final PropertyCursor reusePropertyCursor;

        Tree(SingleTypeRelationships relationships) {
            this.adjacencyList = relationships.adjacencyList();
            this.propertiesList = relationships.properties()
                .orElseThrow()
                .get(WEIGHT_PROPERTY)
                .values()
                .propertiesList();
            this.reuseAdjacencyCursor = this.adjacencyList.rawAdjacencyCursor();
            this.reusePropertyCursor = this.propertiesList.rawPropertyCursor();
        }

        @Override
        public void forEachNeighbor(long nodeId, RelationshipWithPropertyConsumer consumer) {
            var targets = this.adjacencyList.adjacencyCursor(this.reuseAdjacencyCursor, nodeId);
            var weights = this.propertiesList.propertyCursor(this.reusePropertyCursor, nodeId);
            while (targets.hasNextVLong() && weights.hasNextLong()) {
                var target = targets.nextVLong();
                var weight = Double.longBitsToDouble(weights.nextLong());
                if (!consumer.accept(nodeId, target, weight)) {
                    return;
                }
            }
        }
    }
}
