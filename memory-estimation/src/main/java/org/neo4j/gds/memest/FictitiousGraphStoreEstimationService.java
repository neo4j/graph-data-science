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
package org.neo4j.gds.memest;

import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.api.GraphLoaderContext;
import org.neo4j.gds.config.GraphProjectConfig;
import org.neo4j.gds.core.GraphDimensions;
import org.neo4j.gds.core.RequestCorrelationId;
import org.neo4j.gds.core.TokenElementIdentifierMap;
import org.neo4j.gds.mem.MemoryEstimation;
import org.neo4j.gds.projection.GraphProjectFromStoreConfig;
import org.neo4j.gds.projection.GraphStoreFactorySuppliers;

import java.util.Collections;

import static org.neo4j.gds.RelationshipType.ALL_RELATIONSHIPS;

public class FictitiousGraphStoreEstimationService implements GraphStoreEstimationService{
    private final GraphStoreFactorySuppliers graphStoreFactorySuppliers;

    public FictitiousGraphStoreEstimationService(GraphStoreFactorySuppliers graphStoreFactorySuppliers) {
        this.graphStoreFactorySuppliers = graphStoreFactorySuppliers;
    }

    public GraphMemoryEstimation estimate(
        RequestCorrelationId requestCorrelationId,
        GraphProjectConfig graphProjectConfig
    ) {
        var dimensions = graphDimensions(graphProjectConfig);
        var estimateMemoryUsageAfterLoading = estimateMemoryUsageAfterLoading(
            requestCorrelationId,
            graphProjectConfig,
            dimensions
        );
        return new GraphMemoryEstimation(dimensions, estimateMemoryUsageAfterLoading);
    }

    private GraphDimensions graphDimensions(GraphProjectConfig graphProjectConfig) {
        var nodeLabelTokenMapBuilder = TokenElementIdentifierMap.builderForNodeLabelTokenMap();
        if (graphProjectConfig instanceof GraphProjectFromStoreConfig storeConfig) {
            int ix = 0;
            for (var label : storeConfig.nodeProjections().projections().keySet()) {
                nodeLabelTokenMapBuilder.put(label == NodeLabel.ALL_NODES ? -1 : ix++, label);
            }
        }
        return GraphDimensions.builder()
            .nodeCount(graphProjectConfig.nodeCount())
            .nodeIdCapacityEstimate(graphProjectConfig.nodeCount())
            .tokenNodeLabelMapping(nodeLabelTokenMapBuilder.build())
            .relationshipCounts(Collections.singletonMap(ALL_RELATIONSHIPS, graphProjectConfig.relationshipCount()))
            .relCountUpperBound(Math.max(graphProjectConfig.relationshipCount(), 0))
            .build();
    }

    private MemoryEstimation estimateMemoryUsageAfterLoading(
        RequestCorrelationId requestCorrelationId,
        GraphProjectConfig graphProjectConfig,
        GraphDimensions graphDimensions
    ) {
        return graphStoreFactorySuppliers.find(graphProjectConfig).getWithDimension(
            GraphLoaderContext.NULL_CONTEXT,
            new StandInDependencyResolver(),
            requestCorrelationId,
            graphDimensions
        ).estimateMemoryUsageAfterLoading();
    }
}
