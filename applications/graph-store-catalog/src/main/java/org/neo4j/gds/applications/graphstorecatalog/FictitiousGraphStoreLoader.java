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

import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.api.GraphLoaderContext;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.ResultStore;
import org.neo4j.gds.config.GraphProjectConfig;
import org.neo4j.gds.core.GraphDimensions;
import org.neo4j.gds.core.RequestCorrelationId;
import org.neo4j.gds.core.TokenElementIdentifierMap;
import org.neo4j.gds.mem.MemoryEstimation;
import org.neo4j.gds.projection.GraphProjectFromStoreConfig;
import org.neo4j.gds.projection.GraphStoreFactorySupplier;

import java.util.Collections;

import static org.neo4j.gds.RelationshipType.ALL_RELATIONSHIPS;
import static org.neo4j.gds.utils.StringFormatting.formatWithLocale;

public class FictitiousGraphStoreLoader implements GraphStoreCreator {
    private final RequestCorrelationId requestCorrelationId;
    private final GraphProjectConfig graphProjectConfig;
    private final GraphStoreFactorySupplier graphStoreFactorySupplier;

    public FictitiousGraphStoreLoader(
        RequestCorrelationId requestCorrelationId,
        GraphProjectConfig graphProjectConfig,
        GraphStoreFactorySupplier graphStoreFactorySupplier
    ) {
        this.requestCorrelationId = requestCorrelationId;
        this.graphProjectConfig = graphProjectConfig;
        this.graphStoreFactorySupplier = graphStoreFactorySupplier;
    }

    @Override
    public GraphProjectConfig graphProjectConfig() {
        return this.graphProjectConfig;
    }

    @Override
    public GraphDimensions graphDimensions() {
        var nodeLabelTokenMapBuilder = TokenElementIdentifierMap.builderForNodeLabelTokenMap();
        if (graphProjectConfig() instanceof GraphProjectFromStoreConfig storeConfig) {
            int ix = 0;
            for (var label : storeConfig.nodeProjections().projections().keySet()) {
                nodeLabelTokenMapBuilder.put(label == NodeLabel.ALL_NODES ? -1 : ix++, label);
            }
        }

        return GraphDimensions.builder()
            .nodeCount(graphProjectConfig().nodeCount())
            .nodeIdCapacityEstimate(graphProjectConfig().nodeCount())
            .tokenNodeLabelMapping(nodeLabelTokenMapBuilder.build())
            .relationshipCounts(Collections.singletonMap(ALL_RELATIONSHIPS, graphProjectConfig().relationshipCount()))
            .relCountUpperBound(Math.max(graphProjectConfig().relationshipCount(), 0))
            .build();
    }

    @Override
    public MemoryEstimation estimateMemoryUsageDuringLoading() {
        return graphStoreFactorySupplier.getWithDimension(
            GraphLoaderContext.NULL_CONTEXT,
            new StandInDependencyResolver(),
            requestCorrelationId,
            graphDimensions()
        ).estimateMemoryUsageDuringLoading();
    }

    @Override
    public MemoryEstimation estimateMemoryUsageAfterLoading() {
        return graphStoreFactorySupplier.getWithDimension(
            GraphLoaderContext.NULL_CONTEXT,
            new StandInDependencyResolver(),
            requestCorrelationId,
            graphDimensions()
        ).estimateMemoryUsageAfterLoading();
    }

    @Override
    public GraphStore graphStore() {
        throw new UnsupportedOperationException(formatWithLocale(
            "%s does not support creating a graph store",
            this.getClass().getSimpleName()
        ));
    }

    @Override
    public ResultStore resultStore() {
        throw new UnsupportedOperationException(formatWithLocale(
            "%s does not support creating a result store",
            this.getClass().getSimpleName()
        ));
    }
}
