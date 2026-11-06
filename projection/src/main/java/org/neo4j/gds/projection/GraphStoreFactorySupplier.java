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
package org.neo4j.gds.projection;

import org.neo4j.common.DependencyResolver;
import org.neo4j.gds.api.GraphLoaderContext;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.GraphStoreFactory;
import org.neo4j.gds.config.GraphProjectConfig;
import org.neo4j.gds.core.GraphDimensions;
import org.neo4j.gds.core.RequestCorrelationId;
import org.neo4j.gds.core.concurrency.DefaultPool;

import java.util.concurrent.ExecutorService;

public interface GraphStoreFactorySupplier {
    default GraphStoreFactory<? extends GraphStore, ? extends GraphProjectConfig> get(
        GraphLoaderContext loaderContext,
        DependencyResolver dependencyResolver,
        RequestCorrelationId requestCorrelationId
    ) {
        return get(loaderContext, dependencyResolver, requestCorrelationId, DefaultPool.INSTANCE);
    }

    GraphStoreFactory<? extends GraphStore, ? extends GraphProjectConfig> get(
        GraphLoaderContext loaderContext,
        DependencyResolver dependencyResolver,
        RequestCorrelationId requestCorrelationId,
        ExecutorService executorService
    );

    default GraphStoreFactory<? extends GraphStore, ? extends GraphProjectConfig> getWithDimension(
        GraphLoaderContext loaderContext,
        DependencyResolver dependencyResolver,
        RequestCorrelationId requestCorrelationId,
        ExecutorService executorService,
        GraphDimensions graphDimensions
    ) {
        return get(loaderContext, dependencyResolver, requestCorrelationId, executorService);
    }

    default GraphStoreFactory<? extends GraphStore, ? extends GraphProjectConfig> getWithDimension(
        GraphLoaderContext loaderContext,
        DependencyResolver dependencyResolver,
        RequestCorrelationId requestCorrelationId,
        GraphDimensions graphDimensions
    ) {
        return getWithDimension(loaderContext, dependencyResolver, requestCorrelationId, DefaultPool.INSTANCE, graphDimensions);
    }
}
