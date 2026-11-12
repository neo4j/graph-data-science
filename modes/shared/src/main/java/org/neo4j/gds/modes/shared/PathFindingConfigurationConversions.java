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
package org.neo4j.gds.modes.shared;

import org.neo4j.gds.applications.algorithms.execution.ConfigurationProducts;
import org.neo4j.gds.applications.algorithms.pathfinding.MaxFlowEstimationParameters;
import org.neo4j.gds.applications.algorithms.pathfinding.MinCostMaxFlowEstimationParameters;
import org.neo4j.gds.applications.algorithms.pathfinding.SteinerTreeEstimationParameters;
import org.neo4j.gds.maxflow.MaxFlowBaseConfig;
import org.neo4j.gds.maxflow.MaxFlowParameters;
import org.neo4j.gds.mcmf.MCMFBaseConfig;
import org.neo4j.gds.mcmf.MinCostMaxFlowParameters;
import org.neo4j.gds.paths.dijkstra.DijkstraMemoryEstimateParameters;
import org.neo4j.gds.paths.dijkstra.DijkstraSourceTargetParameters;
import org.neo4j.gds.paths.dijkstra.config.DijkstraSourceTargetsBaseConfig;
import org.neo4j.gds.paths.traverse.BfsBaseConfig;
import org.neo4j.gds.paths.traverse.DfsBaseConfig;
import org.neo4j.gds.steiner.SteinerTreeBaseConfig;
import org.neo4j.gds.steiner.SteinerTreeParameters;
import org.neo4j.gds.traversal.TraversalParameters;

public class PathFindingConfigurationConversions {
    private final ConfigurationProductsFactory configurationProductsFactory;

    public PathFindingConfigurationConversions(ConfigurationProductsFactory configurationProductsFactory) {
        this.configurationProductsFactory = configurationProductsFactory;
    }

    public ConfigurationProducts<TraversalParameters, Void> breadthFirstSearch(BfsBaseConfig configuration) {
        return configurationProductsFactory.create(configuration, configuration::toParameters, null);
    }

    public ConfigurationProducts<TraversalParameters, Void> depthFirstSearch(DfsBaseConfig configuration) {
        return configurationProductsFactory.create(configuration, configuration::toParameters, null);
    }

    public ConfigurationProducts<MaxFlowParameters, MaxFlowEstimationParameters> maxFlow(MaxFlowBaseConfig configuration) {
        return configurationProductsFactory.create(
            configuration,
            configuration::toMaxFlowParameters,
            new MaxFlowEstimationParameters(
                configuration.sourceNodes().size(),
                configuration.targetNodes().size(),
                configuration.useGapRelabelling(),
                configuration.nodeCapacityProperty().isPresent()
            )
        );
    }

    public ConfigurationProducts<MinCostMaxFlowParameters, MinCostMaxFlowEstimationParameters> minCostMaxFlow(
        MCMFBaseConfig configuration
    ) {
        return configurationProductsFactory.create(
            configuration,
            configuration::toMCMFParameters,
            new MinCostMaxFlowEstimationParameters(
                configuration.sourceNodes().size(),
                configuration.targetNodes().size(),
                configuration.nodeCapacityProperty().isPresent()
            )
        );
    }

    public ConfigurationProducts<SteinerTreeParameters, SteinerTreeEstimationParameters> steinerTree(
        SteinerTreeBaseConfig configuration
    ) {
        return configurationProductsFactory.create(
            configuration,
            configuration::toParameters,
            new SteinerTreeEstimationParameters(configuration.applyRerouting())
        );
    }

    public ConfigurationProducts<DijkstraSourceTargetParameters, DijkstraMemoryEstimateParameters> singlePairShortestPathDijkstra(
        DijkstraSourceTargetsBaseConfig configuration
    ) {
        return configurationProductsFactory.create(
            configuration,
            configuration::toParameters,
            configuration.toMemoryEstimateParameters()
        );
    }
}
