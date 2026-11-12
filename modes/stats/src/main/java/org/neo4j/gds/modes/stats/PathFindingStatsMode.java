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
package org.neo4j.gds.modes.stats;

import org.neo4j.gds.api.GraphName;
import org.neo4j.gds.applications.algorithms.execution.machinery.Synchroniser;
import org.neo4j.gds.applications.algorithms.machinery.StatsResultBuilder;
import org.neo4j.gds.applications.algorithms.machinery.StatsResultRenderer;
import org.neo4j.gds.applications.algorithms.pathfinding.InstrumentedPathFindingAlgorithms;
import org.neo4j.gds.collections.ha.HugeLongArray;
import org.neo4j.gds.maxflow.FlowResult;
import org.neo4j.gds.maxflow.MaxFlowBaseConfig;
import org.neo4j.gds.mcmf.CostFlowResult;
import org.neo4j.gds.mcmf.MCMFBaseConfig;
import org.neo4j.gds.modes.shared.ConfigurationProductsFactory;
import org.neo4j.gds.modes.shared.PathFindingConfigurationConversions;
import org.neo4j.gds.paths.traverse.BfsBaseConfig;
import org.neo4j.gds.steiner.SteinerTreeBaseConfig;
import org.neo4j.gds.steiner.SteinerTreeResult;

import java.util.Optional;

public final class PathFindingStatsMode {
    private final PathFindingConfigurationConversions configurationConversions;
    private final Synchroniser synchroniser;
    private final InstrumentedPathFindingAlgorithms instrumentedPathFindingAlgorithms;

    private PathFindingStatsMode(
        PathFindingConfigurationConversions configurationConversions,
        Synchroniser synchroniser,
        InstrumentedPathFindingAlgorithms instrumentedPathFindingAlgorithms
    ) {
        this.configurationConversions = configurationConversions;
        this.synchroniser = synchroniser;
        this.instrumentedPathFindingAlgorithms = instrumentedPathFindingAlgorithms;
    }

    public static PathFindingStatsMode create(
        ConfigurationProductsFactory configurationProductsFactory,
        Synchroniser synchroniser,
        InstrumentedPathFindingAlgorithms instrumentedPathFindingAlgorithms
    ) {
        var configurationConversions = new PathFindingConfigurationConversions(configurationProductsFactory);

        return new PathFindingStatsMode(
            configurationConversions,
            synchroniser,
            instrumentedPathFindingAlgorithms
        );
    }

    public <RESULT> RESULT breadthFirstSearch(
        GraphName graphName,
        BfsBaseConfig configuration,
        StatsResultBuilder<HugeLongArray, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(() -> instrumentedPathFindingAlgorithms.breadthFirstSearch(
            graphName,
            configurationConversions.breadthFirstSearch(configuration),
            Optional.empty(),
            new StatsResultRenderer<>(resultBuilder)
        ));
    }

    public <RESULT> RESULT maxFlow(
        GraphName graphName,
        MaxFlowBaseConfig configuration,
        StatsResultBuilder<FlowResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(() -> instrumentedPathFindingAlgorithms.maxFlow(
            graphName,
            configurationConversions.maxFlow(configuration),
            configuration.nodeCapacityProperty(),
            Optional.empty(),
            new StatsResultRenderer<>(resultBuilder)
        ));
    }

    public <RESULT> RESULT minCostMaxFlow(
        GraphName graphName,
        MCMFBaseConfig configuration,
        StatsResultBuilder<CostFlowResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(() -> instrumentedPathFindingAlgorithms.minCostMaxFlow(
            graphName,
            configurationConversions.minCostMaxFlow(configuration),
            configuration.nodeCapacityProperty(),
            configuration.costProperty(),
            Optional.empty(),
            new StatsResultRenderer<>(resultBuilder)
        ));
    }

    public <RESULT> RESULT steinerTree(
        GraphName graphName,
        SteinerTreeBaseConfig configuration,
        StatsResultBuilder<SteinerTreeResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(() -> instrumentedPathFindingAlgorithms.steinerTree(
            graphName,
            configurationConversions.steinerTree(configuration),
            Optional.empty(),
            new StatsResultRenderer<>(resultBuilder)
        ));
    }
}
