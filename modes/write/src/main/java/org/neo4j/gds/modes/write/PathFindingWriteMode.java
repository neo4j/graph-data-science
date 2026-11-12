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
package org.neo4j.gds.modes.write;

import org.neo4j.gds.api.GraphName;
import org.neo4j.gds.applications.algorithms.execution.machinery.Synchroniser;
import org.neo4j.gds.applications.algorithms.machinery.ResultBuilder;
import org.neo4j.gds.applications.algorithms.machinery.WriteRelationshipService;
import org.neo4j.gds.applications.algorithms.machinery.WriteResultRenderer;
import org.neo4j.gds.applications.algorithms.machinery.WriteSideEffect;
import org.neo4j.gds.applications.algorithms.metadata.RelationshipsWritten;
import org.neo4j.gds.applications.algorithms.pathfinding.InstrumentedPathFindingAlgorithms;
import org.neo4j.gds.config.JobIdConfig;
import org.neo4j.gds.config.WriteRelationshipConfig;
import org.neo4j.gds.maxflow.FlowResult;
import org.neo4j.gds.maxflow.MaxFlowWriteConfig;
import org.neo4j.gds.mcmf.CostFlowResult;
import org.neo4j.gds.mcmf.MCMFWriteConfig;
import org.neo4j.gds.modes.shared.ConfigurationProductsFactory;
import org.neo4j.gds.modes.shared.PathFindingConfigurationConversions;
import org.neo4j.gds.pathfinding.MCMFWriteStep;
import org.neo4j.gds.pathfinding.MaxFlowWriteStep;
import org.neo4j.gds.pathfinding.ShortestPathWriteStep;
import org.neo4j.gds.pathfinding.SteinerTreeWriteStep;
import org.neo4j.gds.paths.WritePathOptionsConfig;
import org.neo4j.gds.paths.dijkstra.PathFindingResult;
import org.neo4j.gds.paths.dijkstra.config.ShortestPathDijkstraWriteConfig;
import org.neo4j.gds.steiner.SteinerTreeResult;
import org.neo4j.gds.steiner.SteinerTreeWriteConfig;

import java.util.Optional;

public final class PathFindingWriteMode {
    private final WriteRelationshipService writeRelationshipService;
    private final PathFindingConfigurationConversions configurationConversions;
    private final Synchroniser synchroniser;
    private final InstrumentedPathFindingAlgorithms instrumentedPathFindingAlgorithms;

    private PathFindingWriteMode(
        WriteRelationshipService writeRelationshipService, PathFindingConfigurationConversions configurationConversions,
        Synchroniser synchroniser,
        InstrumentedPathFindingAlgorithms instrumentedPathFindingAlgorithms
    ) {
        this.writeRelationshipService = writeRelationshipService;
        this.configurationConversions = configurationConversions;
        this.synchroniser = synchroniser;
        this.instrumentedPathFindingAlgorithms = instrumentedPathFindingAlgorithms;
    }

    public static PathFindingWriteMode create(
        WriteRelationshipService writeRelationshipService, ConfigurationProductsFactory configurationProductsFactory,
        Synchroniser synchroniser,
        InstrumentedPathFindingAlgorithms instrumentedPathFindingAlgorithms
    ) {
        var configurationConversions = new PathFindingConfigurationConversions(configurationProductsFactory);

        return new PathFindingWriteMode(
            writeRelationshipService,
            configurationConversions,
            synchroniser,
            instrumentedPathFindingAlgorithms
        );
    }

    public <RESULT> RESULT maxFlow(
        GraphName graphName,
        MaxFlowWriteConfig configuration,
        ResultBuilder<MaxFlowWriteConfig, FlowResult, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var writeStep = new MaxFlowWriteStep(
            writeRelationshipService,
            configuration.writeRelationshipType(),
            configuration.writeProperty(),
            configuration::resolveResultStore,
            configuration.jobId()
        );

        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.maxFlow(
                graphName,
                configurationConversions.maxFlow(configuration),
                configuration.nodeCapacityProperty(),
                Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
                new WriteResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT minCostMaxFlow(
        GraphName graphName,
        MCMFWriteConfig configuration,
        ResultBuilder<MCMFWriteConfig, CostFlowResult, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var writeStep = new MCMFWriteStep(
            writeRelationshipService,
            configuration.writeRelationshipType(),
            configuration.writeProperty(),
            configuration::resolveResultStore,
            configuration.jobId()
        );

        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.minCostMaxFlow(
                graphName,
                configurationConversions.minCostMaxFlow(configuration),
                configuration.nodeCapacityProperty(),
                configuration.costProperty(),
                Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
                new WriteResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT singlePairShortestPathDijkstra(
        GraphName graphName,
        ShortestPathDijkstraWriteConfig configuration,
        ResultBuilder<ShortestPathDijkstraWriteConfig, PathFindingResult, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var writeStep = createShortestPathWriteStep(configuration);

        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.singlePairShortestPathDijkstra(
                graphName,
                configurationConversions.singlePairShortestPathDijkstra(configuration),
                Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
                new WriteResultRenderer<>(configuration, resultBuilder),
                true
            )
        );
    }

    public <RESULT> RESULT steinerTree(
        GraphName graphName,
        SteinerTreeWriteConfig configuration,
        ResultBuilder<SteinerTreeWriteConfig, SteinerTreeResult, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var writeStep = new SteinerTreeWriteStep(
            writeRelationshipService,
            configuration.sourceNode().node(),
            configuration.writeRelationshipType(),
            configuration.writeProperty(),
            configuration::resolveResultStore,
            configuration.jobId()
        );

        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.steinerTree(
                graphName,
                configurationConversions.steinerTree(configuration),
                Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
                new WriteResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    private <CONFIGURATION extends JobIdConfig & WriteRelationshipConfig & WritePathOptionsConfig> ShortestPathWriteStep createShortestPathWriteStep(
        CONFIGURATION configuration
    ) {
        return new ShortestPathWriteStep(
            writeRelationshipService,
            configuration.writeRelationshipType(),
            configuration.writeNodeIds(),
            configuration.writeCosts(),
            configuration::resolveResultStore,
            configuration.jobId()
        );
    }
}
