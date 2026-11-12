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
package org.neo4j.gds.modes.mutate;

import org.neo4j.gds.api.GraphName;
import org.neo4j.gds.applications.algorithms.execution.machinery.Synchroniser;
import org.neo4j.gds.applications.algorithms.machinery.MutateRelationshipService;
import org.neo4j.gds.applications.algorithms.machinery.MutateResultRenderer;
import org.neo4j.gds.applications.algorithms.machinery.MutateSideEffect;
import org.neo4j.gds.applications.algorithms.machinery.ResultBuilder;
import org.neo4j.gds.applications.algorithms.metadata.RelationshipsWritten;
import org.neo4j.gds.applications.algorithms.pathfinding.InstrumentedPathFindingAlgorithms;
import org.neo4j.gds.applications.algorithms.pathfinding.PathUsingInternalNodeIds;
import org.neo4j.gds.applications.algorithms.pathfinding.StorePathsSideEffect;
import org.neo4j.gds.collections.ha.HugeLongArray;
import org.neo4j.gds.maxflow.FlowResult;
import org.neo4j.gds.maxflow.MaxFlowMutateConfig;
import org.neo4j.gds.mcmf.CostFlowResult;
import org.neo4j.gds.mcmf.MCMFMutateConfig;
import org.neo4j.gds.modes.shared.ConfigurationProductsFactory;
import org.neo4j.gds.modes.shared.PathFindingConfigurationConversions;
import org.neo4j.gds.pathfinding.MCMFMutateStep;
import org.neo4j.gds.pathfinding.MaxFlowMutateStep;
import org.neo4j.gds.pathfinding.SearchMutateStep;
import org.neo4j.gds.pathfinding.ShortestPathMutateStep;
import org.neo4j.gds.pathfinding.SteinerTreeMutateStep;
import org.neo4j.gds.paths.dijkstra.PathFindingResult;
import org.neo4j.gds.paths.dijkstra.config.ShortestPathDijkstraMutateConfig;
import org.neo4j.gds.paths.traverse.BfsMutateConfig;
import org.neo4j.gds.paths.traverse.DfsMutateConfig;
import org.neo4j.gds.steiner.SteinerTreeMutateConfig;
import org.neo4j.gds.steiner.SteinerTreeResult;

import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

public final class PathFindingMutateMode {
    private final MutateRelationshipService mutateRelationshipService;
    private final PathFindingConfigurationConversions configurationConversions;
    private final Synchroniser synchroniser;
    private final InstrumentedPathFindingAlgorithms instrumentedAlgorithms;

    private PathFindingMutateMode(
        MutateRelationshipService mutateRelationshipService,
        PathFindingConfigurationConversions configurationConversions,
        Synchroniser synchroniser,
        InstrumentedPathFindingAlgorithms instrumentedAlgorithms
    ) {
        this.mutateRelationshipService = mutateRelationshipService;
        this.configurationConversions = configurationConversions;
        this.synchroniser = synchroniser;
        this.instrumentedAlgorithms = instrumentedAlgorithms;
    }

    public static PathFindingMutateMode create(
        MutateRelationshipService mutateRelationshipService,
        ConfigurationProductsFactory configurationProductsFactory,
        Synchroniser synchroniser,
        InstrumentedPathFindingAlgorithms instrumentedPathFindingAlgorithms
    ) {
        var configurationConversions = new PathFindingConfigurationConversions(configurationProductsFactory);

        return new PathFindingMutateMode(
            mutateRelationshipService,
            configurationConversions,
            synchroniser,
            instrumentedPathFindingAlgorithms
        );
    }

    public <RESULT> RESULT breadthFirstSearch(
        GraphName graphName,
        BfsMutateConfig configuration,
        ResultBuilder<BfsMutateConfig, HugeLongArray, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var mutateStep = new SearchMutateStep(
            mutateRelationshipService,
            configuration.mutateRelationshipType()
        );

        return synchroniser.synchronise(
            () -> instrumentedAlgorithms.breadthFirstSearch(
                graphName,
                configurationConversions.breadthFirstSearch(configuration),
                Optional.of(new MutateSideEffect<>(mutateStep)),
                new MutateResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT depthFirstSearch(
        GraphName graphName,
        DfsMutateConfig configuration,
        ResultBuilder<DfsMutateConfig, HugeLongArray, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var mutateStep = new SearchMutateStep(
            mutateRelationshipService,
            configuration.mutateRelationshipType()
        );

        return synchroniser.synchronise(
            () -> instrumentedAlgorithms.depthFirstSearch(
                graphName,
                configurationConversions.depthFirstSearch(configuration),
                Optional.of(new MutateSideEffect<>(mutateStep)),
                new MutateResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT maxFlow(
        GraphName graphName,
        MaxFlowMutateConfig configuration,
        ResultBuilder<MaxFlowMutateConfig, FlowResult, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var mutateStep = new MaxFlowMutateStep(
            configuration.mutateRelationshipType(),
            configuration.mutateProperty(),
            mutateRelationshipService
        );

        return synchroniser.synchronise(
            () -> instrumentedAlgorithms.maxFlow(
                graphName,
                configurationConversions.maxFlow(configuration),
                configuration.nodeCapacityProperty(),
                Optional.of(new MutateSideEffect<>(mutateStep)),
                new MutateResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT minCostMaxFlow(
        GraphName graphName,
        MCMFMutateConfig configuration,
        ResultBuilder<MCMFMutateConfig, CostFlowResult, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var mutateStep = new MCMFMutateStep(
            configuration.mutateRelationshipType(),
            configuration.mutateProperty(),
            mutateRelationshipService
        );

        return synchroniser.synchronise(
            () -> instrumentedAlgorithms.minCostMaxFlow(
                graphName,
                configurationConversions.minCostMaxFlow(configuration),
                configuration.nodeCapacityProperty(),
                configuration.costProperty(),
                Optional.of(new MutateSideEffect<>(mutateStep)),
                new MutateResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT singlePairShortestPathDijkstra(
        GraphName graphName,
        ShortestPathDijkstraMutateConfig configuration,
        ResultBuilder<ShortestPathDijkstraMutateConfig, PathFindingResult, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var mutateStep = new ShortestPathMutateStep(configuration.mutateRelationshipType(), mutateRelationshipService);

        return synchroniser.synchronise(
            () -> instrumentedAlgorithms.singlePairShortestPathDijkstra(
                graphName,
                configurationConversions.singlePairShortestPathDijkstra(configuration),
                Optional.of(new MutateSideEffect<>(mutateStep)),
                new MutateResultRenderer<>(configuration, resultBuilder),
                true
            )
        );
    }

    /**
     * @param validateWeights scans all relationships; pass false for repeated runs on an already validated graph
     */
    public <RESULT> RESULT singlePairShortestPathDijkstraWithPaths(
        GraphName graphName,
        ShortestPathDijkstraMutateConfig configuration,
        Map<String, Stream<PathUsingInternalNodeIds>> pathStore,
        ResultBuilder<ShortestPathDijkstraMutateConfig, PathFindingResult, RESULT, Void> resultBuilder,
        boolean validateWeights
    ) {
        var sideEffect = new StorePathsSideEffect(pathStore, configuration.mutateRelationshipType());

        return synchroniser.synchronise(
            () -> instrumentedAlgorithms.singlePairShortestPathDijkstra(
                graphName,
                configurationConversions.singlePairShortestPathDijkstra(configuration),
                Optional.of(sideEffect),
                new MutateResultRenderer<>(configuration, resultBuilder),
                validateWeights
            )
        );
    }

    public <RESULT> RESULT steinerTree(
        GraphName graphName,
        SteinerTreeMutateConfig configuration,
        ResultBuilder<SteinerTreeMutateConfig, SteinerTreeResult, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var mutateStep = new SteinerTreeMutateStep(
            configuration.mutateRelationshipType(),
            configuration.mutateProperty(),
            configuration.sourceNode().node(),
            mutateRelationshipService
        );

        return synchroniser.synchronise(
            () -> instrumentedAlgorithms.steinerTree(
                graphName,
                configurationConversions.steinerTree(configuration),
                Optional.of(new MutateSideEffect<>(mutateStep)),
                new MutateResultRenderer<>(configuration, resultBuilder)
            )
        );
    }
}
