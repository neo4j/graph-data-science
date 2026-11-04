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
package org.neo4j.gds.applications.algorithms.pathfinding;

import org.neo4j.gds.api.GraphName;
import org.neo4j.gds.applications.algorithms.execution.ConfigurationProductsFactory;
import org.neo4j.gds.applications.algorithms.execution.machinery.Synchroniser;
import org.neo4j.gds.applications.algorithms.machinery.MutateNodePropertyService;
import org.neo4j.gds.applications.algorithms.machinery.MutateRelationshipService;
import org.neo4j.gds.applications.algorithms.machinery.MutateResultRenderer;
import org.neo4j.gds.applications.algorithms.machinery.MutateSideEffect;
import org.neo4j.gds.applications.algorithms.machinery.ResultBuilder;
import org.neo4j.gds.applications.algorithms.machinery.SideEffect;
import org.neo4j.gds.applications.algorithms.metadata.NodePropertiesWritten;
import org.neo4j.gds.applications.algorithms.metadata.RelationshipsWritten;
import org.neo4j.gds.collections.ha.HugeLongArray;
import org.neo4j.gds.collections.haa.HugeAtomicLongArray;
import org.neo4j.gds.maxflow.FlowResult;
import org.neo4j.gds.maxflow.MaxFlowMutateConfig;
import org.neo4j.gds.mcmf.CostFlowResult;
import org.neo4j.gds.mcmf.MCMFMutateConfig;
import org.neo4j.gds.pathfinding.BellmanFordMutateStep;
import org.neo4j.gds.pathfinding.MCMFMutateStep;
import org.neo4j.gds.pathfinding.MaxFlowMutateStep;
import org.neo4j.gds.pathfinding.PrizeCollectingSteinerTreeMutateStep;
import org.neo4j.gds.pathfinding.RandomWalkCountingNodeVisitsMutateStep;
import org.neo4j.gds.pathfinding.SearchMutateStep;
import org.neo4j.gds.pathfinding.ShortestPathMutateStep;
import org.neo4j.gds.pathfinding.SpanningTreeMutateStep;
import org.neo4j.gds.pathfinding.SteinerTreeMutateStep;
import org.neo4j.gds.paths.astar.config.ShortestPathAStarMutateConfig;
import org.neo4j.gds.paths.bellmanford.AllShortestPathsBellmanFordMutateConfig;
import org.neo4j.gds.paths.bellmanford.BellmanFordResult;
import org.neo4j.gds.paths.delta.config.AllShortestPathsDeltaMutateConfig;
import org.neo4j.gds.paths.dijkstra.PathFindingResult;
import org.neo4j.gds.paths.dijkstra.config.AllShortestPathsDijkstraMutateConfig;
import org.neo4j.gds.paths.dijkstra.config.ShortestPathDijkstraMutateConfig;
import org.neo4j.gds.paths.traverse.BfsMutateConfig;
import org.neo4j.gds.paths.traverse.DfsMutateConfig;
import org.neo4j.gds.paths.yens.config.ShortestPathYensMutateConfig;
import org.neo4j.gds.pcst.PCSTMutateConfig;
import org.neo4j.gds.pricesteiner.PrizeCollectingSteinerTreeResult;
import org.neo4j.gds.spanningtree.SpanningTree;
import org.neo4j.gds.spanningtree.SpanningTreeMutateConfig;
import org.neo4j.gds.steiner.SteinerTreeMutateConfig;
import org.neo4j.gds.steiner.SteinerTreeResult;
import org.neo4j.gds.traversal.RandomWalkMutateConfig;

import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

/**
 * Here is the top level business facade for all your path finding mutate needs.
 * It will have all pathfinding algorithms on it, in mutate mode.
 */
public final class PathFindingAlgorithmsMutateModeBusinessFacade {
    private final MutateNodePropertyService mutateNodeProperty;
    private final MutateRelationshipService mutateRelationshipService;
    private final PathFindingConfigurationConversions configurationConversions;
    private final InstrumentedPathFindingAlgorithms instrumentedPathFindingAlgorithms;
    private final Synchroniser synchroniser;

    private PathFindingAlgorithmsMutateModeBusinessFacade(
        MutateNodePropertyService mutateNodeProperty,
        MutateRelationshipService mutateRelationshipService,
        PathFindingConfigurationConversions configurationConversions,
        InstrumentedPathFindingAlgorithms instrumentedPathFindingAlgorithms,
        Synchroniser synchroniser
    ) {
        this.mutateNodeProperty = mutateNodeProperty;
        this.mutateRelationshipService = mutateRelationshipService;
        this.configurationConversions = configurationConversions;
        this.instrumentedPathFindingAlgorithms = instrumentedPathFindingAlgorithms;
        this.synchroniser = synchroniser;
    }

    public static PathFindingAlgorithmsMutateModeBusinessFacade create(
        MutateNodePropertyService mutateNodeProperty,
        MutateRelationshipService mutateRelationshipService,
        ConfigurationProductsFactory configurationProductsFactory,
        InstrumentedPathFindingAlgorithms instrumentedPathFindingAlgorithms,
        Synchroniser synchroniser
    ) {
        var configurationConversions = new PathFindingConfigurationConversions(configurationProductsFactory);

        return new PathFindingAlgorithmsMutateModeBusinessFacade(
            mutateNodeProperty,
            mutateRelationshipService,
            configurationConversions,
            instrumentedPathFindingAlgorithms,
            synchroniser
        );
    }

    public <RESULT> RESULT bellmanFord(
        GraphName graphName,
        AllShortestPathsBellmanFordMutateConfig configuration,
        ResultBuilder<AllShortestPathsBellmanFordMutateConfig, BellmanFordResult, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var mutateStep = new BellmanFordMutateStep(
            configuration.mutateRelationshipType(),
            configuration.mutateNegativeCycles(),
            mutateRelationshipService
        );

        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.bellmanFord(
                graphName,
                configuration,
                Optional.of(new MutateSideEffect<>(mutateStep)),
                new MutateResultRenderer<>(configuration, resultBuilder)
            )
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
            () -> instrumentedPathFindingAlgorithms.breadthFirstSearch(
                graphName,
                configurationConversions.breadthFirstSearch(configuration),
                Optional.of(new MutateSideEffect<>(mutateStep)),
                new MutateResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT deltaStepping(
        GraphName graphName,
        AllShortestPathsDeltaMutateConfig configuration,
        ResultBuilder<AllShortestPathsDeltaMutateConfig, PathFindingResult, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var mutateStep = new ShortestPathMutateStep(configuration.mutateRelationshipType(), mutateRelationshipService);

        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.deltaStepping(
                graphName,
                configuration,
                Optional.of(new MutateSideEffect<>(mutateStep)),
                new MutateResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT deltaSteppingWithPaths(
        GraphName graphName,
        AllShortestPathsDeltaMutateConfig configuration,
        Map<String, Stream<PathUsingInternalNodeIds>> pathStore,
        ResultBuilder<AllShortestPathsDeltaMutateConfig, PathFindingResult, RESULT, Void> resultBuilder
    ) {
        var sideEffect = new StorePathsSideEffect(pathStore, configuration.mutateRelationshipType());

        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.deltaStepping(
                graphName,
                configuration,
                Optional.of(sideEffect),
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
            () -> instrumentedPathFindingAlgorithms.depthFirstSearch(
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
            () -> instrumentedPathFindingAlgorithms.maxFlow(
                graphName,
                configuration,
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
            () -> instrumentedPathFindingAlgorithms.minCostMaxFlow(
                graphName,
                configuration,
                Optional.of(new MutateSideEffect<>(mutateStep)),
                new MutateResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT prizeCollectingSteinerTree(
        GraphName graphName,
        PCSTMutateConfig configuration,
        ResultBuilder<PCSTMutateConfig, PrizeCollectingSteinerTreeResult, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var mutateStep = new PrizeCollectingSteinerTreeMutateStep(
            configuration.mutateRelationshipType(),
            configuration.mutateProperty(),
            mutateRelationshipService
        );

        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.prizeCollectingSteinerTree(
                graphName,
                configuration,
                Optional.of(new MutateSideEffect<>(mutateStep)),
                new MutateResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT randomWalk(
        GraphName graphName,
        RandomWalkMutateConfig configuration,
        ResultBuilder<RandomWalkMutateConfig, HugeAtomicLongArray, RESULT, NodePropertiesWritten> resultBuilder
    ) {
        var mutateStep = new RandomWalkCountingNodeVisitsMutateStep(
            configuration.nodeLabels(),
            configuration.mutateProperty(),
            mutateNodeProperty
        );

        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.randomWalkCountingNodeVisits(
                graphName,
                configuration,
                Optional.of(new MutateSideEffect<>(mutateStep)),
                new MutateResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT singlePairShortestPathAStar(
        GraphName graphName,
        ShortestPathAStarMutateConfig configuration,
        ResultBuilder<ShortestPathAStarMutateConfig, PathFindingResult, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var mutateStep = new ShortestPathMutateStep(configuration.mutateRelationshipType(), mutateRelationshipService);

        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.singlePairShortestPathAStar(
                graphName,
                configuration,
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
            () -> instrumentedPathFindingAlgorithms.singlePairShortestPathDijkstra(
                graphName,
                configurationConversions.singlePairShortestPathDijkstra(configuration),
                Optional.of(new MutateSideEffect<>(mutateStep)),
                new MutateResultRenderer<>(configuration, resultBuilder),
                true
            )
        );
    }

    public <RESULT> RESULT singlePairShortestPathDijkstraWithPaths(
        GraphName graphName,
        ShortestPathDijkstraMutateConfig configuration,
        Map<String, Stream<PathUsingInternalNodeIds>> pathStore,
        ResultBuilder<ShortestPathDijkstraMutateConfig, PathFindingResult, RESULT, Void> resultBuilder
    ) {
        return singlePairShortestPathDijkstraWithPaths(graphName, configuration, pathStore, resultBuilder, true);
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
            () -> instrumentedPathFindingAlgorithms.singlePairShortestPathDijkstra(
                graphName,
                configurationConversions.singlePairShortestPathDijkstra(configuration),
                Optional.of(sideEffect),
                new MutateResultRenderer<>(configuration, resultBuilder),
                validateWeights
            )
        );
    }

    public <RESULT> RESULT singlePairShortestPathYens(
        GraphName graphName,
        ShortestPathYensMutateConfig configuration,
        ResultBuilder<ShortestPathYensMutateConfig, PathFindingResult, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var mutateStep = new ShortestPathMutateStep(configuration.mutateRelationshipType(), mutateRelationshipService);

        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.singlePairShortestPathYens(
                graphName,
                configuration,
                Optional.of(new MutateSideEffect<>(mutateStep)),
                new MutateResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT singlePairShortestPathYensWithPaths(
        GraphName graphName,
        ShortestPathYensMutateConfig configuration,
        Map<String, Stream<PathUsingInternalNodeIds>> pathStore,
        ResultBuilder<ShortestPathYensMutateConfig, PathFindingResult, RESULT, Void> resultBuilder
    ) {
        var sideEffect = new StorePathsSideEffect(pathStore, configuration.mutateRelationshipType());

        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.singlePairShortestPathYens(
                graphName,
                configuration,
                Optional.of(sideEffect),
                new MutateResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT singleSourceShortestPathDijkstra(
        GraphName graphName,
        AllShortestPathsDijkstraMutateConfig configuration,
        ResultBuilder<AllShortestPathsDijkstraMutateConfig, PathFindingResult, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var mutateStep = new ShortestPathMutateStep(configuration.mutateRelationshipType(), mutateRelationshipService);

        return singleSourceShortestPathDijkstra(
            graphName,
            configuration,
            new MutateSideEffect<>(mutateStep),
            resultBuilder
        );
    }

    public <RESULT> RESULT singleSourceShortestPathDijkstraWithPaths(
        GraphName graphName,
        AllShortestPathsDijkstraMutateConfig configuration,
        Map<String, Stream<PathUsingInternalNodeIds>> pathStore,
        ResultBuilder<AllShortestPathsDijkstraMutateConfig, PathFindingResult, RESULT, Void> resultBuilder
    ) {
        var sideEffect = new StorePathsSideEffect(pathStore, configuration.mutateRelationshipType());

        return singleSourceShortestPathDijkstra(graphName, configuration, sideEffect, resultBuilder);
    }

    public <RESULT> RESULT spanningTree(
        GraphName graphName,
        SpanningTreeMutateConfig configuration,
        ResultBuilder<SpanningTreeMutateConfig, SpanningTree, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var mutateStep = new SpanningTreeMutateStep(
            configuration.mutateRelationshipType(),
            configuration.mutateProperty(),
            mutateRelationshipService
        );

        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.spanningTree(
                graphName,
                configuration,
                Optional.of(new MutateSideEffect<>(mutateStep)),
                new MutateResultRenderer<>(configuration, resultBuilder)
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
            () -> instrumentedPathFindingAlgorithms.steinerTree(
                graphName,
                configuration,
                Optional.of(new MutateSideEffect<>(mutateStep)),
                new MutateResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    private <METADATA, RESULT> RESULT singleSourceShortestPathDijkstra(
        GraphName graphName,
        AllShortestPathsDijkstraMutateConfig configuration,
        SideEffect<PathFindingResult, METADATA> sideEffect,
        ResultBuilder<AllShortestPathsDijkstraMutateConfig, PathFindingResult, RESULT, METADATA> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.singleSourceShortestPathDijkstra(
                graphName,
                configuration,
                Optional.of(sideEffect),
                new MutateResultRenderer<>(configuration, resultBuilder)
            )
        );
    }
}
