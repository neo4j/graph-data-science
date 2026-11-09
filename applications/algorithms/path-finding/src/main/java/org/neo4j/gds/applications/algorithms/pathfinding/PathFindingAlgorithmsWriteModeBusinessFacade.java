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
import org.neo4j.gds.applications.algorithms.machinery.RequestScopedDependencies;
import org.neo4j.gds.applications.algorithms.machinery.ResultBuilder;
import org.neo4j.gds.applications.algorithms.machinery.WriteContext;
import org.neo4j.gds.applications.algorithms.machinery.WriteRelationshipService;
import org.neo4j.gds.applications.algorithms.machinery.WriteResultRenderer;
import org.neo4j.gds.applications.algorithms.machinery.WriteSideEffect;
import org.neo4j.gds.applications.algorithms.metadata.RelationshipsWritten;
import org.neo4j.gds.config.JobIdConfig;
import org.neo4j.gds.config.WriteRelationshipConfig;
import org.neo4j.gds.kspanningtree.KSpanningTreeWriteConfig;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.maxflow.FlowResult;
import org.neo4j.gds.maxflow.MaxFlowWriteConfig;
import org.neo4j.gds.mcmf.CostFlowResult;
import org.neo4j.gds.mcmf.MCMFWriteConfig;
import org.neo4j.gds.pathfinding.BellmanFordWriteStep;
import org.neo4j.gds.pathfinding.KSpanningTreeWriteStep;
import org.neo4j.gds.pathfinding.MCMFWriteStep;
import org.neo4j.gds.pathfinding.MaxFlowWriteStep;
import org.neo4j.gds.pathfinding.PrizeCollectingSteinerTreeWriteStep;
import org.neo4j.gds.pathfinding.ShortestPathWriteStep;
import org.neo4j.gds.pathfinding.SpanningTreeWriteStep;
import org.neo4j.gds.pathfinding.SteinerTreeWriteStep;
import org.neo4j.gds.paths.WritePathOptionsConfig;
import org.neo4j.gds.paths.astar.config.ShortestPathAStarWriteConfig;
import org.neo4j.gds.paths.bellmanford.AllShortestPathsBellmanFordWriteConfig;
import org.neo4j.gds.paths.bellmanford.BellmanFordResult;
import org.neo4j.gds.paths.delta.config.AllShortestPathsDeltaWriteConfig;
import org.neo4j.gds.paths.dijkstra.PathFindingResult;
import org.neo4j.gds.paths.dijkstra.config.AllShortestPathsDijkstraWriteConfig;
import org.neo4j.gds.paths.dijkstra.config.ShortestPathDijkstraWriteConfig;
import org.neo4j.gds.paths.yens.config.ShortestPathYensWriteConfig;
import org.neo4j.gds.pcst.PCSTWriteConfig;
import org.neo4j.gds.pricesteiner.PrizeCollectingSteinerTreeResult;
import org.neo4j.gds.spanningtree.SpanningTree;
import org.neo4j.gds.spanningtree.SpanningTreeWriteConfig;
import org.neo4j.gds.steiner.SteinerTreeResult;
import org.neo4j.gds.steiner.SteinerTreeWriteConfig;

import java.util.Optional;

/**
 * Here is the top level business facade for all your path finding write needs.
 * It will have all pathfinding algorithms on it, in write mode.
 */
public final class PathFindingAlgorithmsWriteModeBusinessFacade {
    private final Log log;

    private final RequestScopedDependencies requestScopedDependencies;
    private final WriteContext writeContext;
    private final WriteRelationshipService writeRelationshipService;
    private final PathFindingConfigurationConversions configurationConversions;
    private final InstrumentedPathFindingAlgorithms instrumentedPathFindingAlgorithms;
    private final Synchroniser synchroniser;

    private PathFindingAlgorithmsWriteModeBusinessFacade(
        Log log,
        RequestScopedDependencies requestScopedDependencies,
        WriteContext writeContext,
        WriteRelationshipService writeRelationshipService,
        PathFindingConfigurationConversions configurationConversions,
        InstrumentedPathFindingAlgorithms instrumentedPathFindingAlgorithms,
        Synchroniser synchroniser
    ) {
        this.log = log;
        this.requestScopedDependencies = requestScopedDependencies;
        this.writeContext = writeContext;
        this.writeRelationshipService = writeRelationshipService;
        this.configurationConversions = configurationConversions;
        this.instrumentedPathFindingAlgorithms = instrumentedPathFindingAlgorithms;
        this.synchroniser = synchroniser;
    }

    static PathFindingAlgorithmsWriteModeBusinessFacade create(
        Log log,
        RequestScopedDependencies requestScopedDependencies,
        WriteContext writeContext,
        WriteRelationshipService writeRelationshipService,
        ConfigurationProductsFactory configurationProductsFactory,
        InstrumentedPathFindingAlgorithms instrumentedPathFindingAlgorithms,
        Synchroniser synchroniser
    ) {
        var configurationConversions = new PathFindingConfigurationConversions(configurationProductsFactory);

        return new PathFindingAlgorithmsWriteModeBusinessFacade(
            log,
            requestScopedDependencies,
            writeContext,
            writeRelationshipService,
            configurationConversions,
            instrumentedPathFindingAlgorithms,
            synchroniser
        );
    }

    public <RESULT> RESULT bellmanFord(
        GraphName graphName,
        AllShortestPathsBellmanFordWriteConfig configuration,
        ResultBuilder<AllShortestPathsBellmanFordWriteConfig, BellmanFordResult, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var writeStep = new BellmanFordWriteStep(
            writeRelationshipService,
            configuration.writeRelationshipType(),
            configuration.writeNegativeCycles(),
            configuration.writeNodeIds(),
            configuration.writeCosts(),
            configuration::resolveResultStore,
            configuration.jobId()
        );

        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.bellmanFord(
                graphName,
                configuration,
                Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
                new WriteResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT deltaStepping(
        GraphName graphName,
        AllShortestPathsDeltaWriteConfig configuration,
        ResultBuilder<AllShortestPathsDeltaWriteConfig, PathFindingResult, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var writeStep = createShortestPathWriteStep(configuration);

        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.deltaStepping(
                graphName,
                configuration,
                Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
                new WriteResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT kSpanningTree(
        GraphName graphName,
        KSpanningTreeWriteConfig configuration,
        ResultBuilder<KSpanningTreeWriteConfig, SpanningTree, RESULT, Void> resultBuilder
    ) {
        var writeStep = new KSpanningTreeWriteStep(
            log,
            requestScopedDependencies,
            configuration.writeProperty(),
            writeContext,
            configuration::resolveResultStore,
            configuration.jobId(),
            configuration.writeConcurrency()
        );

        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.kSpanningTree(
                graphName,
                configuration,
                Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
                new WriteResultRenderer<>(configuration, resultBuilder)
            )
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
                configuration,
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
                configuration,
                Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
                new WriteResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT prizeCollectingSteinerTree(
        GraphName graphName,
        PCSTWriteConfig configuration,
        ResultBuilder<PCSTWriteConfig, PrizeCollectingSteinerTreeResult, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var writeStep = new PrizeCollectingSteinerTreeWriteStep(
            writeRelationshipService,
            configuration.writeRelationshipType(),
            configuration.writeProperty(),
            configuration::resolveResultStore,
            configuration.jobId()
        );

        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.prizeCollectingSteinerTree(
                graphName,
                configuration,
                Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
                new WriteResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT singlePairShortestPathAStar(
        GraphName graphName,
        ShortestPathAStarWriteConfig configuration,
        ResultBuilder<ShortestPathAStarWriteConfig, PathFindingResult, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var writeStep = createShortestPathWriteStep(configuration);

        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.singlePairShortestPathAStar(
                graphName,
                configuration,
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

    public <RESULT> RESULT singlePairShortestPathYens(
        GraphName graphName,
        ShortestPathYensWriteConfig configuration,
        ResultBuilder<ShortestPathYensWriteConfig, PathFindingResult, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var writeStep = createShortestPathWriteStep(configuration);

        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.singlePairShortestPathYens(
                graphName,
                configuration,
                Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
                new WriteResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT singleSourceShortestPathDijkstra(
        GraphName graphName,
        AllShortestPathsDijkstraWriteConfig configuration,
        ResultBuilder<AllShortestPathsDijkstraWriteConfig, PathFindingResult, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var writeStep = createShortestPathWriteStep(configuration);

        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.singleSourceShortestPathDijkstra(
                graphName,
                configuration,
                Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
                new WriteResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT spanningTree(
        GraphName graphName,
        SpanningTreeWriteConfig configuration,
        ResultBuilder<SpanningTreeWriteConfig, SpanningTree, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var writeStep = new SpanningTreeWriteStep(
            writeRelationshipService,
            configuration.writeRelationshipType(),
            configuration.writeProperty(),
            configuration::resolveResultStore,
            configuration.jobId()
        );

        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.spanningTree(
                graphName,
                configuration,
                Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
                new WriteResultRenderer<>(configuration, resultBuilder)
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
