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

import org.neo4j.gds.allshortestpaths.AllShortestPathsConfig;
import org.neo4j.gds.allshortestpaths.AllShortestPathsStreamResult;
import org.neo4j.gds.api.GraphName;
import org.neo4j.gds.applications.algorithms.execution.ConfigurationProductsFactory;
import org.neo4j.gds.applications.algorithms.execution.machinery.Synchroniser;
import org.neo4j.gds.applications.algorithms.machinery.StreamResultBuilder;
import org.neo4j.gds.applications.algorithms.machinery.StreamResultRenderer;
import org.neo4j.gds.collections.ha.HugeLongArray;
import org.neo4j.gds.dag.longestPath.DagLongestPathBaseConfig;
import org.neo4j.gds.dag.topologicalsort.TopologicalSortBaseConfig;
import org.neo4j.gds.dag.topologicalsort.TopologicalSortResult;
import org.neo4j.gds.maxflow.FlowResult;
import org.neo4j.gds.maxflow.MaxFlowBaseConfig;
import org.neo4j.gds.mcmf.CostFlowResult;
import org.neo4j.gds.mcmf.MCMFBaseConfig;
import org.neo4j.gds.paths.astar.config.ShortestPathAStarBaseConfig;
import org.neo4j.gds.paths.bellmanford.AllShortestPathsBellmanFordBaseConfig;
import org.neo4j.gds.paths.bellmanford.BellmanFordResult;
import org.neo4j.gds.paths.delta.config.AllShortestPathsDeltaBaseConfig;
import org.neo4j.gds.paths.dijkstra.PathFindingResult;
import org.neo4j.gds.paths.dijkstra.config.DijkstraBaseConfig;
import org.neo4j.gds.paths.dijkstra.config.DijkstraSourceTargetsBaseConfig;
import org.neo4j.gds.paths.traverse.BfsBaseConfig;
import org.neo4j.gds.paths.traverse.DfsBaseConfig;
import org.neo4j.gds.paths.yens.config.ShortestPathYensBaseConfig;
import org.neo4j.gds.pcst.PCSTBaseConfig;
import org.neo4j.gds.pricesteiner.PrizeCollectingSteinerTreeResult;
import org.neo4j.gds.spanningtree.SpanningTree;
import org.neo4j.gds.spanningtree.SpanningTreeBaseConfig;
import org.neo4j.gds.steiner.SteinerTreeBaseConfig;
import org.neo4j.gds.steiner.SteinerTreeResult;
import org.neo4j.gds.traversal.RandomWalkBaseConfig;

import java.util.Optional;
import java.util.stream.Stream;

/**
 * Here is the top level business facade for all your path finding stream needs.
 * It will have all pathfinding algorithms on it, in stream mode.
 */
public final class PathFindingAlgorithmsStreamModeBusinessFacade {
    private final PathFindingConfigurationConversions configurationConversions;
    private final InstrumentedPathFindingAlgorithms instrumentedPathFindingAlgorithms;
    private final Synchroniser synchroniser;

    private PathFindingAlgorithmsStreamModeBusinessFacade(
        PathFindingConfigurationConversions configurationConversions,
        InstrumentedPathFindingAlgorithms instrumentedPathFindingAlgorithms,
        Synchroniser synchroniser
    ) {
        this.configurationConversions = configurationConversions;
        this.instrumentedPathFindingAlgorithms = instrumentedPathFindingAlgorithms;
        this.synchroniser = synchroniser;
    }

    static PathFindingAlgorithmsStreamModeBusinessFacade create(
        ConfigurationProductsFactory configurationProductsFactory,
        InstrumentedPathFindingAlgorithms instrumentedPathFindingAlgorithms,
        Synchroniser synchroniser
    ) {
        return new PathFindingAlgorithmsStreamModeBusinessFacade(
            new PathFindingConfigurationConversions(configurationProductsFactory),
            instrumentedPathFindingAlgorithms,
            synchroniser
        );
    }

    public <RESULT> Stream<RESULT> allShortestPaths(
        GraphName graphName,
        AllShortestPathsConfig configuration,
        StreamResultBuilder<Stream<AllShortestPathsStreamResult>, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.allShortestPaths(
                graphName,
                configuration,
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }

    public <RESULT> Stream<RESULT> bellmanFord(
        GraphName graphName,
        AllShortestPathsBellmanFordBaseConfig configuration,
        StreamResultBuilder<BellmanFordResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.bellmanFord(
                graphName,
                configuration,
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }

    public <RESULT> Stream<RESULT> breadthFirstSearch(
        GraphName graphName,
        BfsBaseConfig configuration,
        StreamResultBuilder<HugeLongArray, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.breadthFirstSearch(
                graphName,
                configurationConversions.breadthFirstSearch(configuration),
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }

    public <RESULT> Stream<RESULT> deltaStepping(
        GraphName graphName,
        AllShortestPathsDeltaBaseConfig configuration,
        StreamResultBuilder<PathFindingResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.deltaStepping(
                graphName,
                configuration,
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }

    public <RESULT> Stream<RESULT> depthFirstSearch(
        GraphName graphName,
        DfsBaseConfig configuration,
        StreamResultBuilder<HugeLongArray, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.depthFirstSearch(
                graphName,
                configurationConversions.depthFirstSearch(configuration),
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }

    public <RESULT> Stream<RESULT> longestPath(
        GraphName graphName,
        DagLongestPathBaseConfig configuration,
        StreamResultBuilder<PathFindingResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.longestPath(
                graphName,
                configuration,
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }

    public <RESULT> Stream<RESULT> maxFlow(
        GraphName graphName,
        MaxFlowBaseConfig configuration,
        StreamResultBuilder<FlowResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.maxFlow(
                graphName,
                configuration,
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }

    public <RESULT> Stream<RESULT> minCostMaxFlow(
        GraphName graphName,
        MCMFBaseConfig configuration,
        StreamResultBuilder<CostFlowResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.minCostMaxFlow(
                graphName,
                configuration,
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }

    public <RESULT> Stream<RESULT> prizeCollectingSteinerTree(
        GraphName graphName,
        PCSTBaseConfig configuration,
        StreamResultBuilder<PrizeCollectingSteinerTreeResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.prizeCollectingSteinerTree(
                graphName,
                configuration,
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }

    public <RESULT> Stream<RESULT> randomWalk(
        GraphName graphName,
        RandomWalkBaseConfig configuration,
        StreamResultBuilder<Stream<long[]>, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.randomWalk(
                graphName,
                configuration,
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }

    public <RESULT> Stream<RESULT> singlePairShortestPathAStar(
        GraphName graphName,
        ShortestPathAStarBaseConfig configuration,
        StreamResultBuilder<PathFindingResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.singlePairShortestPathAStar(
                graphName,
                configuration,
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }

    public <RESULT> Stream<RESULT> singlePairShortestPathDijkstra(
        GraphName graphName,
        DijkstraSourceTargetsBaseConfig configuration,
        StreamResultBuilder<PathFindingResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.singlePairShortestPathDijkstra(
                graphName,
                configurationConversions.singlePairShortestPathDijkstra(configuration),
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder),
                true
            )
        );
    }

    public <RESULT> Stream<RESULT> singlePairShortestPathYens(
        GraphName graphName,
        ShortestPathYensBaseConfig configuration,
        StreamResultBuilder<PathFindingResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.singlePairShortestPathYens(
                graphName,
                configuration,
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }

    public <RESULT> Stream<RESULT> singleSourceShortestPathDijkstra(
        GraphName graphName,
        DijkstraBaseConfig configuration,
        StreamResultBuilder<PathFindingResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.singleSourceShortestPathDijkstra(
                graphName,
                configuration,
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }

    public <RESULT> Stream<RESULT> spanningTree(
        GraphName graphName,
        SpanningTreeBaseConfig configuration,
        StreamResultBuilder<SpanningTree, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.spanningTree(
                graphName,
                configuration,
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }

    public <RESULT> Stream<RESULT> steinerTree(
        GraphName graphName,
        SteinerTreeBaseConfig configuration,
        StreamResultBuilder<SteinerTreeResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.steinerTree(
                graphName,
                configurationConversions.steinerTree(configuration),
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }

    public <RESULT> Stream<RESULT> topologicalSort(
        GraphName graphName,
        TopologicalSortBaseConfig configuration,
        StreamResultBuilder<TopologicalSortResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.topologicalSort(
                graphName,
                configuration,
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }
}
