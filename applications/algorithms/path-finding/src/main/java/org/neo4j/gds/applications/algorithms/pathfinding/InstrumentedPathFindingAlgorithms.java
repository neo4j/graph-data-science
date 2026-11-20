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

import org.apache.commons.lang3.tuple.Pair;
import org.neo4j.gds.InputNodes;
import org.neo4j.gds.allshortestpaths.AllShortestPathsConfig;
import org.neo4j.gds.allshortestpaths.AllShortestPathsStreamResult;
import org.neo4j.gds.api.GraphName;
import org.neo4j.gds.api.nodeproperties.ValueType;
import org.neo4j.gds.applications.algorithms.execution.ConfigurationProducts;
import org.neo4j.gds.applications.algorithms.execution.LaunchConvenience;
import org.neo4j.gds.applications.algorithms.machinery.AlgorithmLabel;
import org.neo4j.gds.applications.algorithms.machinery.ProgressTrackerCreator;
import org.neo4j.gds.applications.algorithms.machinery.RequestScopedDependencies;
import org.neo4j.gds.applications.algorithms.machinery.ResultRenderer;
import org.neo4j.gds.applications.algorithms.machinery.SideEffect;
import org.neo4j.gds.collections.ha.HugeLongArray;
import org.neo4j.gds.collections.haa.HugeAtomicLongArray;
import org.neo4j.gds.core.loading.validation.GraphLoadETLBuilder;
import org.neo4j.gds.core.loading.validation.NodePropertyMustExistOnAllLabels;
import org.neo4j.gds.core.loading.validation.NodePropertyTypeRequirement;
import org.neo4j.gds.core.loading.validation.NonNegativeWeightsOnlyETL;
import org.neo4j.gds.core.loading.validation.RelationshipPropertyGraphStoreValidation;
import org.neo4j.gds.core.loading.validation.SourceNodeRequirement;
import org.neo4j.gds.core.loading.validation.SourceNodeTargetNodeGraphStoreValidation;
import org.neo4j.gds.core.loading.validation.SourceNodeTargetNodesValidation;
import org.neo4j.gds.core.loading.validation.SourceNodesRequirement;
import org.neo4j.gds.core.loading.validation.UndirectedOnlyRequirement;
import org.neo4j.gds.core.utils.logging.GdsLoggers;
import org.neo4j.gds.dag.longestPath.DagLongestPathBaseConfig;
import org.neo4j.gds.dag.topologicalsort.TopologicalSortBaseConfig;
import org.neo4j.gds.dag.topologicalsort.TopologicalSortResult;
import org.neo4j.gds.kspanningtree.KSpanningTreeBaseConfig;
import org.neo4j.gds.maxflow.FlowResult;
import org.neo4j.gds.maxflow.MaxFlowParameters;
import org.neo4j.gds.mcmf.CostFlowResult;
import org.neo4j.gds.mcmf.MCMFParameters;
import org.neo4j.gds.paths.astar.config.ShortestPathAStarBaseConfig;
import org.neo4j.gds.paths.bellmanford.AllShortestPathsBellmanFordBaseConfig;
import org.neo4j.gds.paths.bellmanford.BellmanFordResult;
import org.neo4j.gds.paths.delta.config.AllShortestPathsDeltaBaseConfig;
import org.neo4j.gds.paths.dijkstra.DijkstraMemoryEstimateParameters;
import org.neo4j.gds.paths.dijkstra.DijkstraSourceTargetParameters;
import org.neo4j.gds.paths.dijkstra.PathFindingResult;
import org.neo4j.gds.paths.dijkstra.config.DijkstraBaseConfig;
import org.neo4j.gds.paths.yens.config.ShortestPathYensBaseConfig;
import org.neo4j.gds.pcst.PCSTBaseConfig;
import org.neo4j.gds.pricesteiner.PrizeCollectingSteinerTreeResult;
import org.neo4j.gds.spanningtree.SpanningTree;
import org.neo4j.gds.spanningtree.SpanningTreeBaseConfig;
import org.neo4j.gds.steiner.SteinerTreeParameters;
import org.neo4j.gds.steiner.SteinerTreeResult;
import org.neo4j.gds.traversal.RandomWalkBaseConfig;
import org.neo4j.gds.traversal.TraversalParameters;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

public final class InstrumentedPathFindingAlgorithms {
    private final TrackedPathFindingAlgorithms algorithms;
    private final PathFindingAlgorithmsEstimationModeBusinessFacade estimationFacade;
    private final LaunchConvenience launchConvenience;

    private InstrumentedPathFindingAlgorithms(
        TrackedPathFindingAlgorithms algorithms,
        PathFindingAlgorithmsEstimationModeBusinessFacade estimationFacade,
        LaunchConvenience launchConvenience
    ) {
        this.algorithms = algorithms;
        this.estimationFacade = estimationFacade;
        this.launchConvenience = launchConvenience;
    }

    public static InstrumentedPathFindingAlgorithms create(
        GdsLoggers loggers,
        RequestScopedDependencies requestScopedDependencies,
        ProgressTrackerCreator progressTrackerCreator,
        PathFindingAlgorithmsEstimationModeBusinessFacade estimationFacade,
        LaunchConvenience launchConvenience
    ) {
        var algorithms = new PathFindingAlgorithms(loggers.log());

        var trackedPathFindingAlgorithms = new TrackedPathFindingAlgorithms(
            algorithms,
            requestScopedDependencies,
            progressTrackerCreator
        );

        return new InstrumentedPathFindingAlgorithms(
            trackedPathFindingAlgorithms,
            estimationFacade,
            launchConvenience
        );
    }

    public <RESULT, METADATA> CompletableFuture<RESULT> allShortestPaths(
        GraphName graphName,
        AllShortestPathsConfig configuration,
        Optional<SideEffect<Stream<AllShortestPathsStreamResult>, METADATA>> sideEffect,
        ResultRenderer<Stream<AllShortestPathsStreamResult>, RESULT, METADATA> resultRenderer
    ) {
        return launchConvenience.launchAlgorithm(
            graphName,
            configuration,
            GraphLoadETLBuilder.from(configuration),
            (graphResources, __) -> algorithms.allShortestPaths(
                graphResources.graph(),
                graphResources.nodeTranslator(),
                configuration
            ),
            () -> estimationFacade.allShortestPaths(configuration),
            AlgorithmLabel.AllShortestPaths,
            sideEffect,
            resultRenderer
        );
    }

    public <RESULT, METADATA> CompletableFuture<RESULT> bellmanFord(
        GraphName graphName,
        AllShortestPathsBellmanFordBaseConfig configuration,
        Optional<SideEffect<BellmanFordResult, METADATA>> sideEffect,
        ResultRenderer<BellmanFordResult, RESULT, METADATA> resultRenderer
    ) {
        return launchConvenience.launchAlgorithm(
            graphName,
            configuration,
            GraphLoadETLBuilder.from(configuration),
            (graphResources, __) -> algorithms.bellmanFord(
                graphResources.graph(),
                graphResources.nodeTranslator(),
                configuration
            ),
            () -> estimationFacade.bellmanFord(configuration),
            AlgorithmLabel.BellmanFord,
            sideEffect,
            resultRenderer
        );
    }

    public <RESULT, METADATA> CompletableFuture<RESULT> breadthFirstSearch(
        GraphName graphName,
        ConfigurationProducts<TraversalParameters, Void> configurationProducts,
        Optional<SideEffect<HugeLongArray, METADATA>> sideEffect,
        ResultRenderer<HugeLongArray, RESULT, METADATA> resultRenderer
    ) {
        configurationProducts.graphLoadETLBuilder()
            .withGraphLoadedETL(
                new SourceNodeTargetNodesValidation((nodeTranslator, graph) -> {
                    var parameters = configurationProducts.parameters(nodeTranslator, graph);

                    return Pair.of(parameters.sourceNode(), parameters.targetNodes());
                })
            );

        return launchConvenience.launchAlgorithm(
            graphName,
            configurationProducts,
            configurationProducts.graphLoadETLBuilder(), // remove later
            (graphResources, __) -> algorithms.breadthFirstSearch(
                graphResources.graph(),
                graphResources.nodeTranslator(),
                configurationProducts
            ),
            estimationFacade::breadthFirstSearch,
            AlgorithmLabel.BFS,
            sideEffect,
            resultRenderer
        );
    }

    public <RESULT, METADATA> CompletableFuture<RESULT> deltaStepping(
        GraphName graphName,
        AllShortestPathsDeltaBaseConfig configuration,
        Optional<SideEffect<PathFindingResult, METADATA>> sideEffect,
        ResultRenderer<PathFindingResult, RESULT, METADATA> resultRenderer
    ) {
        var graphLoadETLBuilder = GraphLoadETLBuilder.from(configuration)
            .withGraphStoreFilteredETL(new SourceNodeRequirement(configuration.sourceNode()));

        return launchConvenience.launchAlgorithm(
            graphName,
            configuration,
            graphLoadETLBuilder,
            (graphResources, __) -> algorithms.deltaStepping(
                graphResources.graph(),
                graphResources.nodeTranslator(),
                configuration
            ),
            estimationFacade::deltaStepping,
            AlgorithmLabel.DeltaStepping,
            sideEffect,
            resultRenderer
        );
    }

    public <RESULT, METADATA> CompletableFuture<RESULT> depthFirstSearch(
        GraphName graphName,
        ConfigurationProducts<TraversalParameters, Void> configurationProducts,
        Optional<SideEffect<HugeLongArray, METADATA>> sideEffect,
        ResultRenderer<HugeLongArray, RESULT, METADATA> resultRenderer
    ) {
        configurationProducts.graphLoadETLBuilder()
            .withGraphLoadedETL(
                new SourceNodeTargetNodesValidation((nodeTranslator, graph) -> {
                    var parameters = configurationProducts.parameters(nodeTranslator, graph);

                    return Pair.of(parameters.sourceNode(), parameters.targetNodes());
                })
            );

        return launchConvenience.launchAlgorithm(
            graphName,
            configurationProducts,
            configurationProducts.graphLoadETLBuilder(), // remove later
            (graphResources, __) -> algorithms.depthFirstSearch(
                graphResources.graph(),
                graphResources.nodeTranslator(),
                configurationProducts
            ),
            estimationFacade::depthFirstSearch,
            AlgorithmLabel.DFS,
            sideEffect,
            resultRenderer
        );
    }

    public <RESULT, METADATA> CompletableFuture<RESULT> kSpanningTree(
        GraphName graphName,
        KSpanningTreeBaseConfig configuration,
        Optional<SideEffect<SpanningTree, METADATA>> sideEffect,
        ResultRenderer<SpanningTree, RESULT, METADATA> resultRenderer
    ) {
        var graphLoadETLBuilder = GraphLoadETLBuilder.from(configuration)
            .withGraphStoreFilteredETL(new SourceNodeRequirement(configuration.sourceNode()))
            .withGraphStoreFilteredETL(new UndirectedOnlyRequirement("K-Spanning Tree"));

        return launchConvenience.launchAlgorithm(
            graphName,
            configuration,
            graphLoadETLBuilder,
            (graphResources, __) -> algorithms.kSpanningTree(
                graphResources.graph(),
                graphResources.nodeTranslator(),
                configuration
            ),
            estimationFacade::kSpanningTree,
            AlgorithmLabel.KSpanningTree,
            sideEffect,
            resultRenderer
        );
    }

    public <RESULT, METADATA> CompletableFuture<RESULT> longestPath(
        GraphName graphName,
        DagLongestPathBaseConfig configuration,
        Optional<SideEffect<PathFindingResult, METADATA>> sideEffect,
        ResultRenderer<PathFindingResult, RESULT, METADATA> resultRenderer
    ) {
        return launchConvenience.launchAlgorithm(
            graphName,
            configuration,
            GraphLoadETLBuilder.from(configuration),
            (graphResources, __) -> algorithms.longestPath(graphResources.graph(), configuration),
            estimationFacade::longestPath,
            AlgorithmLabel.LongestPath,
            sideEffect,
            resultRenderer
        );
    }

    public <RESULT, METADATA> CompletableFuture<RESULT> maxFlow(
        GraphName graphName,
        ConfigurationProducts<MaxFlowParameters, MaxFlowEstimationParameters> configurationProducts,
        InputNodes sourceNodes,
        InputNodes targetNodes,
        Optional<String> nodeCapacityProperty,
        Optional<SideEffect<FlowResult, METADATA>> sideEffect,
        ResultRenderer<FlowResult, RESULT, METADATA> resultRenderer
    ) {
        configurationProducts.graphLoadETLBuilder()
            .withGraphStoreFilteredETL(
                FlowAlgorithmRequirements.create(
                    sourceNodes,
                    targetNodes,
                    nodeCapacityProperty
                )
            );

        return launchConvenience.launchAlgorithm(
            graphName,
            configurationProducts,
            configurationProducts.graphLoadETLBuilder(),
            (graphResources, __) -> algorithms.maxFlow(
                graphResources.graph(),
                graphResources.nodeTranslator(),
                configurationProducts
            ),
            () -> estimationFacade.maxFlow(configurationProducts.estimationParameters()),
            AlgorithmLabel.MaxFlow,
            sideEffect,
            resultRenderer
        );
    }

    public <RESULT, METADATA> CompletableFuture<RESULT> minCostMaxFlow(
        GraphName graphName,
        ConfigurationProducts<MCMFParameters, Void> configurationProducts,
        InputNodes sourceNodes,
        InputNodes targetNodes,
        Optional<String> nodeCapacityProperty,
        Optional<String> costProperty,
        Optional<SideEffect<CostFlowResult, METADATA>> sideEffect,
        ResultRenderer<CostFlowResult, RESULT, METADATA> resultRenderer
    ) {
        configurationProducts.graphLoadETLBuilder()
            .withGraphStoreFilteredETL(
                FlowAlgorithmRequirements.create(
                    sourceNodes,
                    targetNodes,
                    nodeCapacityProperty
                )
            );

        configurationProducts.secondGraphLoadETLBuilder()
            .withGraphStoreFilteredETL(
                new RelationshipPropertyGraphStoreValidation(costProperty, "costProperty")
            );

        return launchConvenience.launchAlgorithm(
            graphName,
            configurationProducts,
            configurationProducts.graphLoadETLBuilder(),
            false,
            costProperty,
            Optional.of(configurationProducts.secondGraphLoadETLBuilder()),
            (graphResources, secondGraphResources) -> algorithms.minCostMaxFlow(
                graphResources.graph(),
                secondGraphResources.orElseThrow().graph(),
                graphResources.nodeTranslator(),
                configurationProducts
            ),
            () -> {
                var estimationParameters = new MinCostMaxFlowEstimationParameters(
                    sourceNodes.size(),
                    targetNodes.size(),
                    nodeCapacityProperty.isPresent()
                );

                return estimationFacade.minCostMaxFlow(estimationParameters);
            },
            AlgorithmLabel.MinCostMaxFlow,
            sideEffect,
            resultRenderer
        );
    }

    public <RESULT, METADATA> CompletableFuture<RESULT> prizeCollectingSteinerTree(
        GraphName graphName,
        PCSTBaseConfig configuration,
        Optional<SideEffect<PrizeCollectingSteinerTreeResult, METADATA>> sideEffect,
        ResultRenderer<PrizeCollectingSteinerTreeResult, RESULT, METADATA> resultRenderer
    ) {
        var graphLoadETLBuilder = GraphLoadETLBuilder.from(configuration)
            .withGraphStoreFilteredETL(new UndirectedOnlyRequirement("Prize-collecting Steiner Tree"))
            .withGraphStoreFilteredETL(new NodePropertyMustExistOnAllLabels(configuration.prizeProperty()))
            .withGraphStoreFilteredETL(
                new NodePropertyTypeRequirement(configuration.prizeProperty(), List.of(ValueType.DOUBLE))
            );

        return launchConvenience.launchAlgorithm(
            graphName,
            configuration,
            graphLoadETLBuilder,
            (graphResources, __) -> algorithms.prizeCollectingSteinerTree(graphResources.graph(), configuration),
            estimationFacade::prizeCollectingSteinerTree,
            AlgorithmLabel.PrizeCollectingSteinerTree,
            sideEffect,
            resultRenderer
        );
    }

    public <RESULT, METADATA> CompletableFuture<RESULT> randomWalk(
        GraphName graphName,
        RandomWalkBaseConfig configuration,
        Optional<SideEffect<Stream<long[]>, METADATA>> sideEffect,
        ResultRenderer<Stream<long[]>, RESULT, METADATA> resultRenderer
    ) {
        var graphLoadETLBuilder = GraphLoadETLBuilder.from(configuration)
            .withGraphStoreFilteredETL(new SourceNodesRequirement(configuration.sourceNodes()))
            .withGraphLoadedETL(new NonNegativeWeightsOnlyETL(configuration.concurrency()));

        return launchConvenience.launchAlgorithm(
            graphName,
            configuration,
            graphLoadETLBuilder,
            (graphResources, __) -> algorithms.randomWalk(
                graphResources,
                configuration
            ),
            () -> estimationFacade.randomWalk(configuration),
            AlgorithmLabel.RandomWalk,
            sideEffect,
            resultRenderer
        );
    }

    /**
     * Here we have a variant of RandomWalk where, for unknown reasons, we did not reuse the original RandomWalk code.
     * We might have copied it and made a few changes to satisfy the "CountingNodeVisits" bit. But looking at it today,
     * it is not obvious to me how to de-duplicate this. So I am leaving it as an exercise for the next person.
     * Also, it was never used so perhaps better to scrap it?
     * Anyway, it might have been built for a reason, so here it is.
     */
    <RESULT, METADATA> CompletableFuture<RESULT> randomWalkCountingNodeVisits(
        GraphName graphName,
        RandomWalkBaseConfig configuration,
        Optional<SideEffect<HugeAtomicLongArray, METADATA>> sideEffect,
        ResultRenderer<HugeAtomicLongArray, RESULT, METADATA> resultRenderer
    ) {
        var graphLoadETLBuilder = GraphLoadETLBuilder.from(configuration)
            .withGraphStoreFilteredETL(new SourceNodesRequirement(configuration.sourceNodes()))
            .withGraphLoadedETL(new RandomWalkGraphValidation(configuration.concurrency()));

        return launchConvenience.launchAlgorithm(
            graphName,
            configuration,
            graphLoadETLBuilder,
            (graphResources, __) -> algorithms.randomWalkCountingNodeVisits(
                graphResources,
                configuration
            ),
            () -> estimationFacade.randomWalkCountingVisits(configuration),
            AlgorithmLabel.RandomWalk, // nope, they didn't create a new label
            sideEffect,
            resultRenderer
        );
    }

    <RESULT, METADATA> CompletableFuture<RESULT> singlePairShortestPathAStar(
        GraphName graphName,
        ShortestPathAStarBaseConfig configuration,
        Optional<SideEffect<PathFindingResult, METADATA>> sideEffect,
        ResultRenderer<PathFindingResult, RESULT, METADATA> resultRenderer
    ) {
        var graphLoadETLBuilder = GraphLoadETLBuilder.from(configuration)
            .withGraphStoreFilteredETL(
                new SourceNodeTargetNodeGraphStoreValidation(configuration.sourceNode(), configuration.targetNode())
            )
            .withGraphLoadedETL(new NonNegativeWeightsOnlyETL(configuration.concurrency()));

        return launchConvenience.launchAlgorithm(
            graphName,
            configuration,
            graphLoadETLBuilder,
            (graphResources, __) -> algorithms.singlePairShortestPathAStar(
                graphResources.graph(),
                graphResources.nodeTranslator(),
                configuration
            ),
            estimationFacade::singlePairShortestPathAStar,
            AlgorithmLabel.AStar,
            sideEffect,
            resultRenderer
        );
    }

    public <RESULT, METADATA> CompletableFuture<RESULT> singlePairShortestPathDijkstra(
        GraphName graphName,
        ConfigurationProducts<DijkstraSourceTargetParameters, DijkstraMemoryEstimateParameters> configurationProducts,
        Optional<SideEffect<PathFindingResult, METADATA>> sideEffect,
        ResultRenderer<PathFindingResult, RESULT, METADATA> resultRenderer,
        boolean validateWeights
    ) {
        configurationProducts.graphLoadETLBuilder()
            .withGraphLoadedETL(
                new SourceNodeTargetNodesValidation((nodeTranslator, graph) -> {
                    var parameters = configurationProducts.parameters(nodeTranslator, graph);

                    return Pair.of(parameters.sourceNode(), parameters.targetsList());
                })
            );

        if (validateWeights) {
            configurationProducts.graphLoadETLBuilder().withGraphLoadedETL(
                new NonNegativeWeightsOnlyETL(configurationProducts.requestConfiguration().concurrency())
            );
        }

        return launchConvenience.launchAlgorithm(
            graphName,
            configurationProducts,
            configurationProducts.graphLoadETLBuilder(),
            false,
            Optional.empty(),
            Optional.empty(),
            (graphResources, __) -> algorithms.singlePairShortestPathDijkstra(
                graphResources.graph(),
                configurationProducts.requestConfiguration(),
                configurationProducts.parameters(graphResources.nodeTranslator(), graphResources.graph())
            ),
            () -> estimationFacade.singlePairShortestPathDijkstra(configurationProducts.estimationParameters()),
            AlgorithmLabel.Dijkstra,
            sideEffect,
            resultRenderer
        );
    }

    <RESULT, METADATA> CompletableFuture<RESULT> singlePairShortestPathYens(
        GraphName graphName,
        ShortestPathYensBaseConfig configuration,
        Optional<SideEffect<PathFindingResult, METADATA>> sideEffect,
        ResultRenderer<PathFindingResult, RESULT, METADATA> resultRenderer
    ) {
        var graphLoadETLBuilder = GraphLoadETLBuilder.from(configuration)
            .withGraphStoreFilteredETL(
                new SourceNodeTargetNodeGraphStoreValidation(configuration.sourceNode(), configuration.targetNode())
            );

        return launchConvenience.launchAlgorithm(
            graphName,
            configuration,
            graphLoadETLBuilder,
            (graphResources, __) -> algorithms.singlePairShortestPathYens(
                graphResources.graph(),
                graphResources.nodeTranslator(),
                configuration
            ),
            () -> estimationFacade.singlePairShortestPathYens(configuration),
            AlgorithmLabel.Yens,
            sideEffect,
            resultRenderer
        );
    }

    <RESULT, METADATA> CompletableFuture<RESULT> singleSourceShortestPathDijkstra(
        GraphName graphName,
        DijkstraBaseConfig configuration,
        Optional<SideEffect<PathFindingResult, METADATA>> sideEffect,
        ResultRenderer<PathFindingResult, RESULT, METADATA> resultRenderer
    ) {
        var graphLoadETLBuilder = GraphLoadETLBuilder.from(configuration)
            .withGraphStoreFilteredETL(new SourceNodeRequirement(configuration.sourceNode()));

        return launchConvenience.launchAlgorithm(
            graphName,
            configuration,
            graphLoadETLBuilder,
            (graphResources, __) -> algorithms.singleSourceShortestPathDijkstra(
                graphResources.graph(),
                graphResources.nodeTranslator(),
                configuration
            ),
            () -> estimationFacade.singleSourceShortestPathDijkstra(configuration),
            AlgorithmLabel.SingleSourceDijkstra,
            sideEffect,
            resultRenderer
        );
    }

    <RESULT, METADATA> CompletableFuture<RESULT> spanningTree(
        GraphName graphName,
        SpanningTreeBaseConfig configuration,
        Optional<SideEffect<SpanningTree, METADATA>> sideEffect,
        ResultRenderer<SpanningTree, RESULT, METADATA> resultRenderer
    ) {
        var graphLoadETLBuilder = GraphLoadETLBuilder.from(configuration)
            .withGraphStoreFilteredETL(new SourceNodeRequirement(configuration.sourceNode()))
            .withGraphStoreFilteredETL(new UndirectedOnlyRequirement("Spanning Tree"));

        return launchConvenience.launchAlgorithm(
            graphName,
            configuration,
            graphLoadETLBuilder,
            (graphResources, __) -> algorithms.spanningTree(
                graphResources.graph(),
                graphResources.nodeTranslator(),
                configuration
            ),
            estimationFacade::spanningTree,
            AlgorithmLabel.SpanningTree,
            sideEffect,
            resultRenderer
        );
    }

    public <RESULT, METADATA> CompletableFuture<RESULT> steinerTree(
        GraphName graphName,
        ConfigurationProducts<SteinerTreeParameters, SteinerTreeEstimationParameters> configurationProducts,
        Optional<SideEffect<SteinerTreeResult, METADATA>> sideEffect,
        ResultRenderer<SteinerTreeResult, RESULT, METADATA> resultRenderer
    ) {
        configurationProducts.graphLoadETLBuilder()
            .withGraphLoadedETL(
                new SourceNodeTargetNodesValidation((nodeTranslator, graph) -> {
                    var parameters = configurationProducts.parameters(nodeTranslator, graph);

                    return Pair.of(parameters.sourceNode(), parameters.targetNodes());
                })
            );

        return launchConvenience.launchAlgorithm(
            graphName,
            configurationProducts,
            configurationProducts.graphLoadETLBuilder(),
            (graphResources, __) -> algorithms.steinerTree(
                graphResources.graph(),
                configurationProducts.requestConfiguration(),
                configurationProducts.parameters(graphResources.nodeTranslator(), graphResources.graph())
            ),
            () -> estimationFacade.steinerTree(configurationProducts.estimationParameters().applyRerouting()),
            AlgorithmLabel.SteinerTree,
            sideEffect,
            resultRenderer
        );
    }

    public <RESULT, METADATA> CompletableFuture<RESULT> topologicalSort(
        GraphName graphName,
        TopologicalSortBaseConfig configuration,
        Optional<SideEffect<TopologicalSortResult, METADATA>> sideEffect,
        ResultRenderer<TopologicalSortResult, RESULT, METADATA> resultRenderer
    ) {
        return launchConvenience.launchAlgorithm(
            graphName,
            configuration,
            GraphLoadETLBuilder.from(configuration),
            (graphResources, __) -> algorithms.topologicalSort(graphResources.graph(), configuration),
            estimationFacade::topologicalSort,
            AlgorithmLabel.TopologicalSort,
            sideEffect,
            resultRenderer
        );
    }
}
