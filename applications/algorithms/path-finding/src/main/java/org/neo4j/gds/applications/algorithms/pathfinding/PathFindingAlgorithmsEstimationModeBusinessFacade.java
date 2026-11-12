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

import org.neo4j.gds.GraphParameters;
import org.neo4j.gds.allshortestpaths.AllShortestPathsConfig;
import org.neo4j.gds.allshortestpaths.AllShortestPathsMemoryEstimateDefinition;
import org.neo4j.gds.applications.algorithms.machinery.AlgorithmEstimationTemplate;
import org.neo4j.gds.applications.algorithms.machinery.MemoryEstimateResult;
import org.neo4j.gds.config.AlgoBaseConfig;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.exceptions.MemoryEstimationNotImplementedException;
import org.neo4j.gds.maxflow.MaxFlowBaseConfig;
import org.neo4j.gds.maxflow.MaxFlowMemoryEstimateDefinition;
import org.neo4j.gds.mcmf.MCMFBaseConfig;
import org.neo4j.gds.mcmf.MinCostMaxFlowMemoryEstimateDefinition;
import org.neo4j.gds.mem.MemoryEstimation;
import org.neo4j.gds.paths.astar.AStarMemoryEstimateDefinition;
import org.neo4j.gds.paths.astar.config.ShortestPathAStarBaseConfig;
import org.neo4j.gds.paths.bellmanford.AllShortestPathsBellmanFordBaseConfig;
import org.neo4j.gds.paths.bellmanford.BellmanFordMemoryEstimateDefinition;
import org.neo4j.gds.paths.delta.DeltaSteppingMemoryEstimateDefinition;
import org.neo4j.gds.paths.delta.config.AllShortestPathsDeltaBaseConfig;
import org.neo4j.gds.paths.dijkstra.DijkstraMemoryEstimateDefinition;
import org.neo4j.gds.paths.dijkstra.DijkstraMemoryEstimateParameters;
import org.neo4j.gds.paths.dijkstra.config.DijkstraBaseConfig;
import org.neo4j.gds.paths.traverse.BfsBaseConfig;
import org.neo4j.gds.paths.traverse.DfsBaseConfig;
import org.neo4j.gds.paths.traverse.bfs.BfsMemoryEstimateDefinition;
import org.neo4j.gds.paths.traverse.dfs.DfsMemoryEstimateDefinition;
import org.neo4j.gds.paths.yens.YensMemoryEstimateDefinition;
import org.neo4j.gds.paths.yens.config.ShortestPathYensBaseConfig;
import org.neo4j.gds.pcst.PCSTBaseConfig;
import org.neo4j.gds.pricesteiner.PrizeSteinerTreeMemoryEstimateDefinition;
import org.neo4j.gds.spanningtree.SpanningTreeBaseConfig;
import org.neo4j.gds.spanningtree.SpanningTreeMemoryEstimateDefinition;
import org.neo4j.gds.steiner.SteinerTreeBaseConfig;
import org.neo4j.gds.steiner.SteinerTreeMemoryEstimateDefinition;
import org.neo4j.gds.traversal.RandomWalkBaseConfig;
import org.neo4j.gds.traversal.RandomWalkCountingVisitsMemoryEstimateDefinition;
import org.neo4j.gds.traversal.RandomWalkMemoryEstimateDefinition;

/**
 * Here is the top level business facade for all your path finding memory estimation needs.
 * It will have all pathfinding algorithms on it, in estimate mode.
 */
public class PathFindingAlgorithmsEstimationModeBusinessFacade {
    private final AlgorithmEstimationTemplate algorithmEstimationTemplate;

    public PathFindingAlgorithmsEstimationModeBusinessFacade(AlgorithmEstimationTemplate algorithmEstimationTemplate) {
        this.algorithmEstimationTemplate = algorithmEstimationTemplate;
    }

    public MemoryEstimation allShortestPaths(AllShortestPathsConfig configuration) {
        return new AllShortestPathsMemoryEstimateDefinition(configuration.hasRelationshipWeightProperty())
            .memoryEstimation();
    }

    public MemoryEstimateResult allShortestPaths(
        AllShortestPathsConfig configuration,
        Object graphNameOrConfiguration
    ) {
        var memoryEstimation = allShortestPaths(configuration);

        return runEstimation(configuration, graphNameOrConfiguration, memoryEstimation);
    }

    public MemoryEstimateResult bellmanFord(
        AllShortestPathsBellmanFordBaseConfig configuration,
        Object graphNameOrConfiguration
    ) {
        var memoryEstimation = bellmanFord(configuration);

        return runEstimation(configuration, graphNameOrConfiguration, memoryEstimation);
    }

    public MemoryEstimation bellmanFord(AllShortestPathsBellmanFordBaseConfig configuration) {
        return new BellmanFordMemoryEstimateDefinition(configuration.trackNegativeCycles()).memoryEstimation();
    }

    public MemoryEstimateResult breadthFirstSearch(
        BfsBaseConfig configuration,
        Object graphNameOrConfiguration
    ) {
        var memoryEstimation = breadthFirstSearch();

        return runEstimation(configuration, graphNameOrConfiguration, memoryEstimation);
    }

    public MemoryEstimation breadthFirstSearch() {
        return new BfsMemoryEstimateDefinition().memoryEstimation();
    }

    public MemoryEstimateResult deltaStepping(
        AllShortestPathsDeltaBaseConfig configuration,
        Object graphNameOrConfiguration
    ) {
        var memoryEstimation = deltaStepping();

        return runEstimation(configuration, graphNameOrConfiguration, memoryEstimation);
    }

    public MemoryEstimation deltaStepping() {
        return new DeltaSteppingMemoryEstimateDefinition().memoryEstimation();
    }

    public MemoryEstimateResult depthFirstSearch(
        DfsBaseConfig configuration,
        Object graphNameOrConfiguration
    ) {
        var memoryEstimation = depthFirstSearch();

        return runEstimation(configuration, graphNameOrConfiguration, memoryEstimation);
    }

    public MemoryEstimation depthFirstSearch() {
        return new DfsMemoryEstimateDefinition().memoryEstimation();
    }

    MemoryEstimation kSpanningTree() {
        throw new MemoryEstimationNotImplementedException();
    }

    MemoryEstimation longestPath() {
        throw new MemoryEstimationNotImplementedException();
    }

    public MemoryEstimation maxFlow(MaxFlowBaseConfig configuration) {
        var parameters = new MaxFlowEstimationParameters(
            configuration.sourceNodes().size(),
            configuration.targetNodes().size(),
            configuration.useGapRelabelling(),
            configuration.nodeCapacityProperty().isPresent()
        );

        return maxFlow(parameters);
    }

    public MemoryEstimation maxFlow(MaxFlowEstimationParameters maxFlowEstimationParameters) {
        var estimateDefinition = new MaxFlowMemoryEstimateDefinition(
            maxFlowEstimationParameters.sourceNodesSize(),
            maxFlowEstimationParameters.targetNodesSize(),
            maxFlowEstimationParameters.useGapRelabelling(),
            maxFlowEstimationParameters.nodeCapacityPropertyIsPresent()
        );

        return estimateDefinition.memoryEstimation();
    }

    public MemoryEstimateResult maxFlow(
        MaxFlowBaseConfig configuration,
        Object graphNameOrConfiguration
    ) {
        var memoryEstimation = maxFlow(configuration);
        return runEstimation(configuration, graphNameOrConfiguration, memoryEstimation);
    }

    public MemoryEstimation mcmf(MCMFBaseConfig configuration) {
        var estimationParameters = new MinCostMaxFlowEstimationParameters(
            configuration.sourceNodes().size(),
            configuration.targetNodes().size(),
            configuration.nodeCapacityProperty().isPresent()
        );

        return minCostMaxFlow(estimationParameters);
    }

    public MemoryEstimation minCostMaxFlow(MinCostMaxFlowEstimationParameters parameters) {
        var estimateDefinition = new MinCostMaxFlowMemoryEstimateDefinition(
            parameters.sourceNodesSize(),
            parameters.targetNodesSize(),
            parameters.nodeCapacityPropertyIsPresent()
        );

        return estimateDefinition.memoryEstimation();
    }

    public MemoryEstimateResult mcmf(
        MCMFBaseConfig configuration,
        Object graphNameOrConfiguration
    ) {
        var memoryEstimation = mcmf(configuration);
        return runEstimation(configuration, graphNameOrConfiguration, memoryEstimation);
    }

    public MemoryEstimateResult prizeCollectingSteinerTree(
        PCSTBaseConfig configuration,
        Object graphNameOrConfiguration
    ) {
        var memoryEstimation = prizeCollectingSteinerTree();

        return runEstimation(configuration, graphNameOrConfiguration, memoryEstimation);
    }

    public MemoryEstimation prizeCollectingSteinerTree() {
        return new PrizeSteinerTreeMemoryEstimateDefinition().memoryEstimation();
    }

    public MemoryEstimateResult randomWalk(
        RandomWalkBaseConfig configuration,
        Object graphNameOrConfiguration
    ) {
        var memoryEstimation = randomWalk(configuration);

        return runEstimation(configuration, graphNameOrConfiguration, memoryEstimation);
    }

    public MemoryEstimation randomWalk(RandomWalkBaseConfig configuration) {
        return new RandomWalkMemoryEstimateDefinition(configuration.toMemoryEstimateParameters()).memoryEstimation();
    }

    public MemoryEstimation randomWalkCountingVisits(RandomWalkBaseConfig configuration) {
        return new RandomWalkCountingVisitsMemoryEstimateDefinition(configuration.toMemoryEstimateParameters())
            .memoryEstimation();
    }

    public MemoryEstimateResult singlePairShortestPathAStar(
        ShortestPathAStarBaseConfig configuration,
        Object graphNameOrConfiguration
    ) {
        var memoryEstimation = singlePairShortestPathAStar();

        return runEstimation(configuration, graphNameOrConfiguration, memoryEstimation);
    }

    public MemoryEstimation singlePairShortestPathAStar() {
        return new AStarMemoryEstimateDefinition().memoryEstimation();
    }

    public MemoryEstimateResult singlePairShortestPathDijkstra(
        DijkstraMemoryEstimateParameters memoryEstimateParameters,
        GraphParameters graphParameters,
        Object graphNameOrConfiguration,
        Concurrency concurrency
    ) {
        var memoryEstimation = singlePairShortestPathDijkstra(memoryEstimateParameters);

        return runEstimation(
            graphParameters,
            graphNameOrConfiguration,
            memoryEstimation,
            concurrency
        );
    }

    public MemoryEstimation singlePairShortestPathDijkstra(DijkstraMemoryEstimateParameters parameters) {
        var memoryEstimateDefinition = new DijkstraMemoryEstimateDefinition(parameters);

        return memoryEstimateDefinition.memoryEstimation();
    }

    public MemoryEstimateResult singlePairShortestPathYens(
        ShortestPathYensBaseConfig configuration,
        Object graphNameOrConfiguration
    ) {
        var memoryEstimation = singlePairShortestPathYens(configuration);

        return runEstimation(configuration, graphNameOrConfiguration, memoryEstimation);
    }

    public MemoryEstimation singlePairShortestPathYens(ShortestPathYensBaseConfig configuration) {
        var memoryEstimateDefinition = new YensMemoryEstimateDefinition(configuration.k());

        return memoryEstimateDefinition.memoryEstimation();
    }

    public MemoryEstimateResult singleSourceShortestPathDijkstra(
        DijkstraBaseConfig configuration,
        Object graphNameOrConfiguration
    ) {
        var memoryEstimation = singleSourceShortestPathDijkstra(configuration);

        return runEstimation(configuration, graphNameOrConfiguration, memoryEstimation);
    }

    public MemoryEstimation singleSourceShortestPathDijkstra(DijkstraBaseConfig configuration) {
        var memoryEstimateDefinition = new DijkstraMemoryEstimateDefinition(configuration.toMemoryEstimateParameters());

        return memoryEstimateDefinition.memoryEstimation();
    }

    public MemoryEstimateResult spanningTree(
        SpanningTreeBaseConfig configuration,
        Object graphNameOrConfiguration
    ) {
        var memoryEstimation = spanningTree();

        return runEstimation(configuration, graphNameOrConfiguration, memoryEstimation);
    }

    public MemoryEstimation spanningTree() {
        return new SpanningTreeMemoryEstimateDefinition().memoryEstimation();
    }

    public MemoryEstimateResult steinerTree(
        SteinerTreeBaseConfig configuration,
        Object graphNameOrConfiguration
    ) {
        var memoryEstimation = steinerTree(configuration.applyRerouting());

        return runEstimation(configuration, graphNameOrConfiguration, memoryEstimation);
    }

    public MemoryEstimation steinerTree(boolean applyRerouting) {
        return new SteinerTreeMemoryEstimateDefinition(applyRerouting).memoryEstimation();
    }

    MemoryEstimation topologicalSort() {
        throw new MemoryEstimationNotImplementedException();
    }

    private <CONFIGURATION extends AlgoBaseConfig> MemoryEstimateResult runEstimation(
        CONFIGURATION configuration,
        Object graphNameOrConfiguration,
        MemoryEstimation memoryEstimation
    ) {
        return runEstimation(
            configuration.toGraphParameters(),
            graphNameOrConfiguration,
            memoryEstimation,
            configuration.concurrency()
        );
    }

    private MemoryEstimateResult runEstimation(
        GraphParameters graphParameters,
        Object graphNameOrConfiguration,
        MemoryEstimation memoryEstimation,
        Concurrency concurrency
    ) {
        return algorithmEstimationTemplate.estimate(
            graphParameters,
            graphNameOrConfiguration,
            memoryEstimation,
            concurrency
        );
    }
}
