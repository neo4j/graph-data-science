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
package org.neo4j.gds.maxflow;

import org.apache.commons.lang3.tuple.Pair;
import org.neo4j.gds.Algorithm;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.collections.ha.HugeDoubleArray;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.termination.TerminationFlag;

public final class MaxFlow implements Algorithm<FlowResult> {
    private final ProgressTracker progressTracker;
    private final TerminationFlag terminationFlag;
    private final Graph graph;
    private final MaxFlowParameters parameters;
    private final NodeConstraintsIdMap constraints;
    private final Pair<NodeWithValue[], NodeWithValue[]> supplyAndDemand;

    public static MaxFlow create(
        Graph graph,
        MaxFlowParameters parameters,
        ProgressTracker progressTracker,
        TerminationFlag terminationFlag
    ) {
        NodeConstraintsIdMap nodeConstraints;
        Pair<NodeWithValue[], NodeWithValue[]> supplyAndDemand;
        if (parameters.nodeCapacityProperty().isEmpty()) {
            nodeConstraints = new IgnoreNodeConstraints();
            supplyAndDemand = SupplyAndDemandFactory.create(graph, parameters.sourceNodes(), parameters.targetNodes());
        } else {
            var nodePropertyValues = graph.nodeProperties(parameters.nodeCapacityProperty().get());
            nodeConstraints = NodeConstraintsFromPropertyIdMap.create(
                graph.nodeCount(),
                graph.relationshipCount(),
                nodePropertyValues,
                parameters.sourceNodes(),
                parameters.targetNodes()
            );
            supplyAndDemand = SupplyAndDemandFactory.create(
                graph,
                nodePropertyValues,
                parameters.sourceNodes(),
                parameters.targetNodes()
            );
        }
        return new MaxFlow(
            graph,
            parameters,
            progressTracker,
            terminationFlag,
            nodeConstraints,
            supplyAndDemand
        );
    }

    private MaxFlow(
        Graph graph,
        MaxFlowParameters parameters,
        ProgressTracker progressTracker,
        TerminationFlag terminationFlag,
        NodeConstraintsIdMap constraints,
        Pair<NodeWithValue[], NodeWithValue[]> supplyAndDemand
    ) {
        this.progressTracker = progressTracker;
        this.terminationFlag = terminationFlag;
        this.graph = graph;
        this.parameters = parameters;
        this.constraints = constraints;
        this.supplyAndDemand = supplyAndDemand;
    }

    public FlowResult compute() {
        progressTracker.beginSubTask();
        var flowGraph = createFlowGraph();
        var excess = HugeDoubleArray.newArray(flowGraph.nodeCount());
        var maxFlowPhase = new MaxFlowPhase(flowGraph, excess, parameters, progressTracker, terminationFlag);
        maxFlowPhase.computeMaxFlow();
        progressTracker.endSubTask();
        return flowGraph.createFlowResult();
    }

    private FlowGraph createFlowGraph() {
        return new FlowGraphBuilder(
            graph,
            supplyAndDemand.getLeft(),
            supplyAndDemand.getRight(),
            terminationFlag,
            parameters.concurrency(),
            constraints
        ).build();
    }
}
