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
package org.neo4j.gds.paths.yens;

import org.neo4j.gds.TranslatedInputNode;
import org.neo4j.gds.Algorithm;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.paths.dijkstra.PathFindingResult;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.concurrent.ExecutorService;
import java.util.stream.Stream;

public final class PeekPruningYens implements Algorithm<PathFindingResult> {
    private final ProgressTracker progressTracker;
    private final TerminationFlag terminationFlag;
    private final Graph graph;
    private final long sourceNode;
    private final long targetNode;
    private final int k;
    private final Concurrency concurrency;
    private final ExecutorService executorService;

    public static PeekPruningYens sourceTarget(
        Graph graph,
        YensParameters parameters,
        ExecutorService executorService,
        ProgressTracker progressTracker,
        TerminationFlag terminationFlag
    ) {
        return new PeekPruningYens(
            graph,
            parameters.sourceNode(),
            parameters.targetNode(),
            parameters.k(),
            parameters.concurrency(),
            executorService,
            progressTracker,
            terminationFlag
        );
    }

    public PeekPruningYens(
        Graph graph,
        TranslatedInputNode sourceNode,
        TranslatedInputNode targetNode,
        int k,
        Concurrency concurrency,
        ExecutorService executorService,
        ProgressTracker progressTracker,
        TerminationFlag terminationFlag
    ) {
        this.progressTracker = progressTracker;
        this.terminationFlag = terminationFlag;
        this.graph = graph;
        this.sourceNode = sourceNode.node();
        this.targetNode = targetNode.node();
        this.k = k;
        this.concurrency = concurrency;
        this.executorService = executorService;
    }

    @Override
    public PathFindingResult compute() {
        progressTracker.beginSubTask(/*Yens*/);
        var nodeCount = graph.nodeCount();
        progressTracker.beginSubTask(/*Peek pruning*/);
        var paths = PeekPruning.pathsAndReachability(
            graph,
            sourceNode,
            targetNode,
            PeekPruning.deltaStep(concurrency, executorService, progressTracker, terminationFlag)
        );
        if (paths.reachable().cardinality() == 0) {
            progressTracker.endSubTask(/*Peek pruning*/);
            progressTracker.endSubTask(/*Yens*/);
            return new PathFindingResult(Stream.empty());
        }
        progressTracker.beginSubTask(/*Filter nodes*/);
        var combinedPaths = PeekPruning.sortedCombinedPathCosts(
            nodeCount,
            paths.reachable().cardinality(),
            paths.reachable()::get,
            paths.forward()::distance,
            paths.backward()::distance
        );
        var validCostCutoff = PeekPruning.validPathCostCutoff(
            k,
            nodeCount,
            sourceNode,
            targetNode,
            combinedPaths,
            paths.forward()::predecessor,
            paths.backward()::predecessor
        );
        // make the cutoff just slightly larger than computed, to avoid floating point errors
        double cutoff = 1.000001 * validCostCutoff;
        var nodeIncluded = PeekPruning.nodeFilter(progressTracker, nodeCount, combinedPaths, cutoff);
        progressTracker.endSubTask(/*Filter nodes*/);
        progressTracker.beginSubTask(/*Create pruned graph*/);
        var pruned = PeekPruning.createPrunedGraph(
            graph,
            sourceNode,
            cutoff,
            paths.forward()::distance,
            paths.backward()::distance,
            nodeIncluded::get,
            concurrency,
            progressTracker,
            terminationFlag
        );
        progressTracker.endSubTask(/*Create pruned graph*/);
        progressTracker.endSubTask(/*Peek pruning*/);
        var prunedNodeTranslator = pruned.idMap().nodeTranslator();
        var yensPaths = Yens.sourceTarget(
            pruned.graph(),
            new YensParameters(
                new TranslatedInputNode(prunedNodeTranslator.toMappedNodeId(sourceNode)),
                new TranslatedInputNode(prunedNodeTranslator.toMappedNodeId(targetNode)),
                k,
                concurrency
            ),
            progressTracker,
            terminationFlag
        ).compute();
        progressTracker.endSubTask(/*Yens*/);

        return PeekPruning.mapToOriginalGraph(
            prunedNodeTranslator,
            yensPaths
        );
    }
}
