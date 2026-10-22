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
package org.neo4j.gds.applications.algorithms.centrality;

import org.neo4j.gds.CentralityAlgorithmTasks;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.applications.algorithms.machinery.ProgressTrackerCreator;
import org.neo4j.gds.applications.algorithms.machinery.ProgressTrackerManager;
import org.neo4j.gds.articulationpoints.ArticulationPointsBaseConfig;
import org.neo4j.gds.articulationpoints.ArticulationPointsResult;
import org.neo4j.gds.articulationpoints.ArticulationPointsToParameters;
import org.neo4j.gds.beta.pregel.PregelResult;
import org.neo4j.gds.betweenness.BetweennessCentralityBaseConfig;
import org.neo4j.gds.betweenness.BetwennessCentralityResult;
import org.neo4j.gds.bridges.BridgeResult;
import org.neo4j.gds.bridges.BridgesBaseConfig;
import org.neo4j.gds.bridges.BridgesToParameters;
import org.neo4j.gds.closeness.ClosenessCentralityBaseConfig;
import org.neo4j.gds.closeness.ClosenessCentralityResult;
import org.neo4j.gds.degree.DegreeCentralityConfig;
import org.neo4j.gds.degree.DegreeCentralityResult;
import org.neo4j.gds.harmonic.HarmonicCentralityBaseConfig;
import org.neo4j.gds.harmonic.HarmonicResult;
import org.neo4j.gds.hits.HitsConfig;
import org.neo4j.gds.indirectExposure.IndirectExposureConfig;
import org.neo4j.gds.indirectExposure.IndirectExposureResult;
import org.neo4j.gds.influenceMaximization.CELFResult;
import org.neo4j.gds.influenceMaximization.InfluenceMaximizationBaseConfig;
import org.neo4j.gds.pagerank.ArticleRankConfig;
import org.neo4j.gds.pagerank.EigenvectorConfig;
import org.neo4j.gds.pagerank.PageRankConfig;
import org.neo4j.gds.pagerank.PageRankResult;

/**
 * Tracked - we mean we added progress tracker on top of the algorithm.
 * Progress tracking is intrinsic, so coupled directly.
 * Other instrumentation is more generic - think timings - and those sits in the execution machinery.
 */
class TrackedCentralityAlgorithms {
    private final ProgressTrackerManager progressTrackerManager = new ProgressTrackerManager();

    private final CentralityAlgorithms algorithms;
    private final ProgressTrackerCreator progressTrackerCreator;

    TrackedCentralityAlgorithms(
        CentralityAlgorithms algorithms,
        ProgressTrackerCreator progressTrackerCreator
    ) {
        this.algorithms = algorithms;
        this.progressTrackerCreator = progressTrackerCreator;
    }

    PageRankResult articleRank(GraphStore graphStore, Graph graph, ArticleRankConfig configuration) {
        var task = CentralityAlgorithmTasks.articleRank(graph, configuration);
        var progressTracker = progressTrackerCreator.create(task, configuration);
        var nodeTranslator = graphStore.nodeTranslator(graph.rootNodeMapping());

        return progressTrackerManager.runAlgorithmAndManageProgressTracker(
            () -> algorithms.articleRank(
                graph,
                configuration,
                configuration.toRankParameters(nodeTranslator),
                progressTracker
            ),
            progressTracker,
            true
        );
    }

    ArticulationPointsResult articulationPoints(
        Graph graph,
        ArticulationPointsBaseConfig configuration,
        boolean shouldComputeComponents
    ) {
        var task = CentralityAlgorithmTasks.articulationPoints(graph, configuration.concurrency());
        var progressTracker = progressTrackerCreator.create(task, configuration);

        var params = ArticulationPointsToParameters.toParameters(configuration, shouldComputeComponents);

        return progressTrackerManager.runAlgorithmAndManageProgressTracker(
            () -> algorithms.articulationPoints(graph, params, progressTracker),
            progressTracker,
            true
        );
    }

    BetwennessCentralityResult betweennessCentrality(Graph graph, BetweennessCentralityBaseConfig configuration) {
        var params = configuration.toParameters();

        var task = CentralityAlgorithmTasks.betweennessCentrality(graph, params);
        var progressTracker = progressTrackerCreator.create(task, configuration);

        return progressTrackerManager.runAlgorithmAndManageProgressTracker(
            () -> algorithms.betweennessCentrality(graph, params, progressTracker),
            progressTracker,
            true
        );
    }

    BridgeResult bridges(Graph graph, BridgesBaseConfig configuration, boolean shouldComputeComponents) {
        var task = CentralityAlgorithmTasks.bridges(graph, configuration.concurrency());
        var progressTracker = progressTrackerCreator.create(task, configuration);

        var params = BridgesToParameters.toParameters(configuration, shouldComputeComponents);

        return progressTrackerManager.runAlgorithmAndManageProgressTracker(
            () -> algorithms.bridges(graph, params, progressTracker),
            progressTracker,
            true
        );
    }

    CELFResult celf(Graph graph, InfluenceMaximizationBaseConfig configuration) {
        var params = configuration.toParameters();

        var task = CentralityAlgorithmTasks.CELF(graph, params);
        var progressTracker = progressTrackerCreator.create(task, configuration);

        return progressTrackerManager.runAlgorithmAndManageProgressTracker(
            () -> algorithms.celf(graph, params, progressTracker),
            progressTracker,
            true
        );
    }

    ClosenessCentralityResult closenessCentrality(Graph graph, ClosenessCentralityBaseConfig configuration) {
        var task = CentralityAlgorithmTasks.closenessCentrality(graph, configuration.concurrency());
        var progressTracker = progressTrackerCreator.create(task, configuration);

        return progressTrackerManager.runAlgorithmAndManageProgressTracker(
            () -> algorithms.closenessCentrality(graph, configuration.toParameters(), progressTracker),
            progressTracker,
            true
        );
    }

    DegreeCentralityResult degreeCentrality(Graph graph, DegreeCentralityConfig configuration) {
        var task = CentralityAlgorithmTasks.degreeCentrality(graph, configuration.concurrency());
        var progressTracker = progressTrackerCreator.create(task, configuration);

        return progressTrackerManager.runAlgorithmAndManageProgressTracker(
            () -> algorithms.degreeCentrality(graph, configuration.toParameters(), progressTracker),
            progressTracker,
            true
        );
    }

    PageRankResult eigenVector(GraphStore graphStore, Graph graph, EigenvectorConfig configuration) {
        var task = CentralityAlgorithmTasks.eigenVector(graph, configuration);
        var progressTracker = progressTrackerCreator.create(task, configuration);
        var nodeTranslator = graphStore.nodeTranslator(graph.rootNodeMapping());

        return progressTrackerManager.runAlgorithmAndManageProgressTracker(
            () -> algorithms.eigenVector(
                graph,
                configuration,
                configuration.toRankParameters(nodeTranslator),
                progressTracker
            ),
            progressTracker,
            true
        );
    }

    HarmonicResult harmonicCentrality(Graph graph, HarmonicCentralityBaseConfig configuration) {
        var task = CentralityAlgorithmTasks.harmonicCentrality(configuration.concurrency());
        var progressTracker = progressTrackerCreator.create(task, configuration);

        return progressTrackerManager.runAlgorithmAndManageProgressTracker(
            () -> algorithms.harmonicCentrality(graph, configuration.toParameters(), progressTracker),
            progressTracker,
            true
        );
    }

    PregelResult hits(Graph graph, HitsConfig configuration) {
        var task = CentralityAlgorithmTasks.hits(graph, configuration);
        var progressTracker = progressTrackerCreator.create(task, configuration);

        return progressTrackerManager.runAlgorithmAndManageProgressTracker(
            () -> algorithms.hits(graph, configuration, progressTracker),
            progressTracker,
            true
        );
    }

    IndirectExposureResult indirectExposure(Graph graph, IndirectExposureConfig configuration) {
        var task = CentralityAlgorithmTasks.indirectExposure(graph, configuration);
        var progressTracker = progressTrackerCreator.create(task, configuration);

        return progressTrackerManager.runAlgorithmAndManageProgressTracker(
            () -> algorithms.indirectExposure(graph, configuration, progressTracker),
            progressTracker,
            true
        );
    }

    PageRankResult pageRank(GraphStore graphStore, Graph graph, PageRankConfig configuration) {
        var task = CentralityAlgorithmTasks.pageRank(graph, configuration);
        var progressTracker = progressTrackerCreator.create(task, configuration);
        var nodeTranslator = graphStore.nodeTranslator(graph.rootNodeMapping());

        return progressTrackerManager.runAlgorithmAndManageProgressTracker(
            () -> algorithms.pageRank(
                graph,
                configuration,
                configuration.toRankParameters(nodeTranslator),
                progressTracker
            ),
            progressTracker,
            true
        );
    }
}
