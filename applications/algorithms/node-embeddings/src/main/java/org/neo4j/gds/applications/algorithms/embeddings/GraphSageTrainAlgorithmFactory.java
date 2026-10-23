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
package org.neo4j.gds.applications.algorithms.embeddings;

import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.compat.GdsVersionInfoProvider;
import org.neo4j.gds.core.concurrency.DefaultPool;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.embeddings.graphsage.algo.GraphSageTrain;
import org.neo4j.gds.embeddings.graphsage.algo.GraphSageTrainConfig;
import org.neo4j.gds.embeddings.graphsage.algo.GraphSageTrainParameters;
import org.neo4j.gds.embeddings.graphsage.algo.MultiLabelGraphSageTrain;
import org.neo4j.gds.embeddings.graphsage.algo.SingleLabelGraphSageTrain;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.termination.TerminationFlag;

public class GraphSageTrainAlgorithmFactory {
    private final Log log;

    public GraphSageTrainAlgorithmFactory(Log log) {this.log = log;}

    GraphSageTrain create(
        Graph graph,
        NodeTranslator nodeTranslator,
        GraphSageTrainConfig configuration,
        GraphSageTrainParameters parameters,
        ProgressTracker progressTracker,
        TerminationFlag terminationFlag
    ) {
        var gdsVersion = GdsVersionInfoProvider.GDS_VERSION_INFO.gdsVersion();

        if (configuration.isMultiLabel()) return new MultiLabelGraphSageTrain(
            log,
            progressTracker,
            terminationFlag,
            graph,
            nodeTranslator,
            parameters,
            configuration.projectedFeatureDimension().orElseThrow(),
            DefaultPool.INSTANCE,
            gdsVersion,
            configuration
        );

        return new SingleLabelGraphSageTrain(
            log,
            progressTracker,
            terminationFlag,
            graph,
            nodeTranslator,
            parameters,
            DefaultPool.INSTANCE,
            gdsVersion,
            configuration
        );
    }
}
