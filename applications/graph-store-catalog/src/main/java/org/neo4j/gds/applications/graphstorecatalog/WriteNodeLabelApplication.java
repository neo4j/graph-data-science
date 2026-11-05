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
package org.neo4j.gds.applications.graphstorecatalog;

import org.neo4j.gds.api.GraphName;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.ResultStore;
import org.neo4j.gds.beta.filter.NodesFilter;
import org.neo4j.gds.beta.filter.expression.Expression;
import org.neo4j.gds.core.concurrency.DefaultPool;
import org.neo4j.gds.core.utils.ProgressTimer;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.core.write.NodeLabelExporterBuilder;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

class WriteNodeLabelApplication {
    private final Log log;

    WriteNodeLabelApplication(Log log) {
        this.log = log;
    }

    WriteLabelResult compute(
        NodeLabelExporterBuilder nodeLabelExporterBuilder,
        TerminationFlag terminationFlag,
        GraphStore graphStore,
        ResultStore resultStore,
        GraphName graphName,
        String nodeLabel,
        WriteLabelConfig configuration,
        Expression nodeFilter
    ) {

        var writeMillis = new AtomicLong();
        var nodeCounter = new AtomicLong();

        try (ProgressTimer ignored = ProgressTimer.start(writeMillis::set)) {
            var filteredNodes = NodesFilter.filterNodes(
                graphStore,
                nodeFilter,
                configuration.concurrency(),
                Map.of(),
                DefaultPool.INSTANCE,
                ProgressTracker.NULL_TRACKER
            );

            var nodeLabelExporter = nodeLabelExporterBuilder
                .withNodeTranslator(filteredNodes.idMap().nodeTranslator())
                .withTerminationFlag(terminationFlag)
                .withResultStore(configuration.resolveResultStore(resultStore))
                .withJobId(configuration.jobId())
                .parallel(DefaultPool.INSTANCE, configuration.writeConcurrency())
                .build();

            try {
                nodeLabelExporter.write(nodeLabel);
                nodeCounter.set(nodeLabelExporter.nodeLabelsWritten());
            } catch (RuntimeException e) {
                log.warn("Node label writing failed", e);
                throw e;
            }
        }

        return new WriteLabelResult(
            writeMillis.get(),
            graphName.value(),
            nodeLabel,
            nodeCounter.longValue(),
            graphStore.nodeCount(),
            configuration.toMap()
        );
    }
}
