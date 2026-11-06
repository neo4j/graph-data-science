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
package org.neo4j.gds.core.write;

import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.api.ResultStore;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.config.ConcurrencyConfig;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.JobId;
import org.neo4j.gds.core.concurrency.DefaultPool;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.function.LongUnaryOperator;

public abstract class NodePropertyExporterBuilder {
    protected long nodeCount;
    protected Set<NodeLabel> nodeLabels;
    protected NodeTranslator nodeTranslator;
    protected LongUnaryOperator toOriginalId;
    protected TerminationFlag terminationFlag;

    protected ExecutorService executorService;
    protected Concurrency writeConcurrency = ConcurrencyConfig.TYPED_DEFAULT_CONCURRENCY;
    protected ProgressTracker progressTracker = ProgressTracker.NULL_TRACKER;
    protected Optional<ResultStore> resultStore = Optional.empty();
    protected JobId jobId;

    public abstract NodePropertyExporter build();

    public NodePropertyExporterBuilder withNodeTranslator(NodeTranslator nodeTranslator) {
        this.nodeTranslator = Objects.requireNonNull(nodeTranslator);
        this.nodeCount = nodeTranslator.nodeCount();
        this.toOriginalId = nodeTranslator::toOriginalNodeId;
        return this;
    }

    /**
     * Set the node labels of the nodes whose properties are exported.
     * Required in addition to {@link #withNodeTranslator(NodeTranslator)};
     * the labels are recorded when exporting to a {@link ResultStore}.
     *
     * @param nodeLabels the available node labels of the exported nodes
     * @return this
     */
    public NodePropertyExporterBuilder withNodeLabels(Set<NodeLabel> nodeLabels) {
        this.nodeLabels = Objects.requireNonNull(nodeLabels);
        return this;
    }

    public NodePropertyExporterBuilder withTerminationFlag(TerminationFlag terminationFlag) {
        this.terminationFlag = terminationFlag;
        return this;
    }

    /**
     * Set the {@link ProgressTracker} to use for logging progress during export.
     * If a {@link org.neo4j.gds.progress.tracking.TaskProgressTracker} is used, caller must manage beginning and finishing the subtasks.
     * By default, an {@link org.neo4j.gds.progress.tracking.ProgressTracker#NULL_TRACKER} is used. That one doesn't require caller to manage any tasks.
     *
     * @param progressTracker The progress tracker to use for logging progress during export.
     * @return this
     */
    public NodePropertyExporterBuilder withProgressTracker(ProgressTracker progressTracker) {
        this.progressTracker = progressTracker;
        return this;
    }

    public NodePropertyExporterBuilder parallel(Concurrency writeConcurrency) {
        return parallel(DefaultPool.INSTANCE, writeConcurrency);
    }

    public NodePropertyExporterBuilder parallel(ExecutorService es, Concurrency writeConcurrency) {
        this.executorService = es;
        this.writeConcurrency = writeConcurrency;
        return this;
    }

    public NodePropertyExporterBuilder withResultStore(Optional<ResultStore> resultStore) {
        this.resultStore = resultStore;
        return this;
    }

    public NodePropertyExporterBuilder withJobId(JobId jobId){
        this.jobId = jobId;
        return this;
    }
}
