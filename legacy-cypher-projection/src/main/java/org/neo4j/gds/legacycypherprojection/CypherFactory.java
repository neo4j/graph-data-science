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
package org.neo4j.gds.legacycypherprojection;

import org.neo4j.common.DependencyResolver;
import org.neo4j.gds.ElementProjection;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.NodeProjection;
import org.neo4j.gds.NodeProjections;
import org.neo4j.gds.PropertyMapping;
import org.neo4j.gds.PropertyMapping.Key;
import org.neo4j.gds.PropertyMappings;
import org.neo4j.gds.RelationshipProjection;
import org.neo4j.gds.RelationshipProjections;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.CSRGraphStoreFactory;
import org.neo4j.gds.api.DatabaseId;
import org.neo4j.gds.api.DefaultValue;
import org.neo4j.gds.api.GraphLoaderContext;
import org.neo4j.gds.core.GraphDimensions;
import org.neo4j.gds.core.ImmutableGraphDimensions;
import org.neo4j.gds.core.PlainSimpleRequestCorrelationId;
import org.neo4j.gds.core.RequestCorrelationId;
import org.neo4j.gds.core.loading.CSRGraphStore;
import org.neo4j.gds.core.loading.Capabilities;
import org.neo4j.gds.core.utils.logging.LoggerForProgressTrackingAdapter;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.mem.MemoryEstimation;
import org.neo4j.gds.progress.registration.TaskRegistryFactory;
import org.neo4j.gds.progress.tasks.Tasks;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.progress.tracking.TaskProgressTracker;
import org.neo4j.gds.progress.tracking.TaskTreeProgressTracker;
import org.neo4j.gds.transaction.TransactionContext;

import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static org.neo4j.gds.legacycypherprojection.CypherQueryEstimator.EstimationResult;
import static org.neo4j.internal.kernel.api.security.StaticAccessMode.READ;

public final class CypherFactory extends CSRGraphStoreFactory<GraphProjectFromCypherConfig> {

    private final GraphProjectFromCypherConfig cypherConfig;
    private final long numberOfNodeProperties;
    private final long numberOfRelationshipProperties;
    private final ProgressTracker progressTracker;
    private final DependencyResolver dependencyResolver;

    static CypherFactory createWithBaseDimensions(
        GraphProjectFromCypherConfig graphProjectConfig,
        GraphLoaderContext loadingContext,
        GraphDimensions graphDimensions,
        DependencyResolver dependencyResolver,
        Log log,
        RequestCorrelationId requestCorrelationId
    ) {
        return create(
            graphProjectConfig,
            loadingContext,
            Optional.of(graphDimensions),
            dependencyResolver,
            log,
            requestCorrelationId
        );
    }

    static CypherFactory createWithDerivedDimensions(
        GraphProjectFromCypherConfig graphProjectConfig,
        GraphLoaderContext loadingContext,
        DependencyResolver dependencyResolver,
        Log log,
        RequestCorrelationId requestCorrelationId
    ) {
        return create(
            graphProjectConfig,
            loadingContext,
            Optional.empty(),
            dependencyResolver,
            log,
            requestCorrelationId
        );
    }

    private static CypherFactory create(
        GraphProjectFromCypherConfig graphProjectConfig,
        GraphLoaderContext loadingContext,
        Optional<GraphDimensions> baseDimensions,
        DependencyResolver dependencyResolver,
        Log log,
        RequestCorrelationId requestCorrelationId
    ) {

        EstimationResult nodeEstimation;
        EstimationResult relationEstimation;

        if (graphProjectConfig.isFictitiousLoading()) {
            nodeEstimation = new EstimationResult(graphProjectConfig.nodeCount(), 0);
            relationEstimation = new EstimationResult(graphProjectConfig.relationshipCount(), 0);
        } else {
            var estimator = new CypherQueryEstimator(loadingContext.transactionContext().withRestrictedAccess(READ));
            nodeEstimation = estimator.getNodeEstimation(graphProjectConfig.nodeQuery());
            relationEstimation = estimator.getRelationshipEstimation(graphProjectConfig.relationshipQuery());
        }

        var dimBuilder = ImmutableGraphDimensions.builder();

        baseDimensions.ifPresent(dimBuilder::from);

        long highestPossibleNodeCount = Math.max(
            baseDimensions
                .map(GraphDimensions::highestPossibleNodeCount)
                .orElse(-1L),
            nodeEstimation.estimatedRows()
        );
        Optional<Long> nodeIdCapacityEstimate = baseDimensions.map(GraphDimensions::nodeIdCapacityEstimate).orElse(Optional.empty());
        long nodeCount = Math.max(
            baseDimensions.map(GraphDimensions::nodeCount).orElse(-1L),
            nodeEstimation.estimatedRows()
        );
        long relCountUpperBound = Math.max(
            baseDimensions.map(GraphDimensions::relCountUpperBound).orElse(-1L),
            relationEstimation.estimatedRows()
        );

        GraphDimensions dim = dimBuilder
            .highestPossibleNodeCount(highestPossibleNodeCount)
            .nodeIdCapacityEstimate(nodeIdCapacityEstimate)
            .nodeCount(nodeCount)
            .relCountUpperBound(relCountUpperBound)
            .build();

        long estimatedNodeCount = Math.max(nodeCount, nodeEstimation.estimatedRows());
        long estimatedRelationshipCount = Math.max(relCountUpperBound, nodeEstimation.estimatedRows());;
        var progressTracker = initProgressTracker(
            graphProjectConfig,
            estimatedNodeCount,
            estimatedRelationshipCount,
            loadingContext.log(),
            loadingContext.taskRegistryFactory()
        );

        return new CypherFactory(
            graphProjectConfig,
            loadingContext.transactionContext(),
            loadingContext.databaseId(),
            dim,
            nodeEstimation.propertyCount(),
            relationEstimation.propertyCount(),
            progressTracker,
            dependencyResolver,
            log,
            requestCorrelationId
        );
    }

    private CypherFactory(
        GraphProjectFromCypherConfig graphProjectConfig,
        TransactionContext transactionContext,
        DatabaseId databaseId,
        GraphDimensions graphDimensions,
        long estimatedNumberOfNodeProperties,
        long estimatedNumberOfRelProperties,
        ProgressTracker progressTracker,
        DependencyResolver dependencyResolver,
        Log log,
        RequestCorrelationId requestCorrelationId
    ) {
        super(
            graphProjectConfig,
            new Capabilities(Capabilities.WriteMode.LOCAL),
            transactionContext,
            databaseId,
            graphDimensions,
            log,
            requestCorrelationId
        );

        this.cypherConfig = graphProjectConfig;
        this.numberOfNodeProperties = estimatedNumberOfNodeProperties;
        this.numberOfRelationshipProperties = estimatedNumberOfRelProperties;
        this.progressTracker = progressTracker;
        this.dependencyResolver = dependencyResolver;
    }

    @Override
    protected ProgressTracker progressTracker() {
        return progressTracker;
    }

    @Override
    public MemoryEstimation estimateMemoryUsageDuringLoading() {
        return CSRGraphStoreFactory.getMemoryEstimation(
            buildEstimateNodeProjections(),
            buildEstimateRelationshipProjections(),
            true
        );
    }

    @Override
    public MemoryEstimation estimateMemoryUsageAfterLoading() {
        return CSRGraphStoreFactory.getMemoryEstimation(
            buildEstimateNodeProjections(),
            buildEstimateRelationshipProjections(),
            false
        );
    }

    @Override
    public CSRGraphStore build() {
        // Temporarily override the security context to enforce read-only access during load
        try {
            return readOnlyTransaction().apply((tx, ktx) -> {
                progressTracker.beginSubTask(/*Loading*/);
                BatchLoadResult nodeCount = new CountingCypherRecordLoader(
                    cypherConfig.nodeQuery(),
                    CypherRecordLoader.QueryType.NODE,
                    cypherConfig,
                    dependencyResolver
                ).load(ktx.internalTransaction());

                var nodes = new CypherNodeLoader(
                    cypherConfig.nodeQuery(),
                    nodeCount.rows(),
                    cypherConfig,
                    dependencyResolver,
                    progressTracker
                ).load(ktx.internalTransaction());

                var relationshipImportResult = new CypherRelationshipLoader(
                    cypherConfig.relationshipQuery(),
                    nodes.nodeStore().nodeTranslator(),
                    cypherConfig,
                    dependencyResolver,
                    progressTracker
                ).load(ktx.internalTransaction());

                var graphStore = createGraphStore(
                    nodes,
                    relationshipImportResult
                );

                progressTracker.endSubTask(/*Loading*/);

                logLoadingSummary(graphStore);

                return graphStore;
            });
        } catch (Throwable ex) {
            progressTracker.endSubTaskWithFailure();
            throw ex;
        }
    }

    private static ProgressTracker initProgressTracker(
        GraphProjectFromCypherConfig graphProjectConfig,
        long estimatedNodeCount,
        long estimatedRelationshipCount,
        Log log,
        TaskRegistryFactory taskRegistryFactory
    ) {
        var concurrency = graphProjectConfig.readConcurrency();

        var task = Tasks.task(
            "Loading",
            concurrency,
            Tasks.leaf("Nodes", concurrency, estimatedNodeCount),
            Tasks.leaf("Relationships", concurrency, estimatedRelationshipCount)
        );

        if (graphProjectConfig.logProgress()) {
            var taskRegistry = taskRegistryFactory.newInstance(graphProjectConfig.jobId());

            return TaskProgressTracker.create(
                log,
                new LoggerForProgressTrackingAdapter(log),
                task,
                concurrency,
                PlainSimpleRequestCorrelationId.create(),
                taskRegistry
            );
        }

        return TaskTreeProgressTracker.create(
            log,
            new LoggerForProgressTrackingAdapter(log),
            task,
            concurrency,
            graphProjectConfig.jobId(),
            PlainSimpleRequestCorrelationId.create(),
            taskRegistryFactory
        );
    }

    private TransactionContext readOnlyTransaction() {
        return transactionContext.withRestrictedAccess(READ);
    }

    private NodeProjections buildEstimateNodeProjections() {
        var nodeProjection = new NodeProjection(
            ElementProjection.PROJECT_ALL,
            PropertyMappings.of(propertyMappings(numberOfNodeProperties))
        );

        return NodeProjections.single(
            NodeLabel.ALL_NODES,
            nodeProjection
        );
    }

    private RelationshipProjections buildEstimateRelationshipProjections() {
        var relationshipProjection = new RelationshipProjection(
            ElementProjection.PROJECT_ALL,
            PropertyMappings.of(propertyMappings(numberOfRelationshipProperties))
        );

        return RelationshipProjections.single(
            RelationshipType.ALL_RELATIONSHIPS,
            relationshipProjection
        );
    }

    private static List<PropertyMapping> propertyMappings(long propertyCount) {
        return LongStream
            .range(0, propertyCount)
            .mapToObj(property -> PropertyMapping.of(Key.simple(Long.toString(property)), DefaultValue.DEFAULT))
            .collect(Collectors.toList());
    }
}
