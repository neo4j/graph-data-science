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
package org.neo4j.gds.applications.algorithms.execution;

import org.neo4j.gds.api.GraphName;
import org.neo4j.gds.applications.algorithms.execution.machinery.AlgorithmProcessingFacade;
import org.neo4j.gds.applications.algorithms.execution.machinery.ConstructAndRun;
import org.neo4j.gds.applications.algorithms.execution.machinery.TelemetryBundle;
import org.neo4j.gds.applications.algorithms.machinery.DimensionTransformer;
import org.neo4j.gds.applications.algorithms.machinery.Label;
import org.neo4j.gds.applications.algorithms.machinery.RequestConfiguration;
import org.neo4j.gds.applications.algorithms.machinery.RequestScopedDependencies;
import org.neo4j.gds.applications.algorithms.machinery.ResultRenderer;
import org.neo4j.gds.applications.algorithms.machinery.SideEffect;
import org.neo4j.gds.config.AlgoBaseConfig;
import org.neo4j.gds.config.MutateNodePropertyConfig;
import org.neo4j.gds.config.MutateRelationshipConfig;
import org.neo4j.gds.config.RelationshipWeightConfig;
import org.neo4j.gds.core.loading.validation.GraphLoadETLBuilder;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.mem.MemoryEstimation;
import org.neo4j.gds.metrics.telemetry.ConfigAnalyzer;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

/**
 * Some parameter embellishment, to reduce parameter lists sizes.
 * This object is request scoped, so that it can carry all the implicit parameters relating to the request.
 */
public class LaunchConvenience {
    private final GraphLoadETLParser etlParser = GraphLoadETLParser.create();

    private final Log log;
    private final AlgorithmProcessingFacade algorithmProcessingFacade;
    private final RequestScopedDependencies requestScopedDependencies;

    public LaunchConvenience(
        Log log,
        AlgorithmProcessingFacade algorithmProcessingFacade,
        RequestScopedDependencies requestScopedDependencies
    ) {
        this.log = log;
        this.algorithmProcessingFacade = algorithmProcessingFacade;
        this.requestScopedDependencies = requestScopedDependencies;
    }

    /**
     * A convenient overload for many regular algorithms.
     */
    public <CONFIGURATION extends AlgoBaseConfig, RESULT, METADATA, RENDERING> CompletableFuture<RENDERING> launchAlgorithm(
        GraphName graphName,
        CONFIGURATION configuration,
        GraphLoadETLBuilder graphLoadETLBuilder,
        ConstructAndRun<RESULT> constructAndRun,
        Supplier<MemoryEstimation> memoryEstimationSupplier,
        Label label,
        Optional<SideEffect<RESULT, METADATA>> sideEffect,
        ResultRenderer<RESULT, RENDERING, METADATA> resultRenderer
    ) {
        return launchAlgorithm(
            graphName,
            configuration,
            graphLoadETLBuilder,
            false,
            Optional.empty(),
            Optional.empty(),
            constructAndRun,
            memoryEstimationSupplier,
            label,
            sideEffect,
            resultRenderer
        );
    }

    /**
     * This is currently the most specific convenience needed thus far.
     * It does no graph validation, no dimension transformer.
     * It does do relationship override, graph store validation and side effects, however.
     * There will be other convenience methods, and we can manage them over time to be overloads of this one,
     * to avoid duplication.
     * <p>
     * _Work_ is launched asynchronously, caller deals with completing work and handling errors.
     *
     * @param configuration             if you supply a {@link org.neo4j.gds.config.RelationshipWeightConfig} we extract that for you.
     * @param graphLoadETLBuilder       algorithms load up their specific validations, and we add some cross-cutting ones
     * @param secondGraphLoadETLBuilder we can optionally load another graph
     */
    public <CONFIGURATION extends AlgoBaseConfig, RESULT, METADATA, RENDERING> CompletableFuture<RENDERING> launchAlgorithm(
        GraphName graphName,
        CONFIGURATION configuration,
        GraphLoadETLBuilder graphLoadETLBuilder,
        boolean disableRelationshipTypeTest,
        Optional<String> secondRelationshipProperty,
        Optional<GraphLoadETLBuilder> secondGraphLoadETLBuilder,
        ConstructAndRun<RESULT> constructAndRun,
        Supplier<MemoryEstimation> memoryEstimationSupplier,
        Label label,
        Optional<SideEffect<RESULT, METADATA>> sideEffect,
        ResultRenderer<RESULT, RENDERING, METADATA> resultRenderer
    ) {
        var relationshipProperty = extractRelationshipProperty(configuration);

        // note to self: encapsulate this mess
        var mutateNodeProperty = configuration instanceof MutateNodePropertyConfig foo
            ? Optional.of(foo.mutateProperty())
            : Optional.<String>empty();
        var mutateRelationshipType = configuration instanceof MutateRelationshipConfig bar
            ? Optional.of(bar.mutateRelationshipType())
            : Optional.<String>empty();
        var requestConfiguration = new RequestConfiguration(
            configuration.concurrency(),
            configuration.jobId(),
            mutateNodeProperty,
            mutateRelationshipType,
            configuration.relationshipTypesFilter(),
            configuration.sudo()
        );

        // some cross-cutting stuff
        etlParser.parse(
            requestConfiguration,
            graphLoadETLBuilder,
            disableRelationshipTypeTest
        );

        // now we finally have all validations captured, we can finalise the ETL pipeline
        var graphLoadETL = graphLoadETLBuilder.build();

        var secondGraphLoadETL = secondGraphLoadETLBuilder.map(
            builder -> {
                etlParser.parse(
                    requestConfiguration,
                    builder,
                    disableRelationshipTypeTest
                );

                return builder.build();
            }
        );

        var jobId = configuration.jobId();
        var telemetryBundle = new TelemetryBundle(ConfigAnalyzer.nonDefaultParameters(configuration, log));

        return algorithmProcessingFacade.loadGraphThenRunAlgorithm(
            requestScopedDependencies.databaseId(),
            graphName,
            requestScopedDependencies.correlationId(),
            requestScopedDependencies.user(),
            configuration.toGraphParameters(),
            relationshipProperty,
            graphLoadETL,
            secondRelationshipProperty,
            secondGraphLoadETL,
            memoryEstimationSupplier,
            DimensionTransformer.DISABLED, // simple basic convenience here
            label,
            requestConfiguration,
            jobId,
            constructAndRun,
            sideEffect,
            resultRenderer,
            telemetryBundle
        );
    }

    private <CONFIGURATION extends AlgoBaseConfig> Optional<String> extractRelationshipProperty(CONFIGURATION configuration) {
        if (configuration instanceof RelationshipWeightConfig relationshipWeightConfig)
            return relationshipWeightConfig.relationshipWeightProperty();

        return Optional.empty();
    }
}
