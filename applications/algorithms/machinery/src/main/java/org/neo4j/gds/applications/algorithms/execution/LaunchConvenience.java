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
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.applications.algorithms.execution.machinery.AlgorithmProcessingFacade;
import org.neo4j.gds.applications.algorithms.execution.machinery.ConstructAndRun;
import org.neo4j.gds.applications.algorithms.machinery.DimensionTransformer;
import org.neo4j.gds.applications.algorithms.machinery.Label;
import org.neo4j.gds.applications.algorithms.machinery.RequestScopedDependencies;
import org.neo4j.gds.applications.algorithms.machinery.ResultRenderer;
import org.neo4j.gds.applications.algorithms.machinery.SideEffect;
import org.neo4j.gds.config.AlgoBaseConfig;
import org.neo4j.gds.core.loading.validation.GraphLoadETLBuilder;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.mem.MemoryEstimation;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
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
        var configurationProducts = ConfigurationProductsFactory.create(log)
            .create(
                configuration,
                new Function<NodeTranslator, Object>() {
                    @Override
                    public Object apply(NodeTranslator nodeTranslator) {
                        throw new UnsupportedOperationException("TODO: obviously a bad temporary state of affairs");
                    }
                },
                new Function<Object, Object>() {
                    @Override
                    public Object apply(Object o) {
                        throw new UnsupportedOperationException("TODO: obviously a bad temporary state of affairs");
                    }
                }
            );

        return launchAlgorithm(
            graphName,
            configurationProducts,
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
     * A convenient overload for many regular algorithms.
     */
    public <PARAMETERS, ESTIMATION_PARAMETERS, RESULT, METADATA, RENDERING> CompletableFuture<RENDERING> launchAlgorithm(
        GraphName graphName,
        ConfigurationProducts<PARAMETERS, ESTIMATION_PARAMETERS> configurationProducts,
        GraphLoadETLBuilder graphLoadETLBuilder,
        ConstructAndRun<RESULT> constructAndRun,
        Supplier<MemoryEstimation> memoryEstimationSupplier,
        Label label,
        Optional<SideEffect<RESULT, METADATA>> sideEffect,
        ResultRenderer<RESULT, RENDERING, METADATA> resultRenderer
    ) {
        return launchAlgorithm(
            graphName,
            configurationProducts,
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
        var configurationProducts = ConfigurationProductsFactory.create(log)
            .create(
                configuration,
                new Function<NodeTranslator, Object>() {
                    @Override
                    public Object apply(NodeTranslator nodeTranslator) {
                        throw new UnsupportedOperationException("TODO: obviously a bad temporary state of affairs");
                    }
                },
                new Function<Object, Object>() {
                    @Override
                    public Object apply(Object o) {
                        throw new UnsupportedOperationException("TODO: obviously a bad temporary state of affairs");
                    }
                }
            );

        return launchAlgorithm(
            graphName,
            configurationProducts,
            graphLoadETLBuilder,
            disableRelationshipTypeTest,
            secondRelationshipProperty,
            secondGraphLoadETLBuilder,
            constructAndRun,
            memoryEstimationSupplier,
            label,
            sideEffect,
            resultRenderer
        );
    }

    /**
     * This is currently the most specific convenience needed thus far. It does no dimension transformation.
     * It does do every thing else, including relationship override, graph + graph store validation and side effects.
     * <p>
     * _Work_ is launched asynchronously, caller deals with completing work and handling errors.
     *
     * @param configurationProducts     the bits needed to launch work, stemming from its configuration
     * @param graphLoadETLBuilder       algorithms load up their specific validations, and we add some cross-cutting
     *                                  ones
     * @param secondGraphLoadETLBuilder we can optionally load another graph
     */
    public <PARAMETERS, ESTIMATION_PARAMETERS, RESULT, METADATA, RENDERING> CompletableFuture<RENDERING> launchAlgorithm(
        GraphName graphName,
        ConfigurationProducts<PARAMETERS, ESTIMATION_PARAMETERS> configurationProducts,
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
        // some cross-cutting stuff
        etlParser.parse(
            configurationProducts.requestConfiguration(),
            graphLoadETLBuilder,
            disableRelationshipTypeTest
        );

        // now we finally have all validations captured, we can finalise the ETL pipeline
        var graphLoadETL = graphLoadETLBuilder.build();

        var secondGraphLoadETL = secondGraphLoadETLBuilder.map(
            builder -> {
                etlParser.parse(
                    configurationProducts.requestConfiguration(),
                    builder,
                    disableRelationshipTypeTest
                );

                return builder.build();
            }
        );

        return algorithmProcessingFacade.loadGraphThenRunAlgorithm(
            requestScopedDependencies.databaseId(),
            graphName,
            requestScopedDependencies.correlationId(),
            requestScopedDependencies.user(),
            configurationProducts.graphParameters(),
            configurationProducts.relationshipProperty(),
            graphLoadETL,
            secondRelationshipProperty,
            secondGraphLoadETL,
            memoryEstimationSupplier,
            DimensionTransformer.DISABLED, // simple basic convenience here
            label,
            configurationProducts.requestConfiguration(),
            constructAndRun,
            sideEffect,
            resultRenderer,
            configurationProducts.telemetryBundle()
        );
    }
}
