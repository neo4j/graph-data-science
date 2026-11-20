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

import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.applications.algorithms.execution.machinery.TelemetryBundleFactory;
import org.neo4j.gds.applications.algorithms.machinery.RequestConfiguration;
import org.neo4j.gds.config.AlgoBaseConfig;
import org.neo4j.gds.config.MutateNodePropertyConfig;
import org.neo4j.gds.config.MutateRelationshipConfig;
import org.neo4j.gds.config.RelationshipWeightConfig;
import org.neo4j.gds.core.loading.validation.GraphLoadETLBuilder;
import org.neo4j.gds.logging.Log;

import java.util.Optional;
import java.util.function.BiFunction;

/**
 * This will end up outside the application layer, and is the last bastion.
 * From here on down we stop using configuration, and start using these products.
 * Conceptually, we have split configuration up into request configuration (concurrency etc, non-functionals),
 * and parameters (weights, names, factors, the functional bits for the algorithm).
 * Oh, and esoteric things like the telemetry bundle,
 * an opaque thing that needs to reach a destination deep down in the code.
 * A special mention goes to validation/ ETL: because we chose to stick validations as hook on configurations,
 * we have ~had massive drag on productivity~a situation where we have to capture this behaviour here,
 * stack it off of configurations and in under a new construct, and pass it in as a parameter.
 * Contrast that to a layered approach where we define input validation and stick it in reusable code.
 */
final class ConfigurationProductsFactory {
    private final TelemetryBundleFactory telemetryBundleFactory;

    private ConfigurationProductsFactory(TelemetryBundleFactory telemetryBundleFactory) {
        this.telemetryBundleFactory = telemetryBundleFactory;
    }

    static ConfigurationProductsFactory create(Log log) {
        var telemetryBundleFactory = new TelemetryBundleFactory(log);

        return new ConfigurationProductsFactory(telemetryBundleFactory);
    }

    /**
     * To do this better: configurations ought to have been aggregates of sub-bits, so that we could easily use them.
     * But, we live with this design because inertia.
     *
     * @param parametersSupplier the lowest common denominator/ union type function for turning configurations into parameters
     */
    public <CONFIGURATION extends AlgoBaseConfig, PARAMETERS, ESTIMATION_PARAMETERS> ConfigurationProducts<PARAMETERS, ESTIMATION_PARAMETERS> create(
        CONFIGURATION configuration,
        BiFunction<NodeTranslator, Graph, PARAMETERS> parametersSupplier,
        ESTIMATION_PARAMETERS estimationParameters
    ) {
        var graphLoadETLBuilder = GraphLoadETLBuilder.from(configuration);
        var secondGraphLoadETLBuilder = GraphLoadETLBuilder.from(configuration);
        var graphParameters = configuration.toGraphParameters();
        var relationshipProperty = extractRelationshipProperty(configuration);
        var requestConfiguration = extractRequestConfiguration(configuration);
        var telemetryBundle = telemetryBundleFactory.create(configuration);

        return new ConfigurationProducts<>(
            estimationParameters,
            graphLoadETLBuilder,
            secondGraphLoadETLBuilder,
            graphParameters,
            parametersSupplier,
            relationshipProperty,
            requestConfiguration,
            telemetryBundle
        );
    }

    private static <CONFIGURATION extends AlgoBaseConfig> Optional<String> extractRelationshipProperty(
        CONFIGURATION configuration
    ) {
        if (configuration instanceof RelationshipWeightConfig relationshipWeightConfig)
            return relationshipWeightConfig.relationshipWeightProperty();

        return Optional.empty();
    }

    private static <CONFIGURATION extends AlgoBaseConfig> RequestConfiguration extractRequestConfiguration(
        CONFIGURATION configuration
    ) {
        var mutateNodeProperty = configuration instanceof MutateNodePropertyConfig mutateNodePropertyConfig
            ? Optional.of(mutateNodePropertyConfig.mutateProperty())
            : Optional.<String>empty();

        var mutateRelationshipType = configuration instanceof MutateRelationshipConfig mutateRelationshipConfig
            ? Optional.of(mutateRelationshipConfig.mutateRelationshipType())
            : Optional.<String>empty();

        return new RequestConfiguration(
            configuration.concurrency(),
            configuration.jobId(),
            mutateNodeProperty,
            mutateRelationshipType,
            configuration.relationshipTypesFilter(),
            configuration.sudo()
        );
    }
}
