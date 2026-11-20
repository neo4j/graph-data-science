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

import org.neo4j.gds.GraphParameters;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.applications.algorithms.execution.machinery.TelemetryBundle;
import org.neo4j.gds.applications.algorithms.machinery.RequestConfiguration;
import org.neo4j.gds.core.loading.validation.GraphLoadETLBuilder;

import java.util.Optional;
import java.util.function.BiFunction;

/**
 * In order to stack off configurations from config api, we use this nest of products
 */
public final class ConfigurationProducts<PARAMETERS, ESTIMATION_PARAMETERS> {
    private final ESTIMATION_PARAMETERS estimationParameters;
    private final GraphLoadETLBuilder graphLoadETLBuilder;
    private final GraphLoadETLBuilder secondGraphLoadETLBuilder;
    private final GraphParameters graphParameters;
    private final BiFunction<NodeTranslator, Graph, PARAMETERS> parametersSupplier;
    private final Optional<String> relationshipProperty;
    private final RequestConfiguration requestConfiguration;
    private final TelemetryBundle telemetryBundle;

    public ConfigurationProducts(
        ESTIMATION_PARAMETERS estimationParameters,
        GraphLoadETLBuilder graphLoadETLBuilder,
        GraphLoadETLBuilder secondGraphLoadETLBuilder,
        GraphParameters graphParameters,
        BiFunction<NodeTranslator, Graph, PARAMETERS> parametersSupplier,
        Optional<String> relationshipProperty,
        RequestConfiguration requestConfiguration,
        TelemetryBundle telemetryBundle
    ) {
        this.estimationParameters = estimationParameters;
        this.graphLoadETLBuilder = graphLoadETLBuilder;
        this.secondGraphLoadETLBuilder = secondGraphLoadETLBuilder;
        this.graphParameters = graphParameters;
        this.parametersSupplier = parametersSupplier;
        this.relationshipProperty = relationshipProperty;
        this.requestConfiguration = requestConfiguration;
        this.telemetryBundle = telemetryBundle;
    }

    public ESTIMATION_PARAMETERS estimationParameters() {
        return estimationParameters;
    }

    public GraphLoadETLBuilder graphLoadETLBuilder() {
        return graphLoadETLBuilder;
    }

    public GraphLoadETLBuilder secondGraphLoadETLBuilder() {
        return secondGraphLoadETLBuilder;
    }

    public GraphParameters graphParameters() {
        return graphParameters;
    }

    /**
     * This parameter list will end up as the union of all possible parameters from any type of `toParameter` method,
     * for any configuration type.
     * Also, it will be a post-graph-load thing because certain things are unknown until we have the graph,
     * like node count or ids.
     */
    public PARAMETERS parameters(NodeTranslator nodeTranslator, Graph graph) {
        return parametersSupplier.apply(nodeTranslator, graph);
    }

    public Optional<String> relationshipProperty() {
        return relationshipProperty;
    }

    public RequestConfiguration requestConfiguration() {
        return requestConfiguration;
    }

    public TelemetryBundle telemetryBundle() {
        return telemetryBundle;
    }
}
