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
package org.neo4j.gds.procedures.pipelines;

import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodeproperties.ValueType;
import org.neo4j.gds.config.ConfigNodesValidations;
import org.neo4j.gds.config.ElementTypeValidator;
import org.neo4j.gds.core.loading.PostLoadValidationHook;
import org.neo4j.gds.ml.pipeline.nodePipeline.regression.NodeRegressionPipelineTrainConfig;

import static org.neo4j.gds.utils.StringFormatting.formatWithLocale;

/**
 * Node Regression reads the target property as a numeric value, so it must be of type Float or Integer.
 * Validate that early, instead of failing deep inside target creation.
 */
class NodeRegressionTrainValidationHook implements PostLoadValidationHook {

    private final NodeRegressionPipelineTrainConfig configuration;

    NodeRegressionTrainValidationHook(NodeRegressionPipelineTrainConfig configuration) {
        this.configuration = configuration;
    }

    @Override
    public void onGraphStoreLoaded(GraphStore graphStore) {
        var targetProperty = configuration.targetProperty();
        if (targetProperty == null) return;

        var targetLabels = ElementTypeValidator.resolveAndValidate(
            graphStore,
            configuration.targetNodeLabels(),
            "`nodeLabels`"
        );
        ConfigNodesValidations.validateNodePropertyExists(graphStore, targetLabels, "Target property", targetProperty);
    }

    @Override
    public void onGraphLoaded(Graph graph) {
        var targetProperty = configuration.targetProperty();
        if (targetProperty == null) return;

        var valueType = graph.nodeProperties(targetProperty).valueType();
        if (valueType != ValueType.LONG && valueType != ValueType.DOUBLE) {
            throw new IllegalArgumentException(
                formatWithLocale(
                    "Node Regression requires the target property `%s` to be of type Float or Integer, but it is of type %s. " +
                        "Cast the property when projecting the graph.",
                    targetProperty,
                    valueType.cypherName()
                )
            );
        }
    }
}
