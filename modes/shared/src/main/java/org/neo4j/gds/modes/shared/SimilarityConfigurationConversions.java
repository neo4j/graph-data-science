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
package org.neo4j.gds.modes.shared;

import org.neo4j.gds.applications.algorithms.execution.ConfigurationProducts;
import org.neo4j.gds.similarity.filteredknn.FilteredKnnBaseConfig;
import org.neo4j.gds.similarity.filteredknn.FilteredKnnParameters;
import org.neo4j.gds.similarity.filterednodesim.FilteredNodeSimilarityBaseConfig;
import org.neo4j.gds.similarity.filterednodesim.FilteredNodeSimilarityParameters;
import org.neo4j.gds.similarity.knn.KnnBaseConfig;
import org.neo4j.gds.similarity.knn.KnnMemoryEstimationParametersBuilder;
import org.neo4j.gds.similarity.knn.KnnParameters;
import org.neo4j.gds.similarity.nodesim.NodeSimilarityBaseConfig;
import org.neo4j.gds.similarity.nodesim.NodeSimilarityEstimateParameters;
import org.neo4j.gds.similarity.nodesim.NodeSimilarityParameters;

public class SimilarityConfigurationConversions {
    private final ConfigurationProductsFactory configurationProductsFactory;

    public SimilarityConfigurationConversions(ConfigurationProductsFactory configurationProductsFactory) {
        this.configurationProductsFactory = configurationProductsFactory;
    }

    public ConfigurationProducts<FilteredKnnParameters, KnnMemoryEstimationParametersBuilder> filteredKnn(
        FilteredKnnBaseConfig configuration
    ) {
        return configurationProductsFactory.create(
            configuration,
            (nodeTranslator, graph) -> configuration
                .toFilteredKnnParameters(nodeTranslator, graph.labelInformation())
                .finalize(graph.nodeCount()),
            configuration.toMemoryEstimationParameters()
        );
    }

    public ConfigurationProducts<FilteredNodeSimilarityParameters, NodeSimilarityEstimateParameters> filteredNodeSimilarity(
        FilteredNodeSimilarityBaseConfig configuration
    ) {
        return configurationProductsFactory.create(
            configuration,
            (nodeTranslator, graph) -> configuration.toFilteredParameters(nodeTranslator, graph.labelInformation()),
            configuration.toMemoryEstimateParameters()
        );
    }

    public ConfigurationProducts<KnnParameters, KnnMemoryEstimationParametersBuilder> knn(KnnBaseConfig configuration) {
        return configurationProductsFactory.create(
            configuration,
            (__, graph) -> configuration.toParameters().finalize(graph.nodeCount()),
            configuration.toMemoryEstimationParameters()
        );
    }

    public ConfigurationProducts<NodeSimilarityParameters, NodeSimilarityEstimateParameters> nodeSimilarity(
        NodeSimilarityBaseConfig configuration
    ) {
        return configurationProductsFactory.create(
            configuration,
            (__, ___) -> configuration.toParameters(),
            configuration.toMemoryEstimateParameters()
        );
    }
}
