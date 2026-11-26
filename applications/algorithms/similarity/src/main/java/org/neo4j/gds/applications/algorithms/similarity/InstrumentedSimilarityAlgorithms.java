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
package org.neo4j.gds.applications.algorithms.similarity;

import org.neo4j.gds.api.GraphName;
import org.neo4j.gds.applications.algorithms.execution.ConfigurationProducts;
import org.neo4j.gds.applications.algorithms.execution.LaunchConvenience;
import org.neo4j.gds.applications.algorithms.machinery.AlgorithmLabel;
import org.neo4j.gds.applications.algorithms.machinery.ProgressTrackerCreator;
import org.neo4j.gds.applications.algorithms.machinery.ResultRenderer;
import org.neo4j.gds.applications.algorithms.machinery.SideEffect;
import org.neo4j.gds.core.loading.validation.GraphLoadETLBuilder;
import org.neo4j.gds.similarity.NodeFilterSpec;
import org.neo4j.gds.similarity.filteredknn.FilteredKnnParameters;
import org.neo4j.gds.similarity.filteredknn.FilteredKnnResult;
import org.neo4j.gds.similarity.filterednodesim.FilteredNodeSimilarityParameters;
import org.neo4j.gds.similarity.knn.KnnMemoryEstimationParametersBuilder;
import org.neo4j.gds.similarity.knn.KnnParameters;
import org.neo4j.gds.similarity.knn.KnnResult;
import org.neo4j.gds.similarity.nodesim.NodeSimilarityBaseConfig;
import org.neo4j.gds.similarity.nodesim.NodeSimilarityEstimateParameters;
import org.neo4j.gds.similarity.nodesim.NodeSimilarityResult;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.Collection;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

public final class InstrumentedSimilarityAlgorithms {
    private final TrackedSimilarityAlgorithms algorithms;
    private final SimilarityAlgorithmsEstimationModeBusinessFacade estimationFacade;
    private final LaunchConvenience launchConvenience;

    private InstrumentedSimilarityAlgorithms(
        TrackedSimilarityAlgorithms algorithms,
        SimilarityAlgorithmsEstimationModeBusinessFacade estimationFacade,
        LaunchConvenience launchConvenience
    ) {
        this.algorithms = algorithms;
        this.estimationFacade = estimationFacade;
        this.launchConvenience = launchConvenience;
    }

    public static InstrumentedSimilarityAlgorithms create(
        SimilarityAlgorithmsEstimationModeBusinessFacade estimationFacade,
        LaunchConvenience launchConvenience,
        ProgressTrackerCreator progressTrackerCreator,
        TerminationFlag terminationFlag
    ) {
        var similarityAlgorithms = new SimilarityAlgorithms(terminationFlag);
        var trackedAlgorithms = new TrackedSimilarityAlgorithms(similarityAlgorithms, progressTrackerCreator);

        return new InstrumentedSimilarityAlgorithms(trackedAlgorithms, estimationFacade, launchConvenience);
    }

    public <RESULT, METADATA> CompletableFuture<RESULT> filteredKnn(
        GraphName graphName,
        ConfigurationProducts<FilteredKnnParameters, KnnMemoryEstimationParametersBuilder> configurationProducts,
        Collection<String> nodePropertiesNames,
        NodeFilterSpec sourceNodeFilter,
        NodeFilterSpec targetNodeFilter,
        Optional<SideEffect<FilteredKnnResult, METADATA>> sideEffect,
        ResultRenderer<FilteredKnnResult, RESULT, METADATA> resultRenderer
    ) {
        configurationProducts.graphLoadETLBuilder()
            .withGraphStoreFilteredETL(new KnnETL(nodePropertiesNames))
            .withGraphStoreFilteredETL(new NodeFilterETL(
                sourceNodeFilter,
                targetNodeFilter
            ));

        return launchConvenience.launchAlgorithm(
            graphName,
            configurationProducts,
            configurationProducts.graphLoadETLBuilder(),
            (graphResources, __) -> algorithms.filteredKnn(
                graphResources.graph(),
                graphResources.nodeTranslator(),
                configurationProducts
            ),
            () -> estimationFacade.filteredKnn(configurationProducts.estimationParameters()),
            AlgorithmLabel.FilteredKNN,
            sideEffect,
            resultRenderer
        );
    }

    public <RESULT, METADATA> CompletableFuture<RESULT> filteredNodeSimilarity(
        GraphName graphName,
        ConfigurationProducts<FilteredNodeSimilarityParameters, NodeSimilarityEstimateParameters> configurationProducts,
        NodeFilterSpec sourceNodeFilter,
        NodeFilterSpec targetNodeFilter,
        boolean useComponents,
        String componentProperty,
        Optional<SideEffect<NodeSimilarityResult, METADATA>> sideEffect,
        ResultRenderer<NodeSimilarityResult, RESULT, METADATA> resultRenderer
    ) {
        configurationProducts.graphLoadETLBuilder()
            .withGraphStoreFilteredETL(new NodeFilterETL(
                sourceNodeFilter,
                targetNodeFilter
            ))
            .withGraphStoreFilteredETL(new NodeSimilarityETL(
                useComponents,
                componentProperty
            ));

        return launchConvenience.launchAlgorithm(
            graphName,
            configurationProducts,
            configurationProducts.graphLoadETLBuilder(),
            (graphResources, __) -> algorithms.filteredNodeSimilarity(
                graphResources.graph(),
                graphResources.nodeTranslator(),
                configurationProducts
            ),
            () -> estimationFacade.filteredNodeSimilarity(configurationProducts.estimationParameters()),
            AlgorithmLabel.FilteredNodeSimilarity,
            sideEffect,
            resultRenderer
        );
    }

    public <RESULT, METADATA> CompletableFuture<RESULT> knn(
        GraphName graphName,
        ConfigurationProducts<KnnParameters, KnnMemoryEstimationParametersBuilder> configurationProducts,
        Collection<String> nodePropertiesNames,
        Optional<SideEffect<KnnResult, METADATA>> sideEffect,
        ResultRenderer<KnnResult, RESULT, METADATA> resultRenderer
    ) {
        configurationProducts.graphLoadETLBuilder()
            .withGraphStoreFilteredETL(new KnnETL(nodePropertiesNames));

        return launchConvenience.launchAlgorithm(
            graphName,
            configurationProducts,
            configurationProducts.graphLoadETLBuilder(),
            (graphResources, __) -> algorithms.knn(
                graphResources.graph(),
                graphResources.nodeTranslator(),
                configurationProducts
            ),
            () -> estimationFacade.knn(configurationProducts.estimationParameters()),
            AlgorithmLabel.KNN,
            sideEffect,
            resultRenderer
        );
    }

    public <RESULT, METADATA> CompletableFuture<RESULT> nodeSimilarity(
        GraphName graphName,
        NodeSimilarityBaseConfig configuration,
        Optional<SideEffect<NodeSimilarityResult, METADATA>> sideEffect,
        ResultRenderer<NodeSimilarityResult, RESULT, METADATA> resultRenderer
    ) {
        var parameters = configuration.toParameters();

        var graphLoadETLBuilder = GraphLoadETLBuilder.from(configuration)
            .withGraphStoreFilteredETL(new NodeSimilarityETL(
                parameters.useComponents(),
                parameters.componentProperty()
            ));

        return launchConvenience.launchAlgorithm(
            graphName,
            configuration,
            graphLoadETLBuilder,
            (graphResources, __) -> algorithms.nodeSimilarity(graphResources.graph(), configuration),
            () -> estimationFacade.nodeSimilarity(configuration),
            AlgorithmLabel.NodeSimilarity,
            sideEffect,
            resultRenderer
        );
    }
}
