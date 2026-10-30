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
package org.neo4j.gds.applications.algorithms.embeddings;

import org.neo4j.gds.api.GraphName;

import org.neo4j.gds.applications.algorithms.execution.machinery.Synchroniser;
import org.neo4j.gds.applications.algorithms.machinery.AlgorithmProcessingTemplateConvenience;
import org.neo4j.gds.applications.algorithms.machinery.MutateNodePropertyService;
import org.neo4j.gds.applications.algorithms.machinery.MutateResultRenderer;
import org.neo4j.gds.applications.algorithms.machinery.MutateSideEffect;
import org.neo4j.gds.applications.algorithms.machinery.ResultBuilder;
import org.neo4j.gds.applications.algorithms.metadata.NodePropertiesWritten;
import org.neo4j.gds.embeddings.FastRPMutateStep;
import org.neo4j.gds.embeddings.GraphSageMutateStep;
import org.neo4j.gds.embeddings.HashGnnMutateStep;
import org.neo4j.gds.embeddings.Node2VecMutateStep;
import org.neo4j.gds.embeddings.fastrp.FastRPMutateConfig;
import org.neo4j.gds.embeddings.fastrp.FastRPResult;
import org.neo4j.gds.embeddings.graphsage.algo.GraphSageMutateConfig;
import org.neo4j.gds.embeddings.graphsage.algo.GraphSageResult;
import org.neo4j.gds.embeddings.hashgnn.HashGNNMutateConfig;
import org.neo4j.gds.embeddings.hashgnn.HashGNNResult;
import org.neo4j.gds.embeddings.node2vec.Node2VecMutateConfig;
import org.neo4j.gds.embeddings.node2vec.Node2VecResult;

import java.util.List;
import java.util.Optional;

import static org.neo4j.gds.applications.algorithms.machinery.AlgorithmLabel.GraphSage;
import static org.neo4j.gds.applications.algorithms.machinery.AlgorithmLabel.Node2Vec;

public class NodeEmbeddingAlgorithmsMutateModeBusinessFacade {
    private final NodeEmbeddingAlgorithmsEstimationModeBusinessFacade estimation;
    private final NodeEmbeddingBusinessAlgorithms algorithms;
    private final AlgorithmProcessingTemplateConvenience algorithmProcessingTemplateConvenience;
    private final MutateNodePropertyService mutateNodePropertyService;
    private final GraphSageAlgorithmProcessing graphSageAlgorithmProcessing;
    private final InstrumentedNodeEmbeddingAlgorithms instrumentedAlgorithms;
    private final Synchroniser synchroniser;

    public NodeEmbeddingAlgorithmsMutateModeBusinessFacade(
        NodeEmbeddingAlgorithmsEstimationModeBusinessFacade estimation,
        NodeEmbeddingBusinessAlgorithms algorithms,
        AlgorithmProcessingTemplateConvenience algorithmProcessingTemplateConvenience,
        MutateNodePropertyService mutateNodePropertyService,
        GraphSageAlgorithmProcessing graphSageAlgorithmProcessing,
        InstrumentedNodeEmbeddingAlgorithms instrumentedAlgorithms,
        Synchroniser synchroniser
    ) {
        this.estimation = estimation;
        this.algorithms = algorithms;
        this.algorithmProcessingTemplateConvenience = algorithmProcessingTemplateConvenience;
        this.mutateNodePropertyService = mutateNodePropertyService;
        this.graphSageAlgorithmProcessing = graphSageAlgorithmProcessing;
        this.instrumentedAlgorithms = instrumentedAlgorithms;
        this.synchroniser = synchroniser;
    }

    public <RESULT> RESULT fastRP(
        GraphName graphName,
        FastRPMutateConfig configuration,
        ResultBuilder<FastRPMutateConfig, FastRPResult, RESULT, NodePropertiesWritten> resultBuilder
    ) {
        var mutateStep = new FastRPMutateStep(
            mutateNodePropertyService,
            configuration.mutateProperty(),
            configuration.nodeLabels(),
            configuration.resultAsVector()
        );

        return synchroniser.synchronise(
            () -> instrumentedAlgorithms.fastRP(
                graphName,
                configuration,
                Optional.of(new MutateSideEffect<>(mutateStep)),
                new MutateResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT graphSage(
        GraphName graphName,
        GraphSageMutateConfig configuration,
        ResultBuilder<GraphSageMutateConfig, GraphSageResult, RESULT, NodePropertiesWritten> resultBuilder
    ) {
        var mutateStep = new GraphSageMutateStep(
            mutateNodePropertyService,
            configuration.mutateProperty(),
            configuration.nodeLabels(),
            configuration.resultAsVector()
        );
        var graphSageProcessParameters = graphSageAlgorithmProcessing.graphSageValidationHook(configuration);

        return algorithmProcessingTemplateConvenience.processAlgorithmInMutateMode(
            graphName,
            configuration,
            GraphSage,
            () -> estimation.graphSage(configuration, true),
            graphResources -> algorithms.graphSage(
                graphResources.graph(),
                graphResources.nodeTranslator(),
                configuration
            ),
            mutateStep,
            resultBuilder,
            graphSageProcessParameters.relationshipWeightPropertyFromTrainConfiguration(),
            Optional.of(List.of(graphSageProcessParameters.validationHook()))
        );
    }

    public <RESULT> RESULT hashGnn(
        GraphName graphName,
        HashGNNMutateConfig configuration,
        ResultBuilder<HashGNNMutateConfig, HashGNNResult, RESULT, NodePropertiesWritten> resultBuilder
    ) {
        var mutateStep = new HashGnnMutateStep(
            mutateNodePropertyService,
            configuration.mutateProperty(),
            configuration.nodeLabels(),
            configuration.resultAsVector()
        );

        return synchroniser.synchronise(
            () -> instrumentedAlgorithms.hashGnn(
                graphName,
                configuration,
                Optional.of(new MutateSideEffect<>(mutateStep)),
                new MutateResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT node2Vec(
        GraphName graphName,
        Node2VecMutateConfig configuration,
        ResultBuilder<Node2VecMutateConfig, Node2VecResult, RESULT, NodePropertiesWritten> resultBuilder
    ) {
        var mutateStep = new Node2VecMutateStep(
            mutateNodePropertyService,
            configuration.mutateProperty(),
            configuration.nodeLabels(),
            configuration.resultAsVector()
        );
        var validationHook = new Node2VecValidationHook(configuration);

        return algorithmProcessingTemplateConvenience.processAlgorithmInMutateMode(
            graphName,
            configuration,
            Node2Vec,
            () -> estimation.node2Vec(configuration),
            graphResources -> algorithms.node2Vec(
                graphResources,
                configuration
            ),
            mutateStep,
            resultBuilder,
            Optional.empty(),
            Optional.of(List.of(validationHook))
        );
    }
}
