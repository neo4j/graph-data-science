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
import org.neo4j.gds.applications.algorithms.machinery.RequestScopedDependencies;
import org.neo4j.gds.applications.algorithms.machinery.ResultBuilder;
import org.neo4j.gds.applications.algorithms.machinery.WriteContext;
import org.neo4j.gds.applications.algorithms.machinery.WriteNodePropertyService;
import org.neo4j.gds.applications.algorithms.machinery.WriteResultRenderer;
import org.neo4j.gds.applications.algorithms.machinery.WriteSideEffect;
import org.neo4j.gds.applications.algorithms.metadata.NodePropertiesWritten;
import org.neo4j.gds.embeddings.fastrp.FastRPResult;
import org.neo4j.gds.embeddings.fastrp.FastRPWriteConfig;
import org.neo4j.gds.embeddings.graphsage.algo.GraphSageResult;
import org.neo4j.gds.embeddings.graphsage.algo.GraphSageWriteConfig;
import org.neo4j.gds.embeddings.hashgnn.HashGNNResult;
import org.neo4j.gds.embeddings.hashgnn.HashGNNWriteConfig;
import org.neo4j.gds.embeddings.node2vec.Node2VecResult;
import org.neo4j.gds.embeddings.node2vec.Node2VecWriteConfig;
import org.neo4j.gds.logging.Log;

import java.util.List;
import java.util.Optional;

import static org.neo4j.gds.applications.algorithms.machinery.AlgorithmLabel.GraphSage;
import static org.neo4j.gds.applications.algorithms.machinery.AlgorithmLabel.Node2Vec;

public final class NodeEmbeddingAlgorithmsWriteModeBusinessFacade {
    private final NodeEmbeddingAlgorithmsEstimationModeBusinessFacade estimationFacade;
    private final NodeEmbeddingBusinessAlgorithms algorithms;
    private final AlgorithmProcessingTemplateConvenience algorithmProcessingTemplateConvenience;
    private final WriteNodePropertyService writeNodePropertyService;
    private final GraphSageAlgorithmProcessing graphSageAlgorithmProcessing;
    private final InstrumentedNodeEmbeddingAlgorithms instrumentedAlgorithms;
    private final Synchroniser synchroniser;

    NodeEmbeddingAlgorithmsWriteModeBusinessFacade(
        NodeEmbeddingAlgorithmsEstimationModeBusinessFacade estimationFacade,
        NodeEmbeddingBusinessAlgorithms algorithms,
        AlgorithmProcessingTemplateConvenience algorithmProcessingTemplateConvenience,
        WriteNodePropertyService writeNodePropertyService,
        GraphSageAlgorithmProcessing graphSageAlgorithmProcessing,
        InstrumentedNodeEmbeddingAlgorithms instrumentedAlgorithms,
        Synchroniser synchroniser
    ) {
        this.estimationFacade = estimationFacade;
        this.algorithms = algorithms;
        this.algorithmProcessingTemplateConvenience = algorithmProcessingTemplateConvenience;
        this.writeNodePropertyService = writeNodePropertyService;
        this.graphSageAlgorithmProcessing = graphSageAlgorithmProcessing;
        this.instrumentedAlgorithms = instrumentedAlgorithms;
        this.synchroniser = synchroniser;
    }

    public static NodeEmbeddingAlgorithmsWriteModeBusinessFacade create(
        Log log,
        RequestScopedDependencies requestScopedDependencies,
        WriteContext writeContext,
        NodeEmbeddingAlgorithmsEstimationModeBusinessFacade estimationFacade,
        NodeEmbeddingBusinessAlgorithms algorithms,
        AlgorithmProcessingTemplateConvenience algorithmProcessingTemplateConvenience,
        GraphSageAlgorithmProcessing graphSageAlgorithmProcessing,
        InstrumentedNodeEmbeddingAlgorithms instrumentedAlgorithms,
        Synchroniser synchroniser
    ) {
        var writeToDatabase = new WriteNodePropertyService(log, requestScopedDependencies, writeContext);

        return new NodeEmbeddingAlgorithmsWriteModeBusinessFacade(
            estimationFacade,
            algorithms,
            algorithmProcessingTemplateConvenience,
            writeToDatabase,
            graphSageAlgorithmProcessing,
            instrumentedAlgorithms,
            synchroniser
        );
    }

    public <RESULT> RESULT fastRP(
        GraphName graphName,
        FastRPWriteConfig configuration,
        ResultBuilder<FastRPWriteConfig, FastRPResult, RESULT, NodePropertiesWritten> resultBuilder
    ) {
        var writeStep = new FastRPWriteStep(writeNodePropertyService, configuration);

        return synchroniser.synchronise(
            () -> instrumentedAlgorithms.fastRP(
                graphName,
                configuration,
                Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
                new WriteResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT graphSage(
        GraphName graphName,
        GraphSageWriteConfig configuration,
        ResultBuilder<GraphSageWriteConfig, GraphSageResult, RESULT, NodePropertiesWritten> resultBuilder
    ) {
        var writeStep = new GraphSageWriteStep(writeNodePropertyService, configuration);

        var graphSageProcessParameters = graphSageAlgorithmProcessing.graphSageValidationHook(configuration);
        return algorithmProcessingTemplateConvenience.processAlgorithmInWriteMode(
            graphName,
            configuration,
            GraphSage,
            () -> estimationFacade.graphSage(configuration, false),
            graphResources -> algorithms.graphSage(
                graphResources.graph(),
                graphResources.nodeTranslator(),
                configuration
            ),
            writeStep,
            resultBuilder,
            graphSageProcessParameters.relationshipWeightPropertyFromTrainConfiguration(),
            Optional.of(List.of(graphSageProcessParameters.validationHook()))
        );
    }

    public <RESULT> RESULT hashGnn(
        GraphName graphName,
        HashGNNWriteConfig configuration,
        ResultBuilder<HashGNNWriteConfig, HashGNNResult, RESULT, NodePropertiesWritten> resultBuilder
    ) {
        var writeStep = new HashGnnWriteStep(writeNodePropertyService, configuration);

        return synchroniser.synchronise(
            () -> instrumentedAlgorithms.hashGnn(
                graphName,
                configuration,
                Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
                new WriteResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT node2Vec(
        GraphName graphName,
        Node2VecWriteConfig configuration,
        ResultBuilder<Node2VecWriteConfig, Node2VecResult, RESULT, NodePropertiesWritten> resultBuilder
    ) {
        var writeStep = new Node2VecWriteStep(writeNodePropertyService, configuration);
        var validationHook = new Node2VecValidationHook(configuration);

        return algorithmProcessingTemplateConvenience.processAlgorithmInWriteMode(
            graphName,
            configuration,
            Node2Vec,
            () -> estimationFacade.node2Vec(configuration),
            graphResources -> algorithms.node2Vec(
                graphResources,
                configuration
            ),
            writeStep,
            resultBuilder,
            Optional.empty(),
            Optional.of(List.of(validationHook))
        );
    }
}
