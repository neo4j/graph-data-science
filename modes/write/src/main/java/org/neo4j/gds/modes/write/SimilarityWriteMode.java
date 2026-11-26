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
package org.neo4j.gds.modes.write;

import org.apache.commons.lang3.tuple.Pair;
import org.neo4j.gds.api.GraphName;
import org.neo4j.gds.applications.algorithms.execution.machinery.Synchroniser;
import org.neo4j.gds.applications.algorithms.machinery.ResultBuilder;
import org.neo4j.gds.applications.algorithms.machinery.WriteRelationshipService;
import org.neo4j.gds.applications.algorithms.machinery.WriteResultRenderer;
import org.neo4j.gds.applications.algorithms.machinery.WriteSideEffect;
import org.neo4j.gds.applications.algorithms.metadata.RelationshipsWritten;
import org.neo4j.gds.applications.algorithms.similarity.FilteredKnnWriteStep;
import org.neo4j.gds.applications.algorithms.similarity.FilteredNodeSimilarityWriteStep;
import org.neo4j.gds.applications.algorithms.similarity.InstrumentedSimilarityAlgorithms;
import org.neo4j.gds.applications.algorithms.similarity.KnnWriteStep;
import org.neo4j.gds.applications.algorithms.similarity.NodeSimilarityWriteStep;
import org.neo4j.gds.modes.shared.SimilarityConfigurationConversions;
import org.neo4j.gds.similarity.filteredknn.FilteredKnnResult;
import org.neo4j.gds.similarity.filteredknn.FilteredKnnWriteConfig;
import org.neo4j.gds.similarity.filterednodesim.FilteredNodeSimilarityWriteConfig;
import org.neo4j.gds.similarity.knn.KnnResult;
import org.neo4j.gds.similarity.knn.KnnWriteConfig;
import org.neo4j.gds.similarity.nodesim.NodeSimilarityResult;
import org.neo4j.gds.similarity.nodesim.NodeSimilarityWriteConfig;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.Map;
import java.util.Optional;

public final class SimilarityWriteMode {
    private final WriteRelationshipService writeRelationshipService;
    private final SimilarityConfigurationConversions configurationConversions;
    private final Synchroniser synchroniser;
    private final InstrumentedSimilarityAlgorithms instrumentedAlgorithms;
    private final TerminationFlag terminationFlag;

    public SimilarityWriteMode(
        WriteRelationshipService writeRelationshipService,
        SimilarityConfigurationConversions configurationConversions,
        Synchroniser synchroniser,
        InstrumentedSimilarityAlgorithms instrumentedAlgorithms,
        TerminationFlag terminationFlag
    ) {
        this.writeRelationshipService = writeRelationshipService;
        this.configurationConversions = configurationConversions;
        this.synchroniser = synchroniser;
        this.instrumentedAlgorithms = instrumentedAlgorithms;
        this.terminationFlag = terminationFlag;
    }

    public <RESULT> RESULT filteredKnn(
        GraphName graphName,
        FilteredKnnWriteConfig configuration,
        ResultBuilder<FilteredKnnWriteConfig, FilteredKnnResult, RESULT, Pair<RelationshipsWritten, Map<String, Object>>> resultBuilder,
        boolean shouldComputeSimilarityDistribution
    ) {
        var writeStep = FilteredKnnWriteStep.create(
            configuration,
            shouldComputeSimilarityDistribution,
            writeRelationshipService,
            terminationFlag
        );

        return synchroniser.synchronise(() -> instrumentedAlgorithms.filteredKnn(
            graphName,
            configurationConversions.filteredKnn(configuration),
            configuration.toParameters().nodePropertiesNames(),
            configuration.sourceNodeFilter(),
            configuration.targetNodeFilter(),
            Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
            new WriteResultRenderer<>(configuration, resultBuilder)
        ));
    }

    public <RESULT> RESULT filteredNodeSimilarity(
        GraphName graphName,
        FilteredNodeSimilarityWriteConfig configuration,
        ResultBuilder<FilteredNodeSimilarityWriteConfig, NodeSimilarityResult, RESULT, Pair<RelationshipsWritten, Map<String, Object>>> resultBuilder,
        boolean shouldComputeSimilarityDistribution
    ) {
        var writeStep = FilteredNodeSimilarityWriteStep.create(
            writeRelationshipService,
            configuration,
            terminationFlag,
            shouldComputeSimilarityDistribution
        );

        return synchroniser.synchronise(() -> instrumentedAlgorithms.filteredNodeSimilarity(
            graphName,
            configurationConversions.filteredNodeSimilarity(configuration),
            configuration.sourceNodeFilter(),
            configuration.targetNodeFilter(),
            configuration.useComponents().useComponents(),
            configuration.useComponents().componentProperty(),
            Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
            new WriteResultRenderer<>(configuration, resultBuilder)
        ));
    }

    public <RESULT> RESULT knn(
        GraphName graphName,
        KnnWriteConfig configuration,
        ResultBuilder<KnnWriteConfig, KnnResult, RESULT, Pair<RelationshipsWritten, Map<String, Object>>> resultBuilder,
        boolean shouldComputeSimilarityDistribution
    ) {
        var writeStep = KnnWriteStep.create(
            configuration,
            shouldComputeSimilarityDistribution,
            writeRelationshipService,
            terminationFlag
        );

        return synchroniser.synchronise(() -> instrumentedAlgorithms.knn(
            graphName,
            configurationConversions.knn(configuration),
            configuration.toParameters().nodePropertiesNames(),
            Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
            new WriteResultRenderer<>(configuration, resultBuilder)
        ));
    }

    public <RESULT> RESULT nodeSimilarity(
        GraphName graphName,
        NodeSimilarityWriteConfig configuration,
        ResultBuilder<NodeSimilarityWriteConfig, NodeSimilarityResult, RESULT, Pair<RelationshipsWritten, Map<String, Object>>> resultBuilder,
        boolean shouldComputeSimilarityDistribution
    ) {
        var writeStep = NodeSimilarityWriteStep.create(
            writeRelationshipService,
            configuration,
            terminationFlag,
            shouldComputeSimilarityDistribution
        );

        return synchroniser.synchronise(() -> instrumentedAlgorithms.nodeSimilarity(
            graphName,
            configurationConversions.nodeSimilarity(configuration),
            configuration.useComponents().useComponents(),
            configuration.useComponents().componentProperty(),
            Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
            new WriteResultRenderer<>(configuration, resultBuilder)
        ));
    }
}
