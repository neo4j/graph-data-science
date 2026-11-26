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
package org.neo4j.gds.modes.mutate;

import org.apache.commons.lang3.tuple.Pair;
import org.neo4j.gds.api.GraphName;
import org.neo4j.gds.applications.algorithms.execution.machinery.Synchroniser;
import org.neo4j.gds.applications.algorithms.machinery.MutateRelationshipService;
import org.neo4j.gds.applications.algorithms.machinery.MutateResultRenderer;
import org.neo4j.gds.applications.algorithms.machinery.MutateSideEffect;
import org.neo4j.gds.applications.algorithms.machinery.ResultBuilder;
import org.neo4j.gds.applications.algorithms.metadata.RelationshipsWritten;
import org.neo4j.gds.applications.algorithms.similarity.InstrumentedSimilarityAlgorithms;
import org.neo4j.gds.modes.shared.SimilarityConfigurationConversions;
import org.neo4j.gds.similarity.FilteredKnnMutateStep;
import org.neo4j.gds.similarity.FilteredNodeSimilarityMutateStep;
import org.neo4j.gds.similarity.KnnMutateStep;
import org.neo4j.gds.similarity.NodeSimilarityMutateStep;
import org.neo4j.gds.similarity.filteredknn.FilteredKnnMutateConfig;
import org.neo4j.gds.similarity.filteredknn.FilteredKnnResult;
import org.neo4j.gds.similarity.filterednodesim.FilteredNodeSimilarityMutateConfig;
import org.neo4j.gds.similarity.knn.KnnMutateConfig;
import org.neo4j.gds.similarity.knn.KnnResult;
import org.neo4j.gds.similarity.nodesim.NodeSimilarityMutateConfig;
import org.neo4j.gds.similarity.nodesim.NodeSimilarityResult;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.Map;
import java.util.Optional;

public class SimilarityMutateMode {
    private final MutateRelationshipService mutateRelationshipService;
    private final TerminationFlag terminationFlag;
    private final Synchroniser synchroniser;
    private final InstrumentedSimilarityAlgorithms instrumentedAlgorithms;
    private final SimilarityConfigurationConversions configurationConversions;

    public SimilarityMutateMode(
        MutateRelationshipService mutateRelationshipService,
        TerminationFlag terminationFlag,
        Synchroniser synchroniser,
        InstrumentedSimilarityAlgorithms instrumentedAlgorithms,
        SimilarityConfigurationConversions configurationConversions
    ) {
        this.mutateRelationshipService = mutateRelationshipService;
        this.terminationFlag = terminationFlag;
        this.synchroniser = synchroniser;
        this.instrumentedAlgorithms = instrumentedAlgorithms;
        this.configurationConversions = configurationConversions;
    }

    public <RESULT> RESULT filteredKnn(
        GraphName graphName,
        FilteredKnnMutateConfig configuration,
        ResultBuilder<FilteredKnnMutateConfig, FilteredKnnResult, RESULT, Pair<RelationshipsWritten, Map<String, Object>>> resultBuilder,
        boolean shouldComputeSimilarityDistribution
    ) {
        var mutateStep = FilteredKnnMutateStep.create(
            mutateRelationshipService,
            configuration.mutateRelationshipType(),
            configuration.mutateProperty(),
            configuration.concurrency(),
            shouldComputeSimilarityDistribution,
            terminationFlag
        );

        return synchroniser.synchronise(() -> instrumentedAlgorithms.filteredKnn(
            graphName,
            configurationConversions.filteredKnn(configuration),
            configuration.toParameters().nodePropertiesNames(),
            configuration.sourceNodeFilter(),
            configuration.targetNodeFilter(),
            Optional.of(new MutateSideEffect<>(mutateStep)),
            new MutateResultRenderer<>(configuration, resultBuilder)
        ));
    }

    public <RESULT> RESULT filteredNodeSimilarity(
        GraphName graphName,
        FilteredNodeSimilarityMutateConfig configuration,
        ResultBuilder<FilteredNodeSimilarityMutateConfig, NodeSimilarityResult, RESULT, Pair<RelationshipsWritten, Map<String, Object>>> resultBuilder,
        boolean shouldComputeSimilarityDistribution
    ) {
        var mutateStep = FilteredNodeSimilarityMutateStep.create(
            mutateRelationshipService,
            configuration.mutateRelationshipType(),
            configuration.mutateProperty(),
            shouldComputeSimilarityDistribution,
            configuration.concurrency(),
            terminationFlag
        );

        return synchroniser.synchronise(() -> instrumentedAlgorithms.filteredNodeSimilarity(
            graphName,
            configurationConversions.filteredNodeSimilarity(configuration),
            configuration.sourceNodeFilter(),
            configuration.targetNodeFilter(),
            configuration.useComponents().useComponents(),
            configuration.useComponents().componentProperty(),
            Optional.of(new MutateSideEffect<>(mutateStep)),
            new MutateResultRenderer<>(configuration, resultBuilder)
        ));
    }

    public <RESULT> RESULT knn(
        GraphName graphName,
        KnnMutateConfig configuration,
        ResultBuilder<KnnMutateConfig, KnnResult, RESULT, Pair<RelationshipsWritten, Map<String, Object>>> resultBuilder,
        boolean shouldComputeSimilarityDistribution
    ) {
        var mutateStep = KnnMutateStep.create(mutateRelationshipService,
            configuration.mutateRelationshipType(),
            configuration.mutateProperty(),
            configuration.concurrency(),
            shouldComputeSimilarityDistribution,
            terminationFlag
        );

        return synchroniser.synchronise(() -> instrumentedAlgorithms.knn(
            graphName,
            configurationConversions.knn(configuration),
            configuration.toParameters().nodePropertiesNames(),
            Optional.of(new MutateSideEffect<>(mutateStep)),
            new MutateResultRenderer<>(configuration, resultBuilder)
        ));
    }

    public <RESULT> RESULT nodeSimilarity(
        GraphName graphName,
        NodeSimilarityMutateConfig configuration,
        ResultBuilder<NodeSimilarityMutateConfig, NodeSimilarityResult, RESULT, Pair<RelationshipsWritten, Map<String, Object>>> resultBuilder,
        boolean shouldComputeSimilarityDistribution
    ) {
        var mutateStep = NodeSimilarityMutateStep.create(
            mutateRelationshipService,
            configuration.mutateRelationshipType(),
            configuration.mutateProperty(),
            shouldComputeSimilarityDistribution,
            configuration.concurrency(),
            terminationFlag
        );

        return synchroniser.synchronise(() -> instrumentedAlgorithms.nodeSimilarity(
            graphName,
            configurationConversions.nodeSimilarity(configuration),
            configuration.useComponents().useComponents(),
            configuration.useComponents().componentProperty(),
            Optional.of(new MutateSideEffect<>(mutateStep)),
            new MutateResultRenderer<>(configuration, resultBuilder)
        ));
    }
}
