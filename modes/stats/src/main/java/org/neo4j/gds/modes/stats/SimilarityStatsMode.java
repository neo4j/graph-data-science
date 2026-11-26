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
package org.neo4j.gds.modes.stats;

import org.neo4j.gds.api.GraphName;
import org.neo4j.gds.applications.algorithms.execution.machinery.Synchroniser;
import org.neo4j.gds.applications.algorithms.machinery.StatsResultBuilder;
import org.neo4j.gds.applications.algorithms.machinery.StatsResultRenderer;
import org.neo4j.gds.applications.algorithms.similarity.InstrumentedSimilarityAlgorithms;
import org.neo4j.gds.modes.shared.SimilarityConfigurationConversions;
import org.neo4j.gds.similarity.filteredknn.FilteredKnnBaseConfig;
import org.neo4j.gds.similarity.filteredknn.FilteredKnnResult;
import org.neo4j.gds.similarity.filterednodesim.FilteredNodeSimilarityBaseConfig;
import org.neo4j.gds.similarity.knn.KnnBaseConfig;
import org.neo4j.gds.similarity.knn.KnnResult;
import org.neo4j.gds.similarity.nodesim.NodeSimilarityBaseConfig;
import org.neo4j.gds.similarity.nodesim.NodeSimilarityResult;

import java.util.Optional;

public class SimilarityStatsMode {
    private final SimilarityConfigurationConversions configurationConversions;
    private final Synchroniser synchroniser;
    private final InstrumentedSimilarityAlgorithms instrumentedAlgorithms;

    public SimilarityStatsMode(
        SimilarityConfigurationConversions configurationConversions,
        Synchroniser synchroniser,
        InstrumentedSimilarityAlgorithms instrumentedAlgorithms
    ) {
        this.configurationConversions = configurationConversions;
        this.synchroniser = synchroniser;
        this.instrumentedAlgorithms = instrumentedAlgorithms;
    }

    public <RESULT> RESULT filteredKnn(
        GraphName graphName,
        FilteredKnnBaseConfig configuration,
        StatsResultBuilder<FilteredKnnResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(() -> instrumentedAlgorithms.filteredKnn(
            graphName,
            configurationConversions.filteredKnn(configuration),
            configuration.toParameters().nodePropertiesNames(),
            configuration.sourceNodeFilter(),
            configuration.targetNodeFilter(),
            Optional.empty(),
            new StatsResultRenderer<>(resultBuilder)
        ));
    }

    public <RESULT> RESULT filteredNodeSimilarity(
        GraphName graphName,
        FilteredNodeSimilarityBaseConfig configuration,
        StatsResultBuilder<NodeSimilarityResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(() -> instrumentedAlgorithms.filteredNodeSimilarity(
            graphName,
            configurationConversions.filteredNodeSimilarity(configuration),
            configuration.sourceNodeFilter(),
            configuration.targetNodeFilter(),
            configuration.useComponents().useComponents(),
            configuration.useComponents().componentProperty(),
            Optional.empty(),
            new StatsResultRenderer<>(resultBuilder)
        ));
    }

    public <RESULT> RESULT knn(
        GraphName graphName,
        KnnBaseConfig configuration,
        StatsResultBuilder<KnnResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(() -> instrumentedAlgorithms.knn(
            graphName,
            configurationConversions.knn(configuration),
            configuration.toParameters().nodePropertiesNames(),
            Optional.empty(),
            new StatsResultRenderer<>(resultBuilder)
        ));
    }

    public <RESULT> RESULT nodeSimilarity(
        GraphName graphName,
        NodeSimilarityBaseConfig configuration,
        StatsResultBuilder<NodeSimilarityResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(() -> instrumentedAlgorithms.nodeSimilarity(
            graphName,
            configurationConversions.nodeSimilarity(configuration),
            configuration.useComponents().useComponents(),
            configuration.useComponents().componentProperty(),
            Optional.empty(),
            new StatsResultRenderer<>(resultBuilder)
        ));
    }
}
