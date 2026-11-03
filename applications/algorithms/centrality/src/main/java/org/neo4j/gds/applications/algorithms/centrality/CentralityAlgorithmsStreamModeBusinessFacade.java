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
package org.neo4j.gds.applications.algorithms.centrality;

import org.neo4j.gds.api.GraphName;
import org.neo4j.gds.applications.algorithms.execution.ConfigurationProductsFactory;
import org.neo4j.gds.applications.algorithms.execution.machinery.Synchroniser;
import org.neo4j.gds.applications.algorithms.machinery.StreamResultBuilder;
import org.neo4j.gds.applications.algorithms.machinery.StreamResultRenderer;
import org.neo4j.gds.articulationpoints.ArticulationPointsBaseConfig;
import org.neo4j.gds.articulationpoints.ArticulationPointsResult;
import org.neo4j.gds.beta.pregel.PregelResult;
import org.neo4j.gds.betweenness.BetweennessCentralityBaseConfig;
import org.neo4j.gds.betweenness.BetwennessCentralityResult;
import org.neo4j.gds.bridges.BridgeResult;
import org.neo4j.gds.bridges.BridgesStreamConfig;
import org.neo4j.gds.closeness.ClosenessCentralityBaseConfig;
import org.neo4j.gds.closeness.ClosenessCentralityResult;
import org.neo4j.gds.degree.DegreeCentralityConfig;
import org.neo4j.gds.degree.DegreeCentralityResult;
import org.neo4j.gds.harmonic.HarmonicCentralityBaseConfig;
import org.neo4j.gds.harmonic.HarmonicResult;
import org.neo4j.gds.hits.HitsConfig;
import org.neo4j.gds.influenceMaximization.CELFResult;
import org.neo4j.gds.influenceMaximization.InfluenceMaximizationBaseConfig;
import org.neo4j.gds.pagerank.ArticleRankConfig;
import org.neo4j.gds.pagerank.EigenvectorConfig;
import org.neo4j.gds.pagerank.PageRankConfig;
import org.neo4j.gds.pagerank.PageRankResult;

import java.util.Optional;
import java.util.stream.Stream;

public final class CentralityAlgorithmsStreamModeBusinessFacade {
    private final CentralityConfigurationConversions configurationConversions;
    private final InstrumentedCentralityAlgorithms instrumentedCentralityAlgorithms;
    private final Synchroniser synchroniser;

    private CentralityAlgorithmsStreamModeBusinessFacade(
        CentralityConfigurationConversions configurationConversions,
        InstrumentedCentralityAlgorithms instrumentedCentralityAlgorithms,
        Synchroniser synchroniser
    ) {
        this.configurationConversions = configurationConversions;
        this.instrumentedCentralityAlgorithms = instrumentedCentralityAlgorithms;
        this.synchroniser = synchroniser;
    }

    static CentralityAlgorithmsStreamModeBusinessFacade create(
        ConfigurationProductsFactory configurationProductsFactory,
        InstrumentedCentralityAlgorithms instrumentedCentralityAlgorithms,
        Synchroniser synchroniser
    ) {
        var configurationConversions = new CentralityConfigurationConversions(configurationProductsFactory);

        return new CentralityAlgorithmsStreamModeBusinessFacade(
            configurationConversions,
            instrumentedCentralityAlgorithms,
            synchroniser
        );
    }

    public <RESULT> Stream<RESULT> articleRank(
        GraphName graphName,
        ArticleRankConfig configuration,
        StreamResultBuilder<PageRankResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedCentralityAlgorithms.articleRank(
                graphName,
                configuration,
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }

    /**
     * Stream mode means using certain result handling, and appearing in synchronous mode/ terminating asynchronous mode
     */
    public <RESULT> Stream<RESULT> articulationPoints(
        GraphName graphName,
        ArticulationPointsBaseConfig configuration,
        StreamResultBuilder<ArticulationPointsResult, RESULT> resultBuilder,
        boolean shouldComputeComponents
    ) {
        return synchroniser.synchronise(
            () -> instrumentedCentralityAlgorithms.articulationPoints(
                graphName,
                configurationConversions.articulationPoints(configuration, shouldComputeComponents),
                Optional.empty(), // this is the value add for this layer
                new StreamResultRenderer<>(resultBuilder), // and this
                shouldComputeComponents
            )
        );
    }

    public <RESULT> Stream<RESULT> betweennessCentrality(
        GraphName graphName,
        BetweennessCentralityBaseConfig configuration,
        StreamResultBuilder<BetwennessCentralityResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedCentralityAlgorithms.betweennessCentrality(
                graphName,
                configuration,
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }

    public <RESULT> Stream<RESULT> bridges(
        GraphName graphName,
        BridgesStreamConfig configuration,
        StreamResultBuilder<BridgeResult, RESULT> resultBuilder,
        boolean shouldComputeComponents
    ) {
        return synchroniser.synchronise(
            () -> instrumentedCentralityAlgorithms.bridges(
                graphName,
                configuration,
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder),
                shouldComputeComponents
            )
        );
    }

    public <RESULT> Stream<RESULT> celf(
        GraphName graphName,
        InfluenceMaximizationBaseConfig configuration,
        StreamResultBuilder<CELFResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedCentralityAlgorithms.celf(
                graphName,
                configuration,
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }

    public <RESULT> Stream<RESULT> closenessCentrality(
        GraphName graphName,
        ClosenessCentralityBaseConfig configuration,
        StreamResultBuilder<ClosenessCentralityResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedCentralityAlgorithms.closenessCentrality(
                graphName,
                configuration,
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }

    public <RESULT> Stream<RESULT> degreeCentrality(
        GraphName graphName,
        DegreeCentralityConfig configuration,
        StreamResultBuilder<DegreeCentralityResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedCentralityAlgorithms.degreeCentrality(
                graphName,
                configuration,
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }

    public <RESULT> Stream<RESULT> eigenvector(
        GraphName graphName,
        EigenvectorConfig configuration,
        StreamResultBuilder<PageRankResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedCentralityAlgorithms.eigenVector(
                graphName,
                configuration,
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }

    public <RESULT> Stream<RESULT> harmonicCentrality(
        GraphName graphName,
        HarmonicCentralityBaseConfig configuration,
        StreamResultBuilder<HarmonicResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedCentralityAlgorithms.harmonicCentrality(
                graphName,
                configuration,
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }

    public <RESULT> Stream<RESULT> hits(
        GraphName graphName,
        HitsConfig configuration,
        StreamResultBuilder<PregelResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedCentralityAlgorithms.hits(
                graphName,
                configuration,
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }

    public <RESULT> Stream<RESULT> pageRank(
        GraphName graphName,
        PageRankConfig configuration,
        StreamResultBuilder<PageRankResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedCentralityAlgorithms.pageRank(
                graphName,
                configuration,
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }
}
