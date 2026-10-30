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
import org.neo4j.gds.applications.algorithms.machinery.RequestScopedDependencies;
import org.neo4j.gds.applications.algorithms.machinery.ResultBuilder;
import org.neo4j.gds.applications.algorithms.machinery.WriteContext;
import org.neo4j.gds.applications.algorithms.machinery.WriteNodePropertyService;
import org.neo4j.gds.applications.algorithms.machinery.WriteResultRenderer;
import org.neo4j.gds.applications.algorithms.machinery.WriteSideEffect;
import org.neo4j.gds.applications.algorithms.metadata.NodePropertiesWritten;
import org.neo4j.gds.articulationpoints.ArticulationPointsResult;
import org.neo4j.gds.articulationpoints.ArticulationPointsWriteConfig;
import org.neo4j.gds.beta.pregel.PregelResult;
import org.neo4j.gds.betweenness.BetweennessCentralityWriteConfig;
import org.neo4j.gds.betweenness.BetwennessCentralityResult;
import org.neo4j.gds.centrality.ArticulationPointsWriteStep;
import org.neo4j.gds.centrality.BetweennessCentralityWriteStep;
import org.neo4j.gds.centrality.CelfWriteStep;
import org.neo4j.gds.centrality.ClosenessCentralityWriteStep;
import org.neo4j.gds.centrality.DegreeCentralityWriteStep;
import org.neo4j.gds.centrality.GenericRankWriteStep;
import org.neo4j.gds.centrality.HarmonicCentralityWriteStep;
import org.neo4j.gds.centrality.HitsWriteStep;
import org.neo4j.gds.closeness.ClosenessCentralityResult;
import org.neo4j.gds.closeness.ClosenessCentralityWriteConfig;
import org.neo4j.gds.degree.DegreeCentralityResult;
import org.neo4j.gds.degree.DegreeCentralityWriteConfig;
import org.neo4j.gds.harmonic.HarmonicCentralityWriteConfig;
import org.neo4j.gds.harmonic.HarmonicResult;
import org.neo4j.gds.hits.HitsWriteConfig;
import org.neo4j.gds.influenceMaximization.CELFResult;
import org.neo4j.gds.influenceMaximization.InfluenceMaximizationWriteConfig;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.pagerank.ArticleRankWriteConfig;
import org.neo4j.gds.pagerank.EigenvectorWriteConfig;
import org.neo4j.gds.pagerank.PageRankResult;
import org.neo4j.gds.pagerank.PageRankWriteConfig;

import java.util.Optional;

import static org.neo4j.gds.applications.algorithms.machinery.AlgorithmLabel.ArticleRank;
import static org.neo4j.gds.applications.algorithms.machinery.AlgorithmLabel.EigenVector;
import static org.neo4j.gds.applications.algorithms.machinery.AlgorithmLabel.PageRank;

public final class CentralityAlgorithmsWriteModeBusinessFacade {
    private final WriteNodePropertyService writeNodePropertyService;
    private final CentralityConfigurationConversions configurationConversions;
    private final InstrumentedCentralityAlgorithms instrumentedCentralityAlgorithms;
    private final Synchroniser synchroniser;

    private CentralityAlgorithmsWriteModeBusinessFacade(
        WriteNodePropertyService writeNodePropertyService,
        CentralityConfigurationConversions configurationConversions,
        InstrumentedCentralityAlgorithms instrumentedCentralityAlgorithms,
        Synchroniser synchroniser
    ) {
        this.writeNodePropertyService = writeNodePropertyService;
        this.configurationConversions = configurationConversions;
        this.instrumentedCentralityAlgorithms = instrumentedCentralityAlgorithms;
        this.synchroniser = synchroniser;
    }

    public static CentralityAlgorithmsWriteModeBusinessFacade create(
        Log log,
        RequestScopedDependencies requestScopedDependencies,
        WriteContext writeContext,
        ConfigurationProductsFactory configurationProductsFactory,
        InstrumentedCentralityAlgorithms instrumentedCentralityAlgorithms,
        Synchroniser synchroniser
    ) {
        var writeToDatabase = new WriteNodePropertyService(log, requestScopedDependencies, writeContext);
        var centralityConfigurationConversions = new CentralityConfigurationConversions(configurationProductsFactory);

        return new CentralityAlgorithmsWriteModeBusinessFacade(
            writeToDatabase,
            centralityConfigurationConversions,
            instrumentedCentralityAlgorithms,
            synchroniser
        );
    }

    public <RESULT> RESULT articleRank(
        GraphName graphName,
        ArticleRankWriteConfig configuration,
        ResultBuilder<ArticleRankWriteConfig, PageRankResult, RESULT, NodePropertiesWritten> resultBuilder
    ) {
        var writeStep = new GenericRankWriteStep(
            writeNodePropertyService,
            configuration.writeProperty(),
            configuration.writeConcurrency(),
            configuration::resolveResultStore,
            ArticleRank
        );

        return synchroniser.synchronise(
            () -> instrumentedCentralityAlgorithms.articleRank(
                graphName,
                configuration,
                Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
                new WriteResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <CONFIGURATION extends ArticulationPointsWriteConfig, RESULT> RESULT articulationPoints(
        GraphName graphName,
        CONFIGURATION configuration,
        ResultBuilder<CONFIGURATION, ArticulationPointsResult, RESULT, NodePropertiesWritten> resultBuilder
    ) {
        // this is the value add for this layer
        var writeStep = new ArticulationPointsWriteStep(
            writeNodePropertyService,
            configuration::resolveResultStore,
            configuration.writeConcurrency(),
            configuration.writeProperty()
        );

        return synchroniser.synchronise(
            () -> instrumentedCentralityAlgorithms.articulationPoints(
                graphName,
                configurationConversions.articulationPoints(configuration, false),
                Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
                new WriteResultRenderer<>(configuration, resultBuilder), // and this
                false
            )
        );
    }

    public <RESULT> RESULT betweennessCentrality(
        GraphName graphName,
        BetweennessCentralityWriteConfig configuration,
        ResultBuilder<BetweennessCentralityWriteConfig, BetwennessCentralityResult, RESULT, NodePropertiesWritten> resultBuilder
    ) {
        var writeStep = new BetweennessCentralityWriteStep(writeNodePropertyService, configuration);

        return synchroniser.synchronise(
            () -> instrumentedCentralityAlgorithms.betweennessCentrality(
                graphName,
                configuration,
                Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
                new WriteResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <CONFIGURATION extends InfluenceMaximizationWriteConfig, RESULT> RESULT celf(
        GraphName graphName,
        CONFIGURATION configuration,
        ResultBuilder<CONFIGURATION, CELFResult, RESULT, NodePropertiesWritten> resultBuilder
    ) {
        var writeStep = new CelfWriteStep(
            writeNodePropertyService,
            configuration::resolveResultStore,
            configuration.writeConcurrency(),
            configuration.writeProperty()
        );

        return synchroniser.synchronise(
            () -> instrumentedCentralityAlgorithms.celf(
                graphName,
                configuration,
                Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
                new WriteResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT closenessCentrality(
        GraphName graphName,
        ClosenessCentralityWriteConfig configuration,
        ResultBuilder<ClosenessCentralityWriteConfig, ClosenessCentralityResult, RESULT, NodePropertiesWritten> resultBuilder
    ) {
        var writeStep = new ClosenessCentralityWriteStep(
            writeNodePropertyService,
            configuration.writeProperty(),
            configuration.writeConcurrency(),
            configuration::resolveResultStore
        );

        return synchroniser.synchronise(
            () -> instrumentedCentralityAlgorithms.closenessCentrality(
                graphName,
                configuration,
                Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
                new WriteResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT degreeCentrality(
        GraphName graphName,
        DegreeCentralityWriteConfig configuration,
        ResultBuilder<DegreeCentralityWriteConfig, DegreeCentralityResult, RESULT, NodePropertiesWritten> resultBuilder
    ) {
        var writeStep = new DegreeCentralityWriteStep(writeNodePropertyService, configuration);

        return synchroniser.synchronise(
            () -> instrumentedCentralityAlgorithms.degreeCentrality(
                graphName,
                configuration,
                Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
                new WriteResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT eigenvector(
        GraphName graphName,
        EigenvectorWriteConfig configuration,
        ResultBuilder<EigenvectorWriteConfig, PageRankResult, RESULT, NodePropertiesWritten> resultBuilder
    ) {
        var writeStep = new GenericRankWriteStep(
            writeNodePropertyService,
            configuration.writeProperty(),
            configuration.writeConcurrency(),
            configuration::resolveResultStore,
            EigenVector
        );

        return synchroniser.synchronise(
            () -> instrumentedCentralityAlgorithms.eigenVector(
                graphName,
                configuration,
                Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
                new WriteResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <CONFIGURATION extends HarmonicCentralityWriteConfig, RESULT> RESULT harmonicCentrality(
        GraphName graphName,
        CONFIGURATION configuration,
        ResultBuilder<CONFIGURATION, HarmonicResult, RESULT, NodePropertiesWritten> resultBuilder
    ) {
        var writeStep = new HarmonicCentralityWriteStep(writeNodePropertyService, configuration);

        return synchroniser.synchronise(
            () -> instrumentedCentralityAlgorithms.harmonicCentrality(
                graphName,
                configuration,
                Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
                new WriteResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT hits(
        GraphName graphName,
        HitsWriteConfig configuration,
        ResultBuilder<HitsWriteConfig, PregelResult, RESULT, NodePropertiesWritten> resultBuilder
    ) {
        var writeStep = new HitsWriteStep(
            writeNodePropertyService,
            configuration::resolveResultStore,
            configuration.writeConcurrency(),
            configuration.authProperty(),
            configuration.hubProperty(),
            configuration.writeProperty()
        );

        return synchroniser.synchronise(
            () -> instrumentedCentralityAlgorithms.hits(
                graphName,
                configuration,
                Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
                new WriteResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT pageRank(
        GraphName graphName,
        PageRankWriteConfig configuration,
        ResultBuilder<PageRankWriteConfig, PageRankResult, RESULT, NodePropertiesWritten> resultBuilder
    ) {
        var writeStep = new GenericRankWriteStep(
            writeNodePropertyService,
            configuration.writeProperty(),
            configuration.writeConcurrency(),
            configuration::resolveResultStore,
            PageRank
        );

        return synchroniser.synchronise(
            () -> instrumentedCentralityAlgorithms.pageRank(
                graphName,
                configuration,
                Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
                new WriteResultRenderer<>(configuration, resultBuilder)
            )
        );
    }
}
