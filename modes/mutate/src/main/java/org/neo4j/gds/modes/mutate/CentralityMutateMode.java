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

import org.neo4j.gds.api.GraphName;
import org.neo4j.gds.applications.algorithms.centrality.InstrumentedCentralityAlgorithms;
import org.neo4j.gds.applications.algorithms.execution.machinery.Synchroniser;
import org.neo4j.gds.applications.algorithms.machinery.MutateNodePropertyService;
import org.neo4j.gds.applications.algorithms.machinery.MutateResultRenderer;
import org.neo4j.gds.applications.algorithms.machinery.MutateSideEffect;
import org.neo4j.gds.applications.algorithms.machinery.ResultBuilder;
import org.neo4j.gds.applications.algorithms.metadata.NodePropertiesWritten;
import org.neo4j.gds.articulationpoints.ArticulationPointsMutateConfig;
import org.neo4j.gds.articulationpoints.ArticulationPointsResult;
import org.neo4j.gds.centrality.ArticulationPointsMutateStep;
import org.neo4j.gds.modes.shared.CentralityConfigurationConversions;

import java.util.Optional;

public class CentralityMutateMode {
    private final MutateNodePropertyService mutateNodePropertyService;
    private final CentralityConfigurationConversions configurationConversions;
    private final Synchroniser synchroniser;
    private final InstrumentedCentralityAlgorithms instrumentedAlgorithms;

    public CentralityMutateMode(
        MutateNodePropertyService mutateNodePropertyService,
        CentralityConfigurationConversions configurationConversions,
        Synchroniser synchroniser,
        InstrumentedCentralityAlgorithms instrumentedAlgorithms
    ) {
        this.mutateNodePropertyService = mutateNodePropertyService;
        this.configurationConversions = configurationConversions;
        this.synchroniser = synchroniser;
        this.instrumentedAlgorithms = instrumentedAlgorithms;
    }

    public <CONFIGURATION extends ArticulationPointsMutateConfig, RESULT> RESULT articulationPoints(
        GraphName graphName,
        CONFIGURATION configuration,
        ResultBuilder<CONFIGURATION, ArticulationPointsResult, RESULT, NodePropertiesWritten> resultBuilder
    ) {
        // this is the value add for this layer
        var mutateStep = new ArticulationPointsMutateStep(
            mutateNodePropertyService,
            configuration.mutateProperty(),
            configuration.nodeLabels()
        );

        return synchroniser.synchronise(
            () -> instrumentedAlgorithms.articulationPoints(
                graphName,
                configurationConversions.articulationPoints(configuration, false),
                Optional.of(new MutateSideEffect<>(mutateStep)), // and this
                new MutateResultRenderer<>(configuration, resultBuilder), // and this
                false
            )
        );
    }
}
