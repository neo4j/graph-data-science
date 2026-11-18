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

import org.neo4j.gds.api.GraphName;
import org.neo4j.gds.applications.algorithms.community.InstrumentedCommunityAlgorithms;
import org.neo4j.gds.applications.algorithms.community.K1ColoringWriteStep;
import org.neo4j.gds.applications.algorithms.execution.machinery.Synchroniser;
import org.neo4j.gds.applications.algorithms.machinery.ResultBuilder;
import org.neo4j.gds.applications.algorithms.machinery.WriteNodePropertyService;
import org.neo4j.gds.applications.algorithms.machinery.WriteResultRenderer;
import org.neo4j.gds.applications.algorithms.machinery.WriteSideEffect;
import org.neo4j.gds.k1coloring.K1ColoringResult;
import org.neo4j.gds.k1coloring.K1ColoringWriteConfig;
import org.neo4j.gds.modes.shared.CommunityConfigurationConversions;

import java.util.Optional;

public class CommunityWriteMode {
    private final WriteNodePropertyService writeNodePropertyService;
    private final CommunityConfigurationConversions configurationConversions;
    private final Synchroniser synchroniser;
    private final InstrumentedCommunityAlgorithms instrumentedAlgorithms;

    public CommunityWriteMode(
        WriteNodePropertyService writeNodePropertyService,
        CommunityConfigurationConversions configurationConversions,
        Synchroniser synchroniser,
        InstrumentedCommunityAlgorithms instrumentedAlgorithms
    ) {
        this.writeNodePropertyService = writeNodePropertyService;
        this.configurationConversions = configurationConversions;
        this.synchroniser = synchroniser;
        this.instrumentedAlgorithms = instrumentedAlgorithms;
    }
    
    public <RESULT> RESULT k1Coloring(
        GraphName graphName,
        K1ColoringWriteConfig configuration,
        ResultBuilder<K1ColoringWriteConfig, K1ColoringResult, RESULT, Void> resultBuilder
    ) {
        var writeStep = new K1ColoringWriteStep(writeNodePropertyService, configuration);

        return synchroniser.synchronise(() -> instrumentedAlgorithms.k1Coloring(
            graphName,
            configurationConversions.k1Coloring(configuration),
            Optional.of(new WriteSideEffect<>(configuration.jobId(), writeStep)),
            new WriteResultRenderer<>(configuration, resultBuilder)
        ));
    }
}
