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
import org.neo4j.gds.applications.algorithms.execution.machinery.Synchroniser;
import org.neo4j.gds.applications.algorithms.machinery.MutateRelationshipService;
import org.neo4j.gds.applications.algorithms.machinery.MutateResultRenderer;
import org.neo4j.gds.applications.algorithms.machinery.MutateSideEffect;
import org.neo4j.gds.applications.algorithms.machinery.ResultBuilder;
import org.neo4j.gds.applications.algorithms.metadata.RelationshipsWritten;
import org.neo4j.gds.applications.algorithms.miscellaneous.InstrumentedMiscellaneousAlgorithms;
import org.neo4j.gds.applications.algorithms.miscellaneous.ToUndirectedMutateStep;
import org.neo4j.gds.core.loading.SingleTypeRelationships;
import org.neo4j.gds.modes.shared.ConfigurationProductsFactory;
import org.neo4j.gds.modes.shared.MiscellaneousConfigurationConversions;
import org.neo4j.gds.undirected.ToUndirectedConfig;

import java.util.Optional;

public final class MiscellaneousMutateMode {
    private final MutateRelationshipService mutateRelationshipService;
    private final MiscellaneousConfigurationConversions configurationConversions;
    private final InstrumentedMiscellaneousAlgorithms instrumentedAlgorithms;
    private final Synchroniser synchroniser;

    private MiscellaneousMutateMode(
        MutateRelationshipService mutateRelationshipService,
        MiscellaneousConfigurationConversions configurationConversions,
        InstrumentedMiscellaneousAlgorithms instrumentedAlgorithms,
        Synchroniser synchroniser
    ) {
        this.mutateRelationshipService = mutateRelationshipService;
        this.configurationConversions = configurationConversions;
        this.instrumentedAlgorithms = instrumentedAlgorithms;
        this.synchroniser = synchroniser;
    }

    public static MiscellaneousMutateMode create(
        MutateRelationshipService mutateRelationshipService,
        ConfigurationProductsFactory configurationProductsFactory,
        InstrumentedMiscellaneousAlgorithms instrumentedAlgorithms,
        Synchroniser synchroniser
    ) {
        var configurationConversions = new MiscellaneousConfigurationConversions(configurationProductsFactory);

        return new MiscellaneousMutateMode(
            mutateRelationshipService,
            configurationConversions,
            instrumentedAlgorithms,
            synchroniser
        );
    }

    public <RESULT> RESULT toUndirected(
        GraphName graphName,
        ToUndirectedConfig configuration,
        ResultBuilder<ToUndirectedConfig, SingleTypeRelationships, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var mutateStep = new ToUndirectedMutateStep(mutateRelationshipService);

        var configurationProducts = configurationConversions.toUndirected(configuration);

        return synchroniser.synchronise(() -> instrumentedAlgorithms.toUndirected(
            graphName,
            configurationProducts,
            Optional.of(new MutateSideEffect<>(mutateStep)),
            new MutateResultRenderer<>(configuration, resultBuilder)
        ));
    }
}
