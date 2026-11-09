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
import org.neo4j.gds.applications.algorithms.execution.ConfigurationProductsFactory;
import org.neo4j.gds.applications.algorithms.execution.machinery.Synchroniser;
import org.neo4j.gds.applications.algorithms.machinery.MutateRelationshipService;
import org.neo4j.gds.applications.algorithms.machinery.MutateResultRenderer;
import org.neo4j.gds.applications.algorithms.machinery.MutateSideEffect;
import org.neo4j.gds.applications.algorithms.machinery.ResultBuilder;
import org.neo4j.gds.applications.algorithms.metadata.RelationshipsWritten;
import org.neo4j.gds.applications.algorithms.pathfinding.InstrumentedPathFindingAlgorithms;
import org.neo4j.gds.applications.algorithms.pathfinding.PathFindingConfigurationConversions;
import org.neo4j.gds.collections.ha.HugeLongArray;
import org.neo4j.gds.pathfinding.SearchMutateStep;
import org.neo4j.gds.pathfinding.SteinerTreeMutateStep;
import org.neo4j.gds.paths.traverse.BfsMutateConfig;
import org.neo4j.gds.steiner.SteinerTreeMutateConfig;
import org.neo4j.gds.steiner.SteinerTreeResult;

import java.util.Optional;

public final class PathFindingMutateMode {
    private final MutateRelationshipService mutateRelationshipService;
    private final PathFindingConfigurationConversions configurationConversions;
    private final Synchroniser synchroniser;
    private final InstrumentedPathFindingAlgorithms instrumentedPathFindingAlgorithms;

    private PathFindingMutateMode(
        MutateRelationshipService mutateRelationshipService,
        PathFindingConfigurationConversions configurationConversions,
        Synchroniser synchroniser,
        InstrumentedPathFindingAlgorithms instrumentedPathFindingAlgorithms
    ) {
        this.mutateRelationshipService = mutateRelationshipService;
        this.configurationConversions = configurationConversions;
        this.synchroniser = synchroniser;
        this.instrumentedPathFindingAlgorithms = instrumentedPathFindingAlgorithms;
    }

    public static PathFindingMutateMode create(
        MutateRelationshipService mutateRelationshipService,
        ConfigurationProductsFactory configurationProductsFactory,
        Synchroniser synchroniser,
        InstrumentedPathFindingAlgorithms instrumentedPathFindingAlgorithms
    ) {
        var configurationConversions = new PathFindingConfigurationConversions(configurationProductsFactory);

        return new PathFindingMutateMode(
            mutateRelationshipService,
            configurationConversions,
            synchroniser,
            instrumentedPathFindingAlgorithms
        );
    }

    public <RESULT> RESULT breadthFirstSearch(
        GraphName graphName,
        BfsMutateConfig configuration,
        ResultBuilder<BfsMutateConfig, HugeLongArray, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var mutateStep = new SearchMutateStep(
            mutateRelationshipService,
            configuration.mutateRelationshipType()
        );

        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.breadthFirstSearch(
                graphName,
                configurationConversions.breadthFirstSearch(configuration),
                Optional.of(new MutateSideEffect<>(mutateStep)),
                new MutateResultRenderer<>(configuration, resultBuilder)
            )
        );
    }

    public <RESULT> RESULT steinerTree(
        GraphName graphName,
        SteinerTreeMutateConfig configuration,
        ResultBuilder<SteinerTreeMutateConfig, SteinerTreeResult, RESULT, RelationshipsWritten> resultBuilder
    ) {
        var mutateStep = new SteinerTreeMutateStep(
            configuration.mutateRelationshipType(),
            configuration.mutateProperty(),
            configuration.sourceNode().node(),
            mutateRelationshipService
        );

        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.steinerTree(
                graphName,
                configurationConversions.steinerTree(configuration),
                Optional.of(new MutateSideEffect<>(mutateStep)),
                new MutateResultRenderer<>(configuration, resultBuilder)
            )
        );
    }
}
