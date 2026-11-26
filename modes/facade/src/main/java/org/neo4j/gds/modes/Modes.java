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
package org.neo4j.gds.modes;

import org.neo4j.gds.applications.ApplicationsFacade;
import org.neo4j.gds.applications.algorithms.execution.machinery.Synchroniser;
import org.neo4j.gds.applications.algorithms.machinery.MutateNodePropertyService;
import org.neo4j.gds.applications.algorithms.machinery.MutateRelationshipService;
import org.neo4j.gds.applications.algorithms.machinery.WriteNodePropertyService;
import org.neo4j.gds.applications.algorithms.machinery.WriteRelationshipService;
import org.neo4j.gds.modes.shared.ConfigurationProductsFactory;
import org.neo4j.gds.termination.TerminationFlag;

public class Modes {
    private final CentralityModes centralityModes;
    private final CommunityModes communityModes;
    private final MiscellaneousModes miscellaneousModes;
    private final PathFindingModes pathFindingModes;
    private final SimilarityModes similarityModes;

    public Modes(
        CentralityModes centralityModes,
        CommunityModes communityModes,
        MiscellaneousModes miscellaneousModes,
        PathFindingModes pathFindingModes,
        SimilarityModes similarityModes
    ) {
        this.centralityModes = centralityModes;
        this.communityModes = communityModes;
        this.miscellaneousModes = miscellaneousModes;
        this.pathFindingModes = pathFindingModes;
        this.similarityModes = similarityModes;
    }

    public static Modes create(
        MutateNodePropertyService mutateNodePropertyService,
        MutateRelationshipService mutateRelationshipService,
        WriteNodePropertyService writeNodePropertyService,
        WriteRelationshipService writeRelationshipService,
        ConfigurationProductsFactory configurationProductsFactory,
        Synchroniser synchroniser,
        ApplicationsFacade applicationsFacade,
        TerminationFlag terminationFlag
    ) {
        var centralityModes = CentralityModes.create(
            mutateNodePropertyService,
            writeNodePropertyService,
            configurationProductsFactory,
            applicationsFacade.centrality().raw(),
            synchroniser
        );

        var communityModes = CommunityModes.create(
            mutateNodePropertyService,
            writeNodePropertyService,
            configurationProductsFactory,
            applicationsFacade.community().raw(),
            synchroniser
        );

        var miscellaneousModes = MiscellaneousModes.create(
            mutateRelationshipService,
            configurationProductsFactory,
            applicationsFacade.miscellaneous().raw(),
            synchroniser
        );

        var pathFindingModes = PathFindingModes.create(
            mutateRelationshipService,
            writeRelationshipService,
            configurationProductsFactory,
            synchroniser,
            applicationsFacade.pathFinding().raw()
        );

        var similarityModes = SimilarityModes.create(mutateRelationshipService,
            writeRelationshipService,
            configurationProductsFactory,
            synchroniser,
            applicationsFacade.similarity().algorithms(),
            terminationFlag
        );

        return new Modes(centralityModes, communityModes, miscellaneousModes, pathFindingModes, similarityModes);
    }

    public CentralityModes centrality() {
        return centralityModes;
    }

    public CommunityModes community() {
        return communityModes;
    }

    public MiscellaneousModes miscellaneous() {
        return miscellaneousModes;
    }

    public PathFindingModes pathFinding() {
        return pathFindingModes;
    }

    public SimilarityModes similarity() {
        return similarityModes;
    }
}
