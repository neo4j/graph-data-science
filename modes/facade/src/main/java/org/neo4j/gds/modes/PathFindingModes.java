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

import org.neo4j.gds.applications.algorithms.execution.ConfigurationProductsFactory;
import org.neo4j.gds.applications.algorithms.execution.machinery.Synchroniser;
import org.neo4j.gds.applications.algorithms.machinery.MutateRelationshipService;
import org.neo4j.gds.applications.algorithms.machinery.WriteRelationshipService;
import org.neo4j.gds.applications.algorithms.pathfinding.InstrumentedPathFindingAlgorithms;
import org.neo4j.gds.modes.mutate.PathFindingMutateMode;
import org.neo4j.gds.modes.stats.PathFindingStatsMode;
import org.neo4j.gds.modes.stream.PathFindingStreamMode;
import org.neo4j.gds.modes.write.PathFindingWriteMode;

public final class PathFindingModes {
    private final PathFindingMutateMode mutateMode;
    private final PathFindingStatsMode statsMode;
    private final PathFindingStreamMode streamMode;
    private final PathFindingWriteMode writeMode;

    private PathFindingModes(
        PathFindingMutateMode mutateMode,
        PathFindingStatsMode statsMode,
        PathFindingStreamMode streamMode,
        PathFindingWriteMode writeMode
    ) {
        this.mutateMode = mutateMode;
        this.statsMode = statsMode;
        this.streamMode = streamMode;
        this.writeMode = writeMode;
    }

    static PathFindingModes create(
        MutateRelationshipService mutateRelationshipService,
        WriteRelationshipService writeRelationshipService,
        ConfigurationProductsFactory configurationProductsFactory,
        Synchroniser synchroniser,
        InstrumentedPathFindingAlgorithms instrumentedPathFindingAlgorithms
    ) {
        var mutateMode = PathFindingMutateMode.create(
            mutateRelationshipService,
            configurationProductsFactory,
            synchroniser,
            instrumentedPathFindingAlgorithms
        );

        var statsMode = PathFindingStatsMode.create(
            configurationProductsFactory,
            synchroniser,
            instrumentedPathFindingAlgorithms
        );

        var streamMode = PathFindingStreamMode.create(
            configurationProductsFactory,
            synchroniser,
            instrumentedPathFindingAlgorithms
        );

        var writeMode = PathFindingWriteMode.create(
            writeRelationshipService,
            configurationProductsFactory,
            synchroniser,
            instrumentedPathFindingAlgorithms
        );

        return new PathFindingModes(mutateMode, statsMode, streamMode, writeMode);
    }

    public PathFindingMutateMode mutate() {
        return mutateMode;
    }

    public PathFindingStatsMode stats() {
        return statsMode;
    }

    public PathFindingStreamMode stream() {
        return streamMode;
    }

    public PathFindingWriteMode write() {
        return writeMode;
    }
}
