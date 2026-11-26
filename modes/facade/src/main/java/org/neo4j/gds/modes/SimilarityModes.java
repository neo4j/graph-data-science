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

import org.neo4j.gds.applications.algorithms.execution.machinery.Synchroniser;
import org.neo4j.gds.applications.algorithms.machinery.MutateRelationshipService;
import org.neo4j.gds.applications.algorithms.machinery.WriteRelationshipService;
import org.neo4j.gds.applications.algorithms.similarity.InstrumentedSimilarityAlgorithms;
import org.neo4j.gds.modes.mutate.SimilarityMutateMode;
import org.neo4j.gds.modes.shared.ConfigurationProductsFactory;
import org.neo4j.gds.modes.shared.SimilarityConfigurationConversions;
import org.neo4j.gds.modes.stats.SimilarityStatsMode;
import org.neo4j.gds.modes.stream.SimilarityStreamMode;
import org.neo4j.gds.modes.write.SimilarityWriteMode;
import org.neo4j.gds.termination.TerminationFlag;

public final class SimilarityModes {
    private final SimilarityMutateMode mutateMode;
    private final SimilarityStatsMode statsMode;
    private final SimilarityStreamMode streamMode;
    private final SimilarityWriteMode writeMode;

    private SimilarityModes(
        SimilarityMutateMode mutateMode,
        SimilarityStatsMode statsMode,
        SimilarityStreamMode streamMode, SimilarityWriteMode writeMode
    ) {
        this.mutateMode = mutateMode;
        this.statsMode = statsMode;
        this.streamMode = streamMode;
        this.writeMode = writeMode;
    }

    static SimilarityModes create(
        MutateRelationshipService mutateRelationshipService,
        WriteRelationshipService writeRelationshipService,
        ConfigurationProductsFactory configurationProductsFactory,
        Synchroniser synchroniser,
        InstrumentedSimilarityAlgorithms instrumentedAlgorithms,
        TerminationFlag terminationFlag
    ) {
        var configurationConversions = new SimilarityConfigurationConversions(configurationProductsFactory);

        var mutateMode = new SimilarityMutateMode(
            mutateRelationshipService,
            terminationFlag,
            synchroniser,
            instrumentedAlgorithms,
            configurationConversions
        );

        var statsMode = new SimilarityStatsMode(
            configurationConversions,
            synchroniser,
            instrumentedAlgorithms
        );

        var streamMode = new SimilarityStreamMode(
            configurationConversions,
            synchroniser,
            instrumentedAlgorithms
        );

        var writeMode = new SimilarityWriteMode(
            writeRelationshipService,
            configurationConversions,
            synchroniser,
            instrumentedAlgorithms,
            terminationFlag
        );

        return new SimilarityModes(mutateMode, statsMode, streamMode, writeMode);
    }

    public SimilarityMutateMode mutate() {
        return mutateMode;
    }

    public SimilarityStatsMode stats() {
        return statsMode;
    }

    public SimilarityStreamMode stream() {
        return streamMode;
    }

    public SimilarityWriteMode write() {
        return writeMode;
    }
}
