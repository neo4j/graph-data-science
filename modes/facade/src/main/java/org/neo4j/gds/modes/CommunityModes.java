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

import org.neo4j.gds.applications.algorithms.community.InstrumentedCommunityAlgorithms;
import org.neo4j.gds.applications.algorithms.execution.machinery.Synchroniser;
import org.neo4j.gds.applications.algorithms.machinery.MutateNodePropertyService;
import org.neo4j.gds.applications.algorithms.machinery.WriteNodePropertyService;
import org.neo4j.gds.modes.mutate.CommunityMutateMode;
import org.neo4j.gds.modes.shared.CommunityConfigurationConversions;
import org.neo4j.gds.modes.shared.ConfigurationProductsFactory;
import org.neo4j.gds.modes.stats.CommunityStatsMode;
import org.neo4j.gds.modes.stream.CommunityStreamMode;
import org.neo4j.gds.modes.write.CommunityWriteMode;

public final class CommunityModes {
    private final CommunityMutateMode mutateMode;
    private final CommunityStatsMode statsMode;
    private final CommunityStreamMode streamMode;
    private final CommunityWriteMode writeMode;

    private CommunityModes(
        CommunityMutateMode mutateMode,
        CommunityStatsMode statsMode,
        CommunityStreamMode streamMode,
        CommunityWriteMode writeMode
    ) {
        this.mutateMode = mutateMode;
        this.statsMode = statsMode;
        this.streamMode = streamMode;
        this.writeMode = writeMode;
    }

    public static CommunityModes create(
        MutateNodePropertyService mutateNodePropertyService,
        WriteNodePropertyService writeNodePropertyService,
        ConfigurationProductsFactory configurationProductsFactory,
        InstrumentedCommunityAlgorithms instrumentedAlgorithms,
        Synchroniser synchroniser
    ) {
        var configurationConversions = new CommunityConfigurationConversions(configurationProductsFactory);

        var mutateMode = new CommunityMutateMode(
            mutateNodePropertyService,
            configurationConversions,
            synchroniser,
            instrumentedAlgorithms
        );

        var statsMode = new CommunityStatsMode(configurationConversions, synchroniser, instrumentedAlgorithms);

        var streamMode = new CommunityStreamMode(configurationConversions, synchroniser, instrumentedAlgorithms);

        var writeMode = new CommunityWriteMode(
            writeNodePropertyService,
            configurationConversions,
            synchroniser,
            instrumentedAlgorithms
        );

        return new CommunityModes(mutateMode, statsMode, streamMode, writeMode);
    }

    public CommunityMutateMode mutate() {
        return mutateMode;
    }

    public CommunityStatsMode stats() {
        return statsMode;
    }

    public CommunityStreamMode stream() {
        return streamMode;
    }

    public CommunityWriteMode write() {
        return writeMode;
    }
}
