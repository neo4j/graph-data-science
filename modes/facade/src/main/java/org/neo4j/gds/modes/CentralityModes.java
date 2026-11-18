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

import org.neo4j.gds.applications.algorithms.centrality.InstrumentedCentralityAlgorithms;
import org.neo4j.gds.applications.algorithms.execution.machinery.Synchroniser;
import org.neo4j.gds.applications.algorithms.machinery.MutateNodePropertyService;
import org.neo4j.gds.applications.algorithms.machinery.WriteNodePropertyService;
import org.neo4j.gds.modes.mutate.CentralityMutateMode;
import org.neo4j.gds.modes.shared.CentralityConfigurationConversions;
import org.neo4j.gds.modes.shared.ConfigurationProductsFactory;
import org.neo4j.gds.modes.stats.CentralityStatsMode;
import org.neo4j.gds.modes.stream.CentralityStreamMode;
import org.neo4j.gds.modes.write.CentralityWriteMode;

public final class CentralityModes {
    private final CentralityMutateMode mutateMode;
    private final CentralityStatsMode statsMode;
    private final CentralityStreamMode streamMode;
    private final CentralityWriteMode writeMode;

    private CentralityModes(
        CentralityMutateMode mutateMode,
        CentralityStatsMode statsMode,
        CentralityStreamMode streamMode,
        CentralityWriteMode writeMode
    ) {
        this.mutateMode = mutateMode;
        this.statsMode = statsMode;
        this.streamMode = streamMode;
        this.writeMode = writeMode;
    }

    static CentralityModes create(
        MutateNodePropertyService mutateNodePropertyService,
        WriteNodePropertyService writeNodePropertyService,
        ConfigurationProductsFactory configurationProductsFactory,
        InstrumentedCentralityAlgorithms instrumentedAlgorithms,
        Synchroniser synchroniser
    ) {
        var configurationConversions = new CentralityConfigurationConversions(configurationProductsFactory);

        var mutateMode = new CentralityMutateMode(
            mutateNodePropertyService,
            configurationConversions,
            synchroniser,
            instrumentedAlgorithms
        );

        var statsMode = new CentralityStatsMode(configurationConversions, synchroniser, instrumentedAlgorithms);

        var streamMode = new CentralityStreamMode(configurationConversions, synchroniser, instrumentedAlgorithms);

        var writeMode = new CentralityWriteMode(
            writeNodePropertyService,
            configurationConversions,
            synchroniser,
            instrumentedAlgorithms
        );

        return new CentralityModes(mutateMode, statsMode, streamMode, writeMode);
    }

    public CentralityMutateMode mutate() {
        return mutateMode;
    }

    public CentralityStatsMode stats() {
        return statsMode;
    }

    public CentralityStreamMode stream() {
        return streamMode;
    }

    public CentralityWriteMode write() {
        return writeMode;
    }
}
