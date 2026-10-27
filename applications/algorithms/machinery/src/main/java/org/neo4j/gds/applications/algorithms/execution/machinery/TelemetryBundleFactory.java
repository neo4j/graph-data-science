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
package org.neo4j.gds.applications.algorithms.execution.machinery;

import org.neo4j.gds.config.AlgoBaseConfig;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.metrics.telemetry.ConfigAnalyzer;

/**
 * This will end up outside the application layer,
 * it is where we stack off the config api dependency in favour of an opaque lump.
 */
public class TelemetryBundleFactory {
    private final Log log;

    public TelemetryBundleFactory(Log log) {
        this.log = log;
    }

    public <CONFIGURATION extends AlgoBaseConfig> TelemetryBundle create(CONFIGURATION configuration) {
        var configuredParameters = ConfigAnalyzer.nonDefaultParameters(configuration, log);

        return new TelemetryBundle(configuredParameters);
    }
}
