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
package org.neo4j.gds.applications.algorithms.centrality;

import org.neo4j.gds.applications.algorithms.execution.ConfigurationProducts;
import org.neo4j.gds.applications.algorithms.execution.ConfigurationProductsFactory;
import org.neo4j.gds.articulationPoints.ArticulationPointsParameters;
import org.neo4j.gds.articulationpoints.ArticulationPointsBaseConfig;
import org.neo4j.gds.articulationpoints.ArticulationPointsToParameters;

public class CentralityConfigurationConversions {
    private final ConfigurationProductsFactory configurationProductsFactory;

    public CentralityConfigurationConversions(ConfigurationProductsFactory configurationProductsFactory) {
        this.configurationProductsFactory = configurationProductsFactory;
    }

    public ConfigurationProducts<ArticulationPointsParameters, Void> articulationPoints(
        ArticulationPointsBaseConfig configuration,
        boolean shouldComputeComponents
    ) {
        return configurationProductsFactory.create(
            configuration,
            __ -> ArticulationPointsToParameters.toParameters(configuration, shouldComputeComponents),
            null
        );
    }
}
