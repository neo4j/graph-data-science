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
package org.neo4j.gds.algorithms.centrality;

import org.neo4j.gds.pagerank.PageRankResult;
import org.neo4j.gds.pagerank.RankConfig;
import org.neo4j.gds.result.CentralityDistribution;
import org.neo4j.gds.result.CentralityStatistics;
import org.neo4j.gds.scaling.ScalerType;

import java.util.HashMap;
import java.util.Map;

import static org.neo4j.gds.utils.StringFormatting.toUpperCaseWithLocale;

public final class PageRankDistributionComputer {
    private static final String HISTOGRAM_ERROR_KEY = "Error";

    private PageRankDistributionComputer() {}

    public static CentralityDistribution computeDistribution(
        PageRankResult result,
        RankConfig configuration,
        boolean shouldComputeCentralityDistribution
    ) {
        Map<String, Object> centralitySummary = new HashMap<>();
        long postProcessingMillis = 0;
        if (shouldComputeCentralityDistribution) {
            final var logScalerType = ScalerType.Log;
            var usingLogScaler = configuration.scaler().type() == logScalerType;
            if (usingLogScaler) {
                centralitySummary.put(
                    HISTOGRAM_ERROR_KEY,
                    "Unable to create histogram when using scaler of type " + toUpperCaseWithLocale(logScalerType.scalerName())
                );
            } else {
                // Compute result statistics
                var centralityStatistics = CentralityStatistics.centralityStatistics(
                    result.nodeCount(),
                    result.centralityScoreProvider(),
                    configuration.concurrency(),
                    true
                );

                centralitySummary = CentralityStatistics.centralitySummary(centralityStatistics.histogram(),centralityStatistics.success());
                postProcessingMillis = centralityStatistics.computeMilliseconds();
            }
        }
        return new CentralityDistribution(centralitySummary, postProcessingMillis);
    }

}
