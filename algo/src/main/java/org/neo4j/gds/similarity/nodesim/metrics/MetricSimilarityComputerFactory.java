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
package org.neo4j.gds.similarity.nodesim.metrics;

import org.neo4j.gds.similarity.nodesim.NodeSimilarityMetric;
import org.neo4j.gds.similarity.nodesim.NodeSimilaritySpec;
import org.neo4j.gds.similarity.nodesim.TverskyIndexSpec;

public final class MetricSimilarityComputerFactory {

    private MetricSimilarityComputerFactory() {}

    public static MetricSimilarityComputer create(NodeSimilaritySpec spec, double cutoff) {

        if (spec.metric() == NodeSimilarityMetric.OVERLAP) {
            return new OverlapSimilarityComputer(cutoff);
        } else if (spec.metric() == NodeSimilarityMetric.JACCARD) {
            return new JaccardSimilarityComputer(cutoff);
        } else if (spec.metric() == NodeSimilarityMetric.COSINE) {
            return new CosineSimilarityComputer(cutoff);
        } else if (spec.metric() == NodeSimilarityMetric.TVERSKY_INDEX) {
            var tverskySpec = (TverskyIndexSpec) spec;
            return new TverskySimilarityComputer(cutoff, tverskySpec.alpha(), tverskySpec.beta());
        }

        throw new IllegalArgumentException("Incorrect metric specification");
    }
}
