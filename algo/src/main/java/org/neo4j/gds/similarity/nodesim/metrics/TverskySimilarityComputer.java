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

import org.apache.commons.lang3.NotImplementedException;
import org.neo4j.gds.core.utils.Intersections;

public class TverskySimilarityComputer implements MetricSimilarityComputer {
    private final double similarityCutoff;
    private final double alpha;
    private final double beta;

    public TverskySimilarityComputer(
        double similarityCutoff,
        double alpha,
        double beta
    ) {
        this.similarityCutoff = similarityCutoff;
        this.alpha = alpha;
        this.beta = beta;
    }

    @Override
    public double computeSimilarity(long[] vector1, long[] vector2) {
        long intersection = Intersections.intersection3(vector1, vector2);
        return applyCutoff(similarity(
            intersection,
            vector1.length - intersection,
            vector2.length - intersection
        ));
    }

    @Override
    public double[] computePairSimilarity(long[] vector1, long[] vector2, double[] buffer) {
        long intersection = Intersections.intersection3(vector1, vector2);
        long difference1 = vector1.length - intersection;
        long difference2 = vector2.length - intersection;
        buffer[0] = applyCutoff(similarity(intersection, difference1, difference2));
        buffer[1] = applyCutoff(similarity(intersection, difference2, difference1));
        return buffer;
    }

    @Override
    public double[] computeWeightedPairSimilarity(long[] vector1, long[] vector2, double[] weights1, double[] weights2, double[] buffer) {
        throw new NotImplementedException("Tversky index does not support weighted relationship properties");
    }

    @Override
    public double computeWeightedSimilarity(long[] vector1, long[] vector2, double[] weights1, double[] weights2) {
        throw new NotImplementedException("Tversky index does not support weighted relationship properties");
    }

    private double similarity(long intersection, long difference1, long difference2) {
        // Only defined for alpha, beta >= 0
        double denominator = intersection + alpha * difference1 + beta * difference2;
        return intersection == 0 ? 0 : intersection / denominator;
    }

    private double applyCutoff(double similarity) {
        return similarity >= similarityCutoff ? similarity : Double.NaN;
    }
}
