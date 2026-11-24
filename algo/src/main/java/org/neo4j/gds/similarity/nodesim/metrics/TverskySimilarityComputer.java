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
        computeWeightedSimilarity(vector1, vector2, weights1, weights2, buffer);
        return buffer;
    }

    @Override
    public double computeWeightedSimilarity(long[] vector1, long[] vector2, double[] weights1, double[] weights2) {
        return computeWeightedSimilarity(vector1, vector2, weights1, weights2, null);
    }

    private double computeWeightedSimilarity(
        long[] vector1,
        long[] vector2,
        double[] weights1,
        double[] weights2,
        double[] buffer
    ) {
        assert vector1.length == weights1.length;
        assert vector2.length == weights2.length;

        int offset1 = 0;
        int offset2 = 0;
        int length1 = weights1.length;
        int length2 = weights2.length;
        double intersection = 0;
        double difference1 = 0;
        double difference2 = 0;
        while (offset1 < length1 && offset2 < length2) {
            long target1 = vector1[offset1];
            long target2 = vector2[offset2];
            if (target1 == target2) {
                double w1 = weights1[offset1];
                double w2 = weights2[offset2];
                intersection += Math.min(w1, w2);
                difference1 += Math.max(w1 - w2, 0);
                difference2 += Math.max(w2 - w1, 0);
                offset1++;
                offset2++;
            } else if (target1 < target2) {
                difference1 += weights1[offset1];
                offset1++;
            } else {
                difference2 += weights2[offset2];
                offset2++;
            }
        }
        for (; offset1 < length1; offset1++) {
            difference1 += weights1[offset1];
        }
        for (; offset2 < length2; offset2++) {
            difference2 += weights2[offset2];
        }
        double similarity = applyCutoff(similarity(intersection, difference1, difference2));
        if (buffer == null) {
            return similarity;
        }

        buffer[0] = similarity;
        buffer[1] = applyCutoff(similarity(intersection, difference2, difference1));
        return similarity;
    }

    private double similarity(double intersection, double difference1, double difference2) {
        double denominator = intersection + alpha * difference1 + beta * difference2;
        return denominator == 0 ? 0 : intersection / denominator;
    }

    private double applyCutoff(double similarity) {
        return similarity >= similarityCutoff ? similarity : Double.NaN;
    }
}
