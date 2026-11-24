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

import org.assertj.core.data.Offset;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class TverskySimilarityComputerTest {

    @Test
    void shouldComputeDirectionalSimilarityWithUnequalCoefficients() {
        //interection = 3
        var vector1 = new long[]{1, 2, 3, 4, 5};  //diff = 2
        var vector2 = new long[]{1, 2, 3, 6};  //diff = 1
        var computer = new TverskySimilarityComputer(0, 0.5, 2);
        var similarity1To2 = 0.5; // 3/(3 + 2*0.5 + 1*2) = 3/(6) = 0.5
        var similarity2To1 = 0.4; //3/(3 +  2*2 + 1*0.5) = 3/7.5 =0.4

        assertThat(computer.computeSimilarity(vector1, vector2)).isCloseTo(similarity1To2, Offset.offset(1e-12));
        assertThat(computer.computeSimilarity(vector2, vector1)).isCloseTo(similarity2To1, Offset.offset(1e-12));

        var pairBuffer = new double[2];
        assertThat(computer.computePairSimilarity(vector1, vector2, pairBuffer)).isSameAs(pairBuffer);
        assertThat(pairBuffer).containsExactly(similarity1To2, similarity2To1);
        assertThat(computer.computePairSimilarity(vector2, vector1, pairBuffer)).isSameAs(pairBuffer);
        assertThat(pairBuffer).containsExactly(similarity2To1, similarity1To2);
    }

    @Test
    void shouldReturnJaccard() {
        var vector1 = new long[]{1, 2, 3, 4};
        var vector2 = new long[]{1, 2, 5};

        assertThat(new TverskySimilarityComputer(0, 1, 1).computeSimilarity(vector1, vector2))
            .isCloseTo(new JaccardSimilarityComputer(0).computeSimilarity(vector1, vector2), Offset.offset(1e-12));
    }

    @Test
    void shouldComputeWeightedSimilarityInBothDirections() {
        var vector1 = new long[]{1, 2, 4, 7};
        var weights1 = new double[]{3, 5, 4, 2};
        var vector2 = new long[]{1, 3, 4, 7};
        var weights2 = new double[]{1, 2, 2, 1};
        var computer = new TverskySimilarityComputer(0, 0.25, 2);
        var similarity1To2 = 8.0 / 21.0;
        var similarity2To1 = 8.0 / 49.0;

        assertThat(computer.computeWeightedSimilarity(vector1, vector2, weights1, weights2))
            .isCloseTo(similarity1To2, Offset.offset(1e-12));
        assertThat(computer.computeWeightedSimilarity(vector2, vector1, weights2, weights1))
            .isCloseTo(similarity2To1, Offset.offset(1e-12));

        var pairBuffer = new double[2];
        assertThat(computer.computeWeightedPairSimilarity(vector1, vector2, weights1, weights2, pairBuffer))
            .isSameAs(pairBuffer);
        assertThat(pairBuffer).containsExactly(similarity1To2, similarity2To1);
        assertThat(computer.computeWeightedPairSimilarity(vector2, vector1, weights2, weights1, pairBuffer))
            .isSameAs(pairBuffer);
        assertThat(pairBuffer).containsExactly(similarity2To1, similarity1To2);
    }

    @Test
    void shouldApplyCutoffToEachDirectionIndependently() {
        var vector1 = new long[]{1, 2, 3, 4, 5};
        var vector2 = new long[]{1, 2, 3, 6};
        var computer = new TverskySimilarityComputer(0.45, 0.5, 2);
        var pairBuffer = new double[2];

        computer.computePairSimilarity(vector1, vector2, pairBuffer);
        assertThat(pairBuffer[0]).isEqualTo(0.5);
        assertThat(pairBuffer[1]).isNaN();

        computer.computePairSimilarity(vector2, vector1, pairBuffer);
        assertThat(pairBuffer[0]).isNaN();
        assertThat(pairBuffer[1]).isEqualTo(0.5);
    }

    @Test
    void shouldApplyWeightedCutoffToEachDirectionIndependently() {
        var vector1 = new long[]{1, 2, 4, 7};
        var weights1 = new double[]{3, 5, 4, 2};
        var vector2 = new long[]{1, 3, 4, 7};
        var weights2 = new double[]{1, 2, 2, 1};
        var computer = new TverskySimilarityComputer(0.3, 0.25, 2);
        var pairBuffer = new double[2];

        computer.computeWeightedPairSimilarity(vector1, vector2, weights1, weights2, pairBuffer);
        assertThat(pairBuffer[0]).isCloseTo(8.0 / 21.0, Offset.offset(1e-12));
        assertThat(pairBuffer[1]).isNaN();
    }

}

