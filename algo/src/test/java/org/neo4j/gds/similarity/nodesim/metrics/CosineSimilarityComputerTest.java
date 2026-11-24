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

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;

class CosineSimilarityComputerTest {

    @Test
    void shouldComputeUnweightedCosineSimilarity() {
        var array1 = new long[]{0, 1, 2, 4, 6};
        var array2 = new long[]{0, 1, 2, 3, 5, 6, 7};
        var similarityComputer = new CosineSimilarityComputer(0);

        var cosineSimilarity = similarityComputer.computeSimilarity(array1, array2);

        assertThat(cosineSimilarity).isCloseTo(0.6761234037828131, Offset.offset(1e-5));
    }

    @Test
    void shouldComputeUnweightedCosineSimilarityRespectingCutoff() {
        var array1 = new long[]{0, 1, 2, 4, 6};
        var array2 = new long[]{0, 1, 2, 3, 5, 6, 7};
        var similarityComputer = new CosineSimilarityComputer(0.7);

        var cosineSimilarity = similarityComputer.computeSimilarity(array1, array2);

        assertThat(cosineSimilarity).isNaN();
    }

    @Test
    void shouldComputeCosineOnArraysWithNoMissingElements() {
        var similarityComputer = new CosineSimilarityComputer(0);
        var array1 = new long[]{0, 1, 2};
        var weight1 = new double[]{0.5, 0.2, 0.6};
        var array2 = new long[]{0, 1, 2};
        var weight2 = new double[]{1.3, 0.9, 0.2};

        assertThat(similarityComputer.computeWeightedSimilarity(array1, array2, weight1, weight2)).isCloseTo(
            0.73935,
            Offset.offset(1e-5)
        );
    }

    @Test
    void shouldComputeCosineOnArraysWithNoMissingElementsRespectingCutoff() {
        var similarityComputer = new CosineSimilarityComputer(1);
        var array1 = new long[]{0, 1, 2};
        var weight1 = new double[]{0.5, 0.2, 0.6};
        var array2 = new long[]{0, 1, 2};
        var weight2 = new double[]{1.3, 0.9, 0.2};

        assertThat(similarityComputer.computeWeightedSimilarity(array1, array2, weight1, weight2)).isNaN();
    }

    @Test
    void shouldComputeCosineOnArraysWithMissingElements() {
        var similarityComputer = new CosineSimilarityComputer(0);
        var array1 = new long[]{0, 1, 2, 4, 6};
        var weight1 = new double[]{0.5, 0.2, 0.6, 0.8, 1};
        var array2 = new long[]{0, 1, 2, 3, 5, 6, 7};
        var weight2 = new double[]{1.3, 0.9, 0.2, 4.2, 1, 2, 3};

        assertThat(similarityComputer.computeWeightedSimilarity(array1, array2, weight1, weight2)).isCloseTo(
            0.33344,
            Offset.offset(1e-5)
        );
    }

    @Test
    void shouldComputeCorrectSimilarityWhenInputVectorsHaveSameSizes() {
        var vector1 = new long[]{1, 5, 4, 6, 3};
        var vector2 = new long[]{1, 3, 4, 5, 6};
        var weights1 = new double[]{
            0.5801196133134187,
            0.5801196133134187,
            0.5551196133134186,
            0.8213475204444817,
            0.5051196133134187
        };
        var weights2 = new double[]{
            0.5801196133134187,
            0.5051196133134187,
            0.5551196133134186,
            0.5801196133134187,
            0.0
        };

        var computer = new CosineSimilarityComputer(1.0E-42);

        var similarity = computer.computeWeightedSimilarity(
            vector1,
            vector2,
            weights1,
            weights2
        );

        assertThat(similarity).isCloseTo(0.4378842976395471, Offset.offset(1e-15));
    }


    @Test
    void shouldComputeCorrectSimilarityWhenInputVectorsHaveDifferentSizes() {
        var vector1 = new long[]{1, 5, 4, 6, 3};
        var vector2 = new long[]{1, 3, 4, 5};
        var weights1 = new double[]{
            0.5801196133134187,
            0.5801196133134187,
            0.5551196133134186,
            0.8213475204444817,
            0.5051196133134187
        };
        var weights2 = new double[]{0.5801196133134187, 0.5051196133134187, 0.5551196133134186, 0.5801196133134187};

        var computer = new CosineSimilarityComputer(1.0E-42);

        var similarity = computer.computeWeightedSimilarity(
            vector1,
            vector2,
            weights1,
            weights2
        );

        assertThat(similarity).isCloseTo(0.4378842976395471, Offset.offset(1e-15));
    }

    @Test
    void shouldComputePairDifferences(){
        var vector1 = new long[]{1, 3, 4};
        var vector2 = new long[]{1, 5};
        var computer = new CosineSimilarityComputer(1.0E-42);
        var buffer = new double[2];
        var pairSimilarity = computer.computePairSimilarity(vector1,vector2, buffer);
        assertThat(pairSimilarity[0]).isEqualTo(pairSimilarity[1]);
        assertThat(pairSimilarity[0]).isCloseTo(0.40824829046386296, Offset.offset(1e-6));
        var pairSimilarity1 = computer.computePairSimilarity(vector1,vector1, buffer);
        assertThat(pairSimilarity1[0]).isEqualTo(pairSimilarity1[1]);
        assertThat(pairSimilarity1[0]).isCloseTo(1.0, Offset.offset(1e-6));
        assertThat(pairSimilarity).isEqualTo(pairSimilarity1);
    }

    @Test
    void shouldComputeWeightedPairSimilarityAndReusePairBuffer() {
        var vector1 = new long[]{0, 1, 2, 4, 6};
        var weights1 = new double[]{0.5, 0.2, 0.6, 0.8, 1.0};
        var vector2 = new long[]{0, 1, 2, 3, 5, 6, 7};
        var weights2 = new double[]{1.3, 0.9, 0.2, 4.2, 1.0, 2.0, 3.0};
        var computer = new CosineSimilarityComputer(0.3);
        var buffer = new double[2];
        var pairSimilarity = computer.computeWeightedPairSimilarity(vector1, vector2, weights1, weights2, buffer);

        assertThat(pairSimilarity[0]).isCloseTo(0.33344, Offset.offset(1e-5));
        assertThat(pairSimilarity[1]).isEqualTo(pairSimilarity[0]);

        var unweightedPairSimilarity = computer.computePairSimilarity(vector1, vector2,buffer);
        assertThat(unweightedPairSimilarity[1]).isEqualTo(unweightedPairSimilarity[0]);
    }

}
