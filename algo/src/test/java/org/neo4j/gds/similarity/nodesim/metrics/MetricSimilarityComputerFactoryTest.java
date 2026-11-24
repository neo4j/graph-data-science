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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.gds.similarity.nodesim.NodeSimilaritySpec;
import org.neo4j.gds.similarity.nodesim.TverskyIndexSpec;

import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;

class MetricSimilarityComputerFactoryTest {

    static Stream<Arguments> metrics() {
        return Stream.of(
            arguments( NodeSimilaritySpec.COSINE,  CosineSimilarityComputer.class),
            arguments(NodeSimilaritySpec.JACCARD, JaccardSimilarityComputer.class),
            arguments(NodeSimilaritySpec.OVERLAP, OverlapSimilarityComputer.class),
            arguments(new TverskyIndexSpec(0.5, 2), TverskySimilarityComputer.class)
        );
    }

    @ParameterizedTest
    @MethodSource("metrics")
    void shouldCreateCorrectly(NodeSimilaritySpec metric,Class<?> expected) {


        var computer = MetricSimilarityComputerFactory.create(
            metric,
            5
        );

        assertThat(computer).isInstanceOf(expected);
    }

    @Test
    void shouldPassTverskyParametersToComputer() {
        var computer = MetricSimilarityComputerFactory.create(new TverskyIndexSpec(0.25, 2), 0);

        assertThat(computer.computeSimilarity(new long[]{1, 2, 3, 4, 5}, new long[]{1, 2, 3, 6}))
            .isEqualTo(6.0 / 11.0);
        var pairBuffer = new double[2];
        computer.computePairSimilarity(new long[]{1, 2, 3, 4, 5}, new long[]{1, 2, 3, 6}, pairBuffer);
        assertThat(pairBuffer).containsExactly(6.0 / 11.0, 12.0 / 29.0);
    }

}
