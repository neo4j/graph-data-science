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
package org.neo4j.gds.paths.traverse.bfs;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.neo4j.gds.assertions.MemoryEstimationAssert;
import org.neo4j.gds.core.GraphDimensions;
import org.neo4j.gds.core.RelationshipCount;
import org.neo4j.gds.core.concurrency.Concurrency;

class BFSMemoryEstimateDefinitionTest {

    @ParameterizedTest
    @CsvSource(
        {
            "10_000,100_000,1,402_980,402_980",
            "10_000,100_000,2,402_980,482_964",
            "100_000,1_000_000,1,4_026_882,4_026_882",
            "100_000,1_000_000,2,4_026_882,4_826_866"
        }
    )
    void testMemoryEstimation(
        long nodeCount,
        long relationshipCount,
        int concurrency,
        long expectedMin,
        long expectedMax
    ) {
        var dimensions = GraphDimensions.builder()
            .nodeCount(nodeCount)
            .relationshipCount(RelationshipCount.fromUpperBound(relationshipCount))
            .build();

        var memoryEstimation = new BfsMemoryEstimateDefinition();

        MemoryEstimationAssert.assertThat(memoryEstimation.memoryEstimation())
            .memoryRange(dimensions, new Concurrency(concurrency))
            .hasRange(expectedMin,expectedMax);
    }
}
