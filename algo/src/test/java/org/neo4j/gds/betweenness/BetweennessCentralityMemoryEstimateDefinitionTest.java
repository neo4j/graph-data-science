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
package org.neo4j.gds.betweenness;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.neo4j.gds.core.concurrency.Concurrency;

import static org.neo4j.gds.assertions.MemoryEstimationAssert.assertThat;

class BetweennessCentralityMemoryEstimateDefinitionTest {

    @ParameterizedTest(name = "Concurrency: {0}")
    @CsvSource({
        "1, 6_000_368",
        "4, 21_601_184",
        "42, 219_211_520"
    })
    void testMemoryEstimation(int concurrency, long expectedBytes) {
        var memoryEstimation = new BetweennessCentralityMemoryEstimateDefinition(false).memoryEstimation();
        assertThat(memoryEstimation)
            .memoryRange(100_000L, new Concurrency(concurrency))
            .hasSameMinAndMaxEqualTo(expectedBytes);
    }

    @ParameterizedTest(name = "Concurrency: {0}")
    @CsvSource({
        "1, 8_013_040",
        "4, 29_651_872",
        "42, 303_743_744"
    })
    void testMemoryEstimationWithRelationshipWeight(int concurrency, long expectedBytes) {
        var memoryEstimation = new BetweennessCentralityMemoryEstimateDefinition(true).memoryEstimation();
        assertThat(memoryEstimation)
            .memoryRange(100_000L, new Concurrency(concurrency))
            .hasSameMinAndMaxEqualTo(expectedBytes);
    }
}
