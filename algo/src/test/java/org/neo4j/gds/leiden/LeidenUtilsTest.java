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
package org.neo4j.gds.leiden;

import org.junit.jupiter.api.Test;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.api.properties.nodes.LongNodePropertyValues;
import org.neo4j.gds.api.properties.nodes.NodePropertyValues;
import org.neo4j.gds.gdl.GdlFactory;

import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.AssertionsForClassTypes.assertThatThrownBy;

class LeidenUtilsTest {

    @Test
    void shouldThrowForNegativeSeed() {
        var nodeCount = 1;
        NodePropertyValues seedValues = new LongNodePropertyValues() {
            @Override
            public long nodeCount() {
                return nodeCount;
            }
            @Override
            public long longValue(long nodeId) {
                return -1;
            }
        };

        assertThatThrownBy(() -> {
            LeidenUtils.createStartingCommunities(nodeCount, seedValues);
        }).hasMessageContaining("non-negative");
    }

    @Test
    void shouldWorkIfSeedPropertyIsFiltered() {
        // Context:
        //      The initial seeding of Leiden assumes that if a seed property is provided,
        //      then at least one node has the value set.
        //
        // Edge case:
        //      If the seed property exist on a subset of the nodes, and we filter the
        //      graph such that none of the filtered nodes has the property, then we
        //      shouldn't crash.
        var graphStore = GdlFactory.of("(a0: NodeA {seed: 1}), (a1: NodeB)").build();
        var filteredGraph = graphStore.getGraph(NodeLabel.of("NodeB"));
        var nodeCount = filteredGraph.nodeCount();
        var seedValues = filteredGraph.nodeProperties("seed");

        assertThatNoException().isThrownBy(() -> {
            LeidenUtils.createStartingCommunities(nodeCount, seedValues);
        });
    }
}
