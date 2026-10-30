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
package org.neo4j.gds.pricesteiner;

import com.carrotsearch.hppc.BitSet;
import org.junit.jupiter.api.Test;
import org.neo4j.gds.collections.ha.HugeDoubleArray;
import org.neo4j.gds.collections.ha.HugeLongArray;
import org.neo4j.gds.progress.tracking.ProgressTracker;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class TreeProducerTest {

    @Test
    void shouldCreateACorrectTree() {


        var treeEdges = HugeLongArray.of(0, 1, 2, 3, 4);
        var numberOfTreeEdges = 5;

        BitSet bitSet = new BitSet(6);
        bitSet.set(0);
        bitSet.set(1);
        bitSet.set(2);
        bitSet.set(3);

        var edgeParts = HugeLongArray.of(0, 1, 0, 2, 5, 5, 1, 2, 2, 3);
        var edgeCosts = HugeDoubleArray.of(1.0, 2.0, 3.0, 4.0, 5.0);


        var growthResult = new GrowthResult(treeEdges, numberOfTreeEdges, edgeParts, edgeCosts, bitSet);

        var treeStructure = TreeProducer.createTree(growthResult, 6, ProgressTracker.NULL_TRACKER);

        var degrees = treeStructure.degrees();
        var tree = treeStructure.treeAdjacency();

        assertThat(treeStructure.nodeCount()).isEqualTo(6);
        assertThat(degrees.toArray()).containsExactly(2, 2, 3, 1, 0, 0);

        assertThat(neighbors(tree, 0)).containsExactlyInAnyOrderEntriesOf(Map.of(1L, 1.0, 2L, 2.0));
        assertThat(neighbors(tree, 1)).containsExactlyInAnyOrderEntriesOf(Map.of(0L, 1.0, 2L, 4.0));
        assertThat(neighbors(tree, 2)).containsExactlyInAnyOrderEntriesOf(Map.of(0L, 2.0, 1L, 4.0, 3L, 5.0));
        assertThat(neighbors(tree, 3)).containsExactlyInAnyOrderEntriesOf(Map.of(2L, 5.0));
        assertThat(neighbors(tree, 4)).isEmpty();
        assertThat(neighbors(tree, 5)).isEmpty();
    }

    private static Map<Long, Double> neighbors(TreeAdjacency tree, long nodeId) {
        var neighbors = new HashMap<Long, Double>();
        tree.forEachNeighbor(nodeId, (source, target, weight) -> {
            neighbors.put(target, weight);
            return true;
        });
        return neighbors;
    }

}
