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
package org.neo4j.gds.core.loading;

import org.junit.jupiter.api.Test;
import org.neo4j.gds.NodeLabel;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.gds.api.nodes.NodeTranslator.NOT_FOUND;

class TestIdMapTest {

    @Test
    void empty() {
        var idMap = TestIdMap.builder().build();

        assertThat(idMap.nodeCount()).isEqualTo(0);
        assertThat(idMap.nodeTranslator().toMappedNodeId(42)).isEqualTo(NOT_FOUND);
        assertThat(idMap.nodeTranslator().toOriginalNodeId(42)).isEqualTo(NOT_FOUND);
        assertThat(idMap.nodeTranslator().highestOriginalId()).isEqualTo(Long.MIN_VALUE);
    }

    @Test
    void unlabeled() {
        var idMap = TestIdMap.builder()
            .add(42, 0)
            .add(43, 1)
            .add(52, 2)
            .add(53, 3)
            .build();

        assertThat(idMap.nodeCount()).isEqualTo(4);

        assertThat(idMap.nodeTranslator().toOriginalNodeId(0)).isEqualTo(42);
        assertThat(idMap.nodeTranslator().toOriginalNodeId(1)).isEqualTo(43);
        assertThat(idMap.nodeTranslator().toOriginalNodeId(2)).isEqualTo(52);
        assertThat(idMap.nodeTranslator().toOriginalNodeId(3)).isEqualTo(53);
        assertThat(idMap.nodeTranslator().toOriginalNodeId(4)).isEqualTo(NOT_FOUND);

        assertThat(idMap.nodeTranslator().toMappedNodeId(42)).isEqualTo(0);
        assertThat(idMap.nodeTranslator().toMappedNodeId(43)).isEqualTo(1);
        assertThat(idMap.nodeTranslator().toMappedNodeId(52)).isEqualTo(2);
        assertThat(idMap.nodeTranslator().toMappedNodeId(53)).isEqualTo(3);
        assertThat(idMap.nodeTranslator().toMappedNodeId(54)).isEqualTo(NOT_FOUND);
    }

    @Test
    void labeled() {
        var labelA = NodeLabel.of("A");
        var labelB = NodeLabel.of("B");

        var idMap = TestIdMap.builder()
            .add(42, 0, labelA)
            .add(43, 1, labelB)
            .add(52, 2, labelA, labelB)
            .add(53, 3)
            .build();

        assertThat(idMap.labelInformation().nodeLabelsForNodeId(0)).containsExactly(labelA);
        assertThat(idMap.labelInformation().nodeLabelsForNodeId(1)).containsExactly(labelB);
        assertThat(idMap.labelInformation().nodeLabelsForNodeId(2)).containsExactly(labelA, labelB);
        assertThat(idMap.labelInformation().nodeLabelsForNodeId(3)).isEmpty();
    }

    @Test
    void highestOriginalId() {
        var idMap = TestIdMap.builder()
            .add(42, 0)
            .add(43, 1)
            .add(52, 2)
            .add(53, 3)
            .build();

        assertThat(idMap.nodeTranslator().highestOriginalId()).isEqualTo(53);
    }

    @Test
    void rootNodeMapping() {
        var idMap = TestIdMap.builder().add(42, 0).build();
        assertThat(idMap.rootNodeMapping().rootNodeCount()).isEqualTo(1);
        // ComposedIdMap is its own root, so root mapping is the identity
        assertThat(idMap.rootNodeMapping().toRootNodeId(0)).isEqualTo(0);
        assertThat(idMap.rootNodeMapping().toRootNodeId(1)).isEqualTo(1);
    }

    @Test
    void addExisting() {
        var builder = TestIdMap.builder();

        builder.add(42, 1337);

        assertThatThrownBy(() -> builder.add(42, 1338))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("original id `42` is already mapped");

        assertThatThrownBy(() -> builder.add(43, 1337))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("internal id `1337` is already mapped");
    }

    @Test
    void addAll() {
        var builder = TestIdMap.builder();

        var idMap = builder.addAll(42, 0, 43, 1, 44, 2, 1337, 3).build();

        assertThat(idMap.nodeCount()).isEqualTo(4);
        assertThat(idMap.nodeTranslator().toMappedNodeId(42)).isEqualTo(0);
        assertThat(idMap.nodeTranslator().toMappedNodeId(43)).isEqualTo(1);
        assertThat(idMap.nodeTranslator().toMappedNodeId(44)).isEqualTo(2);
        assertThat(idMap.nodeTranslator().toMappedNodeId(1337)).isEqualTo(3);
    }
}
