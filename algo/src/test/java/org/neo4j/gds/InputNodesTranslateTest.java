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
package org.neo4j.gds;

import org.junit.jupiter.api.Test;
import org.neo4j.gds.api.nodes.NodeTranslator;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class InputNodesTranslateTest {

    private static final NodeTranslator TRANSLATOR = new NodeTranslator() {
        @Override
        public long nodeCount() {
            return 2;
        }

        @Override
        public long highestOriginalId() {
            return 42;
        }

        @Override
        public long toOriginalNodeId(long mappedNodeId) {
            return mappedNodeId + 42;
        }

        @Override
        public long toMappedNodeId(long originalNodeId) {
            return switch ((int) originalNodeId) {
                case 42 -> 0;
                case 43 -> 1;
                default -> NOT_FOUND;
            };
        }

        @Override
        public boolean containsOriginalId(long originalNodeId) {
            return originalNodeId == 42 || originalNodeId == 43;
        }

        @Override
        public String typeId() {
            return "test";
        }
    };

    @Test
    void shouldTranslateListInputNodes() {
        var inputNodes = new ListInputNodes(List.of(42L, 43L));

        var translated = inputNodes.translate(TRANSLATOR);

        assertThat(translated).isInstanceOf(TranslatedListInputNodes.class);
        assertThat(translated.inputNodes()).containsExactly(0L, 1L);
        assertThat(translated.size()).isEqualTo(2);
    }

    @Test
    void shouldTranslateMapInputNodes() {
        var inputNodes = new MapInputNodes(Map.of(42L, 1.0, 43L, 2.0));

        var translated = inputNodes.translate(TRANSLATOR);

        assertThat(translated).isInstanceOf(TranslatedMapInputNodes.class);
        assertThat(((TranslatedMapInputNodes) translated).map())
            .containsOnly(Map.entry(0L, 1.0), Map.entry(1L, 2.0));
    }

    @Test
    void shouldSkipUnknownNodesWhenTranslatingListInputNodes() {
        var inputNodes = new ListInputNodes(List.of(42L, 1337L, 43L));

        var translated = inputNodes.translate(TRANSLATOR);

        assertThat(translated.inputNodes()).containsExactly(0L, 1L);
    }

    @Test
    void shouldSkipUnknownNodesWhenTranslatingMapInputNodes() {
        var inputNodes = new MapInputNodes(Map.of(42L, 1.0, 1337L, 2.0, 1338L, 3.0));

        var translated = inputNodes.translate(TRANSLATOR);

        assertThat(((TranslatedMapInputNodes) translated).map()).containsOnly(Map.entry(0L, 1.0));
    }
}
