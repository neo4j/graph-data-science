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
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.utils.paged.ShardedByteArrayLongMap;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ShardedByteArrayNodeTranslatorTest {

    private static byte[] bytes(String id) {
        return id.getBytes(StandardCharsets.UTF_8);
    }

    private static ShardedByteArrayNodeTranslator translatorOf(String... ids) {
        var builder = ShardedByteArrayLongMap.builder(new Concurrency(1));
        for (String id : ids) {
            builder.addNode(bytes(id));
        }
        return new ShardedByteArrayNodeTranslator(builder.build());
    }

    @Test
    void mapsKeysInBothDirections() {
        var translator = translatorOf("a", "b", "c");

        assertThat(translator.nodeCount()).isEqualTo(3);
        for (String id : new String[]{"a", "b", "c"}) {
            var mapped = translator.toMappedNodeId(bytes(id));
            assertThat(translator.toOriginalNodeIdAsBytes(mapped)).isEqualTo(bytes(id));
        }
    }

    @Test
    void findsKeysByContentAndNotByArrayInstance() {
        var translator = translatorOf("a");

        assertThat(translator.toMappedNodeId(bytes("a"))).isGreaterThanOrEqualTo(0);
    }

    @Test
    void unknownKeyReturnsNotFound() {
        var translator = translatorOf("a");

        assertThat(translator.toMappedNodeId(bytes("missing"))).isEqualTo(NodeTranslator.NOT_FOUND);
    }

    @Test
    void longIdMethodsExplainThatStringIdsHaveNoLongId() {
        var translator = translatorOf("a");

        assertThatThrownBy(() -> translator.toOriginalNodeId(0))
            .isInstanceOf(UnsupportedOperationException.class)
            .hasMessageContaining("String node ids have no long original id");
        assertThatThrownBy(() -> translator.toMappedNodeId(0L))
            .isInstanceOf(UnsupportedOperationException.class)
            .hasMessageContaining("String node ids have no long original id");
        assertThatThrownBy(() -> translator.containsOriginalId(0L))
            .isInstanceOf(UnsupportedOperationException.class)
            .hasMessageContaining("String node ids have no long original id");
    }

    @Test
    void hasItsOwnTypeId() {
        assertThat(translatorOf("a").typeId())
            .isEqualTo(ShardedByteArrayNodeTranslator.ID)
            .isNotEqualTo(ShardedNodeTranslatorBuilder.ID);
    }

    @Test
    void usesStringIds() {
        assertThat(translatorOf("a").usesStringIds()).isTrue();
    }
}
