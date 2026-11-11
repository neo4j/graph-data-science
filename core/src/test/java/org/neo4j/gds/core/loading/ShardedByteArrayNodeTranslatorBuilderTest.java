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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;

class ShardedByteArrayNodeTranslatorBuilderTest {

    private static byte[] bytes(String id) {
        return id.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void assignsDenseIdsInInsertionOrder() {
        var builder = ShardedByteArrayNodeTranslatorBuilder.of(new Concurrency(1));

        assertThat(builder.addNode(bytes("a"))).isEqualTo(0);
        assertThat(builder.addNode(bytes("b"))).isEqualTo(1);
        assertThat(builder.addNode(bytes("c"))).isEqualTo(2);
    }

    @Test
    void duplicateKeyReturnsTheExistingId() {
        var builder = ShardedByteArrayNodeTranslatorBuilder.of(new Concurrency(1));

        var first = builder.addNode(bytes("a"));
        builder.addNode(bytes("b"));
        var again = builder.addNode(bytes("a"));

        assertThat(again).isEqualTo(first);
        assertThat(builder.build().nodeCount()).isEqualTo(2);
    }

    @Test
    void builtTranslatorMapsKeysInBothDirections() {
        var builder = ShardedByteArrayNodeTranslatorBuilder.of(new Concurrency(1));
        builder.addNode(bytes("a"));
        builder.addNode(bytes("b"));

        var translator = builder.build();

        for (String id : new String[]{"a", "b"}) {
            var mapped = translator.toMappedNodeId(bytes(id));
            assertThat(translator.toOriginalNodeIdAsBytes(mapped)).isEqualTo(bytes(id));
        }
        assertThat(translator.toMappedNodeId(bytes("missing"))).isEqualTo(NodeTranslator.NOT_FOUND);
    }

    @Test
    void assignsEachKeyExactlyOneDenseIdUnderConcurrency() throws Exception {
        var builder = ShardedByteArrayNodeTranslatorBuilder.of(new Concurrency(4));

        int keyCount = 20_000;
        var executor = Executors.newFixedThreadPool(4);
        try {
            var futures = new ArrayList<Future<?>>();
            for (int t = 0; t < 4; t++) {
                futures.add(executor.submit(() -> {
                    for (int key = 0; key < keyCount; key++) {
                        builder.addNode(bytes("n" + key));
                    }
                }));
            }
            for (var future : futures) {
                future.get();
            }
        } finally {
            executor.shutdown();
        }

        var translator = builder.build();

        assertThat(translator.nodeCount()).isEqualTo(keyCount);
        for (int key = 0; key < keyCount; key++) {
            var mapped = translator.toMappedNodeId(bytes("n" + key));
            assertThat(mapped).isBetween(0L, (long) keyCount - 1);
            assertThat(translator.toOriginalNodeIdAsBytes(mapped)).isEqualTo(bytes("n" + key));
        }
    }
}
