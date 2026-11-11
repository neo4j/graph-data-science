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
import org.neo4j.gds.api.PropertyState;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.loading.construction.NodeLabelTokens;
import org.neo4j.gds.core.loading.construction.PropertyValues;
import org.neo4j.gds.values.primitive.PrimitiveValues;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;

class LazyByteArrayNodeTranslatorBuilderTest {

    private static byte[] bytes(String id) {
        return id.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void labelInformationIsAttributedToCorrectNodesUnderConcurrency() throws Exception {
        var builder = new LazyByteArrayNodeTranslatorBuilder(new Concurrency(4), true, false, PropertyState.PERSISTENT);

        int nodeCount = 20_000;
        var even = NodeLabel.of("Even");
        var odd = NodeLabel.of("Odd");

        var executor = Executors.newFixedThreadPool(4);
        try {
            var futures = new ArrayList<Future<?>>();
            int chunk = nodeCount / 4;
            for (int t = 0; t < 4; t++) {
                long start = (long) t * chunk;
                long end = (t == 3) ? nodeCount : start + chunk;
                futures.add(executor.submit(() -> {
                    for (long original = start; original < end; original++) {
                        var label = (original % 2 == 0) ? "Even" : "Odd";
                        builder.addNode(bytes("n" + original), NodeLabelTokens.ofStrings(label));
                    }
                }));
            }
            for (var future : futures) {
                future.get();
            }
        } finally {
            executor.shutdown();
        }

        var nodeStore = builder.build().nodeStore();
        assertThat(nodeStore.nodeCount()).isEqualTo(nodeCount);

        for (long original = 0; original < nodeCount; original++) {
            long mapped = nodeStore.nodeTranslator().toMappedNodeId(bytes("n" + original));
            var expected = (original % 2 == 0) ? even : odd;
            var unexpected = (original % 2 == 0) ? odd : even;
            assertThat(nodeStore.labelInformation().hasLabel(mapped, expected))
                .as("original node %d (mapped %d) should have label %s", original, mapped, expected.name())
                .isTrue();
            assertThat(nodeStore.labelInformation().hasLabel(mapped, unexpected))
                .as("original node %d (mapped %d) should not have label %s", original, mapped, unexpected.name())
                .isFalse();
        }
    }

    @Test
    void mapsStringIdsInBothDirections() {
        var builder = new LazyByteArrayNodeTranslatorBuilder(new Concurrency(4), true, false, PropertyState.PERSISTENT);

        builder.addNode(bytes("a"), NodeLabelTokens.ofStrings("A"));
        builder.addNode(bytes("b"), NodeLabelTokens.ofStrings("B"));
        builder.addNode(bytes("c"), NodeLabelTokens.ofStrings("C"));

        var nodeStore = builder.build().nodeStore();
        var translator = nodeStore.nodeTranslator();

        assertThat(nodeStore.nodeCount()).isEqualTo(3);
        assertThat(translator.toOriginalNodeIdAsBytes(translator.toMappedNodeId(bytes("b")))).isEqualTo(bytes("b"));
    }

    @Test
    void duplicateIdsMapToTheSameNode() {
        var builder = new LazyByteArrayNodeTranslatorBuilder(new Concurrency(1), true, false, PropertyState.PERSISTENT);

        var first = builder.addNode(bytes("a"), NodeLabelTokens.empty());
        var second = builder.addNode(bytes("a"), NodeLabelTokens.empty());

        assertThat(second).isEqualTo(first);
        assertThat(builder.build().nodeStore().nodeCount()).isEqualTo(1);
    }

    @Test
    void unmappedStringIdReturnsNotFound() {
        var builder = new LazyByteArrayNodeTranslatorBuilder(new Concurrency(1), true, false, PropertyState.PERSISTENT);
        builder.addNode(bytes("a"), NodeLabelTokens.empty());

        var translator = builder.build().nodeStore().nodeTranslator();

        assertThat(translator.toMappedNodeId(bytes("missing"))).isEqualTo(NodeTranslator.NOT_FOUND);
    }

    @Test
    void storesPropertiesOfTheNode() {
        var builder = new LazyByteArrayNodeTranslatorBuilder(new Concurrency(1), true, true, PropertyState.PERSISTENT);

        builder.addNodeWithProperties(
            bytes("a"),
            PropertyValues.of(Map.of("prop", PrimitiveValues.longValue(7))),
            NodeLabelTokens.empty()
        );
        builder.addNodeWithProperties(
            bytes("b"),
            PropertyValues.of(Map.of("prop", PrimitiveValues.longValue(8))),
            NodeLabelTokens.empty()
        );

        var result = builder.build();
        var translator = result.nodeStore().nodeTranslator();
        var values = result.propertyStore().get("prop").values();

        assertThat(values.longValue(translator.toMappedNodeId(bytes("a")))).isEqualTo(7);
        assertThat(values.longValue(translator.toMappedNodeId(bytes("b")))).isEqualTo(8);
    }

    @Test
    void duplicateIdWithPropertiesMapsToTheSameNode() {
        var builder = new LazyByteArrayNodeTranslatorBuilder(new Concurrency(1), true, true, PropertyState.PERSISTENT);
        var properties = PropertyValues.of(Map.of("prop", PrimitiveValues.longValue(7)));

        var first = builder.addNodeWithProperties(bytes("a"), properties, NodeLabelTokens.empty());
        var second = builder.addNodeWithProperties(bytes("a"), properties, NodeLabelTokens.empty());

        assertThat(second).isEqualTo(first);
    }

    @Test
    void nodeCountIsOnlyReliableAfterPrepareForFlush() {
        var builder = new LazyByteArrayNodeTranslatorBuilder(new Concurrency(1), true, false, PropertyState.PERSISTENT);
        builder.addNode(bytes("a"), NodeLabelTokens.empty());
        builder.addNode(bytes("b"), NodeLabelTokens.empty());

        assertThat(builder.isFinalized()).isFalse();
        assertThat(builder.nodeCount()).isEqualTo(0);

        builder.prepareForFlush();
        builder.build();

        assertThat(builder.isFinalized()).isTrue();
        assertThat(builder.nodeCount()).isEqualTo(2);
    }
}
