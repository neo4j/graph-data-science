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
import org.neo4j.gds.core.concurrency.Concurrency;

import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;

class ShardedNodeTranslatorBuilderTest {

    @Test
    void buildsShardedIdMapFromBatches() {
        var concurrency = new Concurrency(1);
        long offset = Long.MAX_VALUE - 100;
        long[] nodes = LongStream.range(0, 10).map(i -> offset - i).toArray();

        var builder = ShardedNodeTranslatorBuilder.of(concurrency);
        builder.allocate(nodes.length).insert(nodes.clone());
        var nodeTranslator = builder.build(nodes.length - 1, concurrency);

        assertThat(nodeTranslator.typeId()).isEqualTo("sharded");
        assertThat(nodeTranslator.nodeCount()).isEqualTo(10);
        assertThat(nodeTranslator.toMappedNodeId(offset)).isGreaterThanOrEqualTo(0);
        assertThat(nodeTranslator.toOriginalNodeId(nodeTranslator.toMappedNodeId(offset)))
            .isEqualTo(offset);
    }

    @Test
    void labelKeysAreAlreadyMappedIds() {
        var concurrency = new Concurrency(1);
        long offset = Long.MAX_VALUE - 100;
        long[] batch = LongStream.range(0, 10).map(i -> offset - i).toArray();
        var labelA = NodeLabel.of("A");
        var labelB = NodeLabel.of("B");

        var builder = ShardedNodeTranslatorBuilder.of(concurrency);
        builder.allocate(batch.length).insert(batch);
        var labelInformationBuilder = LabelInformationBuilders.multiLabelWithCapacity(batch.length);
        labelInformationBuilder.addNodeIdToLabel(labelA, batch[0]);
        labelInformationBuilder.addNodeIdToLabel(labelB, batch[1]);
        var nodeTranslator = builder.build(batch.length - 1, concurrency);

        var labelInformation = labelInformationBuilder.build(
            nodeTranslator.nodeCount(),
            builder.labelKeyMapper(nodeTranslator)
        );

        assertThat(labelInformation.hasLabel(nodeTranslator.toMappedNodeId(offset), labelA)).isTrue();
        assertThat(labelInformation.hasLabel(nodeTranslator.toMappedNodeId(offset - 1), labelB)).isTrue();
        assertThat(labelInformation.nodeCountForLabel(labelA)).isEqualTo(1);
        assertThat(labelInformation.nodeCountForLabel(labelB)).isEqualTo(1);
    }

    @Test
    void recognizesShardedAndLegacyHighLimitTypes() {
        assertThat(ShardedNodeTranslatorBuilder.isShardedIdMapType("sharded")).isTrue();
        assertThat(ShardedNodeTranslatorBuilder.isShardedIdMapType("highlimit")).isTrue();
        assertThat(ShardedNodeTranslatorBuilder.isShardedIdMapType("highlimit-array")).isTrue();
        assertThat(ShardedNodeTranslatorBuilder.isShardedIdMapType("highlimit-bit")).isTrue();
        assertThat(ShardedNodeTranslatorBuilder.isShardedIdMapType("array")).isFalse();
        assertThat(ShardedNodeTranslatorBuilder.isShardedIdMapType("bit")).isFalse();
    }
}
