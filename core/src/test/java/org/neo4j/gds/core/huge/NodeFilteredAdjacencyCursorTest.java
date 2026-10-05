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
package org.neo4j.gds.core.huge;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.gds.api.AdjacencyCursor;
import org.neo4j.gds.api.nodes.RootNodeMapping;

import java.util.ArrayList;
import java.util.List;
import java.util.function.LongPredicate;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;

class NodeFilteredAdjacencyCursorTest {

    AdjacencyCursor adjacencyCursor;

    @BeforeEach
    void setup() {
        var innerCursor = new TestAdjacencyCursor(LongStream.range(0, 10).boxed().collect(Collectors.toList()));
        var rootNodeMapping = new TestRootNodeMapping(10, l -> l % 2 == 0);
        this.adjacencyCursor = new NodeFilteredAdjacencyCursor(innerCursor, rootNodeMapping);
    }

    @Test
    void shouldNotStartWithNegativeValues() {
        assertThat(adjacencyCursor.peekVLong()).isNotEqualTo(AdjacencyCursor.NOT_FOUND);
        assertThat(adjacencyCursor.nextVLong()).isNotEqualTo(AdjacencyCursor.NOT_FOUND);
    }

    @Test
    void nextShouldApplyFiltering() {
        adjacencyCursor.nextVLong();
        assertThat(adjacencyCursor.peekVLong()).isEqualTo(2);
    }

    @Test
    void shouldIterateWithFilter() {
        List<Long> actual = new ArrayList<>();
        while (adjacencyCursor.hasNextVLong()) {
            actual.add(adjacencyCursor.nextVLong());
        }
        assertThat(actual).containsExactly(0L, 2L, 4L, 6L, 8L);
    }

    @Test
    void shouldPeekWithFilter() {
        assertThat(adjacencyCursor.hasNextVLong()).isTrue();
        assertThat(adjacencyCursor.peekVLong()).isEqualTo(0L);
        adjacencyCursor.nextVLong();

        assertThat(adjacencyCursor.hasNextVLong()).isTrue();
        assertThat(adjacencyCursor.peekVLong()).isEqualTo(2L);
        adjacencyCursor.nextVLong();

        assertThat(adjacencyCursor.hasNextVLong()).isTrue();
        assertThat(adjacencyCursor.peekVLong()).isEqualTo(4L);
    }

    @Test
    void shouldSkipUntilWithFilter() {
        assertThat(adjacencyCursor.skipUntil(4L)).isEqualTo(6L);
        assertThat(adjacencyCursor.skipUntil(8L)).isEqualTo(AdjacencyCursor.NOT_FOUND);
    }

    @Test
    void shouldTestToInfinity() {
        for (int i = 0; i < 20; ++i) {
            adjacencyCursor.nextVLong();
        }
        assertThat(adjacencyCursor.peekVLong()).isEqualTo(AdjacencyCursor.NOT_FOUND);
    }

    @Test
    void shouldNotMissElementsInBetween() {
        var inner = new TestAdjacencyCursor(List.of(1L, 2L, 3L));
        var rootNodeMapping = new TestRootNodeMapping(3, l -> l <= 2);
        var cursor = new NodeFilteredAdjacencyCursor(inner, rootNodeMapping);

        cursor.init(0, 0);
        assertThat(cursor.nextVLong()).isEqualTo(1L);
        assertThat(cursor.nextVLong()).isEqualTo(2L);
        assertThat(cursor.nextVLong()).isEqualTo(AdjacencyCursor.NOT_FOUND);

    }

    @Test
    void shouldAdvanceWithFilter() {
        assertThat(adjacencyCursor.advance(6L)).isEqualTo(6L);
        assertThat(adjacencyCursor.advance(7L)).isEqualTo(8L);
        assertThat(adjacencyCursor.advance(9L)).isEqualTo(AdjacencyCursor.NOT_FOUND);
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 0, 30_000, 60_000})
    void shouldSkipLongRunsOfFilteredNeighbors(int retainedNode) {
        var inner = new TestAdjacencyCursor(LongStream.range(0, 60_002).boxed().collect(Collectors.toList()));
        var filteredIdMap = new TestRootNodeMapping(60_002, node -> node == retainedNode);
        var cursor = new NodeFilteredAdjacencyCursor(inner, filteredIdMap);

        if (retainedNode >= 0) {
            assertThat(cursor.hasNextVLong()).isTrue();
            assertThat(cursor.peekVLong()).isEqualTo(retainedNode);
            assertThat(cursor.nextVLong()).isEqualTo(retainedNode);
        }
        assertThat(cursor.hasNextVLong()).isFalse();
        assertThat(cursor.peekVLong()).isEqualTo(AdjacencyCursor.NOT_FOUND);
    }

    static class TestRootNodeMapping implements RootNodeMapping {

        private final LongPredicate nodeFilter;
        private final long nodeCount;

        TestRootNodeMapping(long nodeCount, LongPredicate nodeFilter) {
            this.nodeFilter = nodeFilter;
            this.nodeCount = nodeCount;
        }

        @Override
        public long nodeCount() {
            return nodeCount;
        }

        @Override
        public long rootNodeCount() {
            return nodeCount;
        }

        @Override
        public long toRootNodeId(long mappedNodeId) {
            return 0;
        }

        @Override
        public long fromRootNodeId(long rootNodeId) {
            return rootNodeId;
        }

        @Override
        public boolean containsRootNodeId(long rootNodeId) {
            return nodeFilter.test(rootNodeId);
        }
    }
}
