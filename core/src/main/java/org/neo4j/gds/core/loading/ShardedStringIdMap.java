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

import com.carrotsearch.hppc.BitSet;
import org.neo4j.gds.api.nodes.FilterableNodeTranslator;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.core.IdMapBehaviorServiceProvider;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.utils.paged.ShardedStringLongMap;

/**
 * A {@link org.neo4j.gds.api.nodes.NodeTranslator} backed directly by a {@link org.neo4j.gds.core.utils.paged.ShardedLongLongMap}. The dense
 * mapped id space it produces is the same space its labels and properties are keyed by,
 * so it is exposed as the node translator of a {@link org.neo4j.gds.api.nodes.NodeStore}.
 */
public final class ShardedStringIdMap implements FilterableNodeTranslator {

    private final ShardedStringLongMap idMap;

    ShardedStringIdMap(ShardedStringLongMap idMap) {
        this.idMap = idMap;
    }

    @Override
    public String typeId() {
        return ShardedNodeTranslatorBuilder.ID;
    }

    @Override
    public long nodeCount() {
        return idMap.size();
    }

    @Override
    public long highestOriginalId() {
        return nodeCount(); // FIXME kick it out from here
    }

    @Override
    public long toMappedNodeId(long originalNodeId) {
        throw new UnsupportedOperationException();
    }

    @Override
    public long toMappedNodeId(String originalStringId) {
        return idMap.toMappedNodeId(originalStringId);
    }

    @Override
    public long toOriginalNodeId(long mappedNodeId) {
        throw new UnsupportedOperationException();
    }

    @Override
    public String toOriginalNodeIdAsString(long mappedNodeId) {
        return idMap.toOriginalNodeId(mappedNodeId);
    }

    @Override
    public boolean containsOriginalId(long originalNodeId) {
        throw new UnsupportedOperationException();
    }

    @Override
    public NodeTranslator filteredNodeTranslator(BitSet unionBitSet, Concurrency concurrency) {
        // The filtered representation (ArrayIdMap on community, BitIdMap on enterprise) is
        // chosen by the IdMapBehavior. ShardedIdMap lives in public/core and must NOT build a
        // BitIdMap directly, so it delegates the construction to the behavior.
        return IdMapBehaviorServiceProvider.idMapBehavior()
            .filteredNodeTranslator(unionBitSet, nodeCount(), concurrency);
    }
}
