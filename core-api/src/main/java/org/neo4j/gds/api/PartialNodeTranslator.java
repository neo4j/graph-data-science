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
package org.neo4j.gds.api;

/**
 * This interface describes the id mapping needed for relationship loading. It is separate
 * from {@link org.neo4j.gds.api.nodes.NodeTranslator}, so implementations that are only used for
 * relationship loading do not need to implement the full node translator. A node id mapper can be
 * adapted via {@link #of(NodeIdMapper, long)}. It is also used for deferred node building
 * completion, to start loading relationships before node loading is finalized.
 * For this reason, the node count from a PartialNodeTranslator may not be reliable for all use
 * cases. When doing node and relationship loading at the same time, caller should check
 * whether the PartialNodeTranslator is finalized and interpret the node count accordingly.
 */
public interface PartialNodeTranslator {

    /**
     * Maps an original node id to a mapped node id.
     * In case of nested id maps, the mapped node id
     * is always in the space of the innermost mapping.
     *
     * @param originalNodeId must be smaller or equal to the id returned by
     *                       {@link org.neo4j.gds.api.nodes.OriginalIdSpace#highestOriginalId}
     */
    long toMappedNodeId(long originalNodeId);

    /**
     * Number of nodes, used to size the loaded relationships.
     * May return 0 if the PartialNodeTranslator has not yet been finalized.
     * If this matters, use {@code isFinalized()} to check.
     */
    long nodeCount();

    /**
     * Whether the PartialNodeTranslator has been finalized such that the {@code nodeCount()} is reliable.
     * Most implementations are finalized, only the LazyIdMapBuilder implementation may be not finalized.
     */
    default boolean isFinalized() {
        return true;
    }

    /**
     * Creates a finalized PartialNodeTranslator from a node id mapper and a fixed node count.
     * This is used to load relationships against a complete node translator.
     *
     * @param mapper    maps original node ids into the space of the innermost mapping,
     *                  see {@link #toMappedNodeId(long)}
     * @param nodeCount number of nodes, see {@link #nodeCount()}
     */
    static PartialNodeTranslator of(NodeIdMapper mapper, long nodeCount) {
        return new PartialNodeTranslator() {
            @Override
            public long toMappedNodeId(long originalNodeId) {
                return mapper.map(originalNodeId);
            }

            @Override
            public long nodeCount() {
                return nodeCount;
            }
        };
    }
}
