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
package org.neo4j.gds.api.nodes;

import org.neo4j.gds.api.PartialNodeTranslator;

/*
 * Bidirectional mapping between two id spaces.
 */
public interface NodeTranslator extends PartialNodeTranslator {
    /**
     * Defines the value for unmapped ids
     */
    long NOT_FOUND = -1;

    /**
     * Defines the lower bound of mapped ids
     */
    long START_NODE_ID = 0;

    /**
     * Used for node translators that do not require a type definition.
     */
    String NO_TYPE = "unsupported";

    /**
     * Number of mapped nodeIds.
     */
    long nodeCount();

    /**
     * The highest id that is mapped in this id mapping.
     * <p>
     * The value is the upper bound of the original node id space.
     */
    long highestOriginalId();

    /**
     * Returns the original node id for the given mapped node id.
     * The original node id is typically the Neo4j node id.
     *
     * This method is guaranteed to always return the Neo4j id,
     * regardless of the given mapped node id refers to a filtered
     * node id space or a regular / unfiltered node id space.
     */
    long toOriginalNodeId(long mappedNodeId);

    default String toOriginalNodeIdAsString(long mappedNodeId) {
        throw new UnsupportedOperationException();
    }

    /**
     * Maps an original node id to a mapped node id.
     * In case of nested id maps, the mapped node id
     * is always in the space of the innermost mapping.
     *
     * @param originalNodeId must be smaller or equal to the id returned by {@link #highestOriginalId()}
     */
    long toMappedNodeId(long originalNodeId);

    default long toMappedNodeId(String originalStringId) {
        throw new UnsupportedOperationException();
    }

    /**
     * Returns true iff the Neo4j id is mapped, otherwise false.
     */
    boolean containsOriginalId(long originalNodeId);

    /**
     * A unique identifier for this type of node translator.
     */
    String typeId();
}
