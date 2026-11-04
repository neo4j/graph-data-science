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

import org.neo4j.gds.NodeLabel;

/**
 * Usually the IdMap is used to map between neo4j
 * node ids and consecutive mapped node ids.
 */
public interface IdMap extends NodeTranslator, NodeIterator {

    /**
     * Defines the lower bound of mapped ids
     */
    long START_NODE_ID = 0;


    /**
     * Used for IdMap implementations that do not require a type definition.
     */
    String NO_TYPE = "unsupported";

    /**
     * Returns the mapping between the root node id space and internal,
     * potentially filtered node id space.
     * Id maps whose mapped node ids differ from their root node ids must override this.
     */
    default RootNodeMapping rootNodeMapping() {
        return RootNodeMapping.identity(nodeCount());
    }

    default NodeTranslator nodeTranslator() {
        return this;
    }

    LabelInformation labelInformation();

    void addNodeLabel(NodeLabel nodeLabel);
}
