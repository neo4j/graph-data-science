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
package org.neo4j.gds.walking;

import org.neo4j.gds.api.nodes.RootNodeMapping;
import org.neo4j.gds.core.loading.construction.RelationshipsBuilder;
import org.neo4j.gds.msbfs.BfsSources;

final class NoLoopTraversalConsumer extends TraversalConsumer {

    NoLoopTraversalConsumer(RelationshipsBuilder relImporter, RootNodeMapping rootNodeMapping, int targetDepth) {
        super(relImporter, rootNodeMapping, targetDepth);
    }

    @Override
    public void accept(long targetNode, int depth, BfsSources sourceNode) {
        if (depth == targetDepth) {
            while (sourceNode.hasNext()) {
                var sourceNodeId = sourceNode.nextLong();
                if (sourceNodeId != targetNode) {
                    relImporter.addFromInternal(
                        rootNodeMapping.toRootNodeId(sourceNodeId),
                        rootNodeMapping.toRootNodeId(targetNode)
                    );
                }
            }
        }
    }
}
