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
package org.neo4j.gds;

import org.neo4j.gds.api.CSRGraph;
import org.neo4j.gds.api.nodes.NodeTranslator;

import java.nio.charset.StandardCharsets;

public final class StringIdTestGraph extends TestGraph {

    private final NodeTranslator nodeTranslator;

    StringIdTestGraph(CSRGraph graph, NodeTranslator nodeTranslator, String name) {
        super(graph, variable -> {
            throw new UnsupportedOperationException("String node ids have no long original id.");
        }, nodeTranslator, name);
        this.nodeTranslator = nodeTranslator;
    }

    @Override
    public long toOriginalNodeId(String variable) {
        throw new UnsupportedOperationException("String node ids have no long original id.");
    }

    @Override
    public long toMappedNodeId(String variable) {
        return nodeTranslator.toMappedNodeId(variable.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public CSRGraph concurrentCopy() {
        return new StringIdTestGraph(innerGraph().concurrentCopy(), nodeTranslator, toString());
    }
}
