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

import org.neo4j.gds.api.nodes.NodeTranslator;

import java.util.Collection;
import java.util.Map;

public class MapInputNodes implements InputNodes {
    private final Map<Long,Double> sourceNodes;

    public MapInputNodes(Map<Long,Double> sourceNodes) {
        this.sourceNodes = sourceNodes;

    }

    @Override
    public Collection<Long> inputNodes() {
        return sourceNodes.keySet();
    }

    public Map<Long, Double> map() {
        return sourceNodes;
    }

    @Override
    public TranslatedInputNodes translate(NodeTranslator translator) {
        return new TranslatedMapInputNodes(
            sourceNodes
                .entrySet()
                .stream()
                .filter(e -> translator.toMappedNodeId(e.getKey()) != NodeTranslator.NOT_FOUND)
                .collect(java.util.stream.Collectors.toMap(
                    e -> translator.toMappedNodeId(e.getKey()),
                    Map.Entry::getValue
                ))
        );
    }
}
