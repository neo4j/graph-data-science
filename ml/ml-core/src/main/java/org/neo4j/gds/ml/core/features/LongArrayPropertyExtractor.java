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
package org.neo4j.gds.ml.core.features;

import org.neo4j.gds.ml.core.EmbeddingUtils;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.nodes.NodeTranslator;

public class LongArrayPropertyExtractor implements ArrayFeatureExtractor {
    private final int dimension;
    private final Graph graph;
    private final NodeTranslator nodeTranslator;
    private final String propertyKey;

    LongArrayPropertyExtractor(int dimension, Graph graph, NodeTranslator nodeTranslator, String propertyKey) {
        this.dimension = dimension;
        this.graph = graph;
        this.nodeTranslator = nodeTranslator;
        this.propertyKey = propertyKey;
    }

    @Override
    public int dimension() {
        return dimension;
    }

    @Override
    public double[] extract(long nodeId) {
        var longProperties = EmbeddingUtils.getCheckedLongArrayNodeProperty(graph, nodeTranslator, propertyKey, nodeId, dimension);
        var result = new double[longProperties.length];
        for (int i = 0; i < result.length; i++) {
            result[i] = longProperties[i];
        }
        return result;
    }
}
