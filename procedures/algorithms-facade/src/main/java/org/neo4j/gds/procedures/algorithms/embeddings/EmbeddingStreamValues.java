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
package org.neo4j.gds.procedures.algorithms.embeddings;

import org.neo4j.gds.api.nodeproperties.ValueType;
import org.neo4j.gds.api.properties.nodes.NodePropertyValues;
import org.neo4j.gds.api.properties.nodes.VectorNodePropertyValues;
import org.neo4j.gds.values.Neo4jNodePropertyValuesUtil;

import java.util.ArrayList;
import java.util.List;
import java.util.function.LongFunction;

/**
 * The embedding value of a streamed row: a list of doubles, or a vector value when the algorithm was asked
 * for a vector result.
 */
final class EmbeddingStreamValues {

    private EmbeddingStreamValues() {
    }

    static LongFunction<Object> provider(
        NodePropertyValues values,
        boolean resultAsVector,
        int embeddingDimension
    ) {
        if (resultAsVector) {
            var vectorValues = VectorNodePropertyValues.FloatVector.create(values, embeddingDimension);
            var neo4jValues = Neo4jNodePropertyValuesUtil.of(vectorValues);
            return neo4jValues::neo4jValue;
        }

        // preserve the element type the algorithm produced rather than always widening or narrowing
        if (values.valueType() == ValueType.DOUBLE_ARRAY) {
            return nodeId -> boxed(values.doubleArrayValue(nodeId));
        }
        return nodeId -> boxed(values.floatArrayValue(nodeId));
    }

    private static List<Double> boxed(double[] values) {
        var boxed = new ArrayList<Double>(values.length);
        for (var value : values) {
            boxed.add(value);
        }
        return boxed;
    }

    private static List<Double> boxed(float[] values) {
        var boxed = new ArrayList<Double>(values.length);
        for (var value : values) {
            boxed.add((double) value);
        }
        return boxed;
    }
}
