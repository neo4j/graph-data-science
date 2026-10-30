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

import org.junit.jupiter.api.Test;
import org.neo4j.gds.api.properties.nodes.DoubleArrayNodePropertyValues;
import org.neo4j.gds.api.properties.nodes.FloatArrayNodePropertyValues;
import org.neo4j.values.storable.Float32Vector;
import org.neo4j.values.storable.Values;

import static org.assertj.core.api.Assertions.assertThat;

class EmbeddingStreamValuesTest {

    @Test
    void listsFloatsByDefault() {
        var values = floatArrayValues(new float[]{1.5f, -2.5f});

        var embedding = EmbeddingStreamValues.provider(values, false, 2).apply(0);

        assertThat(embedding).isEqualTo(java.util.List.of(1.5d, -2.5d));
    }

    @Test
    void keepsDoublePrecisionByDefault() {
        var values = doubleArrayValues(new double[]{0.1d, 0.2d});

        var embedding = EmbeddingStreamValues.provider(values, false, 2).apply(0);

        // widening a double through float would lose precision
        assertThat(embedding).isEqualTo(java.util.List.of(0.1d, 0.2d));
    }

    @Test
    void producesAVectorWhenAsked() {
        var values = doubleArrayValues(new double[]{1.0d, 2.0d});

        var embedding = EmbeddingStreamValues.provider(values, true, 2).apply(0);

        assertThat(embedding)
            .isInstanceOf(Float32Vector.class)
            .isEqualTo(Values.float32Vector(new float[]{1.0f, 2.0f}));
    }

    private static FloatArrayNodePropertyValues floatArrayValues(float[] values) {
        return new FloatArrayNodePropertyValues() {
            @Override
            public float[] floatArrayValue(long nodeId) {
                return values;
            }

            @Override
            public long nodeCount() {
                return 1;
            }
        };
    }

    private static DoubleArrayNodePropertyValues doubleArrayValues(double[] values) {
        return new DoubleArrayNodePropertyValues() {
            @Override
            public double[] doubleArrayValue(long nodeId) {
                return values;
            }

            @Override
            public long nodeCount() {
                return 1;
            }
        };
    }
}
