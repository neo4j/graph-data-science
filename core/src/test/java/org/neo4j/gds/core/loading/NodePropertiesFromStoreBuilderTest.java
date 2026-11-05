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

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.gds.TestSupport;
import org.neo4j.gds.api.DefaultValue;
import org.neo4j.gds.api.nodeproperties.ValueType;
import org.neo4j.gds.api.nodes.IdentityNodeTranslator;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.api.properties.nodes.LongArrayNodePropertyValues;
import org.neo4j.gds.api.properties.nodes.NodePropertyValues;
import org.neo4j.gds.api.properties.nodes.VectorNodePropertyValues;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.loading.nodeproperties.NodePropertiesFromStoreBuilder;
import org.neo4j.gds.values.GdsNoValue;
import org.neo4j.gds.values.GdsValue;
import org.neo4j.gds.values.primitive.PrimitiveValues;

import java.util.OptionalDouble;
import java.util.OptionalLong;
import java.util.concurrent.Executors;
import java.util.concurrent.Phaser;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.neo4j.gds.utils.StringFormatting.formatWithLocale;

final class NodePropertiesFromStoreBuilderTest {

    @Test
    void testEmptyDoubleProperties() {
        var nodeCount = 100_000;
        var properties = NodePropertiesFromStoreBuilder.of(
            DefaultValue.of(42.0D),
            new Concurrency(1)
        ).build(nodeTranslator(nodeCount));

        assertEquals(nodeCount, properties.nodeCount());
        assertEquals(OptionalDouble.empty(), properties.getMaxDoublePropertyValue());
        assertEquals(42.0, properties.doubleValue(0));
    }

    @Test
    void testEmptyLongProperties() {
        var nodeCount = 100_000;
        var properties = NodePropertiesFromStoreBuilder.of(
            DefaultValue.of(42L),
            new Concurrency(1)
        ).build(nodeTranslator(nodeCount));

        assertEquals(nodeCount, properties.nodeCount());
        assertEquals(OptionalLong.empty(), properties.getMaxLongPropertyValue());
        assertEquals(42, properties.longValue(0));
    }

    @Test
    void returnsValuesThatHaveBeenSet() {
        var properties = createNodeProperties(2L, 42.0, b -> b.set(1, PrimitiveValues.create(1.0)));

        assertEquals(1.0, properties.doubleValue(1));
        assertEquals(42.0, properties.doubleValue(0));
    }

    @Test
    void shouldReturnLongArrays() {
        long[] data = {42L, 1337L};
        long[] defaultValue = new long[2];
        NodePropertyValues properties = createNodeProperties(
            2L,
            defaultValue,
            b -> b.set(1, PrimitiveValues.create(data))
        );

        assertArrayEquals(data, properties.longArrayValue(1));
        assertArrayEquals(defaultValue, properties.longArrayValue(0));
    }

    @Test
    void shouldReturnDoubleArrays() {
        double[] data = {42.2D, 1337.1D};
        double[] defaultValue = new double[2];
        NodePropertyValues properties = createNodeProperties(
            2L,
            defaultValue,
            b -> b.set(1, PrimitiveValues.create(data))
        );

        assertArrayEquals(data, properties.doubleArrayValue(1));
        assertArrayEquals(defaultValue, properties.doubleArrayValue(0));
    }

    @Test
    void shouldReturnFloatArrays() {
        float[] data = {42.2F, 1337.1F};
        float[] defaultValue = new float[2];
        NodePropertyValues properties = createNodeProperties(
            2L,
            defaultValue,
            b -> b.set(1, PrimitiveValues.create(data))
        );

        assertArrayEquals(data, properties.floatArrayValue(1));
        assertArrayEquals(defaultValue, properties.floatArrayValue(0));
    }

    @Test
    void shouldCastFromFloatArrayToDoubleArray() {
        float[] floatData = {42.2F, 1337.1F};
        double[] doubleData = {42.2D, 1337.1D};
        float[] defaultValue = new float[2];
        NodePropertyValues properties = createNodeProperties(
            2L,
            defaultValue,
            b -> b.set(1, PrimitiveValues.create(floatData))
        );

        assertArrayEquals(floatData, properties.floatArrayValue(1));
        double[] doubleArray = properties.doubleArrayValue(1);
        for (int i = 0; i < floatData.length; i++) {
            assertEquals(doubleData[i], doubleArray[i], 0.0001D);
        }
        assertArrayEquals(defaultValue, properties.floatArrayValue(0));
    }

    @Test
    void shouldCastFromDoubleArrayToFloatArray() {
        double[] doubleData = {42.2D, 1337.1D};
        float[] floatData = {42.2F, 1337.1F};
        double[] defaultValue = new double[2];
        NodePropertyValues properties = createNodeProperties(
            2L,
            defaultValue,
            b -> b.set(1, PrimitiveValues.create(doubleData))
        );

        assertArrayEquals(doubleData, properties.doubleArrayValue(1));
        assertArrayEquals(floatData, properties.floatArrayValue(1));
        assertArrayEquals(defaultValue, properties.doubleArrayValue(0));
    }

    @Test
    void dimensions() {
        var longs = createNodeProperties(2, -6L, b -> b.set(1, PrimitiveValues.create(69L)));
        var doubles = createNodeProperties(2, 420D, b -> b.set(1, PrimitiveValues.create(13.37D)));
        var floatArray = createNodeProperties(
            2,
            new float[2],
            b -> b.set(1, PrimitiveValues.create(new float[]{42.2F, 1337.1F}))
        );
        var doubleArray = createNodeProperties(
            2,
            new double[3],
            b -> b.set(1, PrimitiveValues.create(new double[]{1D, 1D, 0D}))
        );
        var longArray = createNodeProperties(2, new long[0], b -> b.set(1, PrimitiveValues.create(new long[0])));

        assertThat(longs.dimension()).contains(1);
        assertThat(doubles.dimension()).contains(1);
        assertThat(floatArray.dimension()).contains(2);
        assertThat(doubleArray.dimension()).contains(3);
        assertThat(longArray.dimension()).contains(0);
    }

    @Test
    void dimensionsWithNulls() {
        var floatArray = createNodeProperties(
            3,
            DefaultValue.of(null),
            b -> b.set(1, PrimitiveValues.create(new float[]{42.2F, 1337.1F}))
        );
        var doubleArray = createNodeProperties(3, new double[3], b -> b.set(1, PrimitiveValues.create(null)));
        var longArray = createNodeProperties(3, new long[0], b -> b.set(0, PrimitiveValues.create(null)));

        assertThat(floatArray.dimension()).isEmpty();
        assertThat(doubleArray.dimension()).contains(3);
        assertThat(longArray.dimension()).contains(0);
    }

    @Test
    void shouldSupportByteArray() {
        var data = PrimitiveValues.byteArray(new byte[]{(byte) 42});
        var nodeProperties = createNodeProperties(2L, DefaultValue.forLongArray(), b -> b.set(1, data));
        assertThat(nodeProperties).isInstanceOf(LongArrayNodePropertyValues.class);
        assertThat(nodeProperties.longArrayValue(0)).isEqualTo(DefaultValue.forLongArray().longArrayValue());
        assertThat(nodeProperties.longArrayValue(1)).isEqualTo(data.longArrayValue());
    }

    @Test
    void shouldSupportShortArray() {
        var data = PrimitiveValues.shortArray(new short[]{(short) 42});
        var nodeProperties = createNodeProperties(2L, DefaultValue.forLongArray(), b -> b.set(1, data));
        assertThat(nodeProperties).isInstanceOf(LongArrayNodePropertyValues.class);
        assertThat(nodeProperties.longArrayValue(0)).isEqualTo(DefaultValue.forLongArray().longArrayValue());
        assertThat(nodeProperties.longArrayValue(1)).isEqualTo(data.longArrayValue());
    }

    @Test
    void shouldSupportIntArray() {
        var data = PrimitiveValues.intArray(new int[]{(int) 42});
        var nodeProperties = createNodeProperties(2L, DefaultValue.forLongArray(), b -> b.set(1, data));
        assertThat(nodeProperties).isInstanceOf(LongArrayNodePropertyValues.class);
        assertThat(nodeProperties.longArrayValue(0)).isEqualTo(DefaultValue.forLongArray().longArrayValue());
        assertThat(nodeProperties.longArrayValue(1)).isEqualTo(data.longArrayValue());
    }


    private static Stream<Arguments> invalidValueTypeCombinations() {
        Supplier<Stream<Arguments>> scalarValues = () -> Stream.of(2L, 2D).map(Arguments::of);
        Supplier<Stream<Arguments>> arrayValues = () -> Stream.of(new double[]{1D}, new long[]{1L}).map(Arguments::of);

        return Stream.concat(
            TestSupport.crossArguments(scalarValues, arrayValues),
            TestSupport.crossArguments(arrayValues, scalarValues)
        );
    }

    @ParameterizedTest
    @MethodSource("invalidValueTypeCombinations")
    void failOnInvalidDefaultType(Object defaultValue, Object propertyValue) {
        Assertions.assertThatThrownBy(() -> createNodeProperties(1L, defaultValue, b -> {
            b.set(0, PrimitiveValues.create(propertyValue));
        }))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining(
                formatWithLocale("Expected type of default value to be `%s`.", propertyValue.getClass().getSimpleName())
            );
    }

    @Test
    void returnsDefaultOnMissingEntries() {
        var expectedImplicitDefault = 42.0;
        var properties = createNodeProperties(2L, expectedImplicitDefault, b -> {});

        assertEquals(expectedImplicitDefault, properties.doubleValue(2));
    }

    @Test
    void returnNaNIfItWasSet() {
        var properties = createNodeProperties(2L, 42.0, b -> b.set(1, PrimitiveValues.create(Double.NaN)));

        assertEquals(42.0, properties.doubleValue(0));
        assertEquals(Double.NaN, properties.doubleValue(1));
    }

    @Test
    void trackMaxValue() {
        var properties = createNodeProperties(2L, 0.0, b -> {
            b.set(0, PrimitiveValues.create(42));
            b.set(1, PrimitiveValues.create(21));
        });
        var maxPropertyValue = properties.getMaxLongPropertyValue();
        assertTrue(maxPropertyValue.isPresent());
        assertEquals(42, maxPropertyValue.getAsLong());
    }

    @Test
    void hasSize() {
        var properties = createNodeProperties(2L, 0.0, b -> {
            b.set(0, PrimitiveValues.create(42.0));
            b.set(1, PrimitiveValues.create(21.0));
        });
        assertEquals(2, properties.nodeCount());
    }

    @Test
    void shouldHandleNullValues() {
        var nodeCount = 100;

        var builder = NodePropertiesFromStoreBuilder.of(
            DefaultValue.DEFAULT,
            new Concurrency(1)
        );

        GdsValue value = null;
        builder.set(0, value);
        builder.set(1, PrimitiveValues.longValue(42L));

        var properties = builder.build(nodeTranslator(nodeCount));

        assertEquals(ValueType.LONG, properties.valueType());
        assertEquals(DefaultValue.LONG_DEFAULT_FALLBACK, properties.longValue(0L));
        assertEquals(42L, properties.longValue(1L));
    }

    @Test
    void threadSafety() throws InterruptedException {
        var pool = Executors.newFixedThreadPool(2);
        var nodeSize = 100_000;
        var builder = NodePropertiesFromStoreBuilder.of(
            DefaultValue.of(Double.NaN),
            new Concurrency(1)
        );

        var phaser = new Phaser(3);
        pool.execute(() -> {
            // wait for start signal
            phaser.arriveAndAwaitAdvance();
            // first task, set the value 2 on every other node, except for 1338 which is set to 2^41
            // the idea is that the maxValue set will read the currentMax of 2, decide to update to 2^41 and write
            // that value, while the other thread will write 2^42 in the meantime. If that happens,
            // this thread would overwrite a new maxValue.
            for (int i = 0; i < nodeSize; i += 2) {
                builder.set(i, PrimitiveValues.create(i == 1338 ? 0x1p41 : 2.0));
            }
        });
        pool.execute(() -> {
            // wait for start signal
            phaser.arriveAndAwaitAdvance();
            // second task, sets the value 1 on every other node, except for 1337 which is set to 2^42
            // Depending on thread scheduling, the write for 2^42 might be overwritten by the first thread
            for (int i = 1; i < nodeSize; i += 2) {
                builder.set(i, PrimitiveValues.create(i == 1337 ? 0x1p42 : 1.0));
            }
        });

        phaser.arriveAndAwaitAdvance();

        pool.shutdown();
        pool.awaitTermination(10, TimeUnit.SECONDS);

        var properties = builder.build(nodeTranslator(nodeSize));
        for (int i = 0; i < nodeSize; i++) {
            var expected = i == 1338 ? 0x1p41 : i == 1337 ? 0x1p42 : i % 2 == 0 ? 2.0 : 1.0;
            assertEquals(expected, properties.doubleValue(i), "" + i);
        }
        assertEquals(nodeSize, properties.nodeCount());
        var maxPropertyValue = properties.getMaxDoublePropertyValue();
        assertTrue(maxPropertyValue.isPresent());

        // If write were correctly ordered, this is always true
        // If, however, the write to maxValue were to be non-atomic
        // e.g. `this.maxValue = Math.max(value, this.maxValue);`
        // this would occasionally be 2^41.
        assertEquals(1L << 42, maxPropertyValue.getAsDouble());
    }

    private static NodeTranslator nodeTranslator(long nodeCount) {
        return new IdentityNodeTranslator(nodeCount);
    }

    static NodePropertyValues createNodeProperties(
        long nodeCount,
        Object defaultValue,
        Consumer<NodePropertiesFromStoreBuilder> buildBlock
    ) {
        return createNodeProperties(nodeCount, DefaultValue.of(defaultValue), buildBlock);
    }

    static NodePropertyValues createNodeProperties(
        long nodeCount,
        DefaultValue defaultValue,
        Consumer<NodePropertiesFromStoreBuilder> buildBlock
    ) {
        var builder = NodePropertiesFromStoreBuilder.of(defaultValue, new Concurrency(1));
        buildBlock.accept(builder);
        return builder.build(nodeTranslator(nodeCount));
    }

    @Test
    void rebuildsAFloatVector() {
        var properties = buildProperties(DefaultValue.forFloatArray(), builder -> {
            builder.set(0, PrimitiveValues.floatVector(new float[]{1.0F, 2.0F, 3.0F}));
            builder.set(1, PrimitiveValues.floatVector(new float[]{4.0F, 5.0F, 6.0F}));
        });

        assertThat(properties.valueType()).isEqualTo(ValueType.FLOAT_VECTOR);
        assertThat(properties).isInstanceOf(VectorNodePropertyValues.class);
        assertThat(((VectorNodePropertyValues) properties).vectorDimension()).isEqualTo(3);
        assertThat(properties.floatArrayValue(0)).containsExactly(1.0F, 2.0F, 3.0F);
        assertThat(properties.floatArrayValue(1)).containsExactly(4.0F, 5.0F, 6.0F);
    }

    @Test
    void rebuildsADoubleVector() {
        var properties = buildProperties(
            DefaultValue.forDoubleArray(),
            builder -> builder.set(0, PrimitiveValues.doubleVector(new double[]{1.0D, 2.0D}))
        );

        assertThat(properties.valueType()).isEqualTo(ValueType.DOUBLE_VECTOR);
        assertThat(((VectorNodePropertyValues) properties).vectorDimension()).isEqualTo(2);
        assertThat(properties.doubleArrayValue(0)).containsExactly(1.0D, 2.0D);
    }

    @Test
    void aVectorWithOnlyEmptyValuesStaysAVector() {
        var properties = buildProperties(
            DefaultValue.forFloatArray(),
            builder -> builder.set(0, PrimitiveValues.floatVector(new float[0]))
        );

        assertThat(properties.valueType()).isEqualTo(ValueType.FLOAT_VECTOR);
    }

    private static Stream<Arguments> vectorsAndArrays() {
        return Stream.of(
            Arguments.of(
                PrimitiveValues.floatVector(new float[]{1F, 2F, 3F}),
                PrimitiveValues.floatVector(new float[]{1F, 2F}),
                PrimitiveValues.floatArray(new float[]{4F, 5F, 6F}),
                PrimitiveValues.floatArray(new float[]{4F, 5F}),
                ValueType.FLOAT_VECTOR,
                ValueType.FLOAT_ARRAY
            ),
            Arguments.of(
                PrimitiveValues.doubleVector(new double[]{1D, 2D, 3D}),
                PrimitiveValues.doubleVector(new double[]{1D, 2D}),
                PrimitiveValues.doubleArray(new double[]{4D, 5D, 6D}),
                PrimitiveValues.doubleArray(new double[]{4D, 5D}),
                ValueType.DOUBLE_VECTOR,
                ValueType.DOUBLE_ARRAY
            )
        );
    }

    @ParameterizedTest
    @MethodSource("vectorsAndArrays")
    void nullsBeforeTheFirstVectorDoNotFixTheDimension(
        GdsValue vector,
        GdsValue shorterVector,
        GdsValue array,
        GdsValue shorterArray,
        ValueType vectorType,
        ValueType arrayType
    ) {
        var properties = createNodeProperties(4, DefaultValue.DEFAULT, builder -> {
            builder.set(0, null);
            builder.set(1, GdsNoValue.NO_VALUE);
            builder.set(2, vector);
        });

        assertThat(properties.valueType()).isEqualTo(vectorType);
        assertThat(((VectorNodePropertyValues) properties).vectorDimension()).isEqualTo(3);
        assertThat(properties.hasValue(0)).isFalse();
        assertThat(properties.hasValue(1)).isFalse();
        assertThat(properties.hasValue(2)).isTrue();
        assertThat(properties.hasValue(3)).isFalse();
    }

    @ParameterizedTest
    @MethodSource("vectorsAndArrays")
    void aVectorOfAnotherDimensionAfterNullsIsRejected(
        GdsValue vector,
        GdsValue shorterVector,
        GdsValue array,
        GdsValue shorterArray,
        ValueType vectorType,
        ValueType arrayType
    ) {
        var builder = NodePropertiesFromStoreBuilder.of(DefaultValue.DEFAULT, new Concurrency(1));
        builder.set(0, null);
        builder.set(1, vector);

        assertThatThrownBy(() -> builder.set(2, shorterVector))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("Vector dimension mismatch. Expected 3, got 2");
    }

    @ParameterizedTest
    @MethodSource("vectorsAndArrays")
    void anArrayOfTheSameLengthAfterAVectorIsAccepted(
        GdsValue vector,
        GdsValue shorterVector,
        GdsValue array,
        GdsValue shorterArray,
        ValueType vectorType,
        ValueType arrayType
    ) {
        var properties = createNodeProperties(4, DefaultValue.DEFAULT, builder -> {
            builder.set(0, vector);
            builder.set(1, null);
            builder.set(2, array);
        });

        assertThat(properties.valueType()).isEqualTo(vectorType);
        assertThat(((VectorNodePropertyValues) properties).vectorDimension()).isEqualTo(3);
        assertThat(properties.hasValue(0)).isTrue();
        assertThat(properties.hasValue(1)).isFalse();
        assertThat(properties.hasValue(2)).isTrue();
    }

    @ParameterizedTest
    @MethodSource("vectorsAndArrays")
    void anArrayOfAnotherLengthAfterAVectorIsRejected(
        GdsValue vector,
        GdsValue shorterVector,
        GdsValue array,
        GdsValue shorterArray,
        ValueType vectorType,
        ValueType arrayType
    ) {
        var builder = NodePropertiesFromStoreBuilder.of(DefaultValue.DEFAULT, new Concurrency(1));
        builder.set(0, vector);

        assertThatThrownBy(() -> builder.set(1, shorterArray))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("Vector dimension mismatch. Expected 3, got 2");
    }

    @ParameterizedTest
    @MethodSource("vectorsAndArrays")
    void aVectorOfAnotherLengthAfterAnArrayIsAccepted(
        GdsValue vector,
        GdsValue shorterVector,
        GdsValue array,
        GdsValue shorterArray,
        ValueType vectorType,
        ValueType arrayType
    ) {
        var properties = createNodeProperties(4, DefaultValue.DEFAULT, builder -> {
            builder.set(0, null);
            builder.set(1, array);
            builder.set(2, GdsNoValue.NO_VALUE);
            builder.set(3, shorterVector);
        });

        assertThat(properties.valueType()).isEqualTo(arrayType);
        assertThat(properties.hasValue(0)).isFalse();
        assertThat(properties.hasValue(1)).isTrue();
        assertThat(properties.hasValue(2)).isFalse();
        assertThat(properties.hasValue(3)).isTrue();
    }

    @Test
    void aPropertyWithOnlyNullsAndAVectorDefaultIsAnArray() {
        var properties = createNodeProperties(3, DefaultValue.of(new double[]{1D, 2D, 3D}), builder -> {
            builder.set(0, null);
            builder.set(1, GdsNoValue.NO_VALUE);
        });

        assertThat(properties.valueType()).isEqualTo(ValueType.DOUBLE_ARRAY);
        assertThat(properties.dimension()).contains(3);
    }

    private static NodePropertyValues buildProperties(
        DefaultValue defaultValue,
        Consumer<NodePropertiesFromStoreBuilder> buildBlock
    ) {
        var builder = NodePropertiesFromStoreBuilder.of(defaultValue, new Concurrency(1));
        buildBlock.accept(builder);
        return builder.build(nodeTranslator(2));
    }
}
