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
package org.neo4j.gds.scaleproperties;

import org.jetbrains.annotations.Nullable;
import org.neo4j.gds.Algorithm;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.api.properties.nodes.DoubleNodePropertyValues;
import org.neo4j.gds.api.properties.nodes.NodePropertyValues;
import org.neo4j.gds.collections.ha.HugeObjectArray;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.concurrency.RunWithConcurrency;
import org.neo4j.gds.core.utils.partition.PartitionUtils;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.scaling.scale.ArrayScaler;
import org.neo4j.gds.scaling.scale.ScalarScaler;
import org.neo4j.gds.scaling.scale.Scaler;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.function.DoubleSupplier;
import java.util.function.IntSupplier;
import java.util.function.LongConsumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.neo4j.gds.utils.StringFormatting.formatWithLocale;

/**
 * This algorithm takes as input a list of node property names and a scaler.
 * It applies the scaler to the node property values, respectively, and outputs a single node property.
 * The output node property values are lists of the same size as the input lists, and contain the scaled values
 * of the input node properties.
 */
public class ScaleProperties implements Algorithm<ScalePropertiesResult> {

    private final ProgressTracker progressTracker;
    private final TerminationFlag terminationFlag;
    private final Graph graph;
    private final NodeTranslator nodeTranslator;
    private final ScalePropertiesParameters params;
    private final ExecutorService executor;
    private final Concurrency concurrency;

    public ScaleProperties(
        Graph graph,
        NodeTranslator nodeTranslator,
        ScalePropertiesParameters params,
        ProgressTracker progressTracker,
        ExecutorService executor,
        TerminationFlag terminationFlag
    ) {
        this.progressTracker = progressTracker;
        this.terminationFlag = terminationFlag;
        this.graph = graph;
        this.nodeTranslator = nodeTranslator;
        this.params = params;
        this.executor = executor;
        this.concurrency = params.concurrency();
    }

    @Override
    public ScalePropertiesResult compute() {
        progressTracker.beginSubTask(/*ScaleProperties*/);
        var scaledProperties = HugeObjectArray.newArray(double[].class, graph.nodeCount());

        // Create a Scaler for each input property
        // Array properties are unrolled into multiple scalers
        progressTracker.beginSubTask(/*Prepare scalers*/);
        var scalers = params.nodeProperties().stream()
            .map(this::prepareScalers)
            .toList();
        progressTracker.endSubTask(/*Prepare scalers*/);

        var scalerStatistics = IntStream
            .range(0, scalers.size())
            .boxed()
            .collect(Collectors.toMap(params.nodeProperties()::get, i -> scalers.get(i).statistics()));

        var outputArrayLength = scalers.stream().mapToInt(Scaler::dimension).sum();
        initializeArrays(scaledProperties, outputArrayLength);

        // Apply scalers to all properties
        progressTracker.beginSubTask(/*Scale properties*/);
        var resultIndex = 0;
        for (var scaler : scalers) {
            scaleProperty(scaledProperties, scaler, resultIndex);
            resultIndex += scaler.dimension();
        }
        progressTracker.endSubTask(/*Scale properties*/);

        progressTracker.endSubTask(/*ScaleProperties*/);
        return new ScalePropertiesResult(scaledProperties, scalerStatistics);
    }

    private void initializeArrays(HugeObjectArray<double[]> scaledProperties, int propertyCount) {
        var tasks = PartitionUtils.rangePartition(
            concurrency,
            graph.nodeCount(),
            (partition) -> (Runnable) () -> partition.consume((nodeId) -> scaledProperties.set(
                nodeId,
                new double[propertyCount]
            )),
            Optional.empty()
        );
        RunWithConcurrency.builder()
            .concurrency(concurrency)
            .tasks(tasks)
            .executor(executor)
            .terminationFlag(terminationFlag)
            .run();
    }

    private void scaleProperty(HugeObjectArray<double[]> scaledProperties, Scaler scaler, int index) {
        var strategy = selectPropertyScalerStrategy(scaledProperties, scaler, index);
        var tasks = PartitionUtils.rangePartition(
            concurrency,
            graph.nodeCount(),
            partition -> (Runnable) () -> {
                partition.consume(strategy);
                progressTracker.onProgress(partition.nodeCount());
            },
            Optional.empty()
        );
        RunWithConcurrency.builder()
            .concurrency(concurrency)
            .tasks(tasks)
            .executor(executor)
            .terminationFlag(terminationFlag)
            .run();
    }

    /**
     * If the property is a list property, we will use an optimised code path here.
     */
    private LongConsumer selectPropertyScalerStrategy(
        HugeObjectArray<double[]> scaledProperties,
        Scaler scaler,
        int index
    ) {
        if (scaler instanceof ArrayScaler) {
            return nodeId -> ((ArrayScaler) scaler).scaleProperty(nodeId, scaledProperties.get(nodeId), index);
        } else {
            return nodeId -> scaledProperties.get(nodeId)[index] = scaler.scaleProperty(nodeId);
        }
    }

    private Scaler prepareScalers(String propertyName) {
        var scalerVariant = params.scaler();
        var nodeProperties = graph.nodeProperties(propertyName);

        if (nodeProperties == null) {
            throw new IllegalArgumentException(formatWithLocale(
                "Node property `%s` not found in graph with node properties: %s",
                propertyName,
                graph.availableNodeProperties()
            ));
        }

        int dimension = nodeProperties.dimension().orElseThrow(/* already validated in config */);
        List<ScalarScaler> elementScalers;

        switch (nodeProperties.valueType()) {
            case LONG, DOUBLE -> {
                return scalerVariant.create(
                    nodeProperties,
                    graph.nodeCount(),
                    concurrency,
                    progressTracker,
                    executor
                );
            }
            case LONG_ARRAY -> {
                elementScalers = IntStream.range(0, dimension)
                    .mapToObj(idx -> scalerVariant.create(
                        transformLongArrayEntryToDoubleProperty(propertyName, nodeProperties, dimension, idx),
                        graph.nodeCount(),
                        concurrency,
                        progressTracker,
                        executor
                    )).collect(Collectors.toList());
                return new ArrayScaler(elementScalers, progressTracker);
            }
            case FLOAT_ARRAY, FLOAT_VECTOR -> {
                elementScalers = IntStream.range(0, dimension)
                    .mapToObj(idx -> scalerVariant.create(
                        transformFloatArrayEntryToDoubleProperty(propertyName, nodeProperties, dimension, idx),
                        graph.nodeCount(),
                        concurrency,
                        progressTracker,
                        executor
                    )).collect(Collectors.toList());
                return new ArrayScaler(elementScalers, progressTracker);
            }
            case DOUBLE_ARRAY, DOUBLE_VECTOR -> {
                elementScalers = IntStream.range(0, dimension)
                    .mapToObj(idx -> scalerVariant.create(
                        transformDoubleArrayEntryToDoubleProperty(propertyName, nodeProperties, dimension, idx),
                        graph.nodeCount(),
                        concurrency,
                        progressTracker,
                        executor
                    )).collect(Collectors.toList());
                return new ArrayScaler(elementScalers, progressTracker);
            }
            case UNKNOWN -> {
            }
        }

        throw new UnsupportedOperationException(formatWithLocale(
            "Scaling node property `%s` of type `%s` is not supported",
            propertyName,
            nodeProperties.valueType().cypherName()
        ));
    }

    private DoubleNodePropertyValues transformFloatArrayEntryToDoubleProperty(
        String propertyName,
        NodePropertyValues property,
        int dimension,
        int idx
    ) {
        return new DoubleNodePropertyValues() {
            @Override
            public double doubleValue(long nodeId) {
                var propertyValue = property.floatArrayValue(nodeId);

                return new MissingArrayHandler(
                    dimension,
                    propertyName,
                    nodeId,
                    nodeTranslator
                ).doubleValue(
                    propertyValue,
                    () -> propertyValue.length,
                    idx,
                    () -> propertyValue[idx]
                );
            }

            @Override
            public long nodeCount() {
                return property.nodeCount();
            }
        };
    }

    private DoubleNodePropertyValues transformDoubleArrayEntryToDoubleProperty(
        String propertyName,
        NodePropertyValues property,
        int dimension,
        int idx
    ) {
        return new DoubleNodePropertyValues() {
            @Override
            public double doubleValue(long nodeId) {
                var propertyValue = property.doubleArrayValue(nodeId);

                return new MissingArrayHandler(
                    dimension,
                    propertyName,
                    nodeId,
                    nodeTranslator
                ).doubleValue(
                    propertyValue,
                    () -> propertyValue.length,
                    idx,
                    () -> propertyValue[idx]
                );
            }

            @Override
            public long nodeCount() {
                return property.nodeCount();
            }
        };
    }

    private DoubleNodePropertyValues transformLongArrayEntryToDoubleProperty(
        String propertyName,
        NodePropertyValues property,
        int dimension,
        int idx
    ) {
        return new DoubleNodePropertyValues() {
            @Override
            public double doubleValue(long nodeId) {
                var propertyValue = property.longArrayValue(nodeId);

                return new MissingArrayHandler(
                    dimension,
                    propertyName,
                    nodeId,
                    nodeTranslator
                ).doubleValue(
                    propertyValue,
                    () -> propertyValue.length,
                    idx,
                    () -> propertyValue[idx]
                );
            }

            @Override
            public long nodeCount() {
                return property.nodeCount();
            }
        };
    }

    private static final class MissingArrayHandler {

        private final int dimension;
        private final String propertyName;
        private final long nodeId;
        private final NodeTranslator nodeTranslator;

        private MissingArrayHandler(
            int dimension,
            String propertyName,
            long nodeId,
            NodeTranslator nodeTranslator
        ) {
            this.dimension = dimension;
            this.propertyName = propertyName;
            this.nodeId = nodeId;
            this.nodeTranslator = nodeTranslator;
        }

        double doubleValue(@Nullable Object array, IntSupplier arrayLengthSupplier, int idx, DoubleSupplier valueAtIndex) {
            // missing the array altogether
            if (array == null) {
                return Double.NaN;
            }
            var arrayLength = arrayLengthSupplier.getAsInt();
            // array is not of expected dimension
            if (arrayLength != dimension) {
                throw createInvalidArrayException(
                    propertyName,
                    dimension,
                    nodeId,
                    arrayLength
                );
            }
            // array has lower dimension than expected; backfill with NaN on the right
            if (idx >= arrayLength) {
                return Double.NaN;
            }

            // OK it seems safe now to index the array
            return valueAtIndex.getAsDouble();
        }

        private IllegalArgumentException createInvalidArrayException(
            String propertyName,
            int dimension,
            long nodeId,
            int actualLength
        ) {
            return new IllegalArgumentException(formatWithLocale(
                "For scaling property `%s` expected array of length %d but got length %d for node %d",
                propertyName,
                dimension,
                actualLength,
                nodeTranslator.toOriginalNodeId(nodeId)
            ));
        }
    }
}
