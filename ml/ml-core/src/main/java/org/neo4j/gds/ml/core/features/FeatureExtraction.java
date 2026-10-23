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

import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.collections.ha.HugeObjectArray;
import org.neo4j.gds.mem.Estimate;
import org.neo4j.gds.ml.core.EmbeddingUtils;
import org.neo4j.gds.ml.core.batch.Batch;
import org.neo4j.gds.ml.core.functions.Constant;
import org.neo4j.gds.ml.core.tensor.Matrix;

import java.util.Collection;
import java.util.List;
import java.util.PrimitiveIterator;
import java.util.stream.Collectors;

import static java.lang.Math.max;
import static org.neo4j.gds.utils.StringFormatting.formatWithLocale;

/**
 * Responsible for extracting features into abstract consumers (FeatureConsumer).
 * Also contains logic for looping on graphs and batches and writing into
 * Matrices and HugeObjectArrays.
 */
public final class FeatureExtraction {

    private FeatureExtraction() {}

    public static void extract(
        long nodeId,
        long nodeOffset,
        List<FeatureExtractor> extractors,
        FeatureConsumer consumer
    ) {
        int offset = 0;
        for (FeatureExtractor extractor : extractors) {
            if (extractor instanceof ScalarFeatureExtractor) {
                consumer.acceptScalar(nodeOffset, offset, ((ScalarFeatureExtractor) extractor).extract(nodeId));
            } else if (extractor instanceof ArrayFeatureExtractor) {
                consumer.acceptArray(nodeOffset, offset, ((ArrayFeatureExtractor) extractor).extract(nodeId));
            } else {
                throw new IllegalStateException("Only ScalarFeatureExtractor and ArrayFeatureExtractor are handled");
            }
            offset += extractor.dimension();
        }
    }

    public static Constant<Matrix> extract(Batch batch, List<FeatureExtractor> extractors) {
        int rows = batch.size();
        int cols = featureCount(extractors);
        double[] features = new double[rows * cols];
        FeatureConsumer featureConsumer = new FeatureConsumer() {
            @Override
            public void acceptScalar(long nodeOffset, int offset, double value) {
                features[(int)nodeOffset * cols + offset] = value;
            }

            @Override
            public void acceptArray(long nodeOffset, int offset, double[] values) {
                System.arraycopy(values, 0, features, (int)nodeOffset * cols + offset, values.length);
            }
        };
        int nodeOffset = 0;

        PrimitiveIterator.OfLong batchIterator = batch.elementIds();

        while (batchIterator.hasNext()) {
            long nodeId = batchIterator.nextLong();
            extract(nodeId, nodeOffset++, extractors, featureConsumer);
        }

        return Constant.matrix(features, rows, cols);
    }

    public static HugeObjectArray<double[]> extract(
        Graph graph,
        List<FeatureExtractor> extractors,
        HugeObjectArray<double[]> features
    ) {
        int featureCount = featureCount(extractors);
        features.setAll(i -> new double[featureCount]);
        var featureConsumer = new HugeObjectArrayFeatureConsumer(features);
        graph.forEachNode(nodeId -> {
            extract(nodeId, nodeId, extractors, featureConsumer);
            return true;
        });
        return features;
    }

    public static int featureCount(Graph graph, NodeTranslator nodeTranslator, Collection<String> featureProperties) {
        return featureCount(propertyExtractors(graph, nodeTranslator, featureProperties));
    }

    public static int featureCount(Collection<FeatureExtractor> extractors) {
        return extractors.stream().mapToInt(FeatureExtractor::dimension).sum();
    }

    public static List<FeatureExtractor> propertyExtractors(
        Graph graph,
        NodeTranslator nodeTranslator,
        Collection<String> featureProperties
    ) {
        return propertyExtractors(graph, nodeTranslator, featureProperties, 0);
    }

    public static List<FeatureExtractor> propertyExtractors(
        Graph graph,
        NodeTranslator nodeTranslator,
        Collection<String> featureProperties,
        long initNodeId
    ) {
        return featureProperties.stream()
            .map(propertyKey -> {
                var property = graph.nodeProperties(propertyKey);
                var propertyType = property.valueType();
                switch (propertyType) {
                    case DOUBLE_ARRAY, FLOAT_ARRAY, DOUBLE_VECTOR, FLOAT_VECTOR -> {
                        var propertyValues = EmbeddingUtils.getCheckedDoubleArrayNodeProperty(
                            graph,
                            nodeTranslator,
                            propertyKey,
                            initNodeId
                        );
                        return new ArrayPropertyExtractor(propertyValues.length, graph, nodeTranslator, propertyKey);
                    }
                    case LONG_ARRAY -> {
                        var propertyValues = EmbeddingUtils.getCheckedLongArrayNodeProperty(
                            graph,
                            nodeTranslator,
                            propertyKey,
                            initNodeId
                        );
                        return new LongArrayPropertyExtractor(propertyValues.length, graph, nodeTranslator, propertyKey);
                    }
                    case DOUBLE, LONG -> {
                        return new ScalarPropertyExtractor(graph, nodeTranslator, propertyKey);
                    }
                    case null, default -> throw new IllegalStateException(formatWithLocale(
                        "Unknown ValueType %s",
                        propertyType
                    ));
                }
            }).collect(Collectors.toList());
    }

    public static int featureCountWithBias(Graph graph, NodeTranslator nodeTranslator, List<String> featureProperties) {
        var featureExtractors = propertyExtractors(graph, nodeTranslator, featureProperties);
        featureExtractors.add(new BiasFeature());
        return featureCount(featureExtractors);
    }

    public static long memoryUsageInBytes(int numberOfFeatures) {
        long sizeIfAllScalars = numberOfFeatures * Estimate.sizeOfInstance(ScalarPropertyExtractor.class);
        long sizeIfAllArrays = numberOfFeatures * Estimate.sizeOfInstance(ArrayPropertyExtractor.class);
        return max(sizeIfAllScalars, sizeIfAllArrays); // they are identical :shrug:
    }
}
