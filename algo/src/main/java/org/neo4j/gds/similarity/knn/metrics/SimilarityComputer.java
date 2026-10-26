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
package org.neo4j.gds.similarity.knn.metrics;

import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.nodeproperties.ValueType;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.api.properties.nodes.NodePropertyValues;
import org.neo4j.gds.similarity.knn.KnnNodePropertySpec;
import org.neo4j.gds.similarity.knn.metrics.LongArrayPropertySimilarityComputer.SortedLongArrayPropertyValues;

import java.util.List;

import static org.neo4j.gds.utils.StringFormatting.formatWithLocale;

public interface SimilarityComputer {

    default double safeSimilarity(long firstNodeId, long secondNodeId) {
        double similarity = similarity(firstNodeId, secondNodeId);
        return Double.isFinite(similarity) ? similarity : 0.0;
    }

    double similarity(long firstNodeId, long secondNodeId);

    boolean isSymmetric();

    static SimilarityComputer ofProperties(
        Graph graph,
        NodeTranslator nodeTranslator,
        List<KnnNodePropertySpec> knnNodeProperties
    ) {
        if (knnNodeProperties.size() == 1) {
            return ofProperty(graph, nodeTranslator, knnNodeProperties.get(0));
        }
        return new CombinedSimilarityComputer(graph, nodeTranslator, knnNodeProperties);
    }

    static SimilarityComputer ofProperty(Graph graph, NodeTranslator nodeTranslator, KnnNodePropertySpec knnNodePropertySpec) {
        var propertyName = knnNodePropertySpec.name();
        var nodeProperties = graph.nodeProperties(propertyName);

        if (knnNodePropertySpec.metric() == SimilarityMetric.DEFAULT) {
            knnNodePropertySpec.setMetric(SimilarityMetric.defaultMetricForType(nodeProperties.valueType()));
        }
        return ofProperty(nodeTranslator, propertyName, nodeProperties, knnNodePropertySpec.metric());
    }

    static SimilarityComputer ofProperty(NodeTranslator nodeTranslator, String propertyName, NodePropertyValues nodePropertyValues) {
        return ofProperty(nodeTranslator, propertyName,
            nodePropertyValues, SimilarityMetric.defaultMetricForType(nodePropertyValues.valueType()));
    }

    static SimilarityComputer ofProperty(
        NodeTranslator nodeTranslator,
        String name,
        NodePropertyValues properties,
        SimilarityMetric defaultSimilarityMetric
    ) {
        return switch (properties.valueType()) {
            case LONG -> ofLongProperty(properties);
            case DOUBLE -> ofDoubleProperty(properties);
            case DOUBLE_ARRAY, DOUBLE_VECTOR -> ofDoubleArrayProperty(
                name,
                NullCheckingNodePropertyValues.create(properties, name, nodeTranslator),
                defaultSimilarityMetric
            );
            case FLOAT_ARRAY, FLOAT_VECTOR -> ofFloatArrayProperty(
                name,
                NullCheckingNodePropertyValues.create(properties, name, nodeTranslator),
                defaultSimilarityMetric
            );
            case LONG_ARRAY -> ofLongArrayProperty(
                name,
                new SortedLongArrayPropertyValues(NullCheckingNodePropertyValues.create(properties, name, nodeTranslator)),
                defaultSimilarityMetric
            );
            default -> throw new IllegalArgumentException(formatWithLocale(
                "The property [%s] has an unsupported type [%s].",
                name,
                properties.valueType()
            ));
        };
    }

    static SimilarityComputer ofDoubleProperty(NodePropertyValues nodePropertyValues) {
        return new DoublePropertySimilarityComputer(nodePropertyValues);
    }

    static SimilarityComputer ofLongProperty(NodePropertyValues nodePropertyValues) {
        return new LongPropertySimilarityComputer(nodePropertyValues);
    }

    static SimilarityComputer ofFloatArrayProperty(String name, NodePropertyValues properties, SimilarityMetric metric) {
        return switch (metric) {
            case COSINE -> new FloatArrayPropertySimilarityComputer(properties, Cosine::floatMetric);
            case EUCLIDEAN -> new FloatArrayPropertySimilarityComputer(properties, Euclidean::floatMetric);
            case PEARSON -> new FloatArrayPropertySimilarityComputer(properties, Pearson::floatMetric);
            default -> throw unsupportedSimilarityMetric(name, properties.valueType(), metric);
        };
    }

    static SimilarityComputer ofDoubleArrayProperty(
        String propertyName,
        NodePropertyValues nodePropertyValues,
        SimilarityMetric similarityMetric
    ) {
        return switch (similarityMetric) {
            case COSINE -> new DoubleArrayPropertySimilarityComputer(nodePropertyValues, Cosine::doubleMetric);
            case EUCLIDEAN -> new DoubleArrayPropertySimilarityComputer(nodePropertyValues, Euclidean::doubleMetric);
            case PEARSON -> new DoubleArrayPropertySimilarityComputer(nodePropertyValues, Pearson::doubleMetric);
            default -> throw unsupportedSimilarityMetric(
                propertyName,
                nodePropertyValues.valueType(),
                similarityMetric
            );
        };
    }

    static SimilarityComputer ofLongArrayProperty(String propertyName, NodePropertyValues nodePropertyValues, SimilarityMetric similarityMetric) {
        return switch (similarityMetric) {
            case JACCARD -> new LongArrayPropertySimilarityComputer(nodePropertyValues, Jaccard::metric);
            case OVERLAP -> new LongArrayPropertySimilarityComputer(nodePropertyValues, Overlap::metric);
            default -> throw unsupportedSimilarityMetric(
                propertyName,
                nodePropertyValues.valueType(),
                similarityMetric
            );
        };
    }

    static IllegalArgumentException unsupportedSimilarityMetric(
        String propertyName,
        ValueType valueType,
        SimilarityMetric similarityMetric
    ) {
        return new IllegalArgumentException(
            formatWithLocale(
                "Similarity metric [%s] is not supported for property [%s] of type [%s].",
                propertyName,
                similarityMetric,
                valueType
            )
        );
    }
}
