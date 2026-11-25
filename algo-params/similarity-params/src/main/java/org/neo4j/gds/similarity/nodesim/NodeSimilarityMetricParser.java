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
package org.neo4j.gds.similarity.nodesim;

import java.util.Locale;
import java.util.Map;

import static org.neo4j.gds.utils.StringFormatting.formatWithLocale;

public interface NodeSimilarityMetricParser {

    static NodeSimilaritySpec parse(Object userInput) {
        if (userInput instanceof NodeSimilaritySpec) {
            return (NodeSimilaritySpec) userInput;
        } else if (userInput instanceof String stringInput) {
            return metricToSpec(stringToSpec(stringInput));
        } else if (userInput instanceof Map<?, ?> mapInput) {
            return valueOfMap(mapInput);
        }
        throw new IllegalArgumentException(
            formatWithLocale("Unsupported input type for `similarityMetric` parameter : Expected String/Map but received %s.", typeName(userInput))
        );
    }

    private static NodeSimilaritySpec valueOfMap(Map<?, ?> userInput) {
        if (userInput.size() != 1) {
            throw new IllegalArgumentException("Expected a single key in the `similarityMetric` map");
        }
        var entry = userInput.entrySet().iterator().next(); //todo: what?
        if (!(entry.getKey() instanceof String metricName)) {
            throw new IllegalArgumentException("Expected a string as metric name in the `similarityMetric` map");
        }
        var metric = stringToSpec(metricName);
        var value = entry.getValue();
        if (value == null){
            return metricToSpec(metric);
        }
        if (!(value instanceof Map<?, ?> parameterValues)) {
            throw new IllegalArgumentException(
                formatWithLocale("Expected a map as value for the metric but received: %s.", typeName(value))
            );
        }
        if (parameterValues.isEmpty()) {
            return metricToSpec(metric);
        }
        if (metric != NodeSimilarityMetric.TVERSKY_INDEX
            || parameterValues.size() != 2
            || !parameterValues.containsKey("alpha")
            || !parameterValues.containsKey("beta")
            || parameterValues.get("alpha") == null
            || parameterValues.get("beta") == null
        ) {
            throw new IllegalArgumentException("Illegal map configuration for the `similarityMetric` map");
        }

        var aValue = parameterValues.get("alpha");
        var bValue = parameterValues.get("beta");
        if (!(aValue instanceof Number aNumber && aNumber.doubleValue() >= 0 && bValue instanceof Number bNumber && bNumber.doubleValue() >= 0)) {
            throw new IllegalArgumentException(
                formatWithLocale(
                    "Expected `alpha` and `beta` values to be non-negative numbers but were: %s and %s respectively.",
                    typeName(aValue),
                    typeName(bValue)
                )
            );
        }
        return new TverskyIndexSpec(aNumber.doubleValue(), bNumber.doubleValue());
    }

    private static NodeSimilarityMetric stringToSpec(String userInput) {
        String userInputInCaps = userInput.toUpperCase(Locale.ROOT);
        return switch (userInputInCaps) {
            case "JACCARD" -> NodeSimilarityMetric.JACCARD;
            case "OVERLAP" -> NodeSimilarityMetric.OVERLAP;
            case "COSINE" -> NodeSimilarityMetric.COSINE;
            case "TVERSKY_INDEX" -> NodeSimilarityMetric.TVERSKY_INDEX;
            default ->
                throw new IllegalArgumentException(userInput + " is not a valid metric. Available metrics include Jaccard, Overlap, Cosine, and Tversky Index");

        };
    }

    private static String typeName(Object value) {
        return value == null ? "null" : value.getClass().getSimpleName();
    }

    private static NodeSimilaritySpec metricToSpec(NodeSimilarityMetric metric) {
        return switch (metric) {
            case JACCARD -> NodeSimilaritySpec.JACCARD;
            case OVERLAP -> NodeSimilaritySpec.OVERLAP;
            case COSINE -> NodeSimilaritySpec.COSINE;
            case TVERSKY_INDEX -> throw new IllegalArgumentException("Tversky index requires `alpha` and `beta` to be specified");
        };
    }

    static String toString(NodeSimilaritySpec spec) {
        return spec.toString();
    }

}
