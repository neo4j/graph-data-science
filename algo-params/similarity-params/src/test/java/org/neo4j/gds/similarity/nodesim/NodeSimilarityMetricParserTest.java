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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.HashMap;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.Mockito.mock;

class NodeSimilarityMetricParserTest {

    @Test
    void shouldThrowOnWrongMetric() {
        assertThatThrownBy(() -> NodeSimilarityMetricParser.parse("ovErLaPPPPP"))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("ovErLaPPPPP is not a valid metric");
    }

    @Test
    void shouldReturnSpecInputUnchanged() {
        var spec = mock(NodeSimilaritySpec.class);
        assertThat(NodeSimilarityMetricParser.parse(spec)).isSameAs(spec);
    }

    @Test
    void shouldParseDefaultTverskyMetric() {
        assertThat(NodeSimilarityMetricParser.parse("tversky_index").toString())
            .isEqualTo("TVERSKY_INDEX{alpha: 0.5, beta: 0.5}");
    }

    @Test
    void shouldParseTverskyParametersUsingNumberValues() {
        var input = Map.of("tversky_index", Map.of("alpha", 1L, "beta", 0.25F));

        var result = NodeSimilarityMetricParser.parse(input);

        assertThat(result.metric()).isEqualTo(NodeSimilarityMetric.TVERSKY_INDEX);
        assertThat(result.toString()).isEqualTo("TVERSKY_INDEX{alpha: 1.0, beta: 0.25}");
    }

    @Test
    void shouldParseDefaultMetricFromAnEmptyParameterMap() {
        assertThat(NodeSimilarityMetricParser.parse(Map.of("jaccard", Map.of())))
            .isSameAs(NodeSimilaritySpec.JACCARD);
    }

    @Test
    void shouldRejectNullInput() {
        assertThatThrownBy(() -> NodeSimilarityMetricParser.parse(null))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("Unsupported input type for `similarityMetric` parameter")
            .hasMessageContaining("null");
    }

    @Test
    void shouldRejectUnsupportedInputType() {
        assertThatThrownBy(() -> NodeSimilarityMetricParser.parse(new Object()))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("Unsupported input type for `similarityMetric` parameter")
            .hasMessageContaining("Object");
    }

    @Test
    void shouldAllowNullMetricMapValue() {
        var map = new HashMap<String, Object>();
        map.put("jaccard", null);
        assertThat(NodeSimilarityMetricParser.parse(map))
            .isSameAs(NodeSimilaritySpec.JACCARD);
    }

    @Test
    void shouldRejectNullTverskyParameterValue() {

        var parameters = new HashMap<String, Object>();
        parameters.put("alpha", null);
        parameters.put("beta",0.5);
        assertThatThrownBy(() -> NodeSimilarityMetricParser.parse(Map.of("tversky_index", parameters)))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("Illegal map configuration for the `similarityMetric` map");

    }

    @Test
    void shouldRejectEmptyMetricMap() {
        assertThatThrownBy(() -> NodeSimilarityMetricParser.parse(Map.of()))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("Expected a single key in the `similarityMetric` map");
    }

    @Test
    void shouldRejectMultipleMetrics() {
        var input = Map.of("jaccard", Map.of(), "cosine", Map.of());
        assertThatThrownBy(() -> NodeSimilarityMetricParser.parse(input))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("Expected a single key in the `similarityMetric` map");
    }

    @Test
    void shouldRejectNonStringMetricName() {
        assertThatThrownBy(() -> NodeSimilarityMetricParser.parse(Map.of(1, Map.of())))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("Expected a string as metric name in the `similarityMetric` map");
    }

    @Test
    void shouldRejectNonMapMetricParameters() {
        assertThatThrownBy(() -> NodeSimilarityMetricParser.parse(Map.of("jaccard", 1)))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("Expected a map as value for the metric but received: Integer.");
    }

    @Test
    void shouldRejectParametersForNonTverskyMetric() {
        var input = Map.of("jaccard", Map.of("unexpected", true));
        assertThatThrownBy(() -> NodeSimilarityMetricParser.parse(input))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("Illegal map configuration for the `similarityMetric` map");
    }

    @Test
    void shouldRejectMissingTverskyParameter() {
        var input = Map.of("tversky_index", Map.of("alpha", 0.2));
        assertThatThrownBy(() -> NodeSimilarityMetricParser.parse(input))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("Illegal map configuration for the `similarityMetric` map");
    }

    @Test
    void shouldRejectExtraTverskyParameter() {
        var input = Map.of("tversky_index", Map.of("alpha", 0.2, "beta", 0.3, "c", 0.4));
        assertThatThrownBy(() -> NodeSimilarityMetricParser.parse(input))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("Illegal map configuration for the `similarityMetric` map");
    }

    @Test
    void shouldRejectNonNumericTverskyParameter() {
        var input = Map.of("tversky_index", Map.of("alpha", "0.2", "beta", 0.3));
        assertThatThrownBy(() -> NodeSimilarityMetricParser.parse(input))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("Expected `alpha` and `beta` values to be numbers but were: String and Double respectively.");
    }

    static Stream<Arguments> metrics() {
        return Stream.of(
            arguments("CosiNe", NodeSimilaritySpec.COSINE),
            arguments("jaccard", NodeSimilaritySpec.JACCARD),
            arguments("OVERLAP", NodeSimilaritySpec.OVERLAP)
        );
    }

    @ParameterizedTest
    @MethodSource("metrics")
    void shouldParseDefaultMetricsCorrectly(String input, NodeSimilaritySpec expected) {
        var metric = NodeSimilarityMetricParser.parse(input);
        assertThat(metric).isSameAs(expected);
    }
}
