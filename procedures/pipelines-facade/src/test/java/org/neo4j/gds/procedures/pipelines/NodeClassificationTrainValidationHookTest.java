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
package org.neo4j.gds.procedures.pipelines;

import org.junit.jupiter.api.Test;
import org.neo4j.gds.ElementProjection;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.extension.GdlExtension;
import org.neo4j.gds.extension.GdlGraph;
import org.neo4j.gds.extension.Inject;
import org.neo4j.gds.ml.pipeline.nodePipeline.classification.train.NodeClassificationPipelineTrainConfig;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@GdlExtension
class NodeClassificationTrainValidationHookTest {

    @GdlGraph(graphNamePrefix = "integer")
    private static final String INTEGER_GRAPH = "CREATE (:N {target: 0}), (:N {target: 1})";

    @GdlGraph(graphNamePrefix = "float")
    private static final String FLOAT_GRAPH = "CREATE (:N {target: 0.0}), (:N {target: 1.0})";

    @Inject
    private GraphStore integerGraphStore;

    @Inject
    private GraphStore floatGraphStore;

    @Test
    void acceptsIntegerTargetProperty() {
        var hook = new NodeClassificationTrainValidationHook(config("target"));

        assertThatNoException().isThrownBy(() -> {
            hook.onGraphStoreLoaded(integerGraphStore);
            hook.onGraphLoaded(integerGraphStore.getGraph(integerGraphStore.nodeLabels()));
        });
    }

    @Test
    void rejectsMissingTargetProperty() {
        var hook = new NodeClassificationTrainValidationHook(config("missing"));

        assertThatIllegalArgumentException()
            .isThrownBy(() -> hook.onGraphStoreLoaded(integerGraphStore))
            .withMessageContaining("Target property `missing` not found in graph with node properties:");
    }

    @Test
    void rejectsUnknownTargetNodeLabels() {
        var hook = new NodeClassificationTrainValidationHook(config("target", List.of("NONEXISTENT")));

        assertThatIllegalArgumentException()
            .isThrownBy(() -> hook.onGraphStoreLoaded(integerGraphStore))
            .withMessageContaining("Could not find the specified `nodeLabels` of ['NONEXISTENT']");
    }

    @Test
    void rejectsFloatTargetProperty() {
        var hook = new NodeClassificationTrainValidationHook(config("target"));

        hook.onGraphStoreLoaded(floatGraphStore);

        assertThatIllegalArgumentException()
            .isThrownBy(() -> hook.onGraphLoaded(floatGraphStore.getGraph(floatGraphStore.nodeLabels())))
            .withMessageContaining(
                "Node Classification requires the target property `target` to be of type Integer, but it is of type Float."
            );
    }

    private static NodeClassificationPipelineTrainConfig config(String targetProperty) {
        return config(targetProperty, List.of(ElementProjection.PROJECT_ALL));
    }

    private static NodeClassificationPipelineTrainConfig config(String targetProperty, List<String> targetNodeLabels) {
        var config = mock(NodeClassificationPipelineTrainConfig.class);
        when(config.targetProperty()).thenReturn(targetProperty);
        when(config.targetNodeLabels()).thenReturn(targetNodeLabels);
        return config;
    }
}
