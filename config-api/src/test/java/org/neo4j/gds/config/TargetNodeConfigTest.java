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
package org.neo4j.gds.config;

import org.neo4j.gds.InputNode;
import org.junit.jupiter.api.Test;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodes.NodeStore;
import org.neo4j.gds.api.nodes.LabelInformation;
import org.neo4j.gds.api.nodes.NodeTranslator;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class TargetNodeConfigTest {

    @Test
    void shouldThrowForInvalidNode() {
        var config = mock(TargetNodeConfig.class);
        when(config.targetNode()).thenReturn(new InputNode(100L));

        var graphStore = mock(GraphStore.class);
        var nodeStore = mock(NodeStore.class);
        var nodeTranslator = mock(NodeTranslator.class);
        when(graphStore.nodes()).thenReturn(nodeStore);
        when(graphStore.nodeTranslator()).thenReturn(nodeTranslator);
        when(nodeTranslator.containsOriginalId(anyLong())).thenReturn(false);

        doCallRealMethod().when(config).validateTargetNode(graphStore, List.of(NodeLabel.of("Node")), List.of());
        assertThatThrownBy(
            () -> config.validateTargetNode(
                graphStore,
                List.of(NodeLabel.of("Node")),
                List.of()
            )
        )
            .hasMessageContaining("targetNode nodes do not exist in the in-memory graph: [100]");
    }

    @Test
    void shouldNotThrowForExistingNode() {
        var config = mock(TargetNodeConfig.class);
        when(config.targetNode()).thenReturn(new InputNode(100L));

        var graphStore = mock(GraphStore.class);
        var nodeStore = mock(NodeStore.class);
        var nodeTranslator = mock(NodeTranslator.class);
        when(graphStore.nodes()).thenReturn(nodeStore);
        when(graphStore.nodeTranslator()).thenReturn(nodeTranslator);
        when(nodeTranslator.containsOriginalId(anyLong())).thenReturn(true);
        when(nodeTranslator.toMappedNodeId(anyLong())).thenReturn(0L);
        var labelInformation = mock(LabelInformation.class);
        when(nodeStore.labelInformation()).thenReturn(labelInformation);
        when(labelInformation.nodeLabelsForNodeId(anyLong())).thenReturn(List.of(NodeLabel.of("Node")));


        doCallRealMethod().when(config).validateTargetNode(graphStore, List.of(NodeLabel.of("Node")), List.of());
        assertThatNoException().isThrownBy(
            () -> config.validateTargetNode(
                graphStore,
                List.of(NodeLabel.of("Node")),
                List.of()
            )
        );
    }


}
