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
package org.neo4j.gds.paths.astar.config;

import org.neo4j.gds.TranslatedInputNode;
import org.neo4j.gds.InputNode;
import org.junit.jupiter.api.Test;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.paths.astar.AStarParameters;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

class ShortestPathAStarBaseConfigTest {

    @Test
    void toParameters() {
        var configMock = spy(ShortestPathAStarBaseConfig.class);
        when(configMock.longitudeProperty()).thenReturn("a");
        when(configMock.latitudeProperty()).thenReturn("b");
        when(configMock.sourceNode()).thenReturn(new InputNode(1L));
        when(configMock.targetNode()).thenReturn(new InputNode(2L));
        when(configMock.concurrency()).thenReturn(new Concurrency(4));

        var nodeTranslator = mock(NodeTranslator.class);
        when(nodeTranslator.toMappedNodeId(1L)).thenReturn(42L);
        when(nodeTranslator.toMappedNodeId(2L)).thenReturn(43L);

        assertThat(configMock.toParameters(nodeTranslator))
            .isEqualTo(
                new AStarParameters(
                    "a",
                    "b",
                    new TranslatedInputNode(42),
                    new TranslatedInputNode(43),
                    new Concurrency(4)
                )
            );
    }
}
