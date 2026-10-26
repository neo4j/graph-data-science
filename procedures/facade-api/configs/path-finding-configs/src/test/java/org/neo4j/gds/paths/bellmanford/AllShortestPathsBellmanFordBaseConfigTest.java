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
package org.neo4j.gds.paths.bellmanford;

import org.neo4j.gds.InputNode;
import org.neo4j.gds.TranslatedInputNode;
import org.junit.jupiter.api.Test;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.core.concurrency.Concurrency;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

class AllShortestPathsBellmanFordBaseConfigTest {

    @Test
    void toParameters() {
        var configMock = spy(AllShortestPathsBellmanFordBaseConfig.class);
        when(configMock.sourceNode()).thenReturn(new InputNode(1L));
        when(configMock.trackNegativeCycles()).thenReturn(true);
        when(configMock.trackPaths()).thenReturn(false);
        when(configMock.concurrency()).thenReturn(new Concurrency(4));

        var nodeTranslator = mock(NodeTranslator.class);
        when(nodeTranslator.toMappedNodeId(1L)).thenReturn(42L);

        assertThat(configMock.toParameters(nodeTranslator))
            .isEqualTo(new BellmanFordParameters(new TranslatedInputNode(42), true, false, new Concurrency(4)));
    }

}
