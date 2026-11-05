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

import org.junit.jupiter.api.Test;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.core.utils.IdMaps;

import static org.assertj.core.api.Assertions.assertThat;

class DirectIdMapTest {

    @Test
    void shouldConvertToMultiLabelWhenAddingNodeLabel() {
        var idMap = IdMaps.identity(3);
        var newLabel = NodeLabel.of("New");

        idMap.addNodeLabel(newLabel);
        idMap.labelInformation().addNodeIdToLabel(1, newLabel);

        assertThat(idMap.labelInformation().isSingleLabel()).isFalse();
        assertThat(idMap.labelInformation().availableNodeLabels())
            .containsExactlyInAnyOrder(NodeLabel.ALL_NODES, newLabel);
        assertThat(idMap.labelInformation().nodeLabelsForNodeId(0)).containsExactly(NodeLabel.ALL_NODES);
        assertThat(idMap.labelInformation().nodeLabelsForNodeId(1))
            .containsExactlyInAnyOrder(NodeLabel.ALL_NODES, newLabel);
        assertThat(idMap.labelInformation().hasLabel(1, newLabel)).isTrue();
        assertThat(idMap.labelInformation().nodeCountForLabel(newLabel)).isEqualTo(1);
    }
}
