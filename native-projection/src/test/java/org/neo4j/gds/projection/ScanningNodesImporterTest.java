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
package org.neo4j.gds.projection;

import org.junit.jupiter.api.Test;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.core.GraphDimensions;
import org.neo4j.gds.core.TokenElementIdentifierMap;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.gds.core.GraphDimensions.NO_SUCH_LABEL;

class ScanningNodesImporterTest {

    @Test
    void shouldComputeEmptyAvailableNodeLabelsFromDimensionsWithoutNodeLabels() {
        var dimFromNodeCountOnly = GraphDimensions.of(19);
        assertThat(ScanningNodesImporter.availableNodeLabelsFromDimensions(dimFromNodeCountOnly)).isEmpty();

        var dimFromNodeAndRelCount = GraphDimensions.of(19, 33);
        assertThat(ScanningNodesImporter.availableNodeLabelsFromDimensions(dimFromNodeAndRelCount)).isEmpty();

        var emptyTokenNodeLabelMap = TokenElementIdentifierMap.builderForNodeLabelTokenMap().build();
        var dimFromNodeAndRelCountButEmptyTokenNodeLabelMapping = GraphDimensions.builder()
            .nodeCount(19).relationshipCounts(Map.of(RelationshipType.ALL_RELATIONSHIPS, 33L))
            .tokenNodeLabelMapping(emptyTokenNodeLabelMap).build();
        assertThat(ScanningNodesImporter.availableNodeLabelsFromDimensions(
            dimFromNodeAndRelCountButEmptyTokenNodeLabelMapping)).isEmpty();
    }

    @Test
    void shouldComputeEmptyStarNodesLabelMappingFromDimensionsWithoutNodeLabels() {
        var dimFromNodeCountOnly = GraphDimensions.of(19);
        assertThat(ScanningNodesImporter.starNodeLabelMappings(dimFromNodeCountOnly)).isEmpty();

        var dimFromNodeAndRelCount = GraphDimensions.of(19, 33);
        assertThat(ScanningNodesImporter.starNodeLabelMappings(dimFromNodeAndRelCount)).isEmpty();

        var emptyTokenNodeLabelMap = TokenElementIdentifierMap.builderForNodeLabelTokenMap().build();
        var dimFromNodeAndRelCountButEmptyTokenNodeLabelMapping = GraphDimensions.builder()
            .nodeCount(19).relationshipCounts(Map.of(RelationshipType.ALL_RELATIONSHIPS, 33L))
            .tokenNodeLabelMapping(emptyTokenNodeLabelMap).build();
        assertThat(ScanningNodesImporter.starNodeLabelMappings(
            dimFromNodeAndRelCountButEmptyTokenNodeLabelMapping)).isEmpty();
    }

    @Test
    void shouldComputeExistingAvailableNodeLabelsFromDimensionsWithNodeLabel() {
        var label = NodeLabel.of("Hej");
        var tokenNodeLabelMapBuilder = TokenElementIdentifierMap.builderForNodeLabelTokenMap();
        tokenNodeLabelMapBuilder.put(1, label);
        var dim = GraphDimensions.builder()
            .tokenNodeLabelMapping(tokenNodeLabelMapBuilder.build())
            .nodeCount(1)
            .build();
        assertThat(ScanningNodesImporter.availableNodeLabelsFromDimensions(dim)).containsExactly(label);
    }

    @Test
    void shouldComputeExistingAvailableNodeLabelsFromDimensionsWithNodeLabels() {
        var labels = NodeLabel.listOf("Hej", "Missing", "Då");
        var label1 = NodeLabel.of("Hej");
        var label2 = NodeLabel.of("Missing");
        var label3 = NodeLabel.of("Då");
        var tokenNodeLabelMapBuilder = TokenElementIdentifierMap.builderForNodeLabelTokenMap();
        tokenNodeLabelMapBuilder.put(0, labels);
        tokenNodeLabelMapBuilder.put(NO_SUCH_LABEL, List.of(label2));
        tokenNodeLabelMapBuilder.put(1,  List.of(label1, label2));
        var dim = GraphDimensions.builder()
            .tokenNodeLabelMapping(tokenNodeLabelMapBuilder.build())
            .nodeCount(1)
            .build();
        assertThat(ScanningNodesImporter.availableNodeLabelsFromDimensions(dim))
            .containsExactlyInAnyOrder(label1, label2, label3);
    }

    @Test
    void shouldComputeStarAvailableNodeLabelsFromDimensionsWithNodeLabels() {
        var labels = NodeLabel.listOf("Hej", "Missing", "Då");
        var label1 = NodeLabel.of("Hej");
        var label2 = NodeLabel.of("Missing");
        var label3 = NodeLabel.of("Då");
        var tokenNodeLabelMapBuilder = TokenElementIdentifierMap.builderForNodeLabelTokenMap();
        tokenNodeLabelMapBuilder.put(0, labels);
        tokenNodeLabelMapBuilder.put(NO_SUCH_LABEL, List.of(label2));
        tokenNodeLabelMapBuilder.put(1,  List.of(label1, label2));
        var dim = GraphDimensions.builder()
            .tokenNodeLabelMapping(tokenNodeLabelMapBuilder.build())
            .nodeCount(1)
            .build();
        assertThat(ScanningNodesImporter.availableNodeLabelsFromDimensions(dim))
            .containsExactlyInAnyOrder(label1, label2, label3);
    }

    @Test
    void shouldHaveCorrectAvailableNodeLabels() {
        var tokenNodeLabelMapBuilder = TokenElementIdentifierMap.builderForNodeLabelTokenMap();
        var labelA = NodeLabel.of("A");
        var labelB = NodeLabel.of("B");
        var labelD = NodeLabel.of("D");
        var labelC = NodeLabel.of("C");
        tokenNodeLabelMapBuilder.put(0, List.of(labelA, labelB));
        tokenNodeLabelMapBuilder.put(1, List.of(labelC, labelB));
        tokenNodeLabelMapBuilder.put(2, List.of(labelA, labelB, labelD));

        var dimensions = GraphDimensions.builder()
            .nodeCount(103)
            .tokenNodeLabelMapping(tokenNodeLabelMapBuilder.build())
            .build();

        assertThat(ScanningNodesImporter.availableNodeLabelsFromDimensions(dimensions))
            .containsExactlyInAnyOrder(labelA, labelB, labelC, labelD);
    }

    @Test
    void shouldHaveStarLabelMapping() {
        var tokenNodeLabelMapBuilder = TokenElementIdentifierMap.builderForNodeLabelTokenMap();
        var labelA = NodeLabel.of("A");
        var labelB = NodeLabel.of("B");
        var labelD = NodeLabel.of("D");
        var labelC = NodeLabel.of("C");
        var starLabel = NodeLabel.of("Star");
        tokenNodeLabelMapBuilder.put(-1, List.of(starLabel, labelA));
        tokenNodeLabelMapBuilder.put(0, List.of(labelA, labelB));
        tokenNodeLabelMapBuilder.put(1, List.of(labelC, labelB));
        tokenNodeLabelMapBuilder.put(2, List.of(labelA, labelB, labelD));

        var dimensions = GraphDimensions.builder()
            .nodeCount(19)
            .tokenNodeLabelMapping(tokenNodeLabelMapBuilder.build())
            .build();

        assertThat(ScanningNodesImporter.starNodeLabelMappings(dimensions)).containsExactlyInAnyOrder(labelA, starLabel);
    }
}
