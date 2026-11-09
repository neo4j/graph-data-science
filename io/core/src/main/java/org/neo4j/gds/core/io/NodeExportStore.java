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
package org.neo4j.gds.core.io;

import org.jetbrains.annotations.Nullable;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodes.NodeStore;
import org.neo4j.gds.api.properties.nodes.NodePropertyValues;
import org.neo4j.gds.collections.ha.HugeIntArray;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.LongFunction;
import java.util.stream.Collectors;

public final class NodeExportStore {

    private static final String[] EMPTY_LABELS = new String[0];

    final long nodeCount;

    private final HugeIntArray labelCounts;

    final NodeStore nodeStore;

    private final @Nullable Map<String, Map<String, NodePropertyValues>> nodeProperties;

    final Map<String, LongFunction<Object>> additionalProperties;

    private final Set<NodeLabel> availableNodeLabels;

    private final boolean hasLabels;

    private final IdentifierMapper<NodeLabel> nodeLabelMapping;

    final NodePropertyValueReader nodePropertyValueReader;

    @FunctionalInterface
    interface NodePropertyValueReader {
        @Nullable
        Object read(NodePropertyValues values, long nodeId);
    }

    private NodeExportStore(
        long nodeCount,
        HugeIntArray labelCounts,
        NodeStore nodeStore,
        boolean hasLabels,
        @Nullable Map<String, Map<String, NodePropertyValues>> nodeProperties,
        Map<String, LongFunction<Object>> additionalProperties,
        IdentifierMapper<NodeLabel> nodeLabelMapping,
        NodePropertyValueReader nodePropertyValueReader
    ) {
        this.nodeCount = nodeCount;
        this.labelCounts = labelCounts;
        this.nodeStore = nodeStore;
        this.nodeProperties = nodeProperties;
        this.hasLabels = hasLabels;
        this.availableNodeLabels = nodeStore.labelInformation().availableNodeLabels();
        this.additionalProperties = additionalProperties;
        this.nodeLabelMapping = nodeLabelMapping;
        this.nodePropertyValueReader = nodePropertyValueReader;
    }

    boolean hasLabels() {
        return hasLabels;
    }

    boolean hasProperties() {
        return nodeProperties != null;
    }

    static NodeExportStore of(
        GraphStore graphStore,
        Map<String, LongFunction<Object>> additionalProperties,
        IdentifierMapper<NodeLabel> nodeLabelMapping,
        NodePropertyValueReader nodePropertyValueReader
    ) {
        HugeIntArray labelCounts = HugeIntArray.of();

        var nodeLabels = graphStore.nodes();
        var nodeProperties = new HashMap<String, Map<String, NodePropertyValues>>();

        boolean hasNodeLabels = !graphStore.schema().nodeSchema().containsOnlyAllNodesLabel();
        if (hasNodeLabels) {
            labelCounts = HugeIntArray.newArray(graphStore.nodeCount());
            labelCounts.setAll(i -> {
                int labelCount = 0;
                for (var nodeLabel : nodeLabels.labelInformation().availableNodeLabels()) {
                    if (nodeLabels.labelInformation().hasLabel(i, nodeLabel)) {
                        labelCount++;
                    }
                }
                return labelCount;
            });
        }

        graphStore.nodeLabels().forEach(label -> {
            var properties = nodeProperties.computeIfAbsent(label.name, k -> new HashMap<>());
            graphStore.schema()
                .nodeSchema()
                .entries()
                .get(label)
                .forEach(
                    propertySchema -> properties.put(
                        propertySchema.key(),
                        graphStore.nodeProperty(propertySchema.key()).values()
                    )
                );
        });

        return new NodeExportStore(
            graphStore.nodeCount(),
            labelCounts,
            nodeLabels,
            hasNodeLabels,
            nodeProperties.isEmpty() ? null : nodeProperties,
            additionalProperties,
            nodeLabelMapping,
            nodePropertyValueReader
        );
    }

    int labelCount() {
        return !hasLabels() ? 0 : nodeStore.labelInformation().availableNodeLabels().size();
    }

    IdentifierMapper<NodeLabel> labelMapping() {
        return this.nodeLabelMapping;
    }

    int propertyCount() {
        if (nodeProperties == null) {
            return 0;
        } else {
            return nodeProperties.values().stream().mapToInt(Map::size).sum();
        }
    }

    String[] labels(long nodeId) {
        int labelCount = labelCounts.get(nodeId);
        if (labelCount == 0) {
            return EMPTY_LABELS;
        }
        String[] labels = new String[labelCount];

        int i = 0;
        for (var nodeLabel : availableNodeLabels) {
            if (nodeStore.labelInformation().hasLabel(nodeId, nodeLabel)) {
                labels[i++] = this.nodeLabelMapping.identifierFor(nodeLabel);
            }
        }

        return labels;
    }

    Map<String, Map<String, NodePropertyValues>> labelToNodeProperties() {
        if (this.nodeProperties == null) {
            return Map.of();
        }
        return this.nodeProperties
            .entrySet()
            .stream()
            .collect(
                Collectors.toMap(
                    entry -> this.nodeLabelMapping.identifierFor(NodeLabel.of(entry.getKey())),
                    Map.Entry::getValue
                )
            );
    }
}
