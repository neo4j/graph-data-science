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

import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.api.FilteredIdMap;
import org.neo4j.gds.api.nodes.IdMap;
import org.neo4j.gds.api.nodes.LabelInformation;
import org.neo4j.gds.api.nodes.NodeLabelConsumer;
import org.neo4j.gds.api.nodes.NodeLabels;
import org.neo4j.gds.api.nodes.NodeLabelsImpl;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.api.nodes.RootNodeMapping;
import org.neo4j.gds.core.concurrency.Concurrency;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;

public class DirectIdMap implements IdMap {
    public static final String ID = "direct";

    private final long nodeCount;
    private final NodeLabels nodeLabels;

    public DirectIdMap(long nodeCount, NodeLabels nodeLabels) {
        this.nodeCount = nodeCount;
        this.nodeLabels = nodeLabels;
    }

    public DirectIdMap(long nodeCount) {
        this(
            nodeCount,
            new NodeLabelsImpl(
                new SingleLabelInformation(nodeCount, NodeLabel.ALL_NODES),
                RootNodeMapping.identity(nodeCount)
            )
        );
    }

    @Override
    public NodeTranslator nodeTranslator() {
        return new IdentityIdMap(nodeCount);
    }

    @Override
    public String typeId() {
        return ID;
    }

    @Override
    public long toMappedNodeId(long originalNodeId) {
        return originalNodeId;
    }

    @Override
    public long toOriginalNodeId(long mappedNodeId) {
        return mappedNodeId;
    }

    @Override
    public long highestOriginalId() {
        return nodeCount;
    }

    @Override
    public boolean containsOriginalId(final long originalNodeId) {
        return originalNodeId < nodeCount;
    }

    @Override
    public long nodeCount() {
        return nodeCount;
    }

    @Override
    public long nodeCount(NodeLabel nodeLabel) {
        return nodeLabels.nodeCount(nodeLabel);
    }

    @Override
    public List<NodeLabel> nodeLabels(long mappedNodeId) {
        return nodeLabels.nodeLabels(mappedNodeId);
    }

    @Override
    public void forEachNodeLabel(long mappedNodeId, NodeLabelConsumer consumer) {
        nodeLabels.forEachNodeLabel(mappedNodeId, consumer);
    }

    @Override
    public LabelInformation labelInformation() {
        return nodeLabels.labelInformation();
    }

    @Override
    public Set<NodeLabel> availableNodeLabels() {
        return nodeLabels.availableNodeLabels();
    }

    @Override
    public boolean hasLabel(long mappedNodeId, NodeLabel label) {
        return nodeLabels.hasLabel(mappedNodeId, label);
    }

    @Override
    public Optional<FilteredIdMap> withFilteredLabels(Collection<NodeLabel> nodeLabels, Concurrency concurrency) {
        return FilteredIdMaps.withFilteredLabels(this, nodeTranslator(), nodeLabels, concurrency);
    }

    @Override
    public void addNodeLabel(NodeLabel nodeLabel) {
        throw new UnsupportedOperationException("Adding Node labels is not supported");
    }

    @Override
    public void addNodeIdToLabel(long nodeId, NodeLabel nodeLabel) {
        throw new UnsupportedOperationException("Assigning Node labels to nodes is not supported");
    }
}
