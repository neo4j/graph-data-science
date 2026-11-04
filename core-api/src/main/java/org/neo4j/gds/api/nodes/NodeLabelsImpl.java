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
package org.neo4j.gds.api.nodes;

import org.neo4j.gds.NodeLabel;

import java.util.List;

public class NodeLabelsImpl implements NodeLabels {

    private LabelInformation labelInformation;
    private final RootNodeMapping rootNodeMapping;

    public NodeLabelsImpl(LabelInformation labelInformation, RootNodeMapping rootNodeMapping) {
        this.labelInformation = labelInformation;
        this.rootNodeMapping = rootNodeMapping;
    }

    @Override
    public List<NodeLabel> nodeLabels(long mappedNodeId) {
        return labelInformation.nodeLabelsForNodeId(rootNodeMapping.toRootNodeId(mappedNodeId));
    }

    @Override
    public boolean hasLabel(long mappedNodeId, NodeLabel nodeLabel) {
        return NodeLabels.super.hasLabel(rootNodeMapping.toRootNodeId(mappedNodeId), nodeLabel);
    }

    @Override
    public long nodeCount(NodeLabel nodeLabel) {
        return labelInformation.nodeCountForLabel(nodeLabel);
    }

    @Override
    public void forEachNodeLabel(long mappedNodeId, NodeLabelConsumer consumer) {
        labelInformation.forEachNodeLabel(rootNodeMapping.toRootNodeId(mappedNodeId), consumer);
    }

    @Override
    public LabelInformation labelInformation() {
        return labelInformation;
    }

    @Override
    public void addNodeLabel(NodeLabel nodeLabel) {
        prepareForAddingNodeLabel(nodeLabel);
        this.labelInformation.addLabel(nodeLabel);
    }

    private void prepareForAddingNodeLabel(NodeLabel nodeLabel) {
        if (this.labelInformation.isSingleLabel()) {
            this.labelInformation = labelInformation.toMultiLabel(nodeLabel);
        }
    }
}
