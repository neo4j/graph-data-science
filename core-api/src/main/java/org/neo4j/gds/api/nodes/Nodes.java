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

public final class Nodes implements NodeIterator {

    /**
     * Defines the lower bound of mapped ids
     */
    public static final long START_NODE_ID = 0;


    /**
     * Used for IdMap implementations that do not require a type definition.
     */
    public static final String NO_TYPE = "unsupported";

    private final NodeTranslator nodeTranslator;
    private LabelInformation labelInformation;

    public static Nodes of(NodeTranslator nodeTranslator, LabelInformation labelInformation) {
        return new Nodes(nodeTranslator, labelInformation);
    }

    private Nodes(NodeTranslator nodeTranslator, LabelInformation labelInformation) {
        this.nodeTranslator = nodeTranslator;
        this.labelInformation = labelInformation;
    }

    // NodeTranslator

    @Override
    public long nodeCount() {
        return this.nodeTranslator.nodeCount();
    }

    public RootNodeMapping rootNodeMapping() {
        return RootNodeMapping.identity(nodeCount());
    }

    public NodeTranslator nodeTranslator() {
        return nodeTranslator;
    }

    public LabelInformation labelInformation() {
        return this.labelInformation;
    }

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
