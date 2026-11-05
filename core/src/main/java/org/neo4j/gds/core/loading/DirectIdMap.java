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

import com.carrotsearch.hppc.BitSet;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.api.nodes.FilterableNodeTranslator;
import org.neo4j.gds.api.nodes.IdMap;
import org.neo4j.gds.api.nodes.LabelInformation;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.core.IdMapBehaviorServiceProvider;
import org.neo4j.gds.core.concurrency.Concurrency;

public class DirectIdMap implements IdMap {
    public static final String ID = "direct";

    private final long nodeCount;
    private LabelInformation labelInformation;

    public DirectIdMap(long nodeCount, LabelInformation labelInformation) {
        this.nodeCount = nodeCount;
        this.labelInformation = labelInformation;
    }

    public DirectIdMap(long nodeCount) {
        this(
            nodeCount,
            new SingleLabelInformation(nodeCount, NodeLabel.ALL_NODES)
        );
    }

    @Override
    public NodeTranslator nodeTranslator() {
        return new DirectNodeTranslator(nodeCount);
    }

    @Override
    public long nodeCount() {
        return nodeCount;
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

    private record DirectNodeTranslator(long nodeCount) implements FilterableNodeTranslator {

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
        public boolean containsOriginalId(long originalNodeId) {
            return originalNodeId < nodeCount;
        }

        @Override
        public NodeTranslator filteredNodeTranslator(BitSet unionBitSet, Concurrency concurrency) {
            return IdMapBehaviorServiceProvider.idMapBehavior()
                .filteredNodeTranslator(unionBitSet, nodeCount, concurrency);
        }
    }
}
