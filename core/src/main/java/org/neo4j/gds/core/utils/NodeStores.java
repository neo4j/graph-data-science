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
package org.neo4j.gds.core.utils;

import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.api.nodes.NodeStore;
import org.neo4j.gds.api.nodes.LabelInformation;
import org.neo4j.gds.core.IdentityNodeTranslator;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.loading.NodeTranslatorBuilder;
import org.neo4j.gds.core.loading.SingleLabelInformation;

public final class NodeStores {
    private NodeStores() {
    }

    public static NodeStore identity(long nodeCount, LabelInformation labelInformation) {
        return NodeStore.of(new IdentityNodeTranslator(nodeCount), labelInformation);
    }

    public static NodeStore identity(long nodeCount) {
        return NodeStore
            .of(new IdentityNodeTranslator(nodeCount), new SingleLabelInformation(nodeCount, NodeLabel.ALL_NODES));
    }

    public static NodeStore build(
        NodeTranslatorBuilder nodeTranslatorBuilder,
        LabelInformation.Builder labelInformationBuilder,
        long highestNodeId,
        Concurrency concurrency
    ) {
        var nodeTranslator = nodeTranslatorBuilder.build(highestNodeId, concurrency);
        var labelInformation = labelInformationBuilder.build(
            nodeTranslator.nodeCount(),
            nodeTranslatorBuilder.labelKeyMapper(nodeTranslator)
        );
        return NodeStore.of(nodeTranslator, labelInformation);
    }


}
