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

import org.neo4j.gds.api.PartialNodeTranslator;
import org.neo4j.gds.api.PropertyState;
import org.neo4j.gds.api.nodes.NodeStore;
import org.neo4j.gds.core.IdentityNodeTranslator;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.loading.construction.GraphFactory;
import org.neo4j.gds.core.loading.construction.NodeLabelToken;
import org.neo4j.gds.core.loading.construction.NodesBuilder;
import org.neo4j.gds.core.loading.construction.PropertyValues;
import org.neo4j.gds.core.utils.paged.ShardedByteArrayLongMap;

import java.util.concurrent.atomic.AtomicBoolean;

public final class LazyByteArrayNodeTranslatorBuilder implements PartialNodeTranslator {
    private final AtomicBoolean isEmpty = new AtomicBoolean(true);
    private final ShardedByteArrayLongMap.Builder intermediateIdMapBuilder;
    private final NodesBuilder nodesBuilder;

    public LazyByteArrayNodeTranslatorBuilder(
        Concurrency concurrency,
        boolean hasLabelInformation,
        boolean hasProperties,
        PropertyState propertyState
    ) {
        this.intermediateIdMapBuilder = ShardedByteArrayLongMap.builder(concurrency);
        this.nodesBuilder = GraphFactory.initNodesBuilder()
            .idMapBuilderType(IdentityNodeTranslator.Builder.ID)
            .concurrency(concurrency)
            .hasLabelInformation(hasLabelInformation)
            .deduplicateIds(false)
            .propertyInfo(GraphFactory.PropertyInfo.of(hasProperties, propertyState))
            .build();
    }

    public long addNode(byte[] nodeId, NodeLabelToken nodeLabels) {
        long intermediateId = this.intermediateIdMapBuilder.addNode(nodeId);

        if (intermediateId < 0) {
            return -(intermediateId + 1);
        }

        this.nodesBuilder.addNode(intermediateId, nodeLabels);

        return intermediateId;
    }

    public void prepareForFlush() {
        isEmpty.set(false);
    }

    public long addNodeWithProperties(byte[] nodeId, PropertyValues properties, NodeLabelToken nodeLabels) {
        long intermediateId = this.intermediateIdMapBuilder.addNode(nodeId);

        if (intermediateId < 0) {
            return -(intermediateId + 1);
        }

        if (properties.isEmpty()) {
            this.nodesBuilder.addNode(intermediateId, nodeLabels);
        } else {
            this.nodesBuilder.addNode(intermediateId, nodeLabels, properties);
        }

        return intermediateId;
    }

    @Override
    public long toMappedNodeId(long originalNodeId) {
        return originalNodeId;
    }

    @Override
    public long nodeCount() {
        return isEmpty.getAcquire()
            ? 0
            : this.nodesBuilder.importedNodes();
    }

    @Override
    public boolean isFinalized() {
        return !isEmpty.getAcquire();
    }

    public LazyIdMapBuilder.NodeStoreAndProperties build() {
        var nodes = this.nodesBuilder.build();
        var shardedByteArrayMap = this.intermediateIdMapBuilder.build();

        if (nodes.nodeStore().nodeCount() != shardedByteArrayMap.size()) {
            throw new IllegalStateException(
                "ShardedByteArrayNodeTranslator requires inner mapped ids to equal intermediate ids: " +
                    "inner node count = " +
                    nodes.nodeStore().nodeCount() +
                    ", intermediate map size = " +
                    shardedByteArrayMap.size()
            );
        }

        var nodeStore = NodeStore.of(
            new ShardedByteArrayNodeTranslator(shardedByteArrayMap),
            nodes.nodeStore().labelInformation()
        );

        return new LazyIdMapBuilder.NodeStoreAndProperties(nodeStore, nodes.schema(), nodes.properties());
    }
}
