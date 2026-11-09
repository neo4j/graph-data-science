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
import org.neo4j.gds.api.NodeIdMapper;
import org.neo4j.gds.api.nodes.NodeStore;
import org.neo4j.gds.api.PropertyState;
import org.neo4j.gds.api.properties.nodes.NodePropertyStore;
import org.neo4j.gds.api.schema.NodeSchema;
import org.neo4j.gds.core.IdentityNodeTranslator;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.loading.construction.GraphFactory;
import org.neo4j.gds.core.loading.construction.NodeLabelToken;
import org.neo4j.gds.core.loading.construction.NodesBuilder;
import org.neo4j.gds.core.loading.construction.PropertyValues;
import org.neo4j.gds.core.utils.paged.ShardedLongLongMap;

import java.util.concurrent.atomic.AtomicBoolean;

public final class LazyIdMapBuilder implements PartialNodeTranslator {
    private final AtomicBoolean isEmpty = new AtomicBoolean(true);
    private final ShardedLongLongMap.Builder intermediateIdMapBuilder;

    private final NodesBuilder nodesBuilder;

    public LazyIdMapBuilder(Concurrency concurrency, PropertyState propertyState) {
        this(concurrency, false, false, propertyState);
    }

    public LazyIdMapBuilder(Concurrency concurrency, boolean hasLabelInformation, PropertyState propertyState) {
        this(concurrency, hasLabelInformation, false, propertyState);
    }

    public LazyIdMapBuilder(
        Concurrency concurrency,
        boolean hasLabelInformation,
        boolean hasProperties,
        PropertyState propertyState
    ) {
        this.intermediateIdMapBuilder = ShardedLongLongMap.builder(concurrency);
        this.nodesBuilder = GraphFactory.initNodesBuilder()
            // The inner builder's label/property output is keyed by its inner mapped id, while
            // the final ShardedIdMap exposes the intermediate id as the mapped id. Only an
            // identity inner builder keeps those two id spaces aligned; a reordering builder
            // (e.g. the array-based default under concurrency) would mis-attribute labels and
            // properties to the wrong nodes.
            .idMapBuilderType(IdentityNodeTranslator.Builder.ID)
            .concurrency(concurrency)
            .hasLabelInformation(hasLabelInformation)
            .deduplicateIds(false)
            .propertyInfo(GraphFactory.PropertyInfo.of(hasProperties, propertyState))
            .build();
    }

    public void prepareForFlush() {
        isEmpty.set(false);
    }

    public long addNode(long nodeId, NodeLabelToken nodeLabels) {
        LoadingExceptions.checkPositiveId(nodeId);

        long intermediateId = this.intermediateIdMapBuilder.addNode(nodeId);

        // deduplication
        if (intermediateId < 0) {
            return -(intermediateId + 1);
        }

        this.nodesBuilder.addNode(intermediateId, nodeLabels);

        return intermediateId;
    }

    public long addNodeWithProperties(
        long nodeId,
        PropertyValues properties,
        NodeLabelToken nodeLabels
    ) {
        long intermediateId = this.intermediateIdMapBuilder.addNode(nodeId);

        LoadingExceptions.checkPositiveId(nodeId);

        // deduplication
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

    public record ShardedIdMapAndProperties(
        NodeStore nodeStore,
        NodeSchema schema,
        NodePropertyStore propertyStore
    ) {
        // The inner builder is forced to identity (see constructor), so the inner id map maps
        // the dense intermediate ids to themselves: exactly the identity intermediate -> mapped
        // id translation that node-property finalization and relationship value mapping require.
        public NodeIdMapper toMappedNodeId() {
            return NodeIdMapper.IDENTITY;
        }
    }

    public ShardedIdMapAndProperties build() {
        var nodes = this.nodesBuilder.build();
        var shardedIdMap = this.intermediateIdMapBuilder.build();

        // The inner builder is forced to identity (see constructor), so its mapped ids equal the
        // intermediate ids that ShardedIdMap exposes and label/property keying lines up. Guard the
        // invariant defensively in case that ever changes.
        if (nodes.nodeStore().nodeCount() != shardedIdMap.size()) {
            throw new IllegalStateException(
                "ShardedIdMap requires inner mapped ids to equal intermediate ids: " +
                    "inner node count = " +
                    nodes.nodeStore().nodeCount() +
                    ", intermediate map size = " +
                    shardedIdMap.size()
            );
        }

        var identityNodeStore = nodes.nodeStore();
        var nodeStore = NodeStore.of(new ShardedIdMap(shardedIdMap), identityNodeStore.labelInformation());

        return new ShardedIdMapAndProperties(
            nodeStore,
            nodes.schema(),
            nodes.properties()
        );
    }
}
