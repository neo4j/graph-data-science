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
import org.neo4j.gds.api.nodes.FilterableNodeTranslator;
import org.neo4j.gds.api.nodes.NodeLabels;
import org.neo4j.gds.api.nodes.NodeLabelsImpl;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.api.nodes.RootNodeMapping;
import org.neo4j.gds.core.concurrency.Concurrency;

import java.util.Collection;
import java.util.Optional;

public final class FilteredIdMaps {

    private FilteredIdMaps() {
    }

    public static Optional<FilteredNodes> withFilteredLabels(
        NodeLabels rootNodeLabels,
        NodeTranslator rootTranslator,
        Collection<NodeLabel> nodeLabels,
        Concurrency concurrency
    ) {
        if (!(rootTranslator instanceof FilterableNodeTranslator filterable)) {
            throw new UnsupportedOperationException(
                "This id map does not support label filtering: " + rootTranslator.typeId()
            );
        }

        var rootLabelInformation = rootNodeLabels.labelInformation();
        rootLabelInformation.validateNodeLabelFilter(nodeLabels);

        if (rootLabelInformation.isEmpty()) {
            return Optional.empty();
        }

        if (nodeLabels.containsAll(rootLabelInformation.availableNodeLabels())) {
            return Optional.empty();
        }

        var unionBitSet = rootLabelInformation.unionBitSet(nodeLabels);
        var filteredTranslator = filterable.filteredNodeTranslator(unionBitSet, concurrency);

        var filteredLabelInformation = rootLabelInformation.filter(
            nodeLabels,
            filteredTranslator.nodeCount(),
            filteredTranslator::toMappedNodeId
        );

        var filteredRootNodeMapping = new FilteredRootNodeMapping(rootTranslator.nodeCount(), filteredTranslator);

        var filteredNodes = new FilteredNodes(
            filteredTranslator.nodeCount(),
            new NodeLabelsImpl(filteredLabelInformation),
            filteredRootNodeMapping
        );

        return Optional.of(filteredNodes);
    }

    public static final class FilteredRootNodeMapping implements RootNodeMapping {
        private final long rootNodeCount;
        private final NodeTranslator filteredTranslator;

        FilteredRootNodeMapping(
            long rootNodeCount,
            NodeTranslator filteredTranslator
        ) {
            this.rootNodeCount = rootNodeCount;
            this.filteredTranslator = filteredTranslator;
        }

        @Override
        public long nodeCount() {
            return filteredTranslator.nodeCount();
        }

        @Override
        public long rootNodeCount() {
            return rootNodeCount;
        }

        @Override
        public long toRootNodeId(long filteredNodeId) {
            return filteredTranslator.toOriginalNodeId(filteredNodeId);
        }

        @Override
        public long fromRootNodeId(long rootNodeId) {
            return filteredTranslator.toMappedNodeId(rootNodeId);
        }

        @Override
        public boolean containsRootNodeId(long rootNodeId) {
            return filteredTranslator.containsOriginalId(rootNodeId);
        }
    }

    public record FilteredNodes(
        long nodeCount,
        NodeLabels nodeLabels,
        RootNodeMapping rootNodeMapping
    ) {
    }
}
