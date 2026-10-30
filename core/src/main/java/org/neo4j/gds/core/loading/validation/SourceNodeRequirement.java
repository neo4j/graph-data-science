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
package org.neo4j.gds.core.loading.validation;

import org.neo4j.gds.InputNode;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.TranslatedInputNode;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.config.ConfigNodesValidations;

import java.util.Collection;
import java.util.Optional;
import java.util.Set;

import static org.neo4j.gds.config.ConfigNodesValidations.nodesNotNegative;

public class SourceNodeRequirement implements GraphStoreFilteredETL {
    private static final String SOURCE_NODE_KEY = "sourceNode";

    private final InputNode sourceNode;

    public SourceNodeRequirement(InputNode sourceNode) {
        this.sourceNode = sourceNode;
    }

    @Override
    public void onGraphStoreFiltered(
        GraphStore graphStore,
        Collection<NodeLabel> selectedLabels,
        Collection<RelationshipType> selectedRelationshipTypes,
        Optional<String> relationshipProperty
    ) {
        nodesNotNegative(Set.of(sourceNode.node()), SOURCE_NODE_KEY);

        ConfigNodesValidations.nodeExistInGraph(
            graphStore,
            selectedLabels,
            sourceNode.node(),
            SOURCE_NODE_KEY
        );
    }

    /**
     * This is already translated!
     * But is it mapped?
     * Can we design software?
     */
    static void verifySourceNode(
        GraphStore graphStore,
        Collection<NodeLabel> selectedLabels,
        TranslatedInputNode sourceNode
    ) {
        nodesNotNegative(Set.of(sourceNode.node()), SOURCE_NODE_KEY);

        ConfigNodesValidations.nodeExistInGraph(
            graphStore,
            selectedLabels,
            sourceNode,
            SOURCE_NODE_KEY
        );
    }
}
