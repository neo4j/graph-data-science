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
package org.neo4j.gds.applications.algorithms.pathfinding;

import org.neo4j.gds.InputNodes;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.core.loading.validation.CompoundGraphStoreFilteredETL;
import org.neo4j.gds.core.loading.validation.GraphStoreFilteredETL;
import org.neo4j.gds.core.loading.validation.OptionalNodePropertyGraphStoreRequirement;
import org.neo4j.gds.core.loading.validation.SourceNodesRequirement;
import org.neo4j.gds.core.loading.validation.TargetNodesRequirement;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

public class FlowAlgorithmRequirements implements GraphStoreFilteredETL {
    private final SourceNodesRequirement sourceNodes;
    private final TargetNodesRequirement targetNodes;
    private final OptionalNodePropertyGraphStoreRequirement nodeCapacityProperty;

    FlowAlgorithmRequirements(
        SourceNodesRequirement sourceNodes,
        TargetNodesRequirement targetNodes,
        OptionalNodePropertyGraphStoreRequirement nodeCapacityProperty
    ) {
        this.sourceNodes = sourceNodes;
        this.targetNodes = targetNodes;
        this.nodeCapacityProperty = nodeCapacityProperty;
    }

    static GraphStoreFilteredETL create(
        InputNodes sourceNodes,
        InputNodes targetNodes,
        Optional<String> nodeCapacityProperty
    ) {
        return new FlowAlgorithmRequirements(
            new SourceNodesRequirement(sourceNodes.inputNodes()),
            new TargetNodesRequirement(targetNodes.inputNodes()),
            OptionalNodePropertyGraphStoreRequirement.create(nodeCapacityProperty)
        );
    }

    @Override
    public void onGraphStoreFiltered(
        GraphStore graphStore,
        Collection<NodeLabel> selectedLabels,
        Collection<RelationshipType> selectedRelationshipTypes,
        Optional<String> relationshipProperty
    ) {
        var compoundETL = new CompoundGraphStoreFilteredETL(
            List.of(
                sourceNodes,
                targetNodes,
                nodeCapacityProperty
            )
        );

        compoundETL.onGraphStoreFiltered(graphStore, selectedLabels, selectedRelationshipTypes, relationshipProperty);
    }
}
