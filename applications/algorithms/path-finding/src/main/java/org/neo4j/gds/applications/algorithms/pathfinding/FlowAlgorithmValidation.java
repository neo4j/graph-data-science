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

import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.core.loading.validation.GraphLoadedETL;
import org.neo4j.gds.core.loading.validation.GraphStoreFilteredETL;
import org.neo4j.gds.core.loading.validation.OptionalNodePropertyGraphStoreRequirement;
import org.neo4j.gds.core.loading.validation.SourceNodesValidation;
import org.neo4j.gds.core.loading.validation.TargetNodesValidation;
import org.neo4j.gds.maxflow.MaxFlowParameters;

import java.util.Collection;
import java.util.Optional;
import java.util.function.Function;

class FlowAlgorithmValidation implements GraphStoreFilteredETL, GraphLoadedETL {
    private final Optional<String> nodeCapacityProperty;
    private final Function<NodeTranslator, MaxFlowParameters> parameterTranslationAndSelection;

    FlowAlgorithmValidation(
        Optional<String> nodeCapacityProperty,
        Function<NodeTranslator, MaxFlowParameters> parameterTranslationAndSelection
    ) {
        this.nodeCapacityProperty = nodeCapacityProperty;
        this.parameterTranslationAndSelection = parameterTranslationAndSelection;
    }

    @Override
    public void onGraphStoreFiltered(
        GraphStore graphStore,
        Collection<NodeLabel> selectedLabels,
        Collection<RelationshipType> selectedRelationshipTypes,
        Optional<String> relationshipProperty
    ) {
        OptionalNodePropertyGraphStoreRequirement.create(nodeCapacityProperty)
            .onGraphStoreFiltered(graphStore, selectedLabels, selectedRelationshipTypes, relationshipProperty);
    }

    @Override
    public void onGraphLoaded(
        GraphStore graphStore,
        Collection<NodeLabel> selectedLabels,
        Graph graph,
        NodeTranslator nodeTranslator
    ) {
        var parameters = parameterTranslationAndSelection.apply(nodeTranslator);

        var sourceNodesValidation = new SourceNodesValidation(parameters.sourceNodes());
        var targetNodesValidation = new TargetNodesValidation(parameters.targetNodes());

        sourceNodesValidation.onGraphLoaded(graphStore, selectedLabels, graph, nodeTranslator);
        targetNodesValidation.onGraphLoaded(graphStore, selectedLabels, graph, nodeTranslator);
    }
}
