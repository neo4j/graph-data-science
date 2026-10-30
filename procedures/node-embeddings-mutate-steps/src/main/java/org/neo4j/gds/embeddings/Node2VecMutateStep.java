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
package org.neo4j.gds.embeddings;

import org.neo4j.gds.algorithms.embeddings.FloatEmbeddingNodePropertyValues;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.properties.nodes.NodePropertyValues;
import org.neo4j.gds.api.properties.nodes.VectorNodePropertyValues;
import org.neo4j.gds.applications.algorithms.machinery.MutateNodePropertyService;
import org.neo4j.gds.applications.algorithms.machinery.MutateStep;
import org.neo4j.gds.applications.algorithms.metadata.NodePropertiesWritten;
import org.neo4j.gds.embeddings.node2vec.Node2VecResult;

import java.util.Collection;

public class Node2VecMutateStep implements MutateStep<Node2VecResult, NodePropertiesWritten> {
    private final MutateNodePropertyService mutateNodePropertyService;
    private final String mutateProperty;
    private final Collection<String> nodeLabels;
    private final boolean resultAsVector;

    public Node2VecMutateStep(
        MutateNodePropertyService mutateNodePropertyService,
        String mutateProperty,
        Collection<String> nodeLabels,
        boolean resultAsVector
    ) {
        this.mutateNodePropertyService = mutateNodePropertyService;
        this.mutateProperty = mutateProperty;
        this.nodeLabels = nodeLabels;
        this.resultAsVector = resultAsVector;
    }

    @Override
    public NodePropertiesWritten execute(
        Graph graph,
        GraphStore graphStore,
        Node2VecResult result
    ) {
        NodePropertyValues nodePropertyValues = new FloatEmbeddingNodePropertyValues(result.embeddings());

        if (resultAsVector) {
            nodePropertyValues = VectorNodePropertyValues.FloatVector.create(
                nodePropertyValues,
                result.embeddingDimension()
            );
        }

        return mutateNodePropertyService.mutateNodeProperties(
            graph,
            graphStore,
            mutateProperty,
            nodeLabels,
            nodePropertyValues
        );
    }
}
