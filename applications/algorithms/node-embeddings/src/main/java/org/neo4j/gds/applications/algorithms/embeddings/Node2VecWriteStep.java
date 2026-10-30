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
package org.neo4j.gds.applications.algorithms.embeddings;

import org.neo4j.gds.algorithms.embeddings.FloatEmbeddingNodePropertyValues;
import org.neo4j.gds.api.properties.nodes.NodePropertyValues;
import org.neo4j.gds.api.properties.nodes.VectorNodePropertyValues;
import org.neo4j.gds.applications.algorithms.machinery.WriteNodePropertyService;
import org.neo4j.gds.applications.algorithms.machinery.WriteStep;
import org.neo4j.gds.applications.algorithms.metadata.NodePropertiesWritten;
import org.neo4j.gds.core.JobId;
import org.neo4j.gds.core.loading.GraphResources;
import org.neo4j.gds.embeddings.node2vec.Node2VecResult;
import org.neo4j.gds.embeddings.node2vec.Node2VecWriteConfig;

import static org.neo4j.gds.applications.algorithms.machinery.AlgorithmLabel.Node2Vec;

class Node2VecWriteStep implements WriteStep<Node2VecResult, NodePropertiesWritten> {
    private final WriteNodePropertyService writeNodePropertyService;
    private final Node2VecWriteConfig configuration;

    Node2VecWriteStep(WriteNodePropertyService writeNodePropertyService, Node2VecWriteConfig configuration) {
        this.writeNodePropertyService = writeNodePropertyService;
        this.configuration = configuration;
    }

    @Override
    public NodePropertiesWritten execute(
        GraphResources graphResources,
        Node2VecResult result,
        JobId jobId
    ) {
        NodePropertyValues nodePropertyValues = new FloatEmbeddingNodePropertyValues(result.embeddings());

        if (configuration.resultAsVector()) {
            nodePropertyValues = VectorNodePropertyValues.FloatVector.create(
                nodePropertyValues,
                result.embeddingDimension()
            );
        }

        return writeNodePropertyService.perform(
            graphResources,
            configuration,
            Node2Vec,
            jobId,
            nodePropertyValues
        );
    }
}
