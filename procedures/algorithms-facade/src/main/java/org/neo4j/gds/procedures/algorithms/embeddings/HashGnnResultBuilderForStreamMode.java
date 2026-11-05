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
package org.neo4j.gds.procedures.algorithms.embeddings;

import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodes.NodeStore;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.applications.algorithms.machinery.StreamResultBuilder;
import org.neo4j.gds.embeddings.hashgnn.HashGNNResult;

import java.util.Optional;
import java.util.stream.LongStream;
import java.util.stream.Stream;

class HashGnnResultBuilderForStreamMode implements
    StreamResultBuilder<HashGNNResult, DefaultNodeEmbeddingsStreamResult> {

    private final boolean resultAsVector;

    HashGnnResultBuilderForStreamMode(boolean resultAsVector) {
        this.resultAsVector = resultAsVector;
    }

    @Override
    public Stream<DefaultNodeEmbeddingsStreamResult> build(
        NodeTranslator nodeTranslator,
        GraphStore graphStore,
        Optional<HashGNNResult> result
    ) {
        if (result.isEmpty()) return Stream.empty();

        var hashGNNResult = result.get();

        var embedding = EmbeddingStreamValues.provider(
            hashGNNResult.embeddings(),
            resultAsVector,
            hashGNNResult.embeddingDimension()
        );

        return LongStream
            .range(NodeStore.START_NODE_ID, nodeTranslator.nodeCount())
            .mapToObj(
                nodeId -> new DefaultNodeEmbeddingsStreamResult(
                    nodeTranslator.toOriginalNodeId(nodeId),
                    embedding.apply(nodeId)
                )
            );
    }
}
