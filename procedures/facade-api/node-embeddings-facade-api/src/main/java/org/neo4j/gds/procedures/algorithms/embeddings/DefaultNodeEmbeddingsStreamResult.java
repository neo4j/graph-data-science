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

import java.util.ArrayList;
import java.util.Arrays;

public record DefaultNodeEmbeddingsStreamResult(
    long nodeId,
    Object embedding
) {

    /**
     * @param embedding a list of doubles, or a vector value when the algorithm was asked for a vector result
     */
    public DefaultNodeEmbeddingsStreamResult {
    }

    public static DefaultNodeEmbeddingsStreamResult create(long nodeId, double[] embeddings) {
        return new DefaultNodeEmbeddingsStreamResult(nodeId, Arrays.stream(embeddings).boxed().toList());
    }

    public static DefaultNodeEmbeddingsStreamResult create(long nodeId, float[] embeddingAsArray) {
        var embedding = new ArrayList<Double>(embeddingAsArray.length);
        for (var f : embeddingAsArray) {
            embedding.add((double) f);
        }
        return new DefaultNodeEmbeddingsStreamResult(nodeId, embedding);
    }


}
