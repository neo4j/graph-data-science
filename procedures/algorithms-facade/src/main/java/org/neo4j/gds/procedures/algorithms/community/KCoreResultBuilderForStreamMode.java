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
package org.neo4j.gds.procedures.algorithms.community;

import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodes.NodeStore;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.applications.algorithms.machinery.StreamResultBuilder;
import org.neo4j.gds.kcore.KCoreDecompositionResult;

import java.util.Optional;
import java.util.stream.LongStream;
import java.util.stream.Stream;

class KCoreResultBuilderForStreamMode implements
    StreamResultBuilder<KCoreDecompositionResult, KCoreDecompositionStreamResult> {

    @Override
    public Stream<KCoreDecompositionStreamResult> build(
        NodeTranslator nodeTranslator,
        GraphStore graphStore,
        Optional<KCoreDecompositionResult> result
    ) {
        if (result.isEmpty()) return Stream.empty();

        var kCoreDecompositionResult = result.get();

        var coreValues = kCoreDecompositionResult.coreValues();

        return LongStream
            .range(NodeStore.START_NODE_ID, nodeTranslator.nodeCount())
            .mapToObj(
                nodeId -> new KCoreDecompositionStreamResult(
                    nodeTranslator.toOriginalNodeId(nodeId),
                    coreValues.get(nodeId)
                )
            );
    }
}
