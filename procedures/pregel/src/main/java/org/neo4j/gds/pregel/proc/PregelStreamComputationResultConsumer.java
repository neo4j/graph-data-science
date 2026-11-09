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
package org.neo4j.gds.pregel.proc;

import org.neo4j.gds.Algorithm;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.beta.pregel.Element;
import org.neo4j.gds.beta.pregel.PregelProcedureConfig;
import org.neo4j.gds.beta.pregel.PregelResult;
import org.neo4j.gds.executor.ComputationResult;
import org.neo4j.gds.executor.ComputationResultConsumer;
import org.neo4j.gds.executor.ExecutionContext;

import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static org.neo4j.gds.LoggingUtil.runWithExceptionLogging;

public class PregelStreamComputationResultConsumer<ALGO extends Algorithm<PregelResult>, CONFIG extends PregelProcedureConfig>
    implements
    ComputationResultConsumer<ALGO, PregelResult, CONFIG, Stream<PregelStreamResult>> {

    @Override
    public Stream<PregelStreamResult> consume(
        ComputationResult<ALGO, PregelResult, CONFIG> computationResult,
        ExecutionContext executionContext
    ) {
        return runWithExceptionLogging(
            "Result streaming failed",
            executionContext.log(),
            () -> computationResult.result()
                .map(result -> {
                    var nodeValues = result.nodeValues();
                    var graph = computationResult.graph();
                    var nodeTranslator = computationResult.graphStore().nodeTranslator(graph.rootNodeMapping());
                    // TODO: reduce the inner iteration to what's visible upfront
                    // TODO: map the element to a property lookup function upfront
                    // for every node
                    return LongStream.range(NodeTranslator.START_NODE_ID, graph.nodeCount())
                        .mapToObj(nodeId -> {
                            // for every schema element
                            Map<String, Object> values = nodeValues.schema()
                                .elements()
                                .stream()
                                // if its visible
                                .filter(element -> element.visibility() == Element.Visibility.PUBLIC)
                                // collect a String->Object map
                                .collect(
                                    Collectors.toMap(
                                        // of the element's property key
                                        Element::propertyKey,
                                        // to a value
                                        element -> {
                                            // retrieved based on the elements property type
                                            return switch (element.propertyType()) {
                                                case LONG -> nodeValues.longProperties(element.propertyKey())
                                                    .get(nodeId);
                                                case DOUBLE -> nodeValues.doubleProperties(element.propertyKey())
                                                    .get(nodeId);
                                                case DOUBLE_ARRAY -> nodeValues
                                                    .doubleArrayProperties(element.propertyKey())
                                                    .get(
                                                        nodeId
                                                    );
                                                case LONG_ARRAY -> nodeValues.longArrayProperties(element.propertyKey())
                                                    .get(nodeId);
                                                default -> throw new IllegalArgumentException(
                                                    "Unsupported property type: " + element.propertyType()
                                                );
                                            };
                                        }
                                    )
                                );
                            return new PregelStreamResult(nodeTranslator.toOriginalNodeId(nodeId), values);
                        });

                })
                .orElseGet(Stream::empty)
        );
    }
}
