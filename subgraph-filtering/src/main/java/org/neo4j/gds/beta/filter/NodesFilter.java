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
package org.neo4j.gds.beta.filter;

import com.carrotsearch.hppc.AbstractIterator;
import org.neo4j.gds.api.DefaultValue;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodes.NodeStore;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.api.properties.nodes.NodeProperty;
import org.neo4j.gds.api.properties.nodes.NodePropertyStore;
import org.neo4j.gds.api.properties.nodes.NodePropertyValues;
import org.neo4j.gds.beta.filter.expression.EvaluationContext;
import org.neo4j.gds.beta.filter.expression.Expression;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.concurrency.ParallelUtil;
import org.neo4j.gds.core.concurrency.RunWithConcurrency;
import org.neo4j.gds.core.loading.construction.GraphFactory;
import org.neo4j.gds.core.loading.construction.NodeLabelTokens;
import org.neo4j.gds.core.loading.construction.NodesBuilder;
import org.neo4j.gds.core.loading.nodeproperties.DoubleArrayNodePropertiesBuilder;
import org.neo4j.gds.core.loading.nodeproperties.DoubleNodePropertiesBuilder;
import org.neo4j.gds.core.loading.nodeproperties.DoubleVectorNodePropertiesBuilder;
import org.neo4j.gds.core.loading.nodeproperties.FloatArrayNodePropertiesBuilder;
import org.neo4j.gds.core.loading.nodeproperties.FloatVectorNodePropertiesBuilder;
import org.neo4j.gds.core.loading.nodeproperties.InnerNodePropertiesBuilder;
import org.neo4j.gds.core.loading.nodeproperties.LongArrayNodePropertiesBuilder;
import org.neo4j.gds.core.loading.nodeproperties.LongNodePropertiesBuilder;
import org.neo4j.gds.core.utils.partition.Partition;
import org.neo4j.gds.core.utils.partition.PartitionUtils;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.Iterator;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

public final class NodesFilter {

    public record FilteredNodes(
        NodeStore nodeStore,
        NodePropertyStore propertyStores
    ) {
    }

    public static FilteredNodes filterNodes(
        GraphStore inputGraphStore,
        Expression expression,
        Concurrency concurrency,
        Map<String, Object> parameterMap,
        ProgressTracker progressTracker
    ) {
        var inputNodeTranslator = inputGraphStore.nodeTranslator();
        var originalIdSpace = inputGraphStore.originalIdSpace();

        var nodesBuilder = GraphFactory.initNodesBuilder()
            .deduplicateIds(false)
            .nodeCount(inputNodeTranslator.nodeCount())
            .concurrency(concurrency)
            .maxOriginalId(originalIdSpace.highestOriginalId())
            .hasLabelInformation(!inputGraphStore.nodeLabels().isEmpty())
            // Reuse the input graph's id map implementation rather than letting it be picked
            // generically. Cypher-projected graphs (and anything else backed by a sharded id
            // map) may use original ids that are not small/dense native Neo4j ids - for example,
            // ids from a Cypher projection sourced from a composite database are tagged with a
            // graph-source identifier by Neo4j's fabric layer and can be far larger than the
            // dense/bit id maps used by default are designed to handle. Keeping the same id map
            // type guarantees the filtered graph can round-trip every original id the input graph
            // could.
            .idMapBuilderType(inputNodeTranslator.typeId())
            .build();

        var partitions = PartitionUtils
            .rangePartition(concurrency, inputGraphStore.nodeCount(), Function.identity(), Optional.empty())
            .iterator();

        var tasks = NodeFilterTask.of(
            inputGraphStore,
            expression,
            parameterMap,
            partitions,
            nodesBuilder,
            progressTracker
        );

        progressTracker.beginSubTask();
        RunWithConcurrency.builder()
            .concurrency(concurrency)
            .tasks(tasks)
            .run();
        progressTracker.endSubTask();

        var filteredNodes = nodesBuilder.build();
        var filteredNodeStore = filteredNodes.nodeStore();

        progressTracker.beginSubTask();
        var filteredNodePropertyStores = filterNodeProperties(
            inputGraphStore,
            filteredNodeStore.nodeTranslator(),
            concurrency,
            progressTracker
        );
        progressTracker.endSubTask();

        return new FilteredNodes(filteredNodeStore, filteredNodePropertyStores);
    }

    public static NodePropertyStore filterNodeProperties(
        GraphStore inputGraphStore,
        NodeTranslator filteredNodeTranslator,
        Concurrency concurrency,
        ProgressTracker progressTracker
    ) {
        var propertyKeys = inputGraphStore.nodePropertyKeys();

        progressTracker.beginSubTask(filteredNodeTranslator.nodeCount() * propertyKeys.size());

        var builder = NodePropertyStore.builder();
        var filteredNodeCount = filteredNodeTranslator.nodeCount();
        var inputNodeTranslator = inputGraphStore.nodeTranslator();
        var highestOriginalId = inputGraphStore.originalIdSpace().highestOriginalId();

        propertyKeys.forEach(propertyKey -> {
            var nodeProperty = inputGraphStore.nodeProperty(propertyKey);

            NodePropertiesBuilder<?> nodePropertiesBuilder = getPropertiesBuilder(
                inputNodeTranslator,
                nodeProperty.values(),
                concurrency
            );

            ParallelUtil.parallelForEachNode(
                filteredNodeCount,
                concurrency,
                TerminationFlag.RUNNING_TRUE,
                filteredNode -> {
                    var inputNode = inputNodeTranslator
                        .toMappedNodeId(filteredNodeTranslator.toOriginalNodeId(filteredNode));
                    nodePropertiesBuilder.accept(inputNode, filteredNode);
                    progressTracker.onProgress();
                }
            );

            builder.putProperty(
                propertyKey,
                NodeProperty.of(
                    propertyKey,
                    nodeProperty.propertyState(),
                    nodePropertiesBuilder.build(
                        filteredNodeCount,
                        filteredNodeTranslator,
                        highestOriginalId
                    )
                )
            );
        });
        progressTracker.endSubTask();
        return builder.build();
    }

    private static NodePropertiesBuilder<?> getPropertiesBuilder(
        NodeTranslator nodeTranslator,
        NodePropertyValues inputNodePropertyValues,
        Concurrency concurrency
    ) {
        NodePropertiesBuilder<?> propertiesBuilder = switch (inputNodePropertyValues.valueType()) {
            case LONG -> {
                var longNodePropertiesBuilder = LongNodePropertiesBuilder.of(
                    DefaultValue.forLong(),
                    concurrency
                );
                yield new NodePropertiesBuilder<>(inputNodePropertyValues, longNodePropertiesBuilder) {
                    @Override
                    public void accept(long inputNode, long filteredNode) {

                        propertyBuilder
                            .set(nodeTranslator.toOriginalNodeId(inputNode), inputProperties.longValue(inputNode));
                    }
                };
            }
            case DOUBLE -> {
                var doubleNodePropertiesBuilder = new DoubleNodePropertiesBuilder(
                    DefaultValue.forDouble(),
                    concurrency
                );
                yield new NodePropertiesBuilder<>(inputNodePropertyValues, doubleNodePropertiesBuilder) {
                    @Override
                    public void accept(long inputNode, long filteredNode) {
                        propertyBuilder
                            .set(nodeTranslator.toOriginalNodeId(inputNode), inputProperties.doubleValue(inputNode));
                    }
                };
            }
            case DOUBLE_ARRAY -> {
                var doubleArrayNodePropertiesBuilder = new DoubleArrayNodePropertiesBuilder(
                    DefaultValue.forDoubleArray(),
                    concurrency
                );
                yield new NodePropertiesBuilder<>(inputNodePropertyValues, doubleArrayNodePropertiesBuilder) {
                    @Override
                    public void accept(long inputNode, long filteredNode) {
                        propertyBuilder.set(
                            nodeTranslator.toOriginalNodeId(inputNode),
                            inputProperties.doubleArrayValue(inputNode)
                        );
                    }
                };
            }
            case FLOAT_ARRAY -> {
                var floatArrayNodePropertiesBuilder = new FloatArrayNodePropertiesBuilder(
                    DefaultValue.forFloatArray(),
                    concurrency
                );

                yield new NodePropertiesBuilder<>(inputNodePropertyValues, floatArrayNodePropertiesBuilder) {
                    @Override
                    public void accept(long inputNode, long filteredNode) {
                        propertyBuilder.set(
                            nodeTranslator.toOriginalNodeId(inputNode),
                            inputProperties.floatArrayValue(inputNode)
                        );
                    }
                };
            }
            case LONG_ARRAY -> {
                var longArrayNodePropertiesBuilder = new LongArrayNodePropertiesBuilder(
                    DefaultValue.forFloatArray(),
                    concurrency
                );

                yield new NodePropertiesBuilder<>(inputNodePropertyValues, longArrayNodePropertiesBuilder) {
                    @Override
                    public void accept(long inputNode, long filteredNode) {
                        propertyBuilder.set(
                            nodeTranslator.toOriginalNodeId(inputNode),
                            inputProperties.longArrayValue(inputNode)
                        );
                    }
                };
            }
            case FLOAT_VECTOR -> {
                var floatVectorNodePropertiesBuilder = new FloatVectorNodePropertiesBuilder(
                    DefaultValue.forFloatArray(),
                    concurrency
                );

                yield new NodePropertiesBuilder<>(inputNodePropertyValues, floatVectorNodePropertiesBuilder) {
                    @Override
                    public void accept(long inputNode, long filteredNode) {
                        propertyBuilder.set(
                            nodeTranslator.toOriginalNodeId(inputNode),
                            inputProperties.floatArrayValue(inputNode)
                        );
                    }
                };
            }
            case DOUBLE_VECTOR -> {
                var doubleVectorNodePropertiesBuilder = new DoubleVectorNodePropertiesBuilder(
                    DefaultValue.forDoubleArray(),
                    concurrency
                );

                yield new NodePropertiesBuilder<>(inputNodePropertyValues, doubleVectorNodePropertiesBuilder) {
                    @Override
                    public void accept(long inputNode, long filteredNode) {
                        propertyBuilder.set(
                            nodeTranslator.toOriginalNodeId(inputNode),
                            inputProperties.doubleArrayValue(inputNode)
                        );
                    }
                };
            }
            case UNKNOWN, STRING, UNTYPED_ARRAY -> throw new UnsupportedOperationException(
                "Cannot import properties of type UNKNOWN"
            );
        };

        return propertiesBuilder;
    }

    private NodesFilter() {
    }

    private static final class NodeFilterTask implements Runnable {
        private final Partition partition;
        private final Expression expression;
        private final EvaluationContext.NodeEvaluationContext nodeContext;
        private final ProgressTracker progressTracker;
        private final GraphStore inputGraphStore;
        private final NodesBuilder nodesBuilder;

        static Iterator<NodeFilterTask> of(
            GraphStore inputGraphStore,
            Expression expression,
            Map<String, Object> parameterMap,
            Iterator<Partition> partitions,
            NodesBuilder nodesBuilder,
            ProgressTracker progressTracker
        ) {
            return new AbstractIterator<>() {
                @Override
                protected NodeFilterTask fetch() {
                    if (!partitions.hasNext()) {
                        return done();
                    }

                    return new NodeFilterTask(
                        partitions.next(),
                        expression,
                        parameterMap,
                        inputGraphStore,
                        nodesBuilder,
                        progressTracker
                    );
                }
            };
        }

        private NodeFilterTask(
            Partition partition,
            Expression expression,
            Map<String, Object> parameterMap,
            GraphStore inputGraphStore,
            NodesBuilder nodesBuilder,
            ProgressTracker progressTracker
        ) {
            this.partition = partition;
            this.expression = expression;
            this.inputGraphStore = inputGraphStore;
            this.nodesBuilder = nodesBuilder;
            this.nodeContext = new EvaluationContext.NodeEvaluationContext(inputGraphStore, parameterMap);
            this.progressTracker = progressTracker;
        }

        @Override
        public void run() {
            var nodeTranslator = inputGraphStore.nodeTranslator();
            var labelInformation = inputGraphStore.nodes().labelInformation();

            partition.consume(node -> {
                nodeContext.init(node);
                if (expression.evaluate(nodeContext) == Expression.TRUE) {
                    var originalId = nodeTranslator.toOriginalNodeId(node);
                    var labels = NodeLabelTokens.of(labelInformation.nodeLabelsForNodeId(node));
                    nodesBuilder.addNode(originalId, labels);
                }
                progressTracker.onProgress();
            });
        }
    }

    public abstract static class NodePropertiesBuilder<T extends InnerNodePropertiesBuilder> {
        final NodePropertyValues inputProperties;
        final T propertyBuilder;

        NodePropertiesBuilder(NodePropertyValues inputProperties, T propertyBuilder) {
            this.inputProperties = inputProperties;
            this.propertyBuilder = propertyBuilder;
        }

        public abstract void accept(long inputNode, long filteredNode);

        public NodePropertyValues build(long size, NodeTranslator nodeTranslator, long highestOriginalId) {
            return propertyBuilder.build(size, nodeTranslator::toMappedNodeId, highestOriginalId);
        }
    }
}
