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
package org.neo4j.gds.core.huge;

import org.apache.commons.lang3.mutable.MutableInt;
import org.jetbrains.annotations.Nullable;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.api.CSRGraph;
import org.neo4j.gds.api.CSRGraphAdapter;
import org.neo4j.gds.api.FilteredIdMap;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.nodes.IdMap;
import org.neo4j.gds.api.nodes.NodeLabelConsumer;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.api.nodes.RootNodeMapping;
import org.neo4j.gds.api.properties.nodes.NodePropertyValues;
import org.neo4j.gds.api.properties.relationships.ModifiableRelationshipCursor;
import org.neo4j.gds.api.properties.relationships.RelationshipConsumer;
import org.neo4j.gds.api.properties.relationships.RelationshipCursor;
import org.neo4j.gds.api.properties.relationships.RelationshipWithPropertyConsumer;
import org.neo4j.gds.api.schema.GraphSchema;
import org.neo4j.gds.collections.ha.HugeIntArray;
import org.neo4j.gds.config.ConcurrencyConfig;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.concurrency.RunWithConcurrency;
import org.neo4j.gds.core.utils.partition.Partition;
import org.neo4j.gds.core.utils.partition.PartitionUtils;
import org.neo4j.gds.utils.CloseableThreadLocal;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.PrimitiveIterator;
import java.util.Set;
import java.util.function.LongPredicate;
import java.util.stream.Stream;

public class NodeFilteredGraph extends CSRGraphAdapter implements FilteredIdMap {

    private static final int NO_DEGREE = -1;

    private final FilteredIdMap filteredIdMap;
    private final RootNodeMapping rootNodeMapping;
    private long relationshipCount;
    private final HugeIntArray degreeCache;
    private final HugeIntArray degreeInverseCache;
    private final CloseableThreadLocal<Graph> threadLocalGraph;

    public NodeFilteredGraph(CSRGraph originalGraph, FilteredIdMap filteredIdMap) {
        this(
            originalGraph,
            filteredIdMap,
            emptyDegreeCache(filteredIdMap),
            originalGraph.characteristics().isInverseIndexed() ? emptyDegreeCache(filteredIdMap) : null,
            -1
        );
    }

    private NodeFilteredGraph(
        CSRGraph originalGraph,
        FilteredIdMap filteredIdMap,
        HugeIntArray degreeCache,
        @Nullable HugeIntArray degreeInverseCache,
        long relationshipCount
    ) {
        super(originalGraph);

        this.degreeCache = degreeCache;
        this.degreeInverseCache = degreeInverseCache;
        this.filteredIdMap = filteredIdMap;
        this.rootNodeMapping = filteredIdMap.rootNodeMapping();
        this.relationshipCount = relationshipCount;
        this.threadLocalGraph = CloseableThreadLocal.withInitial(this::concurrentCopy);
    }

    private static HugeIntArray emptyDegreeCache(IdMap filteredIdMap) {
        var degreeCache = HugeIntArray.newArray(filteredIdMap.nodeCount());
        degreeCache.fill(NO_DEGREE);
        return degreeCache;
    }

    @Override
    public NodeTranslator nodeTranslator() {
        return filteredIdMap.nodeTranslator();
    }

    @Override
    public RootNodeMapping rootNodeMapping() {
        return rootNodeMapping;
    }

    @Override
    public GraphSchema schema() {
        return csrGraph.schema().filterNodeLabels(filteredIdMap.availableNodeLabels());
    }

    @Override
    public PrimitiveIterator.OfLong nodeIterator(Set<NodeLabel> labels) {
        return filteredIdMap.nodeIterator(labels);
    }

    @Override
    public void forEachNode(LongPredicate consumer) {
        filteredIdMap.forEachNode(consumer);
    }

    @Override
    public int degree(long nodeId) {
        int cachedDegree = this.degreeCache.get(nodeId);
        if (cachedDegree != NO_DEGREE) {
            return cachedDegree;
        }

        var degree = new MutableInt();

        this.threadLocalGraph.get().forEachRelationship(nodeId, (s, t) -> {
            degree.increment();
            return true;
        });
        this.degreeCache.set(nodeId, degree.intValue());

        return degree.intValue();
    }

    @Override
    public int degreeWithoutParallelRelationships(long nodeId) {
        var degreeCounter = new NonDuplicateRelationshipsDegreeCounter();

        // iterates only over valid relationships
        forEachRelationship(nodeId, degreeCounter);

        return degreeCounter.degree;
    }

    @Override
    public int degreeInverse(long nodeId) {
        validateIndexInverse();
        int cachedDegree = this.degreeInverseCache.get(nodeId);
        if (cachedDegree != NO_DEGREE) {
            return cachedDegree;
        }

        var degree = new MutableInt();

        this.threadLocalGraph.get().forEachInverseRelationship(nodeId, (s, t) -> {
            degree.increment();
            return true;
        });
        this.degreeInverseCache.set(nodeId, degree.intValue());

        return degree.intValue();
    }

    @Override
    public long nodeCount() {
        return filteredIdMap.nodeCount();
    }

    @Override
    public long nodeCount(NodeLabel nodeLabel) {
        return filteredIdMap.nodeCount(nodeLabel);
    }

    @Override
    public long relationshipCount() {
        if (relationshipCount == -1) {
            doCount();
        }
        return relationshipCount;
    }

    private void doCount() {
        var tasks = PartitionUtils.rangePartition(
            ConcurrencyConfig.TYPED_DEFAULT_CONCURRENCY,
            nodeCount(),
            partition -> new RelationshipCounter(concurrentCopy(), partition),
            Optional.empty()
        );
        RunWithConcurrency.builder()
            .concurrency(ConcurrencyConfig.TYPED_DEFAULT_CONCURRENCY)
            .tasks(tasks)
            .run();

        this.relationshipCount = tasks.stream().mapToLong(RelationshipCounter::relationshipCount).sum();
    }

    @Override
    public long highestOriginalId() {
        return filteredIdMap.highestOriginalId();
    }

    @Override
    public long toMappedNodeId(long originalNodeId) {
        return filteredIdMap.toMappedNodeId(originalNodeId);
    }

    @Override
    public long toRootNodeId(long mappedNodeId) {
        return filteredIdMap.toRootNodeId(mappedNodeId);
    }

    @Override
    public IdMap rootIdMap() {
        return filteredIdMap.rootIdMap();
    }

    @Override
    public long toOriginalNodeId(long mappedNodeId) {
        return filteredIdMap.toOriginalNodeId(mappedNodeId);
    }


    @Override
    public long toFilteredNodeId(long rootNodeId) {
        return filteredIdMap.toFilteredNodeId(rootNodeId);
    }

    @Override
    public boolean containsOriginalId(long originalNodeId) {
        return filteredIdMap.containsOriginalId(originalNodeId);
    }

    @Override
    public String typeId() {
        return filteredIdMap.typeId();
    }

    @Override
    public boolean containsRootNodeId(long rootNodeId) {
        return filteredIdMap.containsRootNodeId(rootNodeId);
    }

    @Override
    public void forEachRelationship(long nodeId, RelationshipConsumer consumer) {
        super.forEachRelationship(rootNodeMapping.toRootNodeId(nodeId), (s, t) -> filterAndConsume(s, t, consumer));
    }

    @Override
    public void forEachRelationship(long nodeId, double fallbackValue, RelationshipWithPropertyConsumer consumer) {
        super.forEachRelationship(
            rootNodeMapping.toRootNodeId(nodeId),
            fallbackValue,
            (s, t, p) -> filterAndConsume(s, t, p, consumer)
        );
    }

    @Override
    public void forEachInverseRelationship(long nodeId, RelationshipConsumer consumer) {
        validateIndexInverse();
        super.forEachInverseRelationship(
            rootNodeMapping.toRootNodeId(nodeId),
            (s, t) -> filterAndConsume(s, t, consumer)
        );
    }

    @Override
    public void forEachInverseRelationship(
        long nodeId,
        double fallbackValue,
        RelationshipWithPropertyConsumer consumer
    ) {
        validateIndexInverse();
        super.forEachInverseRelationship(
            rootNodeMapping.toRootNodeId(nodeId),
            fallbackValue,
            (s, t, p) -> filterAndConsume(s, t, p, consumer)
        );
    }

    @Override
    public Stream<RelationshipCursor> streamRelationships(long nodeId, double fallbackValue) {
        if (!filteredIdMap.containsRootNodeId(rootNodeMapping.toRootNodeId(nodeId))) {
            return Stream.empty();
        }

        return super.streamRelationships(rootNodeMapping.toRootNodeId(nodeId), fallbackValue)
            .filter(rel -> filteredIdMap.containsRootNodeId(rel.targetId()))
            .map(
                rel -> ((ModifiableRelationshipCursor) rel)
                    .setSourceId(nodeId)
                    .setTargetId(filteredIdMap.toFilteredNodeId(rel.targetId()))
            );
    }

    @Override
    public boolean exists(long sourceNodeId, long targetNodeId) {
        return super.exists(rootNodeMapping.toRootNodeId(sourceNodeId), rootNodeMapping.toRootNodeId(targetNodeId));
    }

    @Override
    public long nthTarget(long nodeId, int offset) {
        return Graph.nthTarget(this, nodeId, offset);
    }

    @Override
    public double relationshipProperty(long sourceNodeId, long targetNodeId, double fallbackValue) {
        return super.relationshipProperty(
            rootNodeMapping.toRootNodeId(sourceNodeId),
            rootNodeMapping.toRootNodeId(targetNodeId),
            fallbackValue
        );
    }

    @Override
    public double relationshipProperty(long sourceNodeId, long targetNodeId) {
        return super.relationshipProperty(
            rootNodeMapping.toRootNodeId(sourceNodeId),
            rootNodeMapping.toRootNodeId(targetNodeId)
        );
    }

    @Override
    public CSRGraph concurrentCopy() {
        return new NodeFilteredGraph(
            csrGraph.concurrentCopy(),
            filteredIdMap,
            degreeCache,
            degreeInverseCache,
            relationshipCount
        );
    }

    @Override
    public Set<NodeLabel> availableNodeLabels() {
        return filteredIdMap.availableNodeLabels();
    }

    @Override
    public List<NodeLabel> nodeLabels(long mappedNodeId) {
        return filteredIdMap.nodeLabels(mappedNodeId);
    }

    @Override
    public boolean hasLabel(long mappedNodeId, NodeLabel label) {
        return filteredIdMap.hasLabel(mappedNodeId, label);
    }

    @Override
    public void forEachNodeLabel(long mappedNodeId, NodeLabelConsumer consumer) {
        filteredIdMap.forEachNodeLabel(mappedNodeId, consumer);
    }

    @Override
    public Optional<FilteredIdMap> withFilteredLabels(Collection<NodeLabel> nodeLabels, Concurrency concurrency) {
        return filteredIdMap.withFilteredLabels(nodeLabels, concurrency);
    }

    @Override
    public NodePropertyValues nodeProperties(String propertyKey) {
        NodePropertyValues properties = csrGraph.nodeProperties(propertyKey);
        if (properties == null) {
            return null;
        }
        return new FilteredNodePropertyValues.FilteredToOriginalNodePropertyValues(properties, this);
    }

    private void validateIndexInverse() {
        if (this.degreeInverseCache == null) {
            throw new UnsupportedOperationException(
                "Cannot access inverse relationships as this graph is not inverse indexed."
            );
        }
    }

    private boolean filterAndConsume(long source, long target, RelationshipConsumer consumer) {
        if (filteredIdMap.containsRootNodeId(source) && filteredIdMap.containsRootNodeId(target)) {
            long internalSourceId = filteredIdMap.toFilteredNodeId(source);
            long internalTargetId = filteredIdMap.toFilteredNodeId(target);
            return consumer.accept(internalSourceId, internalTargetId);
        }
        return true;
    }

    private boolean filterAndConsume(
        long source,
        long target,
        double propertyValue,
        RelationshipWithPropertyConsumer consumer
    ) {
        if (filteredIdMap.containsRootNodeId(source) && filteredIdMap.containsRootNodeId(target)) {
            long internalSourceId = filteredIdMap.toFilteredNodeId(source);
            long internalTargetId = filteredIdMap.toFilteredNodeId(target);
            return consumer.accept(internalSourceId, internalTargetId, propertyValue);
        }
        return true;
    }

    static class RelationshipCounter implements Runnable {
        private long relationshipCount;
        private final Graph graph;
        private final Partition partition;

        RelationshipCounter(Graph graph, Partition partition) {
            this.partition = partition;
            this.graph = graph;
            this.relationshipCount = 0;
        }

        @Override
        public void run() {
            partition.consume(nodeId -> graph.forEachRelationship(nodeId, (src, target) -> {
                // we call our filter-safe iterator and count every time
                relationshipCount++;
                return true;
            }));
        }

        long relationshipCount() {
            return relationshipCount;
        }
    }

    private static class NonDuplicateRelationshipsDegreeCounter implements RelationshipConsumer {
        private long previousNodeId;
        private int degree;

        NonDuplicateRelationshipsDegreeCounter() {
            this.previousNodeId = -1;
        }

        @Override
        public boolean accept(long s, long t) {
            if (t != previousNodeId) {
                degree++;
                previousNodeId = t;
            }
            return true;
        }
    }
}
