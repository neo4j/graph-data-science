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
package org.neo4j.gds.core;

import com.carrotsearch.hppc.IntCollection;
import com.carrotsearch.hppc.IntHashSet;
import com.carrotsearch.hppc.IntObjectAssociativeContainer;
import com.carrotsearch.hppc.IntObjectHashMap;
import com.carrotsearch.hppc.IntObjectMap;
import com.carrotsearch.hppc.ObjectIntHashMap;
import com.carrotsearch.hppc.ObjectIntMap;
import com.carrotsearch.hppc.cursors.IntObjectCursor;
import com.carrotsearch.hppc.procedures.IntProcedure;
import org.jetbrains.annotations.Nullable;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.RelationshipType;

import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Spliterators;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

public record GraphDimensions(
    long nodeCount,
    Optional<Long> highestNodeId,
    Optional<Long> nodeIdCapacityEstimate,
    long relCountUpperBound,
    Map<RelationshipType, Long> relationshipCounts,
    long highestRelationshipId,           // upper bound: the kernel API may count relationships we don't load
    @Nullable IntObjectMap<List<NodeLabel>> tokenNodeLabelMapping,
    @Nullable IntObjectMap<List<RelationshipType>> tokenRelationshipTypeMapping,
    Map<String, Integer> nodePropertyTokens,
    DimensionsMap nodePropertyDimensions,
    Map<String, Integer> relationshipPropertyTokens,
    int estimationNodeLabelCount
) {

    public static final int ANY_LABEL = -1;
    public static final int ANY_RELATIONSHIP_TYPE = -1;
    public static final int NO_SUCH_LABEL = -2;
    public static final int NO_SUCH_RELATIONSHIP_TYPE = -2;
    public static final int IGNORE = -4;

    private static IntCollection tokens(IntCollection from, int allToken) {
        var keys = new IntHashSet(from.size());
        AtomicBoolean hasOnlyAllToken = new AtomicBoolean(true);
        from.forEach((IntProcedure) cursor -> {
            keys.add(cursor);
            var isAllToken = cursor == allToken;
            hasOnlyAllToken.set(isAllToken);
        });
        if (hasOnlyAllToken.get()) return new IntHashSet();
        return keys;
    }

    /**
     * @return A collection with distinct node label tokens; empty means only the ANY_LABEL token was present.
     * Will return {@code null} if there is no {@code tokenNodeLabelMapping}.
     * I don't know why; different users of {@code tokenRelationshipTypeMapping} seem to expect different semantics.
     */
    @Nullable public IntCollection nodeLabelTokens() {
        return tokenNodeLabelMapping == null ? null : tokens(tokenNodeLabelMapping.keys(), ANY_LABEL);
    }

    /**
     * @return A collection with distinct relationship type tokens; empty means only the ANY_RELATIONSHIP_TYPE token was present.
     * Will return {@code null} if there is no {@code tokenRelationshipTypeMapping}.
     * I don't know why; different users of {@code tokenRelationshipTypeMapping} seem to expect different semantics.
     */
    @Nullable public IntCollection relationshipTypeTokens() {
        return tokenRelationshipTypeMapping == null ? null : tokens(
            tokenRelationshipTypeMapping.keys(),
            ANY_RELATIONSHIP_TYPE
        );
    }

    public Collection<NodeLabel> availableNodeLabels() {
        var nodeLabelsIterator = Optional.ofNullable(tokenNodeLabelMapping())
            .map(IntObjectAssociativeContainer::values)
            .map(Iterable::spliterator)
            .orElseGet(Spliterators::emptySpliterator);
        return StreamSupport.stream(nodeLabelsIterator, false)
            .flatMap(cursor -> cursor.value.stream())
            .collect(Collectors.toSet());
    }

    public Collection<NodeLabel> starNodeLabelMappings() {
        return Optional.ofNullable(tokenNodeLabelMapping())
            .orElseGet(IntObjectHashMap::new)
            .getOrDefault(ANY_LABEL, List.of());
    }

    public long averageDegree() {
        return nodeCount == 0 ? 0 : relCountUpperBound / nodeCount;
    }

    public @Nullable ObjectIntMap<RelationshipType> relationshipTypeTokenMapping() {
        if (tokenRelationshipTypeMapping() == null) {
            return null;
        }
        ObjectIntMap<RelationshipType> relationshipTypeTypeTokenMapping = new ObjectIntHashMap<>();
        tokenRelationshipTypeMapping().forEach((Consumer<? super IntObjectCursor<List<RelationshipType>>>) cursor -> {
            var typeToken = cursor.key;
            var relationshipTypes = cursor.value;
            relationshipTypes.forEach(relationshipType -> relationshipTypeTypeTokenMapping.put(relationshipType, typeToken));
        });
        return relationshipTypeTypeTokenMapping;
    }

    public long estimatedRelCount(Collection<RelationshipType> relationshipTypes) {
        if (!(relationshipTypes.contains(RelationshipType.ALL_RELATIONSHIPS))) {
            Map<RelationshipType, Long> relCounts = relationshipCounts();
            if (relCounts.keySet().containsAll(relationshipTypes)) {
                return relationshipTypes.stream().mapToLong(relCounts::get).sum();
            }
        }
        return relCountUpperBound();
    }

    public static GraphDimensions of(long nodeCount) {
        return of(nodeCount, 0);
    }

    public static GraphDimensions of(long nodeCount, long relationshipCount) {
        return builder()
            .nodeCount(nodeCount)
            .relationshipCounts(Map.of(RelationshipType.ALL_RELATIONSHIPS, relationshipCount))
            .relCountUpperBound(relationshipCount)
            .build();
    }

    public static Builder builder() {
        return new Builder();
    }

    private static int computeEstimationNodeLabelCount(@Nullable IntObjectMap<List<NodeLabel>> mapping) {
        var nodeLabels = new HashSet<NodeLabel>();
        if (mapping != null) {
            for (var tokenToLabels : mapping) {
                nodeLabels.addAll(tokenToLabels.value);
            }
        }
        return nodeLabels.stream().allMatch(l -> l.equals(NodeLabel.ALL_NODES)) ? 0 : nodeLabels.size();
    }

    public static final class Builder {
        private @Nullable Long nodeCount;
        private @Nullable Long highestNodeId;
        private @Nullable Long nodeIdCapacityEstimate;
        private long relCountUpperBound = 0L;
        private Map<RelationshipType, Long> relationshipCounts = new LinkedHashMap<>();
        private @Nullable Long highestRelationshipId;           // default: relCountUpperBound
        private @Nullable IntObjectMap<List<NodeLabel>> tokenNodeLabelMapping;
        private @Nullable IntObjectMap<List<RelationshipType>> tokenRelationshipTypeMapping;
        private Map<String, Integer> nodePropertyTokens = new LinkedHashMap<>();
        private DimensionsMap nodePropertyDimensions = new DimensionsMap(Map.of());
        private Map<String, Integer> relationshipPropertyTokens = new LinkedHashMap<>();
        private @Nullable Integer estimationNodeLabelCount;     // default: computed from tokenNodeLabelMapping

        private Builder() {}

        public Builder from(GraphDimensions other) {
            this.nodeCount = other.nodeCount();
            this.highestNodeId = other.highestNodeId().orElse(null);
            this.nodeIdCapacityEstimate = other.nodeIdCapacityEstimate().orElse(null);
            this.relCountUpperBound = other.relCountUpperBound();
            this.relationshipCounts = other.relationshipCounts();
            this.highestRelationshipId = other.highestRelationshipId();
            this.tokenNodeLabelMapping = other.tokenNodeLabelMapping();
            this.tokenRelationshipTypeMapping = other.tokenRelationshipTypeMapping();
            this.nodePropertyTokens = other.nodePropertyTokens();
            this.nodePropertyDimensions = other.nodePropertyDimensions();
            this.relationshipPropertyTokens = other.relationshipPropertyTokens();
            this.estimationNodeLabelCount = other.estimationNodeLabelCount();
            return this;
        }

        public Builder nodeCount(long v) { this.nodeCount = v; return this; }
        public Builder highestNodeId(long v) { this.highestNodeId = v; return this; }
        public Builder nodeIdCapacityEstimate(long v) { this.nodeIdCapacityEstimate = v; return this; }
        public Builder nodeIdCapacityEstimate(Optional<Long> v) { this.nodeIdCapacityEstimate = v.orElse(null); return this; }
        public Builder relCountUpperBound(long v) { this.relCountUpperBound = v; return this; }
        public Builder relationshipCounts(Map<RelationshipType, Long> v) { this.relationshipCounts = v; return this; }
        public Builder highestRelationshipId(long v) { this.highestRelationshipId = v; return this; }
        public Builder tokenNodeLabelMapping(@Nullable IntObjectMap<List<NodeLabel>> v) { this.tokenNodeLabelMapping = v; return this; }
        public Builder tokenRelationshipTypeMapping(@Nullable IntObjectMap<List<RelationshipType>> v) { this.tokenRelationshipTypeMapping = v; return this; }
        public Builder nodePropertyTokens(Map<String, Integer> v) { this.nodePropertyTokens = v; return this; }
        public Builder nodePropertyDimensions(DimensionsMap v) { this.nodePropertyDimensions = v; return this; }
        public Builder relationshipPropertyTokens(Map<String, Integer> v) { this.relationshipPropertyTokens = v; return this; }
        public Builder putRelationshipPropertyToken(String k, Integer v) { this.relationshipPropertyTokens.put(k, v); return this; }
        public Builder estimationNodeLabelCount(int v) { this.estimationNodeLabelCount = v; return this; }
        public Builder putRelationshipCount(RelationshipType k, long v) { this.relationshipCounts.put(k, v); return this; }
        public Builder putAllRelationshipCounts(Map<RelationshipType, Long> v) { this.relationshipCounts.putAll(v); return this; }

        public GraphDimensions build() {
            if (nodeCount == null) {
                throw new IllegalStateException("Cannot build GraphDimensions, attribute 'nodeCount' is not set");
            }
            return new GraphDimensions(
                nodeCount,
                Optional.ofNullable(highestNodeId),
                Optional.ofNullable(nodeIdCapacityEstimate),
                relCountUpperBound,
                relationshipCounts,
                highestRelationshipId != null ? highestRelationshipId : relCountUpperBound,
                tokenNodeLabelMapping,
                tokenRelationshipTypeMapping,
                nodePropertyTokens,
                nodePropertyDimensions,
                relationshipPropertyTokens,
                estimationNodeLabelCount != null
                    ? estimationNodeLabelCount
                    : computeEstimationNodeLabelCount(tokenNodeLabelMapping)
            );
        }
    }
}
