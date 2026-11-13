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

import com.carrotsearch.hppc.IntObjectMap;
import org.jetbrains.annotations.Nullable;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.RelationshipType;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public record GraphDimensions(
    NodeCount _nodeCount,
    RelationshipCount relationshipCount,
    Optional<Long> highestNodeId,
    Optional<Long> nodeIdCapacityEstimate,
    long relCountUpperBound,
    Map<RelationshipType, Long> relationshipCounts,
    long highestRelationshipId,           // upper bound: the kernel API may count relationships we don't load
    TokenElementIdentifierMap<NodeLabel> tokenNodeLabelMapping,
    TokenElementIdentifierMap<RelationshipType> tokenRelationshipTypeMapping,
    Map<String, Integer> nodePropertyTokens,
    DimensionsMap nodePropertyDimensions,
    Map<String, Integer> relationshipPropertyTokens
) {
    public record NodeCount(long value, Optional<Long> highestPossible) {}
    public record RelationshipCount(long upperBound, Map<RelationshipType, Long> byType, long highestId) {
        public long upperBoundFor(RelationshipType type) {
            return byType.getOrDefault(type, upperBound);
        }
    }

    public static final int ANY_LABEL = -1;
    public static final int ANY_RELATIONSHIP_TYPE = -1;
    public static final int NO_SUCH_LABEL = -2;
    public static final int NO_SUCH_RELATIONSHIP_TYPE = -2;
    public static final int IGNORE = -4;

    public int estimationNodeLabelCount() {
        return tokenNodeLabelMapping.tokens().size();
    }

    public long nodeCount() {
        return _nodeCount.value();
    }

    public Optional<Long> nodeIdCapacityEstimate() {
        return _nodeCount.highestPossible();
    }

    public Map<RelationshipType, Long> relationshipCounts() {
        return relationshipCount.byType;
    }

    public long relCountUpperBound() {
        return relationshipCount().upperBound();
    }

    public long highestRelationshipId() {
        return relationshipCount().highestId();
    }

    public long averageDegree() {
        return _nodeCount.value == 0 ? 0 : relationshipCount.upperBound / _nodeCount.value;
    }

    public long estimatedRelCount(Collection<RelationshipType> relationshipTypes) {
        if (!(relationshipTypes.contains(RelationshipType.ALL_RELATIONSHIPS))) {
            Map<RelationshipType, Long> relCounts = relationshipCounts();
            if (relCounts.keySet().containsAll(relationshipTypes)) {
                return relationshipTypes.stream().mapToLong(relCounts::get).sum();
            }
        }
        return relationshipCount.upperBound();
    }

    public boolean hasUnknownNodeLabelToken() {
        return tokenNodeLabelMapping.hasToken(NO_SUCH_LABEL);
    }

    public boolean hasUnknownRelationshipTypeToken() {
        return tokenRelationshipTypeMapping.hasToken(NO_SUCH_RELATIONSHIP_TYPE);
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

    public static final class Builder {
        private @Nullable Long nodeCount;
        private @Nullable Long highestNodeId;
        private @Nullable Long nodeIdCapacityEstimate;
        private long relCountUpperBound = 0L;
        private Map<RelationshipType, Long> relationshipCounts = new LinkedHashMap<>();
        private @Nullable Long highestRelationshipId;           // default: relCountUpperBound
        private TokenElementIdentifierMap<NodeLabel> tokenNodeLabelMap;
        private TokenElementIdentifierMap<RelationshipType> tokenRelationshipTypeMap;
        private Map<String, Integer> nodePropertyTokens = new LinkedHashMap<>();
        private DimensionsMap nodePropertyDimensions = new DimensionsMap(Map.of());
        private Map<String, Integer> relationshipPropertyTokens = new LinkedHashMap<>();

        private Builder() {}

        public Builder from(GraphDimensions other) {
            this.nodeCount = other.nodeCount();
            this.highestNodeId = other.highestNodeId().orElse(null);
            this.nodeIdCapacityEstimate = other.nodeIdCapacityEstimate().orElse(null);
            this.relCountUpperBound = other.relCountUpperBound();
            this.relationshipCounts = other.relationshipCounts();
            this.highestRelationshipId = other.relationshipCount.highestId();
            this.tokenNodeLabelMap = other.tokenNodeLabelMapping();
            this.tokenRelationshipTypeMap = other.tokenRelationshipTypeMapping();
            this.nodePropertyTokens = other.nodePropertyTokens();
            this.nodePropertyDimensions = other.nodePropertyDimensions();
            this.relationshipPropertyTokens = other.relationshipPropertyTokens();
            return this;
        }

        public Builder nodeCount(long v) { this.nodeCount = v; return this; }
        public Builder highestNodeId(long v) { this.highestNodeId = v; return this; }
        public Builder nodeIdCapacityEstimate(long v) { this.nodeIdCapacityEstimate = v; return this; }
        public Builder nodeIdCapacityEstimate(Optional<Long> v) { this.nodeIdCapacityEstimate = v.orElse(null); return this; }
        public Builder relCountUpperBound(long v) { this.relCountUpperBound = v; return this; }
        public Builder relationshipCounts(Map<RelationshipType, Long> v) { this.relationshipCounts = v; return this; }
        public Builder highestRelationshipId(long v) { this.highestRelationshipId = v; return this; }
        public Builder tokenNodeLabelMapping(TokenElementIdentifierMap<NodeLabel> v) { this.tokenNodeLabelMap = v; return this; }
        public Builder tokenNodeLabelMapping(IntObjectMap<List<NodeLabel>> v) { this.tokenNodeLabelMap = new TokenElementIdentifierMap<>(v, ANY_LABEL); return this; }
        public Builder tokenRelationshipTypeMapping(TokenElementIdentifierMap<RelationshipType> v) { this.tokenRelationshipTypeMap = v; return this; }
        public Builder tokenRelationshipTypeMapping(IntObjectMap<List<RelationshipType>> v) { this.tokenRelationshipTypeMap = new TokenElementIdentifierMap<>(v, ANY_RELATIONSHIP_TYPE); return this; }
        public Builder nodePropertyTokens(Map<String, Integer> v) { this.nodePropertyTokens = v; return this; }
        public Builder nodePropertyDimensions(DimensionsMap v) { this.nodePropertyDimensions = v; return this; }
        public Builder relationshipPropertyTokens(Map<String, Integer> v) { this.relationshipPropertyTokens = v; return this; }
        public Builder putRelationshipPropertyToken(String k, Integer v) { this.relationshipPropertyTokens.put(k, v); return this; }
        public Builder putRelationshipCount(RelationshipType k, long v) { this.relationshipCounts.put(k, v); return this; }
        public Builder putAllRelationshipCounts(Map<RelationshipType, Long> v) { this.relationshipCounts.putAll(v); return this; }

        public GraphDimensions build() {
            if (nodeCount == null) throw new IllegalStateException("Cannot build GraphDimensions, attribute 'nodeCount' is not set");
            if (tokenNodeLabelMap == null) tokenNodeLabelMap = TokenElementIdentifierMap.builderForNodeLabelTokenMap().build();
            if (highestRelationshipId == null) highestRelationshipId = relCountUpperBound;
            var maybeNodeIdCapacityEstimate = Optional.ofNullable(nodeIdCapacityEstimate);
            return new GraphDimensions(
                new NodeCount(nodeCount, maybeNodeIdCapacityEstimate),
                new RelationshipCount(relCountUpperBound, relationshipCounts, highestRelationshipId),
                Optional.ofNullable(highestNodeId),
                Optional.ofNullable(nodeIdCapacityEstimate),
                relCountUpperBound,
                relationshipCounts,
                highestRelationshipId != null ? highestRelationshipId : relCountUpperBound,
                tokenNodeLabelMap,
                tokenRelationshipTypeMap != null ? tokenRelationshipTypeMap : TokenElementIdentifierMap.builderForRelationshipTypeTokenMap().build(),
                nodePropertyTokens,
                nodePropertyDimensions,
                relationshipPropertyTokens
            );
        }
    }
}
