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
package org.neo4j.gds.projection;

import com.carrotsearch.hppc.IntHashSet;
import com.carrotsearch.hppc.IntObjectHashMap;
import com.carrotsearch.hppc.IntObjectMap;
import com.carrotsearch.hppc.IntSet;
import org.neo4j.gds.ElementIdentifier;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.NodeProjections;
import org.neo4j.gds.PropertyMapping;
import org.neo4j.gds.RelationshipProjections;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.compat.InternalReadOps;
import org.neo4j.gds.core.GraphDimensions;
import org.neo4j.gds.transaction.TransactionContext;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.internal.kernel.api.Read;
import org.neo4j.internal.kernel.api.TokenRead;
import org.neo4j.kernel.api.KernelTransaction;
import org.neo4j.kernel.api.StatementConstants;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.neo4j.gds.ElementProjection.PROJECT_ALL;
import static org.neo4j.gds.core.GraphDimensions.ANY_LABEL;
import static org.neo4j.gds.core.GraphDimensions.ANY_RELATIONSHIP_TYPE;
import static org.neo4j.gds.core.GraphDimensions.NO_SUCH_LABEL;
import static org.neo4j.gds.core.GraphDimensions.NO_SUCH_RELATIONSHIP_TYPE;

public final class GraphDimensionsReader extends StatementFunction<GraphDimensions> {
    private final IdGeneratorFactory idGeneratorFactory;
    private final Map<NodeLabel, String> nodeLabelMappings;
    private final Map<RelationshipType, String> relationshipTypeMappings;
    private final Collection<String> nodeProperties;
    private final Collection<String> relationshipProperties;

    static GraphDimensions graphDimensionsReader(
        TransactionContext transactionContext,
        NodeProjections nodeProjections,
        RelationshipProjections relationshipProjections,
        IdGeneratorFactory idGeneratorFactory
    ) {
        var nodeProjectionsMap = nodeProjections.projections();
        var relationshipProjectionsMap = relationshipProjections.projections();
        var nodeLabelMappings = nodeProjectionsMap.entrySet().stream()
            .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().label()));

        var relationshipTypeMappings = relationshipProjectionsMap.entrySet().stream()
            .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().type()));

        var nodeProperties = nodeProjectionsMap.values().stream()
            .flatMap(projection -> projection.properties().stream())
            .map(PropertyMapping::externalPropertyKey)
            .distinct()
            .toList();

        var relationshipProperties = relationshipProjectionsMap.values().stream()
            .flatMap(projection -> projection.properties().stream())
            .map(PropertyMapping::externalPropertyKey)
            .distinct()
            .toList();

        return new GraphDimensionsReader(
            transactionContext,
            idGeneratorFactory,
            nodeLabelMappings,
            relationshipTypeMappings,
            nodeProperties,
            relationshipProperties
        ).call();
    }

    public GraphDimensionsReader(
        TransactionContext tx,
        IdGeneratorFactory idGeneratorFactory,
        Map<NodeLabel, String> nodeLabelMappings,
        Map<RelationshipType, String> relationshipTypeMappings,
        Collection<String> nodeProperties,
        Collection<String> relationshipProperties
    ) {
        super(tx);
        this.idGeneratorFactory = idGeneratorFactory;
        this.nodeLabelMappings = nodeLabelMappings;
        this.relationshipTypeMappings = relationshipTypeMappings;
        this.nodeProperties = nodeProperties;
        this.relationshipProperties = relationshipProperties;
    }

    @Override
    public GraphDimensions apply(KernelTransaction transaction) throws RuntimeException {
        TokenRead tokenRead = transaction.tokenRead();
        Read dataRead = transaction.dataRead();

        final TokenElementIdentifierMappings<NodeLabel> labelTokenNodeLabelMappings = getNodeLabelTokens(tokenRead);

        final TokenElementIdentifierMappings<RelationshipType> typeTokenRelTypeMappings = getRelationshipTypeTokens(tokenRead);

        Map<String, Integer> nodePropertyTokens = loadPropertyTokens(nodeProperties, tokenRead);
        Map<String, Integer> relationshipPropertyTokens = loadPropertyTokens(relationshipProperties, tokenRead);

        var labelTokenKeys = labelTokenNodeLabelMappings.tokens();
        if (labelTokenKeys.isEmpty()) {
            labelTokenKeys.add(ANY_LABEL);
        }
        long nodeCount = 0;
        for (var labelTokenKey : labelTokenKeys) {
            nodeCount += dataRead.estimateCountsForNode(labelTokenKey.value);
        }
        final long allNodesCount = InternalReadOps.getHighestPossibleNodeCount(idGeneratorFactory);
        long finalNodeCount = labelTokenNodeLabelMappings.tokens().contains(ANY_LABEL)
            ? allNodesCount
            : Math.min(nodeCount, allNodesCount);
        long highestNodeId = InternalReadOps.getHighestNodeId(idGeneratorFactory);

        Map<RelationshipType, Long> relationshipCounts = getRelationshipCountsByType(
            dataRead,
            labelTokenNodeLabelMappings.mappings(),
            typeTokenRelTypeMappings.mappings()
        );
        long relCountUpperBound = relationshipCounts.values().stream().mapToLong(Long::longValue).sum();
        long allRelationshipsCount = dataRead.relationshipsGetCount();

        return GraphDimensions.builder()
            .nodeCount(finalNodeCount)
            .nodeIdCapacityEstimate(allNodesCount)
            .highestNodeId(highestNodeId)
            .relCountUpperBound(relCountUpperBound)
            .relationshipCounts(relationshipCounts)
            .highestRelationshipId(allRelationshipsCount)
            .tokenNodeLabelMapping(labelTokenNodeLabelMappings.mappings())
            .tokenRelationshipTypeMapping(typeTokenRelTypeMappings.mappings())
            .nodePropertyTokens(nodePropertyTokens)
            .relationshipPropertyTokens(relationshipPropertyTokens)
            .build();
    }

    private TokenElementIdentifierMappings<NodeLabel> getNodeLabelTokens(TokenRead tokenRead) {
        var labelTokenNodeLabelMappings = new TokenElementIdentifierMappings<NodeLabel>(ANY_LABEL);
        for (Map.Entry<NodeLabel, String> entry : nodeLabelMappings.entrySet()) {
            NodeLabel nodeLabel = entry.getKey();
            String neoLabel = entry.getValue();
            int labelToken;
            if (neoLabel.equals(PROJECT_ALL)) labelToken = ANY_LABEL;
            else labelToken = getNodeLabelToken(tokenRead, neoLabel);
            labelTokenNodeLabelMappings.put(labelToken, nodeLabel);
        }
        return labelTokenNodeLabelMappings;
    }

    private TokenElementIdentifierMappings<RelationshipType> getRelationshipTypeTokens(TokenRead tokenRead) {
        var typeTokenRelTypeMappings = new TokenElementIdentifierMappings<RelationshipType>(ANY_RELATIONSHIP_TYPE);
        relationshipTypeMappings.forEach((relType, neoRelType) -> {
            var typeToken = neoRelType.equals(PROJECT_ALL) ? ANY_RELATIONSHIP_TYPE : getRelationshipTypeToken(
                tokenRead,
                neoRelType
            );
            typeTokenRelTypeMappings.put(typeToken, relType);
        });
        return typeTokenRelTypeMappings;
    }

    private Map<String, Integer> loadPropertyTokens(Collection<String> properties, TokenRead tokenRead) {
        var propertyTokens = new HashMap<String, Integer>();
        for (String property : properties) {
            var token = property != null ? tokenRead.propertyKey(property) : StatementConstants.NO_SUCH_PROPERTY_KEY;
            propertyTokens.put(property, token);
        }
        return propertyTokens;
    }

    private Map<RelationshipType, Long> getRelationshipCountsByType(
        Read dataRead,
        IntObjectMap<List<NodeLabel>> labelTokenNodeLabelMappings,
        IntObjectMap<List<RelationshipType>> typeTokenRelTypeMappings
    ) {
        Map<RelationshipType, Long> relationshipCountsByType = new HashMap<>();
        for (var relTypeCursor : typeTokenRelTypeMappings) {
            var relationshipTypes = relTypeCursor.value;
            if (relTypeCursor.key == ANY_RELATIONSHIP_TYPE && relationshipTypes == null) relationshipTypes = Collections.singletonList(RelationshipType.ALL_RELATIONSHIPS);
            for (var relType : relationshipTypes) {
                if (relTypeCursor.key != NO_SUCH_RELATIONSHIP_TYPE) {
                    long relCount = 0;
                    for (var nodeLabelCursor : labelTokenNodeLabelMappings.keys()) {
                        relCount += relCountUpperBoundForLabelAndType(dataRead, nodeLabelCursor.value, relTypeCursor.key);
                    }
                    relationshipCountsByType.put(relType, relCount);
                }
            }
        }
        return relationshipCountsByType;
    }

    private static long relCountUpperBoundForLabelAndType(Read dataRead, int labelId, int id) {
        return Math.max(
            dataRead.estimateCountsForRelationships(labelId, id, ANY_LABEL),
            dataRead.estimateCountsForRelationships(ANY_LABEL, id, labelId)
        );
    }

    private int getNodeLabelToken(TokenRead tokenRead, String nodeLabel) {
        int labelToken = tokenRead.nodeLabel(nodeLabel);
        return labelToken == StatementConstants.NO_SUCH_LABEL ? NO_SUCH_LABEL : labelToken;
    }

    private int getRelationshipTypeToken(TokenRead tokenRead, String relationshipType) {
        int relationshipToken = tokenRead.relationshipType(relationshipType);
        return relationshipToken == StatementConstants.NO_SUCH_RELATIONSHIP_TYPE ? NO_SUCH_RELATIONSHIP_TYPE : relationshipToken;
    }

    public static class TokenElementIdentifierMappings<T extends ElementIdentifier> {
        private final IntObjectMap<List<T>> mappings;
        private final int allToken;

        TokenElementIdentifierMappings(int allToken) {
            this.allToken = allToken;
            this.mappings = new IntObjectHashMap<>();
        }

        /**
         * @return The element identifier tokens mapped by this instance. The {@code allToken} or "ANY_" token is
         * treated special: if it is the only token, an empty token set is returned. If it is present together with
         * some other token, then both are returned.
         */
        IntSet tokens() {
            var keySet = new IntHashSet(mappings.keys().size());
            boolean allNodes = true;
            for (var key : mappings.keys()) {
                keySet.add(key.value);
                allNodes = key.value == allToken;
            }
            if (allNodes) return new IntHashSet();
            return keySet;
        }

        IntObjectMap<List<T>> mappings() {
            return this.mappings;
        }

        public void put(int key, T value) {
            if (!this.mappings.containsKey(key)) {
                this.mappings.put(key, new ArrayList<>());
            }
            this.mappings.get(key).add(value);
        }

    }
}
