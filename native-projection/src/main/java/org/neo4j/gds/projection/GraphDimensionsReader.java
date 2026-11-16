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

import com.carrotsearch.hppc.IntObjectMap;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.NodeProjections;
import org.neo4j.gds.PropertyMapping;
import org.neo4j.gds.RelationshipProjections;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.compat.InternalReadOps;
import org.neo4j.gds.core.GraphDimensions;
import org.neo4j.gds.core.RelationshipCount;
import org.neo4j.gds.core.TokenElementIdentifierMap;
import org.neo4j.gds.transaction.TransactionContext;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.internal.kernel.api.Read;
import org.neo4j.internal.kernel.api.TokenRead;
import org.neo4j.kernel.api.KernelTransaction;
import org.neo4j.kernel.api.StatementConstants;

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

        final TokenElementIdentifierMap<NodeLabel> labelTokenNodeLabelMappings = getNodeLabelTokens(tokenRead);
        final TokenElementIdentifierMap<RelationshipType> typeTokenRelTypeMappings = getRelationshipTypeTokens(tokenRead);

        Map<String, Integer> nodePropertyTokens = loadPropertyTokens(nodeProperties, tokenRead);
        Map<String, Integer> relationshipPropertyTokens = loadPropertyTokens(relationshipProperties, tokenRead);

        Map<RelationshipType, Long> relationshipCounts = getRelationshipCountsByType(
            dataRead,
            labelTokenNodeLabelMappings.mappings(),
            typeTokenRelTypeMappings.mappings()
        );
        long relCountUpperBound = relationshipCounts.values().stream().mapToLong(Long::longValue).sum();
        long allRelationshipsCount = dataRead.relationshipsGetCount();
        var nodeCount = getNodeCount(dataRead, labelTokenNodeLabelMappings);
        long highestNodeId = InternalReadOps.getHighestNodeId(idGeneratorFactory);

        return GraphDimensions.builder()
            .nodeCount(nodeCount.value())
            .nodeIdCapacityEstimate(nodeCount.highestPossibleValue())
            .highestNodeId(highestNodeId)
            .relationshipCount(new RelationshipCount(relCountUpperBound, relationshipCounts, allRelationshipsCount))
            .tokenNodeLabelMapping(labelTokenNodeLabelMappings)
            .tokenRelationshipTypeMapping(typeTokenRelTypeMappings)
            .nodePropertyTokens(nodePropertyTokens)
            .relationshipPropertyTokens(relationshipPropertyTokens)
            .build();
    }

    private TokenElementIdentifierMap<NodeLabel> getNodeLabelTokens(TokenRead tokenRead) {
        var builder = TokenElementIdentifierMap.builderForNodeLabelTokenMap();
        for (Map.Entry<NodeLabel, String> entry : nodeLabelMappings.entrySet()) {
            NodeLabel nodeLabel = entry.getKey();
            String neoLabel = entry.getValue();
            int labelToken;
            if (neoLabel.equals(PROJECT_ALL)) labelToken = ANY_LABEL;
            else labelToken = getNodeLabelToken(tokenRead, neoLabel);
            builder.put(labelToken, nodeLabel);
        }
        return builder.build();
    }

    private TokenElementIdentifierMap<RelationshipType> getRelationshipTypeTokens(TokenRead tokenRead) {
        var builder = TokenElementIdentifierMap.builderForRelationshipTypeTokenMap();
        relationshipTypeMappings.forEach((relType, neoRelType) -> {
            var typeToken = neoRelType.equals(PROJECT_ALL) ? ANY_RELATIONSHIP_TYPE : getRelationshipTypeToken(
                tokenRead,
                neoRelType
            );
            builder.put(typeToken, relType);
        });
        return builder.build();
    }

    private Map<String, Integer> loadPropertyTokens(Collection<String> properties, TokenRead tokenRead) {
        var propertyTokens = new HashMap<String, Integer>();
        for (String property : properties) {
            var token = property != null ? tokenRead.propertyKey(property) : StatementConstants.NO_SUCH_PROPERTY_KEY;
            propertyTokens.put(property, token);
        }
        return propertyTokens;
    }

    private record NodeCount(long value, long highestPossibleValue) {}
    private NodeCount getNodeCount(Read dataRead,  TokenElementIdentifierMap<NodeLabel> labelTokenNodeLabelMappings) {
        final long allNodesCount = InternalReadOps.getHighestPossibleNodeCount(idGeneratorFactory);
        long nodeCount = 0;
        if (labelTokenNodeLabelMappings.hasOnlyAllToken()) {
            nodeCount = dataRead.estimateCountsForNode(ANY_LABEL);
        } else {
            for (var labelTokenKey : labelTokenNodeLabelMappings.tokens()) {
                nodeCount += dataRead.estimateCountsForNode(labelTokenKey.value);
            }
            nodeCount = Math.min(nodeCount, allNodesCount);
        }
        return new NodeCount(nodeCount, allNodesCount);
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
}
