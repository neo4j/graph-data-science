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
package org.neo4j.gds.ml.splitting;

import com.carrotsearch.hppc.predicates.LongLongPredicate;
import org.apache.commons.lang3.mutable.MutableLong;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.nodes.IdMap;
import org.neo4j.gds.api.nodes.RootNodeMapping;
import org.neo4j.gds.api.properties.relationships.RelationshipWithPropertyConsumer;
import org.neo4j.gds.api.schema.Direction;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.loading.construction.GraphFactory;
import org.neo4j.gds.core.loading.construction.RelationshipsBuilder;
import org.neo4j.gds.Aggregation;

import java.util.List;
import java.util.Optional;
import java.util.Random;

public abstract class EdgeSplitter {
    public static final double POSITIVE = 1D;
    public static final String RELATIONSHIP_PROPERTY = "label";
    private final Random rng;
    private final RelationshipType selectedRelationshipType;
    private final RelationshipType remainingRelationshipType;

    private final RootNodeMapping sourceNodes;
    private final RootNodeMapping targetNodes;
    private final long rootNodeCount;

    final Concurrency concurrency;

    EdgeSplitter(
        Optional<Long> maybeSeed,
        long rootNodeCount,
        RootNodeMapping sourceNodes,
        RootNodeMapping targetNodes,
        RelationshipType selectedRelationshipType,
        RelationshipType remainingRelationshipType,
        Concurrency concurrency
    ) {
        this.rootNodeCount = rootNodeCount;
        this.selectedRelationshipType = selectedRelationshipType;
        this.remainingRelationshipType = remainingRelationshipType;
        this.rng = new Random();
        maybeSeed.ifPresent(rng::setSeed);

        this.sourceNodes = sourceNodes;
        this.targetNodes = targetNodes;
        this.concurrency = concurrency;
    }

    public SplitResult splitPositiveExamples(
        Graph graph,
        double holdoutFraction,
        Optional<String> remainingRelPropertyKey
    ) {
        var rootNodeMapping = graph.rootNodeMapping();
        var sourceMapping = sourceNodes;
        var targetMapping = targetNodes;
        LongLongPredicate isValidNodePair = (
            s,
            t
        ) -> sourceMapping.containsRootNodeId(rootNodeMapping.toRootNodeId(s)) && targetMapping
            .containsRootNodeId(rootNodeMapping.toRootNodeId(t));

        RelationshipsBuilder selectedRelsBuilder = newRelationshipsBuilder(
            rootNodeCount,
            selectedRelationshipType,
            Direction.DIRECTED,
            Optional.of(EdgeSplitter.RELATIONSHIP_PROPERTY)
        );

        Direction remainingRelDirection = graph.schema().direction();

        RelationshipsBuilder remainingRelsBuilder;
        RelationshipWithPropertyConsumer remainingRelsConsumer;

        remainingRelsBuilder = newRelationshipsBuilder(
            rootNodeCount,
            remainingRelationshipType,
            remainingRelDirection,
            remainingRelPropertyKey
        );
        remainingRelsConsumer = (s, t, w) -> {
            remainingRelsBuilder.addFromInternal(rootNodeMapping.toRootNodeId(s), rootNodeMapping.toRootNodeId(t), w);
            return true;
        };

        var validRelationshipCount = validPositiveRelationshipCandidateCount(graph, isValidNodePair);

        var positiveSamples = (long) (validRelationshipCount * holdoutFraction);
        var positiveSamplesRemaining = new MutableLong(positiveSamples);
        var candidateEdgesRemaining = new MutableLong(validRelationshipCount);
        var selectedRelCount = new MutableLong(0);
        var remainingRelCount = new MutableLong(0);

        graph.forEachNode(nodeId -> {
            positiveSampling(
                graph,
                rootNodeMapping,
                selectedRelsBuilder,
                remainingRelsConsumer,
                selectedRelCount,
                remainingRelCount,
                nodeId,
                isValidNodePair,
                positiveSamplesRemaining,
                candidateEdgesRemaining
            );

            return true;
        });

        return new SplitResult(
            remainingRelsBuilder,
            remainingRelCount.longValue(),
            selectedRelsBuilder,
            selectedRelCount.longValue()
        );
    }

    protected abstract void positiveSampling(
        Graph graph,
        RootNodeMapping rootNodeMapping,
        RelationshipsBuilder selectedRelsBuilder,
        RelationshipWithPropertyConsumer remainingRelsConsumer,
        MutableLong selectedRelCount,
        MutableLong remainingRelCount,
        long nodeId,
        LongLongPredicate isValidNodePair,
        MutableLong positiveSamplesRemaining,
        MutableLong candidateEdgesRemaining
    );

    protected abstract long validPositiveRelationshipCandidateCount(Graph graph, LongLongPredicate isValidNodePair);

    boolean sample(double probability) {
        return rng.nextDouble() < probability;
    }

    long samplesPerNode(long maxSamples, double remainingSamples, long remainingNodes) {
        var numSamplesOnAverage = remainingSamples / remainingNodes;
        var wholeSamples = (long) numSamplesOnAverage;
        var extraSample = sample(numSamplesOnAverage - wholeSamples) ? 1 : 0;
        return Math.min(maxSamples, wholeSamples + extraSample);
    }

    private static RelationshipsBuilder newRelationshipsBuilder(
        long rootNodeCount,
        RelationshipType relationshipType,
        Direction direction,
        Optional<String> propertyKey
    ) {
        return GraphFactory.initRelationshipsBuilder()
            .relationshipType(relationshipType)
            .globalAggregation(Aggregation.SINGLE)
            .nodeCount(rootNodeCount)
            .orientation(direction.toOrientation())
            .propertyConfigs(
                propertyKey
                    .map(key -> List.of(new GraphFactory.PropertyConfig(key, Aggregation.SINGLE)))
                    .orElse(List.of())
            )
            .build();
    }

    public record SplitResult(
        RelationshipsBuilder remainingRels,
        long remainingRelCount,
        RelationshipsBuilder selectedRels,
        long selectedRelCount
    ) {
    }
}
