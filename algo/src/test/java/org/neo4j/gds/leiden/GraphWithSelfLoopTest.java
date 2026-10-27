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
package org.neo4j.gds.leiden;

import org.assertj.core.data.Offset;
import org.junit.jupiter.api.Test;
import org.neo4j.gds.Orientation;
import org.neo4j.gds.TestGraph;
import org.neo4j.gds.api.schema.Direction;
import org.neo4j.gds.collections.ha.HugeDoubleArray;
import org.neo4j.gds.collections.ha.HugeLongArray;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.concurrency.DefaultPool;
import org.neo4j.gds.core.concurrency.ExecutorServiceUtil;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.extension.GdlExtension;
import org.neo4j.gds.extension.GdlGraph;
import org.neo4j.gds.extension.Inject;
import org.neo4j.gds.termination.TerminationFlag;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.gds.GdlSupport.fromGdl;
import static org.neo4j.gds.TestSupport.assertGraphEquals;

@GdlExtension
class GraphWithSelfLoopTest {
    @GdlGraph(orientation = Orientation.UNDIRECTED)
    private static final String DB_CYPHER =
        "CREATE " +
        "  (a0:Node)," +
        "  (a1:Node)," +
        "  (a2:Node)," +
        "  (a0)-[:R]->(a0)," +
        "  (a0)-[:R]->(a1)," +
        "  (a1)-[:R]->(a2)";

    @Inject
    private TestGraph graph;

    @Test
    void shouldCalculateModularityCorrectly() {

        var localCommunities = HugeLongArray.of(0, 0, 2);
        var communityVolumes = HugeDoubleArray.newArray(graph.nodeCount());

        graph.forEachNode(v -> {
            communityVolumes.addTo(localCommunities.get(v), graph.degree(v));
            return true;
        });

        double modularity = ModularityComputer.compute(
            graph,
            localCommunities,
            communityVolumes,
            1.0 / graph.relationshipCount(),
            1.0 / graph.relationshipCount(),
            new Concurrency(4),
            ProgressTracker.NULL_TRACKER
        );

        assertThat(modularity).isCloseTo(-0.0555555, Offset.offset(1e-4));
    }
    @Test
    void shouldAggregateCorrectly(){

        var communities = HugeLongArray.of(0, 0, 2);

        var aggregationPhase = new GraphAggregationPhase(
            graph,
            Direction.UNDIRECTED,
            communities,
            2L,
            ExecutorServiceUtil.DEFAULT_SINGLE_THREAD_POOL,
            new Concurrency(4),
            TerminationFlag.RUNNING_TRUE,
            ProgressTracker.NULL_TRACKER
        );

        var aggregated = aggregationPhase.run();
        var aggregatedGraph = aggregated.graph();
        var aggregatedNodeTranslator = aggregated.idMap().nodeTranslator();

        assertThat(aggregatedGraph.nodeCount()).isEqualTo(2);

        aggregatedGraph.forEachNode(nodeId -> {
            assertThat(aggregatedNodeTranslator.toOriginalNodeId(nodeId)).isIn(0L, 2L);
            return true;
        });

        assertGraphEquals(
            fromGdl(
                "(c1), (c2), " +
                "(c1)-[:_IGNORED_ {w: 1.0}]->(c2), " +
                "(c2)-[:_IGNORED_ {w: 1.0}]->(c1)"
            ),
            aggregatedGraph
        );
    }
    @Test
    void shouldMaintainPartition() {

        var localCommunities = HugeLongArray.of(0, 0, 2);
        var refinedCommunities = HugeLongArray.of(0, 0, 2);

        var aggregationPhase = new GraphAggregationPhase(
            graph,
            Direction.UNDIRECTED,
            refinedCommunities,
            2,
            ExecutorServiceUtil.DEFAULT_SINGLE_THREAD_POOL,
            new Concurrency(1),
            TerminationFlag.RUNNING_TRUE,
            ProgressTracker.NULL_TRACKER
        );

        var nodeCount = graph.nodeCount();

        HugeDoubleArray refinedVolumes = HugeDoubleArray.of(5, 0, 1);

        var aggregatedGraph = aggregationPhase.run();

        var maintainResult = Leiden.maintainPartition(
            aggregatedGraph.graph(),
            aggregatedGraph.idMap().nodeTranslator(),
            localCommunities,
            refinedVolumes,
            nodeCount
        );

        assertThat(maintainResult.seededCommunitiesForNextIteration.toArray()).containsExactly(0, 1);
        assertThat(maintainResult.aggregatedNodeSeedVolume.toArray()).containsExactly(5, 1);
        assertThat(maintainResult.communityVolumes.toArray()).containsExactly(5, 1);

    }



    @Test
    void shouldCalculateModularityInSummaryGraph() {

        var localCommunities = HugeLongArray.of(0, 0, 2);
        var communityVolumes = HugeDoubleArray.newArray(graph.nodeCount());

        graph.forEachNode(v -> {
            communityVolumes.addTo(localCommunities.get(v), graph.degree(v));
            return true;
        });

        var aggregateGraph = new GraphAggregationPhase(
            graph,
            Direction.UNDIRECTED,
            localCommunities,
            2,
            DefaultPool.INSTANCE,
            new Concurrency(1),
            TerminationFlag.RUNNING_TRUE,
            ProgressTracker.NULL_TRACKER
        ).run().graph();

        var localCommunitiesCondensed = HugeLongArray.of(0, 1);
        var communityVolumes2 = HugeDoubleArray.of(communityVolumes.get(0), communityVolumes.get(2));

        double modularity = ModularityComputer.compute(
            aggregateGraph,
            localCommunitiesCondensed,
            communityVolumes2,
            1.0 / graph.relationshipCount(),
            1.0 / graph.relationshipCount(),
            new Concurrency(4),
            ProgressTracker.NULL_TRACKER
        );

        assertThat(modularity).isCloseTo(-0.0555555, Offset.offset(1e-4));
    }
}
