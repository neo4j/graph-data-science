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
package org.neo4j.gds.wcc;

import org.junit.jupiter.api.Test;
import org.neo4j.gds.CommunityHelper;
import org.neo4j.gds.TestGraph;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.utils.paged.dss.HugeAtomicDisjointSetStruct;
import org.neo4j.gds.core.utils.partition.Partition;
import org.neo4j.gds.extension.GdlExtension;
import org.neo4j.gds.extension.GdlGraph;
import org.neo4j.gds.extension.Inject;
import org.neo4j.gds.extension.MappedIdFunction;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.ArrayList;
import java.util.List;

import static org.neo4j.gds.Orientation.NATURAL;

@GdlExtension
class LinkWithThresholdTaskTest {

    @GdlGraph(orientation = NATURAL)
    static String GDL =
        "  (a)-[:REL { p: 1.0 } ]->(b)" +
        ", (a)-[:REL { p: 1.0 } ]->(c)" +
        ", (a)-[:REL { p: 1.0 } ]->(d)" +
        ", (d)-[:REL { p: 1.0 } ]->(b)" +
        ", (d)-[:REL { p: 1.0 } ]->(c)" +
        ", (d)-[:REL { p: 0.5 } ]->(e)" +
        ", (d)-[:REL { p: 1.0 } ]->(f)";

    @Inject
    private TestGraph graph;

    @Inject
    private MappedIdFunction mappedIdFunction;

    @Test
    void shouldNotUnionNodesInSkipComponent() {
        var components = new HugeAtomicDisjointSetStruct(graph.nodeCount(), new Concurrency(2));
        var partition = Partition.of(0, graph.nodeCount());

        var task = new SampledStrategy.LinkWithThresholdTask(
            graph,
            0.5,
            partition,
            mappedIdFunction.of("a"),
            components,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        );

        task.run();

        var actualCommunities = new ArrayList<Long>();
        graph.forEachNode(node -> actualCommunities.add(components.setIdOf(node)));
        CommunityHelper.assertCommunities(
            actualCommunities,
            List.of(
                // (a)-[:REL { p: 1.0 } ]->(b) => skipped due to skipComponent = a
                // (a)-[:REL { p: 1.0 } ]->(c) => skipped due to skipComponent = a
                // (a)-[:REL { p: 1.0 } ]->(d) => skipped due to skipComponent = a
                // (d)-[:REL { p: 1.0 } ]->(b) => skipped due to NEIGHBOR_ROUNDS = 2
                // (d)-[:REL { p: 1.0 } ]->(c) => skipped due to NEIGHBOR_ROUNDS = 2
                // (d)-[:REL { p: 0.5 } ]->(e) => skipped due to threshold = 0.5
                // (d)-[:REL { p: 1.0 } ]->(f) => union
                List.of(mappedIdFunction.of("a")),
                List.of(mappedIdFunction.of("b")),
                List.of(mappedIdFunction.of("c")),
                List.of(mappedIdFunction.of("e")),
                List.of(mappedIdFunction.of("d"), mappedIdFunction.of("f"))
            )
        );
    }

    @Test
    void shouldSkipTheFirstTwoElements() {
        var components = new HugeAtomicDisjointSetStruct(graph.nodeCount(), new Concurrency(2));
        var partition = Partition.of(0, graph.nodeCount());

        var task = new SampledStrategy.LinkWithThresholdTask(
            graph,
            0.5,
            partition,
            -1,
            components,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        );

        task.run();

        var actualCommunities = new ArrayList<Long>();
        graph.forEachNode(node -> actualCommunities.add(components.setIdOf(node)));
        CommunityHelper.assertCommunities(
            actualCommunities,
            List.of(
                // (a)-[:REL { p: 1.0 } ]->(b) => skipped due to NEIGHBOR_ROUNDS = 2
                // (a)-[:REL { p: 1.0 } ]->(c) => skipped due to NEIGHBOR_ROUNDS = 2
                // (a)-[:REL { p: 1.0 } ]->(d) => union
                // (d)-[:REL { p: 1.0 } ]->(b) => skipped due to NEIGHBOR_ROUNDS = 2
                // (d)-[:REL { p: 1.0 } ]->(c) => skipped due to NEIGHBOR_ROUNDS = 2
                // (d)-[:REL { p: 0.5 } ]->(e) => skipped due to threshold = 0.5
                // (d)-[:REL { p: 1.0 } ]->(f) => union
                List.of(mappedIdFunction.of("a"), mappedIdFunction.of("d"), mappedIdFunction.of("f")),
                List.of(mappedIdFunction.of("b")),
                List.of(mappedIdFunction.of("c")),
                List.of(mappedIdFunction.of("e"))
            )
        );
    }
}
