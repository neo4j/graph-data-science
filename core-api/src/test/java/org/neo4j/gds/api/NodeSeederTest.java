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
package org.neo4j.gds.api;

import org.junit.jupiter.api.Test;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.api.nodes.NodeSeeder;
import org.neo4j.gds.extension.GdlExtension;
import org.neo4j.gds.extension.GdlGraph;
import org.neo4j.gds.extension.IdFunction;
import org.neo4j.gds.extension.Inject;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

@GdlExtension
class NodeSeederTest {

    @GdlGraph(idOffset = 42)
    private static final String GRAPH = "(n0:A),(n1:B)";

    @Inject
    private GraphStore graphStore;

    @Inject
    private IdFunction idFunction;

    @Test
    void nodeSeederUnfiltered() {
        Graph graph0 = graphStore.getUnion();
        NodeSeeder nodeSeeder0 = graphStore.nodeSeeder(graph0.rootNodeMapping());

        Graph graph1 = graphStore.getUnion();
        NodeSeeder nodeSeeder1 = graphStore.nodeSeeder(graph1.rootNodeMapping());

        long n0_root = graphStore.nodeTranslator().toMappedNodeId(idFunction.of("n0"));
        long n0_g0_intern = graph0.rootNodeMapping().fromRootNodeId(n0_root);
        long n0_g1_intern = graph1.rootNodeMapping().fromRootNodeId(n0_root);

        long expected = nodeSeeder0.seedValue(n0_g0_intern);
        long actual = nodeSeeder1.seedValue(n0_g1_intern);
        assertEquals(expected, actual);
    }

    @Test
    void nodeSeederFiltered() {
        Graph graph0 = graphStore.getGraph(NodeLabel.of("B"));
        NodeSeeder nodeSeeder0 = graphStore.nodeSeeder(graph0.rootNodeMapping());

        Graph graph1 = graphStore.getUnion();
        NodeSeeder nodeSeeder1 = graphStore.nodeSeeder(graph1.rootNodeMapping());

        long n1_root = graphStore.nodeTranslator().toMappedNodeId(idFunction.of("n1"));
        long n1_g0_intern = graph0.rootNodeMapping().fromRootNodeId(n1_root);
        long n1_g1_intern = graph1.rootNodeMapping().fromRootNodeId(n1_root);
        assertNotEquals(n1_g0_intern, n1_g1_intern);

        long expected = nodeSeeder0.seedValue(n1_g0_intern);
        long actual = nodeSeeder1.seedValue(n1_g1_intern);
        assertEquals(expected, actual);
    }
}
