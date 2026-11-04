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
package org.neo4j.gds.extension;

import org.junit.jupiter.api.Test;
import org.neo4j.gds.GdlSupport;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.CSRGraph;
import org.neo4j.gds.api.nodes.IdentityNodeTranslator;
import org.neo4j.gds.core.huge.HugeGraph;
import org.neo4j.gds.core.huge.UnionGraph;
import org.neo4j.gds.gdl.GdlFactory;

import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TestGraphTest {

    @Test
    void exposeInner() {
        assertTrue(GdlSupport.fromGdl("()").innerGraph() instanceof HugeGraph);

        org.neo4j.gds.TestGraph g = new org.neo4j.gds.TestGraph(
            GdlFactory
                .of("(:A)-[:T1]->(:B)-[:T2]->(:A)")
                .build()
                .getGraph(NodeLabel.listOf("A", "B"), RelationshipType.listOf("T1", "T2"), Optional.empty()),
            (a) -> 0,
            new IdentityNodeTranslator(3),
            "foo"
        );
        assertTrue(g.innerGraph() instanceof UnionGraph);
    }

    @Test
    void shouldCopyForConcurrentAccess() {
        org.neo4j.gds.TestGraph g = GdlSupport.fromGdl("()");
        assertNotEquals(g.concurrentCopy(), g);
    }

    @Test
    void shouldHaveAName() {
        org.neo4j.gds.TestGraph g = GdlSupport.fromGdl("()", "GG");
        assertEquals("GG", g.toString());
    }

    @Test
    void usesIdFunctionForOriginalId() {
        CSRGraph bGraph = GdlFactory
            .of("(:A), (b:B), (:B)")
            .build()
            .getGraph(List.of(NodeLabel.of("B")), List.of(), Optional.empty());
        org.neo4j.gds.TestGraph g = new org.neo4j.gds.TestGraph(
            bGraph,
            (a) -> a.equals("b") ? 1 : 2,
            new IdentityNodeTranslator(3),
            "foo"
        );
        assertEquals(1, g.toOriginalNodeId("b"));
        assertEquals(2, g.toOriginalNodeId("notB"));
    }

    @Test
    void usesNodeTranslatorForMappedId() {
        var graphStore = GdlFactory.of("(:A), (b:B), (:B)").build();
        CSRGraph bGraph = graphStore.getGraph(List.of(NodeLabel.of("B")), List.of(), Optional.empty());
        org.neo4j.gds.TestGraph g = new org.neo4j.gds.TestGraph(
            bGraph,
            (a) -> a.equals("b") ? 1 : 2,
            graphStore.nodeTranslator(bGraph.rootNodeMapping()),
            "foo"
        );
        assertEquals(0, g.toMappedNodeId("b"));
        assertEquals(1, g.toMappedNodeId("notB"));
    }

}
