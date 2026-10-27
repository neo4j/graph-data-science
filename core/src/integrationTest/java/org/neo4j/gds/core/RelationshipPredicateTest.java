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

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.gds.BaseTest;
import org.neo4j.gds.Orientation;
import org.neo4j.gds.StoreLoaderBuilder;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.projection.GraphProjectFromStoreConfig;
import org.neo4j.gds.projection.GraphStoreFactorySuppliers;
import org.neo4j.gds.projection.NativeProjectionGraphStoreFactorySupplier;
import org.neo4j.graphdb.Label;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.neo4j.gds.compat.GraphDatabaseApiProxy.runInFullAccessTransaction;

/**
 *
 *      (A)-->(B)-->(C)
 *       ^           |
 *       °-----------°
 */
class RelationshipPredicateTest extends BaseTest {
    private static final GraphStoreFactorySuppliers GRAPH_STORE_FACTORY_SUPPLIERS = new GraphStoreFactorySuppliers(
        Log.noOpLog(),
        Map.of(
            GraphProjectFromStoreConfig.class, NativeProjectionGraphStoreFactorySupplier::create
        )
    );

    private static final String DB_CYPHER =
            "CREATE" +
            "  (a:Node {name: 'a'})" +
            ", (b:Node {name: 'b'})" +
            ", (c:Node {name: 'c'})" +
            ", (a)-[:TYPE]->(b)" +
            ", (b)-[:TYPE]->(c)" +
            ", (c)-[:TYPE]->(a)";

    private static final Label LABEL = Label.label("Node");

    private static long nodeA;
    private static long nodeB;
    private static long nodeC;

    @BeforeEach
    void setupGraph() {
        runQuery(DB_CYPHER);
        runInFullAccessTransaction(db, tx -> {
            nodeA = tx.findNode(LABEL, "name", "a").getId();
            nodeB = tx.findNode(LABEL, "name", "b").getId();
            nodeC = tx.findNode(LABEL, "name", "c").getId();
        });
    }

    @Test
    void testOutgoing() {
        var graphStore = loader()
            .build()
            .graphStore();
        var graph = graphStore.getUnion();
        var nodeTranslator = graphStore.nodeTranslator();

        // A -> B
        assertTrue(graph.exists(
                nodeTranslator.toMappedNodeId(nodeA),
                nodeTranslator.toMappedNodeId(nodeB)
        ));

        // B -> A
        assertFalse(graph.exists(
                nodeTranslator.toMappedNodeId(nodeB),
                nodeTranslator.toMappedNodeId(nodeA)
        ));

        // B -> C
        assertTrue(graph.exists(
                nodeTranslator.toMappedNodeId(nodeB),
                nodeTranslator.toMappedNodeId(nodeC)
        ));

        // C -> B
        assertFalse(graph.exists(
                nodeTranslator.toMappedNodeId(nodeC),
                nodeTranslator.toMappedNodeId(nodeB)
        ));

        // C -> A
        assertTrue(graph.exists(
                nodeTranslator.toMappedNodeId(nodeC),
                nodeTranslator.toMappedNodeId(nodeA)
        ));

        // A -> C
        assertFalse(graph.exists(
                nodeTranslator.toMappedNodeId(nodeA),
                nodeTranslator.toMappedNodeId(nodeC)
        ));
    }


    @Test
    void testIncoming() {

        var graphStore = loader()
                .globalOrientation(Orientation.REVERSE)
                .build()
                .graphStore();
        var graph = graphStore.getUnion();
        var nodeTranslator = graphStore.nodeTranslator();

        // B <- A
        assertTrue(graph.exists(
                nodeTranslator.toMappedNodeId(nodeB),
                nodeTranslator.toMappedNodeId(nodeA)
        ));

        // A <- B
        assertFalse(graph.exists(
                nodeTranslator.toMappedNodeId(nodeA),
                nodeTranslator.toMappedNodeId(nodeB)
        ));

        // C <- B
        assertTrue(graph.exists(
                nodeTranslator.toMappedNodeId(nodeC),
                nodeTranslator.toMappedNodeId(nodeB)
        ));

        // B <- C
        assertFalse(graph.exists(
                nodeTranslator.toMappedNodeId(nodeB),
                nodeTranslator.toMappedNodeId(nodeC)
        ));


        // A <- C
        assertTrue(graph.exists(
                nodeTranslator.toMappedNodeId(nodeA),
                nodeTranslator.toMappedNodeId(nodeC)
        ));

        // C <- A
        assertFalse(graph.exists(
                nodeTranslator.toMappedNodeId(nodeC),
                nodeTranslator.toMappedNodeId(nodeA)
        ));
    }


    @Test
    void testBoth() {

        var graphStore = loader()
                .globalOrientation(Orientation.UNDIRECTED)
                .build()
                .graphStore();
        var graph = graphStore.getUnion();
        var nodeTranslator = graphStore.nodeTranslator();

        // A -> B
        assertTrue(graph.exists(
                nodeTranslator.toMappedNodeId(nodeA),
                nodeTranslator.toMappedNodeId(nodeB)
        ));

        // B -> A
        assertTrue(graph.exists(
                nodeTranslator.toMappedNodeId(nodeB),
                nodeTranslator.toMappedNodeId(nodeA)
        ));


        // B -> C
        assertTrue(graph.exists(
                nodeTranslator.toMappedNodeId(nodeB),
                nodeTranslator.toMappedNodeId(nodeC)
        ));

        // C -> B
        assertTrue(graph.exists(
                nodeTranslator.toMappedNodeId(nodeC),
                nodeTranslator.toMappedNodeId(nodeB)
        ));

        // C -> A
        assertTrue(graph.exists(
                nodeTranslator.toMappedNodeId(nodeC),
                nodeTranslator.toMappedNodeId(nodeA)
        ));

        // A -> C
        assertTrue(graph.exists(
                nodeTranslator.toMappedNodeId(nodeA),
                nodeTranslator.toMappedNodeId(nodeC)
        ));
    }

    private StoreLoaderBuilder loader() {
        return new StoreLoaderBuilder()
            .databaseService(db)
            .graphStoreFactorySuppliers(GRAPH_STORE_FACTORY_SUPPLIERS);
    }
}
