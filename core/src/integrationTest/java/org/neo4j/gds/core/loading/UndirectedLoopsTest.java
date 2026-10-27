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
package org.neo4j.gds.core.loading;

import com.carrotsearch.hppc.LongArrayList;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.gds.BaseTest;
import org.neo4j.gds.PropertyMappingHelper;
import org.neo4j.gds.StoreLoaderBuilder;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.projection.GraphProjectFromStoreConfig;
import org.neo4j.gds.projection.GraphStoreFactorySuppliers;
import org.neo4j.gds.projection.NativeProjectionGraphStoreFactorySupplier;

import java.util.Arrays;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;

final class UndirectedLoopsTest extends BaseTest {
    private static final String DB_CYPHER =
            "CREATE" +
            "  (a:Label1 {name: 'a'})" +
            ", (b:Label1 {name: 'b'})" +
            ", (c:Label1 {name: 'c'})" +
            ", (d:Label1 {name: 'd'})" +
            ", (e:Label1 {name: 'e'})" +
            ", (f:Label1 {name: 'f'})" +
            ", (g:Label1 {name: 'g'})" +

            ", (g)-[:TYPE4 {cost:4}]->(c)" +
            ", (b)-[:TYPE5 {cost:4}]->(g)" +
            ", (g)-[:ZZZZ {cost:4}]->(g)" +
            ", (g)-[:TYPE6 {cost:4}]->(d)" +
            ", (b)-[:TYPE6 {cost:4}]->(g)" +
            ", (g)-[:TYPE99 {cost:4}]->(g)";

    @BeforeEach
    void setUp() {
        runQuery(DB_CYPHER);
    }

    @Test
    void undirectedWithMultipleLoopsShouldSucceed() {
        GraphStore graphStore = new StoreLoaderBuilder()
                .databaseService(db)
            .graphStoreFactorySuppliers(new GraphStoreFactorySuppliers(
                Log.noOpLog(),
                Map.of(GraphProjectFromStoreConfig.class, NativeProjectionGraphStoreFactorySupplier::create)
            ))
                .addRelationshipProperty(PropertyMappingHelper.of("cost", Double.MAX_VALUE))
                .build()
                .graphStore();
        Graph graph = graphStore.getUnion();
        NodeTranslator nodeTranslator = graphStore.nodeTranslator();

        LongArrayList nodes = new LongArrayList();
        graph.forEachNode(nodeId -> {
            nodes.add(nodeTranslator.toOriginalNodeId(nodeId));
            return true;
        });

        long[] nodeIds = nodes.toArray();
        Arrays.sort(nodeIds);

        assertArrayEquals(new long[]{0L, 1L, 2L, 3L, 4L, 5L, 6L}, nodeIds);
    }
}
