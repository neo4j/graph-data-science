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
package org.neo4j.gds.pagerank;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.gds.BaseProcTest;
import org.neo4j.gds.GdsCypher;
import org.neo4j.gds.catalog.GraphProjectProc;
import org.neo4j.gds.extension.Neo4jGraph;
import org.neo4j.graphdb.Node;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class PageRankSourceNodesLabelFilterProcTest extends BaseProcTest {

    @Neo4jGraph(offsetIds = true)
    private static final String DB_CYPHER =
        "CREATE " +
            "  (x0:Ignored {name: 'x0'})," +
            "  (x1:Ignored {name: 'x1'})," +
            "  (a:Node {name: 'a'})," +
            "  (b:Node {name: 'b'})," +
            "  (c:Node {name: 'c'})," +
            "  (x0)-[:T {weight: 5.0}]->(a)," +
            "  (a)-[:T {weight: 1.0}]->(b)," +
            "  (b)-[:T {weight: 1.0}]->(c)";

    @BeforeEach
    void setup() throws Exception {
        registerProcedures(PageRankStreamProc.class, GraphProjectProc.class);

        runQuery("CALL gds.graph.project('allNodes', ['Ignored', 'Node'], { T: { properties: 'weight' }})");
        runQuery("CALL gds.graph.project('nodeOnly', ['Node'], { T: { properties: 'weight' }})");
    }

    @Test
    void shouldUseSourceNodesOnLabelFilteredGraph() {
        var sourceNodes = nodesWithName("a");

        var expected = pageRankScores("nodeOnly", sourceNodes, null);
        var actual = pageRankScores("allNodes", sourceNodes, List.of("Node"));

        assertThat(actual).isEqualTo(expected);
    }

    @Test
    void shouldUseMapSourceNodesOnLabelFilteredGraph() {
        var listSourceNodes = nodesWithName("a");
        var mapSourceNodes = List.of(List.of(listSourceNodes.get(0), 1.0));

        var expected = pageRankScores("allNodes", listSourceNodes, List.of("Node"));
        var actual = pageRankScores("allNodes", mapSourceNodes, List.of("Node"));

        assertThat(actual).isEqualTo(expected);
    }

    private Map<Long, Double> pageRankScores(String graphName, Object sourceNodes, List<String> nodeLabels) {
        var queryBuilder = GdsCypher.call(graphName)
            .algo("pageRank")
            .streamMode()
            .addParameter("relationshipWeightProperty", "weight")
            .addPlaceholder("sourceNodes", "sources");
        if (nodeLabels != null) {
            queryBuilder = queryBuilder.addParameter("nodeLabels", nodeLabels);
        }
        var query = queryBuilder.yields("nodeId", "score");

        var scores = new HashMap<Long, Double>();
        runQueryWithRowConsumer(
            query, Map.of("sources", sourceNodes), row -> scores.put(
                row.getNumber("nodeId").longValue(),
                row.getNumber("score").doubleValue()
            )
        );
        return scores;
    }

    private List<Node> nodesWithName(String name) {
        var nodes = new ArrayList<Node>();
        runQueryWithRowConsumer(
            "MATCH (n:Node {name: $name}) RETURN n",
            Map.of("name", name),
            row -> nodes.add(row.getNode("n"))
        );
        return nodes;
    }
}
