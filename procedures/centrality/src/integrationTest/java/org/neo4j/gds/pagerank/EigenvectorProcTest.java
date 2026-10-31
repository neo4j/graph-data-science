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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.gds.BaseProcTest;
import org.neo4j.gds.GdsCypher;
import org.neo4j.gds.catalog.GraphProjectProc;
import org.neo4j.gds.extension.IdFunction;
import org.neo4j.gds.extension.Inject;
import org.neo4j.gds.extension.Neo4jGraph;
import org.neo4j.gds.scaling.ScalerType;
import org.neo4j.graphdb.Node;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasEntry;
import static org.hamcrest.Matchers.isA;
import static org.hamcrest.number.IsCloseTo.closeTo;

class EigenvectorProcTest extends BaseProcTest {

    @Neo4jGraph
    private static final String DB_CYPHER =
        "CREATE " +
        "  (a:Label1 {name: 'a'})" +
        ", (b:Label1 {name: 'b'})" +
        ", (a)-[:TYPE1]->(b)";

    private static final String GRAPH_NAME = "graph";

    private static Stream<Arguments> estimations() {
        return Stream.of(
            Arguments.of(GdsCypher.ExecutionModes.STREAM),
            Arguments.of(GdsCypher.ExecutionModes.WRITE),
            Arguments.of(GdsCypher.ExecutionModes.MUTATE),
            Arguments.of(GdsCypher.ExecutionModes.STATS)
        );
    }

    @Inject
    private IdFunction idFunction;

    @BeforeEach
    void setupGraph() throws Exception {
        registerProcedures(
            GraphProjectProc.class,
            EigenvectorStatsProc.class,
            EigenvectorStreamProc.class,
            EigenvectorWriteProc.class,
            EigenvectorMutateProc.class
        );
        runQuery("CALL gds.graph.project($graphName, '*', '*')", Map.of("graphName", GRAPH_NAME));
    }

    static Stream<Arguments> scalers() {
        return Stream.of(
            Arguments.of(ScalerType.None.scalerName(),       0.04371, 0.99904),
            Arguments.of(ScalerType.Center.scalerName(),    -0.47766, 0.47766),
            Arguments.of(ScalerType.L1Norm.scalerName(),     0.04192, 0.95807),
            Arguments.of(ScalerType.L2Norm.scalerName(),     0.04371, 0.99904),
            Arguments.of(ScalerType.Mean.scalerName(),      -0.5, 0.5),
            Arguments.of(ScalerType.MinMax.scalerName(),     0.0, 1.0),
            Arguments.of(ScalerType.Max.scalerName(),        0.04375, 1.0)
        );
    }

    @ParameterizedTest
    @MethodSource("scalers")
    void scalers(String scaler, double expectedNode0, double expectedNode1) {
        String query = GdsCypher.call(GRAPH_NAME)
            .algo("eigenvector")
            .streamMode()
            .addParameter("scaler", scaler)
            .yields();

        assertCypherResult(query, List.of(
            Map.of("nodeId", idFunction.of("a"), "score", closeTo(expectedNode0, 1e-5)),
            Map.of("nodeId", idFunction.of("b"), "score", closeTo(expectedNode1, 1e-5))
        ));
    }

    // TODO: move this out of here, it is NOT a procedure test
    @Test
    void invalidScaler() {
        assertThatThrownBy(() -> runQuery(GdsCypher.call(GRAPH_NAME)
            .algo("eigenvector")
            .streamMode()
            .addParameter("scaler", "SUPERDUPERSCALARSCALERVARIANT")
            .yields())
        )
            .rootCause()
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("Unrecognised scaler type specified: `SUPERDUPERSCALARSCALERVARIANT`.");
    }

    @Test
    void stats() {
        String query = GdsCypher.call(GRAPH_NAME)
            .algo("eigenvector")
            .statsMode()
            .addParameter("tolerance", 1E-2)
            .yields();

        assertCypherResult(query, List.of(
            Map.of(
                "preProcessingMillis", greaterThan(-1L),
                "computeMillis", greaterThan(-1L),
                "postProcessingMillis", greaterThan(-1L),
                "configuration", isA(Map.class),
                "centralityDistribution", isA(Map.class),
                "didConverge", true,
                "ranIterations", 9L
            )));
    }

    @Test
    void stream() {
        String query = GdsCypher.call(GRAPH_NAME)
            .algo("eigenvector")
            .streamMode()
            .yields();

        assertCypherResult(query, List.of(
            Map.of("nodeId", idFunction.of("a"), "score", closeTo(0.04371, 1e-5)),
            Map.of("nodeId", idFunction.of("b"), "score", closeTo(0.99904, 1e-5))
        ));
    }

    @Test
    void streamWithSourceNodes() {
        var sourceNodes = new ArrayList<Node>();
        runQueryWithRowConsumer("MATCH (n) RETURN n", row -> sourceNodes.add(row.getNode("n")));

        var query = GdsCypher.call(GRAPH_NAME)
            .algo("eigenvector")
            .streamMode()
            .addPlaceholder("sourceNodes", "sources")
            .yields();

        assertCypherResult(query, Map.of("sources", sourceNodes), List.of(
            Map.of("nodeId", idFunction.of("a"), "score", closeTo(0.04371, 1e-5)),
            Map.of("nodeId", idFunction.of("b"), "score", closeTo(0.99904, 1e-5))
        ));
    }

    @Test
    void write() {
        String propertyKey = "pr";
        String query = GdsCypher.call(GRAPH_NAME)
            .algo("eigenvector")
            .writeMode()
            .addParameter("writeProperty", propertyKey)
            .addParameter("tolerance", 1E-2)
            .yields();

        assertCypherResult(query, List.of(
            Map.of(
                "preProcessingMillis", greaterThan(-1L),
                "computeMillis", greaterThan(-1L),
                "writeMillis", greaterThan(-1L),
                "postProcessingMillis", greaterThan(-1L),
                "configuration", allOf(isA(Map.class), hasEntry("writeProperty", propertyKey)),
                "centralityDistribution", isA(Map.class),
                "nodePropertiesWritten", 2L,
                "didConverge", true,
                "ranIterations", 9L
            )));
    }

    @Test
    void mutate() {
        String propertyKey = "pr";
        String query = GdsCypher.call(GRAPH_NAME)
            .algo("eigenvector")
            .mutateMode()
            .addParameter("mutateProperty", propertyKey)
            .addParameter("tolerance", 1E-2)
            .yields();

        assertCypherResult(query, List.of(
            Map.of(
                "preProcessingMillis", greaterThan(-1L),
                "computeMillis", greaterThan(-1L),
                "mutateMillis", greaterThan(-1L),
                "postProcessingMillis", greaterThan(-1L),
                "configuration", allOf(isA(Map.class), hasEntry("mutateProperty", propertyKey)),
                "centralityDistribution", isA(Map.class),
                "nodePropertiesWritten", 2L,
                "didConverge", true,
                "ranIterations", 9L
            )));
    }

    @ParameterizedTest
    @MethodSource("estimations")
    void estimates(GdsCypher.ExecutionModes mode) {
        var queryBuilder = GdsCypher.call(GRAPH_NAME)
            .algo("eigenvector")
            .estimationMode(mode);

        switch (mode) {
            case WRITE -> queryBuilder = queryBuilder.addParameter("writeProperty", "pr");
            case MUTATE -> queryBuilder = queryBuilder.addParameter("mutateProperty", "pr");
            case STATS, STREAM, TRAIN -> {}
        }

        assertCypherResult(
            queryBuilder.yields("bytesMin", "bytesMax"),
            List.of(Map.of("bytesMin", greaterThan(0L), "bytesMax", greaterThan(0L)))
        );
    }

    @ParameterizedTest(name = "{1}")
    @MethodSource("queriesWithDampingFactor")
    void failOnDampingFactor(String query, String mode) {
        assertThatThrownBy(() -> runQuery(query))
            .hasRootCauseExactlyInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("Unexpected configuration key: dampingFactor");
    }

    private static Stream<Arguments> queriesWithDampingFactor() {
        return Stream.of(
            Arguments.of("CALL gds.eigenvector.mutate('graph', {mutateProperty:'foo',dampingFactor: 0.5})", "mutate"),
            Arguments.of("CALL gds.eigenvector.stats('graph', {dampingFactor: 0.5})", "stats"),
            Arguments.of("CALL gds.eigenvector.stream('graph', {dampingFactor: 0.5})", "stream"),
            Arguments.of("CALL gds.eigenvector.write('graph', {writeProperty:'foo', dampingFactor: 0.5})", "write")
        );
    }
}
