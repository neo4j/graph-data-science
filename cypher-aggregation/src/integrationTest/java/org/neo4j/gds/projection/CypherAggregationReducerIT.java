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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.gds.api.DatabaseId;
import org.neo4j.gds.api.GraphName;
import org.neo4j.gds.api.User;
import org.neo4j.gds.core.PlainSimpleRequestCorrelationId;
import org.neo4j.gds.core.loading.Capabilities;
import org.neo4j.gds.core.loading.CatalogRequest;
import org.neo4j.gds.core.loading.GraphStoreCatalogService;
import org.neo4j.gds.progress.registration.EmptyTaskStore;
import org.neo4j.gds.progress.registration.PerDatabaseTaskStore;
import org.neo4j.gds.progress.registration.TaskStore;
import org.neo4j.gds.progress.tasks.Status;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.metrics.projections.ProjectionMetricsService;
import org.neo4j.values.AnyValue;
import org.neo4j.values.storable.NoValue;
import org.neo4j.values.storable.Values;
import org.neo4j.values.virtual.MapValue;

import java.time.Duration;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

class CypherAggregationReducerIT {

    private static LazyGraphImporter newLazyGraphImporter(
        String userName,
        DatabaseId databaseId,
        GraphStoreCatalogService graphStoreCatalogService,
        TaskStore taskStore
    ) {
        return new LazyGraphImporter(
            userName,
            databaseId,
            ExecutingQueryProvider.empty(),
            QueryEstimator.empty(),
            Capabilities.WriteMode.LOCAL,
            graphStoreCatalogService,
            PlainSimpleRequestCorrelationId.create(),
            taskStore,
            Log.noOpLog()
        );
    }

    @Test
    void shouldImportHighNodeIds() throws Exception {
        var userName = "neo4j";
        var graphName = "graph";
        var databaseId = DatabaseId.random();

        var graphStoreCatalogService = new GraphStoreCatalogService();
        var extractNodeId = new ExtractNodeId();
        try (
            var lazyGraphImporter = newLazyGraphImporter(
                userName,
                databaseId,
                graphStoreCatalogService,
                EmptyTaskStore.INSTANCE
            );
            var reducer = new CypherAggregationReducer(
                lazyGraphImporter,
                ProjectionMetricsService.DISABLED,
                databaseId,
                extractNodeId,
                CypherAggregationUpdater.InputValuesMapper.identity()
            )
        ) {
            long source = 1L << 50;
            long target = (1L << 50) + 1;

            var updater = (CypherAggregationUpdater) reducer.newUpdater();
            updater.update(
                new AnyValue[]{
                    Values.stringValue(graphName),
                    Values.longValue(source),
                    Values.longValue(target),
                    MapValue.EMPTY,      // dataConfig
                    MapValue.EMPTY,      // configuration
                    NoValue.NO_VALUE     // alphaMigrationConfig
                }
            );

            var result = reducer.buildGraph();

            assertThat(result)
                .isNotNull()
                .as("ProjectionResult should be present ")
                .satisfies(
                    projectionResult -> assertThat(projectionResult.nodeCount())
                        .as("result should have 2 nodes")
                        .isEqualTo(2),
                    projectionResult -> assertThat(projectionResult.relationshipCount())
                        .as("result should have 1 relationship")
                        .isEqualTo(1)
                );

            var graphStore = graphStoreCatalogService.getGraphStoreCatalogEntry(
                CatalogRequest.of(new User(userName, false), databaseId),
                GraphName.parse(graphName)
            ).graphStore();

            assertThat(graphStore.nodeTranslator().toOriginalNodeId(0)).isEqualTo(source);
            assertThat(graphStore.nodeTranslator().toOriginalNodeId(1)).isEqualTo(target);
        }
    }

    @ParameterizedTest(name = "graphName=`{1}`")
    @MethodSource("emptyGraphNames")
    void shouldFailOnEmptyGraphName(String emptyGraphName, String description) throws Exception {
        var taskStore = mock(TaskStore.class);
        try (
            var lazyGraphImporter = newLazyGraphImporter(
                "neo4j",
                DatabaseId.random(),
                new GraphStoreCatalogService(),
                taskStore
            );
            var reducer = new CypherAggregationReducer(
                lazyGraphImporter,
                ProjectionMetricsService.DISABLED,
                DatabaseId.random(),
                new ExtractNodeId(),
                CypherAggregationUpdater.InputValuesMapper.identity()
            )
        ) {
            var updater = (CypherAggregationUpdater) reducer.newUpdater();

            assertThatIllegalArgumentException().isThrownBy(
                () -> updater.projectNextRelationship(
                    Values.stringValue(emptyGraphName),
                    Values.longValue(1L),
                    Values.longValue(2L),
                    MapValue.EMPTY,
                    MapValue.EMPTY,
                    NoValue.NO_VALUE
                )
            ).withMessageContaining("`graphName` can not be null or blank");
        }

        verifyNoInteractions(taskStore);
    }

    private static Stream<Arguments> emptyGraphNames() {
        return Stream.of(
            Arguments.of("", "empty"),
            Arguments.of("\t", "tab"),
            Arguments.of("\n", "new line"),
            Arguments.of("   ", "spaces")
        );
    }

    @Test
    void shouldFailTaskOnFailure() throws Exception {
        var taskStore = PerDatabaseTaskStore.create(Duration.ofMinutes(5));
        var databaseId = DatabaseId.random();
        var extractNodeId = new ExtractNodeId();
        var reducer = new CypherAggregationReducer(
            newLazyGraphImporter("neo4j", databaseId, new GraphStoreCatalogService(), taskStore),
            ProjectionMetricsService.DISABLED,
            databaseId,
            extractNodeId,
            CypherAggregationUpdater.InputValuesMapper.identity()
        );

        assertThatThrownBy(
            () -> reducer.newUpdater()
                .update(
                    new AnyValue[]{
                        Values.stringValue("my-graph"),
                        Values.longValue(1L),
                        Values.stringValue("invalidID"),
                        MapValue.EMPTY,
                        MapValue.EMPTY,
                        NoValue.NO_VALUE
                    }
                )
        )
            .hasCauseInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("The node has to be either a NODE or an INTEGER, but got String");

        // assuming this gets called by Neo4j
        reducer.close();

        assertThat(taskStore.query())
            .map(i -> i.task().status())
            .containsExactly(Status.FAILED);
    }
}
