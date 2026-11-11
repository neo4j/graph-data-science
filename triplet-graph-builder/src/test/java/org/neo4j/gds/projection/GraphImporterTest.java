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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.TestTaskStore;
import org.neo4j.gds.api.DatabaseId;
import org.neo4j.gds.api.DatabaseInfo;
import org.neo4j.gds.api.GraphName;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.User;
import org.neo4j.gds.compat.TestLog;
import org.neo4j.gds.compat.TestLogImpl;
import org.neo4j.gds.config.GraphProjectConfig;
import org.neo4j.gds.core.JobId;
import org.neo4j.gds.core.PlainSimpleRequestCorrelationId;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.loading.Capabilities;
import org.neo4j.gds.core.loading.CatalogRequest;
import org.neo4j.gds.core.loading.GraphStoreCatalogService;
import org.neo4j.gds.core.loading.construction.NodeLabelTokens;
import org.neo4j.gds.core.loading.construction.PropertyValues;
import org.neo4j.gds.core.utils.ProgressTimer;
import org.neo4j.gds.core.utils.logging.LoggerForProgressTrackingAdapter;
import org.neo4j.gds.progress.registration.LocalTaskRegistryFactory;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.progress.tasks.Status;
import org.neo4j.gds.progress.tracking.TaskProgressTracker;
import org.neo4j.gds.logging.GdsTestLog;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.logging.LogAdapter;
import org.neo4j.gds.values.primitive.PrimitiveValues;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.gds.GdlSupport.fromGdl;
import static org.neo4j.gds.TestSupport.assertGraphEquals;

class GraphImporterTest {

    private static final User EMPTY_USER = new User("", false);

    private static final DatabaseId TEST_DATABASE_ID = DatabaseId.of("GraphImporterTest");

    private GraphStoreCatalogService graphStoreCatalogService;

    @BeforeEach
    void setUp() {
        graphStoreCatalogService = new GraphStoreCatalogService();
    }

    @AfterEach
    void tearDown() {
        graphStoreCatalogService.removeAllLoadedGraphs(TEST_DATABASE_ID);
    }

    @Test
    void shouldImportStructure() {
        var importer = new GraphImporter(
            Log.noOpLog(),
            GraphProjectConfig.emptyWithName("", "g"),
            List.of(),
            List.of(),
            Capabilities.WriteMode.REMOTE,
            "",
            graphStoreCatalogService,
            ProgressTracker.NULL_TRACKER
        );

        for (int i = 0; i < 2; i++) {
            importer.update(
                i,
                i + 1,
                null,
                null,
                NodeLabelTokens.empty(),
                NodeLabelTokens.empty(),
                RelationshipType.ALL_RELATIONSHIPS,
                null
            );
        }

        var result = importer.result(
            DatabaseInfo.create(TEST_DATABASE_ID, DatabaseInfo.DatabaseLocation.LOCAL),
            ProgressTimer.start(),
            true
        );

        assertThat(result.nodeCount()).isEqualTo(3);
        assertThat(result.relationshipCount()).isEqualTo(2);

        var graphStore = graphStoreCatalogService.getGraphStoreCatalogEntry(
                CatalogRequest.of(EMPTY_USER, TEST_DATABASE_ID),
                GraphName.parse("g")
            )
            .graphStore();

        assertGraphEquals(
            fromGdl("()-->()-->()"),
            graphStore.getUnion()
        );
    }

    @Test
    void shouldImportNodesWithLabels() {
        var importer = new GraphImporter(
            Log.noOpLog(),
            GraphProjectConfig.emptyWithName("", "g"),
            List.of(),
            List.of(),
            Capabilities.WriteMode.REMOTE,
            "",
            graphStoreCatalogService,
            ProgressTracker.NULL_TRACKER
        );

        for (int i = 0; i < 2; i++) {
            importer.update(
                i,
                i + 1,
                null,
                null,
                NodeLabelTokens.ofStrings("Label" + i),
                NodeLabelTokens.ofStrings("Label" + (i + 1)),
                RelationshipType.ALL_RELATIONSHIPS,
                null
            );
        }

        importer.result(
            DatabaseInfo.create(TEST_DATABASE_ID, DatabaseInfo.DatabaseLocation.LOCAL),
            ProgressTimer.start(),
            true
        );

        var graphStore = graphStoreCatalogService.getGraphStoreCatalogEntry(
                CatalogRequest.of(EMPTY_USER, TEST_DATABASE_ID),
                GraphName.parse("g")
            )
            .graphStore();

        assertGraphEquals(
            fromGdl("(:Label0)-->(:Label1)-->(:Label2)"),
            graphStore.getUnion()
        );
    }

    @Test
    void shouldImportNodesWithProperties() {
        var importer = new GraphImporter(
            Log.noOpLog(),
            GraphProjectConfig.emptyWithName("", "g"),
            List.of(),
            List.of(),
            Capabilities.WriteMode.REMOTE,
            "",
            graphStoreCatalogService,
            ProgressTracker.NULL_TRACKER
        );

        for (int i = 0; i < 2; i++) {
            importer.update(
                i,
                i + 1,
                PropertyValues.of(Map.of("prop", PrimitiveValues.longValue(i))),
                PropertyValues.of(Map.of("prop", PrimitiveValues.longValue(i + 1))),
                NodeLabelTokens.empty(),
                NodeLabelTokens.empty(),
                RelationshipType.ALL_RELATIONSHIPS,
                null
            );
        }

        importer.result(
            DatabaseInfo.create(TEST_DATABASE_ID, DatabaseInfo.DatabaseLocation.LOCAL),
            ProgressTimer.start(),
            true
        );

        var graphStore = graphStoreCatalogService.getGraphStoreCatalogEntry(
                CatalogRequest.of(EMPTY_USER, TEST_DATABASE_ID),
                GraphName.parse("g")
            )
            .graphStore();

        assertGraphEquals(
            fromGdl("({prop: 0})-->({prop: 1})-->({prop: 2})"),
            graphStore.getUnion()
        );
    }


    @Test
    void shouldImportNodesWithPropertiesWithDifferentSchemas() {
        var importer = new GraphImporter(
            Log.noOpLog(),
            GraphProjectConfig.emptyWithName("", "g"),
            List.of(),
            List.of(),
            Capabilities.WriteMode.REMOTE,
            "",
            graphStoreCatalogService,
            ProgressTracker.NULL_TRACKER
        );

        for (int i = 0; i < 2; i++) {
            var j = i + 1;

            importer.update(
                i,
                i + 1,
                PropertyValues.of(Map.of("prop" + i, PrimitiveValues.longValue(i))),
                PropertyValues.of(Map.of("prop" + j, PrimitiveValues.longValue(j))),
                NodeLabelTokens.ofStrings("Label" + i),
                NodeLabelTokens.ofStrings("Label" + (j)),
                RelationshipType.ALL_RELATIONSHIPS,
                null
            );
        }

        importer.result(
            DatabaseInfo.create(TEST_DATABASE_ID, DatabaseInfo.DatabaseLocation.LOCAL),
            ProgressTimer.start(),
            true
        );

        var graphStore = graphStoreCatalogService.getGraphStoreCatalogEntry(
                CatalogRequest.of(EMPTY_USER, TEST_DATABASE_ID),
                GraphName.parse("g")
            )
            .graphStore();

        assertGraphEquals(
            fromGdl("(:Label0 {prop0: 0})-->(:Label1 {prop1: 1})-->(:Label2 {prop2: 2})"),
            graphStore.getUnion()
        );
    }

    @Test
    void shouldImportRelationshipsWithType() {
        var importer = new GraphImporter(
            Log.noOpLog(),
            GraphProjectConfig.emptyWithName("", "g"),
            List.of(),
            List.of(),
            Capabilities.WriteMode.REMOTE,
            "",
            graphStoreCatalogService,
            ProgressTracker.NULL_TRACKER
        );

        for (int i = 0; i < 2; i++) {
            importer.update(
                i,
                i + 1,
                null,
                null,
                NodeLabelTokens.empty(),
                NodeLabelTokens.empty(),
                RelationshipType.of("REL" + i),
                null
            );
        }

        var result = importer.result(
            DatabaseInfo.create(TEST_DATABASE_ID, DatabaseInfo.DatabaseLocation.LOCAL),
            ProgressTimer.start(),
            true
        );

        assertThat(result.nodeCount()).isEqualTo(3);
        assertThat(result.relationshipCount()).isEqualTo(2);

        var graphStore = graphStoreCatalogService.getGraphStoreCatalogEntry(
                CatalogRequest.of(EMPTY_USER, TEST_DATABASE_ID),
                GraphName.parse("g")
            )
            .graphStore();

        assertGraphEquals(
            fromGdl("()-[:REL0]->()-[:REL1]->()"),
            graphStore.getUnion()
        );
    }

    @Test
    void shouldImportRelationshipsWithProperties() {
        var importer = new GraphImporter(
            Log.noOpLog(),
            GraphProjectConfig.emptyWithName("", "g"),
            List.of(),
            List.of(),
            Capabilities.WriteMode.REMOTE,
            "",
            graphStoreCatalogService,
            ProgressTracker.NULL_TRACKER
        );

        for (int i = 0; i < 2; i++) {
            importer.update(
                i,
                i + 1,
                null,
                null,
                NodeLabelTokens.empty(),
                NodeLabelTokens.empty(),
                RelationshipType.of("REL" + i),
                PropertyValues.of(Map.of("prop" + i, PrimitiveValues.longValue(i)))
            );
        }

        var result = importer.result(
            DatabaseInfo.create(TEST_DATABASE_ID, DatabaseInfo.DatabaseLocation.LOCAL),
            ProgressTimer.start(),
            true
        );

        assertThat(result.nodeCount()).isEqualTo(3);
        assertThat(result.relationshipCount()).isEqualTo(2);

        var graphStore = graphStoreCatalogService.getGraphStoreCatalogEntry(
                CatalogRequest.of(EMPTY_USER, TEST_DATABASE_ID),
                GraphName.parse("g")
            )
            .graphStore();

        assertGraphEquals(
            fromGdl("()-[:REL0 {prop0: 0}]->()-[:REL1 {prop1: 1}]->()"),
            graphStore.getUnion()
        );
    }

    @Test
    void shouldFailImportRelationshipsWithDifferentProperties() {
        var importer = new GraphImporter(
            Log.noOpLog(),
            GraphProjectConfig.emptyWithName("", "g"),
            List.of(),
            List.of(),
            Capabilities.WriteMode.REMOTE,
            "",
            graphStoreCatalogService,
            ProgressTracker.NULL_TRACKER
        );

        importer.update(
            0,
            1,
            null,
            null,
            NodeLabelTokens.empty(),
            NodeLabelTokens.empty(),
            RelationshipType.of("REL"),
            PropertyValues.of(Map.of("prop", PrimitiveValues.longValue(42)))
        );

        assertThatThrownBy(() -> importer.update(
            0,
            1,
            null,
            null,
            NodeLabelTokens.empty(),
            NodeLabelTokens.empty(),
            RelationshipType.of("REL"),
            PropertyValues.of(Map.of(
                "prop",
                PrimitiveValues.longValue(43),
                "unexpectedProperty",
                PrimitiveValues.longValue(42)
            ))
        )).isInstanceOf(IllegalArgumentException.class).hasMessage(
            "Unexpected relationship properties for relationships type `REL`. Expected ['prop'], but got ['prop', 'unexpectedProperty'].");
    }

    @Test
    void shouldFailImportWithUnusedUndirectedRelationshipType() {
        var importer = new GraphImporter(
            Log.noOpLog(),
            GraphProjectConfig.emptyWithName("", "g"),
            List.of("UNUSED_REL"),
            List.of(),
            Capabilities.WriteMode.REMOTE,
            "",
            graphStoreCatalogService,
            ProgressTracker.NULL_TRACKER
        );

        importer.update(
            0,
            1,
            null,
            null,
            NodeLabelTokens.empty(),
            NodeLabelTokens.empty(),
            RelationshipType.of("REL"),
            null
        );

        assertThatThrownBy(() -> importer.result(
            DatabaseInfo.create(TEST_DATABASE_ID, DatabaseInfo.DatabaseLocation.LOCAL),
            ProgressTimer.start(),
            true
        )).hasMessage(
            "Specified undirectedRelationshipTypes `[UNUSED_REL]` were not projected in the graph. Projected types are: `['REL']`.");
    }

    @Test
    void shouldFailImportWithUnusedInverseRelationshipType() {
        var importer = new GraphImporter(
            Log.noOpLog(),
            GraphProjectConfig.emptyWithName("", "g"),
            List.of(),
            List.of("UNUSED_REL"),
            Capabilities.WriteMode.REMOTE,
            "",
            graphStoreCatalogService,
            ProgressTracker.NULL_TRACKER
        );

        importer.update(
            0,
            1,
            null,
            null,
            NodeLabelTokens.empty(),
            NodeLabelTokens.empty(),
            RelationshipType.of("REL"),
            null
        );

        assertThatThrownBy(() -> importer.result(
            DatabaseInfo.create(TEST_DATABASE_ID, DatabaseInfo.DatabaseLocation.LOCAL),
            ProgressTimer.start(),
            true
        )).hasMessage(
            "Specified inverseIndexedRelationshipTypes `[UNUSED_REL]` were not projected in the graph. Projected types are: `['REL']`.");
    }

    @Test
    void shouldRegisterTaskAndLogProgress() {
        var log = new TestLogImpl();
        var taskStore = new TestTaskStore();
        var adaptedLog = new LogAdapter(log);
        var taskRegistryFactory = new LocalTaskRegistryFactory(adaptedLog, taskStore, User.DEFAULT);
        var taskRegistry = taskRegistryFactory.newInstance(new JobId());
        var progressTracker = TaskProgressTracker.create(
            adaptedLog,
            new LoggerForProgressTrackingAdapter(adaptedLog),
            GraphImporter.graphImporterTask(new Concurrency(1), 2),
            new Concurrency(1),
            PlainSimpleRequestCorrelationId.create(),
            taskRegistry
        );
        var gdsLog = new GdsTestLog();
        var importer = new GraphImporter(
            gdsLog,
            GraphProjectConfig.emptyWithName("", "g"),
            List.of(),
            List.of(),
            Capabilities.WriteMode.REMOTE,
            "",
            graphStoreCatalogService,
            progressTracker
        );

        for (int i = 0; i < 2; i++) {
            importer.update(
                i,
                i + 1,
                null,
                null,
                NodeLabelTokens.empty(),
                NodeLabelTokens.empty(),
                RelationshipType.ALL_RELATIONSHIPS,
                null
            );
        }

        importer.result(
            DatabaseInfo.create(TEST_DATABASE_ID, DatabaseInfo.DatabaseLocation.LOCAL),
            ProgressTimer.start(),
            true
        );

        assertThat(taskStore.tasksSeen()).containsExactly("Graph aggregation");
        log.assertContainsMessage(TestLog.INFO, "Graph aggregation :: Start");
        log.assertContainsMessage(TestLog.INFO, "Graph aggregation :: Update aggregation :: Start");
        log.assertContainsMessage(TestLog.INFO, "Graph aggregation :: Update aggregation 50%");
        log.assertContainsMessage(TestLog.INFO, "Graph aggregation :: Update aggregation 100%");
        log.assertContainsMessage(TestLog.INFO, "Graph aggregation :: Update aggregation :: Finished");
        log.assertContainsMessage(TestLog.INFO, "Graph aggregation :: Build graph store :: Start");
        log.assertContainsMessage(TestLog.INFO, "Graph aggregation :: Build graph store :: Nodes :: Start");
        log.assertContainsMessage(TestLog.INFO, "Graph aggregation :: Build graph store :: Nodes 100%");
        log.assertContainsMessage(TestLog.INFO, "Graph aggregation :: Build graph store :: Nodes :: Finished");
        log.assertContainsMessage(TestLog.INFO, "Graph aggregation :: Build graph store :: Relationships :: Start");
        log.assertContainsMessage(TestLog.INFO, "Graph aggregation :: Build graph store :: Relationships 100%");
        log.assertContainsMessage(TestLog.INFO, "Graph aggregation :: Build graph store :: Relationships :: Finished");
        log.assertContainsMessage(TestLog.INFO, "Graph aggregation :: Build graph store :: Finished");
        log.assertContainsMessage(TestLog.INFO, "Graph aggregation :: Finished");

        gdsLog.assertContainsMessage(TestLog.INFO, "Imported Graph: {nodes: {count: 3, propertyCount: 0, labelCount: 1}, relationships: {count: 2, typeCount: 1, propertyCount: 0}}");

        assertThat(taskStore.query()).map(i -> i.task().status()).containsExactly(Status.FINISHED);
    }

    @Test
    void shouldImportStructureWithStringIds() {
        var importer = stringIdImporter();
        var batches = importer.newThreadLocalBatches();

        for (int i = 0; i < 2; i++) {
            importer.update(
                batches,
                bytes("n" + i),
                bytes("n" + (i + 1)),
                null,
                null,
                NodeLabelTokens.empty(),
                NodeLabelTokens.empty(),
                RelationshipType.ALL_RELATIONSHIPS,
                null
            );
        }

        var result = importer.result(
            DatabaseInfo.create(TEST_DATABASE_ID, DatabaseInfo.DatabaseLocation.LOCAL),
            ProgressTimer.start(),
            true
        );

        assertThat(result.nodeCount()).isEqualTo(3);
        assertThat(result.relationshipCount()).isEqualTo(2);
        assertGraphEquals(fromGdl("()-->()-->()"), storedGraphStore().getUnion());
    }

    @Test
    void shouldImportStringIdNodesWithLabelsAndProperties() {
        var importer = stringIdImporter();
        var batches = importer.newThreadLocalBatches();

        for (int i = 0; i < 2; i++) {
            importer.update(
                batches,
                bytes("n" + i),
                bytes("n" + (i + 1)),
                PropertyValues.of(Map.of("prop", PrimitiveValues.longValue(i))),
                PropertyValues.of(Map.of("prop", PrimitiveValues.longValue(i + 1))),
                NodeLabelTokens.ofStrings("Label" + i),
                NodeLabelTokens.ofStrings("Label" + (i + 1)),
                RelationshipType.ALL_RELATIONSHIPS,
                null
            );
        }

        importer.result(
            DatabaseInfo.create(TEST_DATABASE_ID, DatabaseInfo.DatabaseLocation.LOCAL),
            ProgressTimer.start(),
            true
        );

        assertGraphEquals(
            fromGdl("(:Label0 {prop: 0})-->(:Label1 {prop: 1})-->(:Label2 {prop: 2})"),
            storedGraphStore().getUnion()
        );
    }

    @Test
    void shouldMapRepeatedStringIdsToTheSameNode() {
        var importer = stringIdImporter();
        var batches = importer.newThreadLocalBatches();

        for (String target : new String[]{"b", "c"}) {
            importer.update(
                batches,
                bytes("a"),
                bytes(target),
                null,
                null,
                NodeLabelTokens.empty(),
                NodeLabelTokens.empty(),
                RelationshipType.ALL_RELATIONSHIPS,
                null
            );
        }

        importer.result(
            DatabaseInfo.create(TEST_DATABASE_ID, DatabaseInfo.DatabaseLocation.LOCAL),
            ProgressTimer.start(),
            true
        );

        assertGraphEquals(fromGdl("(a)-->(b), (a)-->(c)"), storedGraphStore().getUnion());
    }

    @Test
    void shouldImportStringIdNodesWithoutTarget() {
        var importer = stringIdImporter();
        var batches = importer.newThreadLocalBatches();

        importer.update(
            batches,
            bytes("a"),
            null,
            null,
            null,
            NodeLabelTokens.empty(),
            NodeLabelTokens.empty(),
            RelationshipType.ALL_RELATIONSHIPS,
            null
        );
        importer.update(
            batches,
            bytes("b"),
            bytes("c"),
            null,
            null,
            NodeLabelTokens.empty(),
            NodeLabelTokens.empty(),
            RelationshipType.ALL_RELATIONSHIPS,
            null
        );

        importer.result(
            DatabaseInfo.create(TEST_DATABASE_ID, DatabaseInfo.DatabaseLocation.LOCAL),
            ProgressTimer.start(),
            true
        );

        assertGraphEquals(fromGdl("(), ()-->()"), storedGraphStore().getUnion());
    }

    @Test
    void shouldFailOnLongAndStringIdsInTheSameGraph() {
        var importer = stringIdImporter();
        var batches = importer.newThreadLocalBatches();

        importer.update(
            0,
            1,
            null,
            null,
            NodeLabelTokens.empty(),
            NodeLabelTokens.empty(),
            RelationshipType.ALL_RELATIONSHIPS,
            null
        );
        importer.update(
            batches,
            bytes("a"),
            bytes("b"),
            null,
            null,
            NodeLabelTokens.empty(),
            NodeLabelTokens.empty(),
            RelationshipType.ALL_RELATIONSHIPS,
            null
        );

        assertThatThrownBy(() -> importer.result(
            DatabaseInfo.create(TEST_DATABASE_ID, DatabaseInfo.DatabaseLocation.LOCAL),
            ProgressTimer.start(),
            true
        )).hasMessageContaining("Cannot import long and string node ids into the same graph.");
    }

    private GraphImporter stringIdImporter() {
        return new GraphImporter(
            Log.noOpLog(),
            GraphProjectConfig.emptyWithName("", "g"),
            List.of(),
            List.of(),
            Capabilities.WriteMode.REMOTE,
            "",
            graphStoreCatalogService,
            ProgressTracker.NULL_TRACKER
        );
    }

    private GraphStore storedGraphStore() {
        return graphStoreCatalogService.getGraphStoreCatalogEntry(
                CatalogRequest.of(EMPTY_USER, TEST_DATABASE_ID),
                GraphName.parse("g")
            )
            .graphStore();
    }

    private static byte[] bytes(String id) {
        return id.getBytes(StandardCharsets.UTF_8);
    }
}
