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
package org.neo4j.gds.core.write;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.gds.Aggregation;
import org.neo4j.gds.BaseTest;
import org.neo4j.gds.PropertyMapping;
import org.neo4j.gds.PropertyMapping.Key;
import org.neo4j.gds.StoreLoaderBuilder;
import org.neo4j.gds.TestSupport;
import org.neo4j.gds.api.DefaultValue;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.properties.nodes.FloatArrayNodePropertyValues;
import org.neo4j.gds.api.properties.nodes.FloatVectorNodePropertyValues;
import org.neo4j.gds.api.properties.nodes.NodePropertyRecord;
import org.neo4j.gds.api.properties.nodes.NodePropertyValues;
import org.neo4j.gds.core.PlainSimpleRequestCorrelationId;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.concurrency.DefaultPool;
import org.neo4j.gds.core.utils.NodeStores;
import org.neo4j.gds.core.utils.logging.LoggerForProgressTrackingAdapter;
import org.neo4j.gds.logging.GdsTestLog;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.nodeproperties.DoubleTestPropertyValues;
import org.neo4j.gds.nodeproperties.LongTestPropertyValues;
import org.neo4j.gds.progress.registration.TaskRegistry;
import org.neo4j.gds.progress.tracking.TaskProgressTracker;
import org.neo4j.gds.projection.GraphProjectFromStoreConfig;
import org.neo4j.gds.projection.GraphStoreFactorySuppliers;
import org.neo4j.gds.projection.NativeProjectionGraphStoreFactorySupplier;
import org.neo4j.gds.termination.TerminatedException;
import org.neo4j.gds.termination.TerminationFlag;
import org.neo4j.values.storable.VectorValue;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.neo4j.gds.GdlSupport.fromGdl;
import static org.neo4j.gds.TestSupport.assertGraphEquals;
import static org.neo4j.gds.assertj.Extractors.removingThreadId;

class NativeNodePropertyExporterTest extends BaseTest {
    private static final GraphStoreFactorySuppliers GRAPH_STORE_FACTORY_SUPPLIERS = new GraphStoreFactorySuppliers(
        Log.noOpLog(),
        Map.of(
            GraphProjectFromStoreConfig.class,
            NativeProjectionGraphStoreFactorySupplier::create
        )
    );

    @BeforeEach
    void setup() {
        runQuery(
            "CREATE " +
                "  (n1:Node {prop1: 1.0, prop2: 42.0})" +
                ", (n2:Node {prop1: 2.0, prop2: 42.0})" +
                ", (n3:Node {prop1: 3.0, prop2: 42.0})" +
                ", (n1)-[:REL]->(n2)" +
                ", (n1)-[:REL]->(n3)" +
                ", (n2)-[:REL]->(n3)" +
                ", (n2)-[:REL]->(n3)"
        );
    }

    @Test
    void exportSingleNodeProperty() {
        var graphStore = createStoreLoaderBuilder()
            .addNodeProperty(PropertyMapping.of(Key.of("newProp1", "prop1"), DefaultValue.of(42.0), Aggregation.NONE))
            .build()
            .graphStore();

        var exporter = new NativeNodePropertiesExporterBuilder(TestSupport.fullAccessTransaction(db), () -> true)
            .withNodeTranslator(graphStore.nodeTranslator())
            .withNodeLabels(graphStore.nodeLabels())
            .withTerminationFlag(TerminationFlag.RUNNING_TRUE)
            .build();

        int[] intData = {23, 42, 84};
        exporter.write("newProp1", new LongTestPropertyValues(nodeId -> intData[(int) nodeId]));

        Graph updatedGraph = createStoreLoaderBuilder()
            .addNodeProperty(PropertyMapping.of(Key.simple("prop1"), DefaultValue.of(42.0), Aggregation.NONE))
            .addNodeProperty(PropertyMapping.of(Key.simple("newProp1"), DefaultValue.of(42), Aggregation.NONE))
            .build()
            .graph();

        assertGraphEquals(
            fromGdl(
                "(a { prop1: 1.0, newProp1: 23 })" +
                    "(b { prop1: 2.0, newProp1: 42 })" +
                    "(c { prop1: 3.0, newProp1: 84 })" +
                    "(a)-->(b)" +
                    "(a)-->(c)" +
                    "(b)-->(c)" +
                    "(b)-->(c)"
            ),
            updatedGraph
        );
    }

    @Test
    void exportMultipleNodeProperties() {
        var graphStore = createStoreLoaderBuilder()
            .addNodeProperty(PropertyMapping.of(Key.of("newProp1", "prop1"), DefaultValue.of(42.0), Aggregation.NONE))
            .addNodeProperty(PropertyMapping.of(Key.of("newProp2", "prop2"), DefaultValue.of(42.0), Aggregation.NONE))
            .build()
            .graphStore();

        var exporter = new NativeNodePropertiesExporterBuilder(TestSupport.fullAccessTransaction(db), () -> true)
            .withNodeTranslator(graphStore.nodeTranslator())
            .withNodeLabels(graphStore.nodeLabels())
            .withTerminationFlag(TerminationFlag.RUNNING_TRUE)
            .build();

        int[] intData = {23, 42, 84};
        double[] doubleData = {123D, 142D, 184D};

        List<NodePropertyRecord> nodeProperties = Arrays.asList(
            NodePropertyRecord.of("newProp1", new LongTestPropertyValues(nodeId -> intData[(int) nodeId])),
            NodePropertyRecord.of("newProp2", new DoubleTestPropertyValues(nodeId -> doubleData[(int) nodeId]))
        );

        exporter.write(nodeProperties);

        Graph updatedGraph = createStoreLoaderBuilder()
            .addNodeProperty(PropertyMapping.of(Key.simple("prop1"), DefaultValue.of(42.0), Aggregation.NONE))
            .addNodeProperty(PropertyMapping.of(Key.simple("newProp1"), DefaultValue.of(42), Aggregation.NONE))
            .addNodeProperty(PropertyMapping.of(Key.simple("newProp2"), DefaultValue.of(42.0), Aggregation.NONE))
            .build()
            .graph();

        assertGraphEquals(
            fromGdl(
                "(a { prop1: 1.0, newProp1: 23, newProp2: 123.0d })" +
                    "(b { prop1: 2.0, newProp1: 42, newProp2: 142.0d })" +
                    "(c { prop1: 3.0, newProp1: 84, newProp2: 184.0d })" +
                    "(a)-->(b)" +
                    "(a)-->(c)" +
                    "(b)-->(c)" +
                    "(b)-->(c)"
            ),
            updatedGraph
        );
    }

    @Test
    void stopsExportingWhenTransactionHasBeenTerminated() {
        transactionTerminationTest(null);
    }

    @Test
    void stopsParallelExportingWhenTransactionHasBeenTerminated() {
        transactionTerminationTest(DefaultPool.INSTANCE);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void progressLogging(boolean parallel) {
        // given a graph of 20 nodes
        runQuery("UNWIND range(1, 20) AS i CREATE (:A)");
        var graphStore = createStoreLoaderBuilder().addNodeLabel("A").build().graphStore();

        // with a node exporter
        var log = new GdsTestLog();
        var writeConcurrency = new Concurrency(4);

        var progressTracker = TaskProgressTracker.create(
            log,
            new LoggerForProgressTrackingAdapter(log),
            NodePropertyExporter.baseTask("AlgoNameGoesHere", writeConcurrency, graphStore.nodeCount()),
            writeConcurrency,
            PlainSimpleRequestCorrelationId.create(),
            TaskRegistry.noOpTaskRegistry()
        );

        var exporterBuilder = new NativeNodePropertiesExporterBuilder(TestSupport.fullAccessTransaction(db), () -> true)
            .withNodeTranslator(graphStore.nodeTranslator())
            .withNodeLabels(graphStore.nodeLabels())
            .withTerminationFlag(TerminationFlag.RUNNING_TRUE)
            .withProgressTracker(progressTracker);
        if (parallel) {
            exporterBuilder = exporterBuilder.parallel(writeConcurrency);
        }
        var exporter = exporterBuilder.build();

        // when writing properties
        exporter.write("newProp1", new LongTestPropertyValues(nodeId -> 1L));

        // then assert messages
        assertThat(log.getMessages(GdsTestLog.INFO))
            .extracting(removingThreadId())
            .containsExactly(
                "AlgoNameGoesHere :: WriteNodeProperties :: Start",
                "AlgoNameGoesHere :: WriteNodeProperties 5%",
                "AlgoNameGoesHere :: WriteNodeProperties 10%",
                "AlgoNameGoesHere :: WriteNodeProperties 15%",
                "AlgoNameGoesHere :: WriteNodeProperties 20%",
                "AlgoNameGoesHere :: WriteNodeProperties 25%",
                "AlgoNameGoesHere :: WriteNodeProperties 30%",
                "AlgoNameGoesHere :: WriteNodeProperties 35%",
                "AlgoNameGoesHere :: WriteNodeProperties 40%",
                "AlgoNameGoesHere :: WriteNodeProperties 45%",
                "AlgoNameGoesHere :: WriteNodeProperties 50%",
                "AlgoNameGoesHere :: WriteNodeProperties 55%",
                "AlgoNameGoesHere :: WriteNodeProperties 60%",
                "AlgoNameGoesHere :: WriteNodeProperties 65%",
                "AlgoNameGoesHere :: WriteNodeProperties 70%",
                "AlgoNameGoesHere :: WriteNodeProperties 75%",
                "AlgoNameGoesHere :: WriteNodeProperties 80%",
                "AlgoNameGoesHere :: WriteNodeProperties 85%",
                "AlgoNameGoesHere :: WriteNodeProperties 90%",
                "AlgoNameGoesHere :: WriteNodeProperties 95%",
                "AlgoNameGoesHere :: WriteNodeProperties 100%",
                "AlgoNameGoesHere :: WriteNodeProperties :: Finished"
            );
    }

    @Test
    void rejectsAVectorWhenTheStoreFormatDoesNotSupportIt() {
        var nodeStore = NodeStores.identity(3);
        var exporter = new NativeNodePropertiesExporterBuilder(
            TestSupport.fullAccessTransaction(db),
            () -> false
        )
            .withNodeTranslator(nodeStore.nodeTranslator())
            .withNodeLabels(nodeStore.labelInformation().availableNodeLabels())
            .withTerminationFlag(TerminationFlag.RUNNING_TRUE)
            .build();

        var record = NodePropertyRecord.of("embedding", floatVectorValues(3, 4));

        assertThatThrownBy(() -> exporter.write(List.of(record)))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("store format supports vector properties")
            .hasMessageContaining("embedding");

        assertNoPropertyWritten("embedding");
    }

    @Test
    void rejectsAVectorWithTooManyDimensions() {
        var nodeStore = NodeStores.identity(3);
        var exporter = new NativeNodePropertiesExporterBuilder(
            TestSupport.fullAccessTransaction(db),
            () -> true
        )
            .withNodeTranslator(nodeStore.nodeTranslator())
            .withNodeLabels(nodeStore.labelInformation().availableNodeLabels())
            .withTerminationFlag(TerminationFlag.RUNNING_TRUE)
            .build();

        var tooManyDimensions = VectorValue.MAX_VECTOR_DIMENSIONS + 1;
        var record = NodePropertyRecord.of("embedding", floatVectorValues(3, tooManyDimensions));

        // GDS must reject this up front rather than let Values.float32Vector throw per node from
        // inside the write transaction
        assertThatThrownBy(() -> exporter.write(List.of(record)))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("embedding")
            .hasMessageContaining("dimensions");

        assertNoPropertyWritten("embedding");
    }

    @Test
    void aPlainArrayIsNotSubjectToTheVectorGuard() {
        var nodeStore = NodeStores.identity(3);
        var exporter = new NativeNodePropertiesExporterBuilder(
            TestSupport.fullAccessTransaction(db),
            () -> false
        )
            .withNodeTranslator(nodeStore.nodeTranslator())
            .withNodeLabels(nodeStore.labelInformation().availableNodeLabels())
            .withTerminationFlag(TerminationFlag.RUNNING_TRUE)
            .build();

        exporter.write(List.of(NodePropertyRecord.of("plainArray", floatArrayValues(3, 4))));

        assertThat(exporter.propertiesWritten()).isEqualTo(3L);
    }

    private static NodePropertyValues floatArrayValues(long nodeCount, int dimension) {
        return new FloatArrayNodePropertyValues() {
            @Override
            public float[] floatArrayValue(long nodeId) {
                return new float[dimension];
            }

            @Override
            public long nodeCount() {
                return nodeCount;
            }
        };
    }

    private static NodePropertyValues floatVectorValues(long nodeCount, int dimension) {
        return new FloatVectorNodePropertyValues() {
            @Override
            public int vectorDimension() {
                return dimension;
            }

            @Override
            public float[] floatArrayValue(long nodeId) {
                return new float[dimension];
            }

            @Override
            public long nodeCount() {
                return nodeCount;
            }
        };
    }

    private void assertNoPropertyWritten(String propertyKey) {
        runQueryWithRowConsumer(
            "MATCH (n) WHERE n." + propertyKey + " IS NOT NULL RETURN COUNT(*) AS count",
            row -> assertEquals(0, row.getNumber("count").intValue())
        );
    }

    private void transactionTerminationTest(ExecutorService executorService) {
        TerminationFlag terminationFlag = () -> false;
        var nodeStore = NodeStores.identity(3);
        var exporter = new NativeNodePropertiesExporterBuilder(TestSupport.fullAccessTransaction(db), () -> true)
            .withNodeTranslator(nodeStore.nodeTranslator())
            .withNodeLabels(nodeStore.labelInformation().availableNodeLabels())
            .withTerminationFlag(terminationFlag)
            .parallel(executorService, new Concurrency(4))
            .build();

        assertThrows(
            TerminatedException.class,
            () -> exporter.write("foo", new DoubleTestPropertyValues(ignore -> 42.0))
        );

        runQueryWithRowConsumer("MATCH (n) WHERE n.foo IS NOT NULL RETURN COUNT(*) AS count", row -> {
            Number count = row.getNumber("count");
            assertNotNull(count);
            assertEquals(0, count.intValue());
        });
    }

    private StoreLoaderBuilder createStoreLoaderBuilder() {
        return new StoreLoaderBuilder()
            .databaseService(db)
            .graphStoreFactorySuppliers(GRAPH_STORE_FACTORY_SUPPLIERS);
    }
}
