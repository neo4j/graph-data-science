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
package org.neo4j.gds.embeddings.hashgnn;

import org.assertj.core.api.Assertions;
import org.assertj.core.data.Offset;
import org.junit.jupiter.api.Test;
import org.junitpioneer.jupiter.cartesian.CartesianTest;
import org.neo4j.gds.NodeEmbeddingsAlgorithmTasks;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.Orientation;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.ResourceUtil;
import org.neo4j.gds.TestProgressTrackerHelper;
import org.neo4j.gds.api.DatabaseId;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodes.ComposedIdMap;
import org.neo4j.gds.collections.ha.HugeLongArray;
import org.neo4j.gds.collections.hsa.HugeSparseLongArray;
import org.neo4j.gds.compat.TestLog;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.loading.ArrayIdMap;
import org.neo4j.gds.core.loading.CSRGraphStoreUtil;
import org.neo4j.gds.core.loading.LabelInformationBuilders;
import org.neo4j.gds.core.loading.construction.GraphFactory;
import org.neo4j.gds.core.loading.construction.RelationshipsBuilder;
import org.neo4j.gds.core.utils.Intersections;
import org.neo4j.gds.core.utils.shuffle.ShuffleUtil;
import org.neo4j.gds.extension.GdlExtension;
import org.neo4j.gds.extension.GdlGraph;
import org.neo4j.gds.extension.IdFunction;
import org.neo4j.gds.extension.Inject;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SplittableRandom;
import java.util.function.Function;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;
import static org.neo4j.gds.assertj.Extractors.removingThreadId;

@GdlExtension
class HashGNNTest {

    @GdlGraph(graphNamePrefix = "binary")
    private static final String BINARY_GRAPH =
        "CREATE" +
            "  (a:N {f1: 1, f2: [0.0, 0.0]})" +
            ", (b:N {f1: 0, f2: [1.0, 0.0]})" +
            ", (c:N {f1: 0, f2: [0.0, 1.0]})" +
            ", (b)-[:R]->(a)" +
            ", (b)-[:R]->(c)";

    @GdlGraph(graphNamePrefix = "double")
    private static final String DOUBLE_GRAPH =
        "CREATE" +
            "  (a:N {f1: 1.1, f2: [1.3, 2.0]})" +
            ", (b:N {f1: 1.5, f2: [-3.1, 1.6]})" +
            ", (c:N {f1: -0.6, f2: [0.0, -1.0]})" +
            ", (b)-[:R]->(a)" +
            ", (b)-[:R]->(c)";

    @Inject
    private Graph binaryGraph;

    @Inject
    private GraphStore binaryGraphStore;

    @Inject
    private IdFunction binaryIdFunction;

    @Inject
    private Graph doubleGraph;

    @Inject
    private GraphStore doubleGraphStore;

    @Inject
    private IdFunction doubleIdFunction;

    @Test
    void binaryLowNeighborInfluence() {
        var graph = binaryGraph;
        var nodeSeeder = binaryGraphStore.nodeSeeder(graph.rootNodeMapping());
        var nodeTranslator = binaryGraphStore.nodeTranslator(graph.rootNodeMapping());
        int embeddingDensity = 4;
        var parameters = new HashGNNParameters(
            new Concurrency(4),
            10,
            embeddingDensity,
            0.01,
            List.of("f1", "f2"),
            false,
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.of(42L)
        );
        var result = new HashGNN(
            Log.noOpLog(),
            graph,
            nodeSeeder,
            nodeTranslator,
            parameters,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        ).compute().embeddings();
        //dimension should be equal to dimension of feature input which is 3
        assertThat(result.doubleArrayValue(graph.toMappedNodeId(binaryIdFunction.of("a")))).containsExactly(
            1.0,
            0.0,
            0.0
        );
        assertThat(result.doubleArrayValue(graph.toMappedNodeId(binaryIdFunction.of("b")))).containsExactly(
            0.0,
            1.0,
            1.0
        );
        assertThat(result.doubleArrayValue(graph.toMappedNodeId(binaryIdFunction.of("c")))).containsExactly(
            0.0,
            0.0,
            1.0
        );
    }

    @Test
    void binaryHighEmbeddingDensityHighNeighborInfluence() {
        var graph = binaryGraph;
        var nodeSeeder = binaryGraphStore.nodeSeeder(graph.rootNodeMapping());
        var nodeTranslator = binaryGraphStore.nodeTranslator(graph.rootNodeMapping());
        var parameters = new HashGNNParameters(
            new Concurrency(4),
            10,
            200,
            100,
            List.of("f1", "f2"),
            false,
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.of(42L)
        );
        var result = new HashGNN(
            Log.noOpLog(),
            graph,
            nodeSeeder,
            nodeTranslator,
            parameters,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        ).compute().embeddings();
        //dimension should be equal to dimension of feature input which is 3
        assertThat(result.doubleArrayValue(graph.toMappedNodeId(binaryIdFunction.of("a")))).containsExactly(
            1.0,
            0.0,
            0.0
        );
        assertThat(result.doubleArrayValue(graph.toMappedNodeId(binaryIdFunction.of("b")))).containsExactly(
            1.0,
            0.0,
            1.0
        );
        assertThat(result.doubleArrayValue(graph.toMappedNodeId(binaryIdFunction.of("c")))).containsExactly(
            0.0,
            0.0,
            1.0
        );
    }

    @CartesianTest
    void shouldBeDeterministic(
        @CartesianTest.Values(ints = {1, 4}) int concurrency,
        @CartesianTest.Values(booleans = {true, false}) boolean binarize,
        @CartesianTest.Values(booleans = {true, false}) boolean dimReduce
    ) {
        var graph = binaryGraph;
        var nodeSeeder = binaryGraphStore.nodeSeeder(graph.rootNodeMapping());
        var nodeTranslator = binaryGraphStore.nodeTranslator(graph.rootNodeMapping());
        var parameters = new HashGNNParameters(
            new Concurrency(concurrency),
            1,
            2,
            1,
            List.of("f1", "f2"),
            false,
            dimReduce ? Optional.of(1) : Optional.empty(),
            binarize ? Optional.of(new BinarizeParameters(12, 0.0d)) : Optional.empty(),
            Optional.empty(),
            Optional.of(43L)
        );

        var result1 = new HashGNN(
            Log.noOpLog(),
            graph,
            nodeSeeder,
            nodeTranslator,
            parameters,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        ).compute().embeddings();
        var result2 = new HashGNN(
            Log.noOpLog(),
            graph,
            nodeSeeder,
            nodeTranslator,
            parameters,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        ).compute().embeddings();

        for (int i = 0; i < result1.nodeCount(); i++) {
            assertThat(result1.doubleArrayValue(i)).containsExactly(result2.doubleArrayValue(i));
        }
    }

    @Test
    void shouldRunOnDoublesAndBeDeterministicEqualNeighborInfluence() {
        int embeddingDensity = 100;
        int binarizationDimension = 8;

        var graph = doubleGraph;
        var nodeSeeder = doubleGraphStore.nodeSeeder(graph.rootNodeMapping());
        var nodeTranslator = doubleGraphStore.nodeTranslator(graph.rootNodeMapping());
        // not all random seeds will give b a unique feature
        // this intends to test that if b has a unique feature before the first iteration, then it also has it after the first iteration
        // however we simulate what is before the first iteration by running with neighborInfluence 0
        Function<Double, HashGNNParameters> parametersMaker = (neighborInfluence) -> new HashGNNParameters(
            new Concurrency(4),
            1,
            embeddingDensity,
            neighborInfluence,
            List.of("f1", "f2"),
            false,
            Optional.empty(),
            Optional.of(new BinarizeParameters(binarizationDimension, 0.0d)),
            Optional.empty(),
            Optional.of(42L)
        );
        var parametersBefore = parametersMaker.apply(0.0);
        var resultBefore = new HashGNN(
            Log.noOpLog(),
            graph,
            nodeSeeder,
            nodeTranslator,
            parametersBefore,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        ).compute().embeddings();

        var parameters = parametersMaker.apply(1.0);
        var result = new HashGNN(
            Log.noOpLog(),
            graph,
            nodeSeeder,
            nodeTranslator,
            parameters,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        ).compute().embeddings();
        // because of equal neighbor and self influence and high embeddingDensity, we expect the node `b` to have the union of features of its neighbors plus some of its own features
        // the neighbors are expected to have the same features as their initial projection

        double[] embeddingB = result.doubleArrayValue(graph.toMappedNodeId(doubleIdFunction.of("b")));
        double[] embeddingABefore = resultBefore.doubleArrayValue(graph.toMappedNodeId(doubleIdFunction.of("a")));
        double[] embeddingCBefore = resultBefore.doubleArrayValue(graph.toMappedNodeId(doubleIdFunction.of("c")));

        var bHasUniqueFeature = false;
        for (int component = 0; component < binarizationDimension; component++) {
            assertThat(embeddingB[component]).isGreaterThanOrEqualTo(Math.max(
                embeddingABefore[component],
                embeddingCBefore[component]
            ));
            if (embeddingB[component] > Math.max(embeddingABefore[component], embeddingCBefore[component])) {
                bHasUniqueFeature = true;
            }
        }

        assertThat(result.doubleArrayValue(0).length).isEqualTo(binarizationDimension);
        assertThat(bHasUniqueFeature).isTrue();
    }

    @Test
    void shouldRunOnDoublesAndBeDeterministicHighNeighborInfluence() {
        int embeddingDensity = 100;
        int binarizationDimension = 8;
        var graph = doubleGraph;
        var nodeSeeder = doubleGraphStore.nodeSeeder(graph.rootNodeMapping());
        var nodeTranslator = doubleGraphStore.nodeTranslator(graph.rootNodeMapping());

        Function<Double, HashGNNParameters> parametersMaker = (neighborInfluence) -> new HashGNNParameters(
            new Concurrency(4),
            1,
            embeddingDensity,
            neighborInfluence,
            List.of("f1", "f2"),
            false,
            Optional.empty(),
            Optional.of(new BinarizeParameters(binarizationDimension, 0.0d)),
            Optional.empty(),
            Optional.of(42L)
        );
        var parametersBefore = parametersMaker.apply(0.0);
        var resultBefore = new HashGNN(
            Log.noOpLog(),
            graph,
            nodeSeeder,
            nodeTranslator,
            parametersBefore,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        ).compute().embeddings();

        var parameters = parametersMaker.apply(1000.0);
        var result = new HashGNN(
            Log.noOpLog(),
            graph,
            nodeSeeder,
            nodeTranslator,
            parameters,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        ).compute().embeddings();
        // because of high neighbor influence and high embeddingDensity, we expect the node `b` to have the union of features of its neighbors
        // the neighbors are expected to have the same features as their initial projection

        double[] embeddingB = result.doubleArrayValue(graph.toMappedNodeId(doubleIdFunction.of("b")));
        double[] embeddingABefore = resultBefore.doubleArrayValue(graph.toMappedNodeId(doubleIdFunction.of("a")));
        double[] embeddingCBefore = resultBefore.doubleArrayValue(graph.toMappedNodeId(doubleIdFunction.of("c")));
        for (int component = 0; component < binarizationDimension; component++) {
            assertThat(embeddingB[component]).isEqualTo(Math.max(
                embeddingABefore[component],
                embeddingCBefore[component]
            ));
        }

        assertThat(result.doubleArrayValue(0).length).isEqualTo(binarizationDimension);
    }

    @Test
    void outputDimensionIsApplied() {
        var graph = binaryGraph;
        var nodeSeeder = binaryGraphStore.nodeSeeder(graph.rootNodeMapping());
        var nodeTranslator = binaryGraphStore.nodeTranslator(graph.rootNodeMapping());
        int embeddingDensity = 200;
        double avgDegree = binaryGraph.relationshipCount() / (double) binaryGraph.nodeCount();
        var config = HashGNNStreamConfigImpl
            .builder()
            .featureProperties(List.of("f1", "f2"))
            .embeddingDensity(embeddingDensity)
            .neighborInfluence(avgDegree / embeddingDensity)
            .iterations(10)
            .randomSeed(42L)
            .outputDimension(42)
            .build();
        var result = new HashGNN(
            Log.noOpLog(),
            graph,
            nodeSeeder,
            nodeTranslator,
            HashGNNConfigTransformer.toParameters(config),
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        ).compute().embeddings();
        //dimension should be equal to dimension of feature input which is 3
        assertThat(result.doubleArrayValue(0).length).isEqualTo(42);
        assertThat(result.doubleArrayValue(1).length).isEqualTo(42);
        assertThat(result.doubleArrayValue(2).length).isEqualTo(42);
    }

    @Test
    void shouldLogProgress() {
        var graph = binaryGraph;
        var nodeSeeder = binaryGraphStore.nodeSeeder(graph.rootNodeMapping());
        var nodeTranslator = binaryGraphStore.nodeTranslator(graph.rootNodeMapping());

        int embeddingDensity = 200;
        double avgDegree = graph.relationshipCount() / (double) graph.nodeCount();
        var configBuilder = HashGNNStreamConfigImpl
            .builder()
            .featureProperties(List.of("f1", "f2"))
            .embeddingDensity(embeddingDensity)
            .neighborInfluence(avgDegree / embeddingDensity)
            .concurrency(1)
            .iterations(2)
            .randomSeed(42L);


        var config = configBuilder.build();

        var params = HashGNNConfigTransformer.toParameters(config);

        var progressTrackerWithLog = TestProgressTrackerHelper.create(
            NodeEmbeddingsAlgorithmTasks.hashGNN(graph, params, config.relationshipTypes()),
            new Concurrency(4)
        );

        var progressTracker = progressTrackerWithLog.progressTracker();
        var log = progressTrackerWithLog.log();

        var hashGNN = new HashGNN(
            log,
            graph,
            nodeSeeder,
            nodeTranslator,
            params,
            progressTracker,
            TerminationFlag.RUNNING_TRUE
        );
        hashGNN.compute();

        Assertions.assertThat(log.getMessages(TestLog.INFO))
            .extracting(removingThreadId())
            .containsExactlyElementsOf(ResourceUtil.lines("expected-test-logs/hashgnn-binary"));
    }

    @Test
    void shouldLogProgressForDense() {
        var graph = doubleGraph;
        var nodeSeeder = doubleGraphStore.nodeSeeder(graph.rootNodeMapping());
        var nodeTranslator = doubleGraphStore.nodeTranslator(graph.rootNodeMapping());

        int embeddingDensity = 200;
        double avgDegree = graph.relationshipCount() / (double) graph.nodeCount();
        var configBuilder = HashGNNStreamConfigImpl
            .builder()
            .featureProperties(List.of("f1", "f2"))
            .embeddingDensity(embeddingDensity)
            .neighborInfluence(avgDegree / embeddingDensity)
            .binarizeFeatures(Map.of("dimension", 16))
            .outputDimension(10)
            .concurrency(1)
            .iterations(2)
            .randomSeed(42L);

        var config = configBuilder.build();

        var params = HashGNNConfigTransformer.toParameters(config);

        var progressTrackerWithLog = TestProgressTrackerHelper.create(
            NodeEmbeddingsAlgorithmTasks.hashGNN(graph, params, config.relationshipTypes()),
            new Concurrency(4)
        );

        var progressTracker = progressTrackerWithLog.progressTracker();
        var log = progressTrackerWithLog.log();

        var hashGNN = new HashGNN(
            log,
            graph,
            nodeSeeder,
            nodeTranslator,
            params,
            progressTracker,
            TerminationFlag.RUNNING_TRUE
        );
        hashGNN.compute();

        Assertions.assertThat(log.getMessages(TestLog.INFO))
            .extracting(removingThreadId())
            .containsExactlyElementsOf(ResourceUtil.lines("expected-test-logs/hashgnn-dense"));
    }

    @Test
    void shouldBeDeterministicGivenSameOriginalIds() {
        long nodeCount = 1000;
        int embeddingDimension = 32;
        long degree = 4;

        var firstMappedToOriginal = HugeLongArray.newArray(nodeCount);
        firstMappedToOriginal.setAll(nodeId -> nodeId);
        var firstOriginalToMappedBuilder = HugeSparseLongArray.builder(nodeCount);
        for (long nodeId = 0; nodeId < nodeCount; nodeId++) {
            firstOriginalToMappedBuilder.set(nodeId, nodeId);
        }
        var firstIdMap = ComposedIdMap.of(
            new ArrayIdMap(
                firstMappedToOriginal,
                firstOriginalToMappedBuilder.build(),
                nodeCount,
                nodeCount - 1
            ), LabelInformationBuilders.singleLabel(NodeLabel.of("hello")).build(nodeCount, firstMappedToOriginal::get)
        );
        RelationshipsBuilder firstRelationshipsBuilder = GraphFactory.initRelationshipsBuilder()
            .nodes(firstIdMap)
            .relationshipType(RelationshipType.of("REL"))
            .orientation(Orientation.UNDIRECTED)
            .build();

        var secondMappedToOriginal = HugeLongArray.newArray(nodeCount);
        secondMappedToOriginal.setAll(nodeId -> nodeId);

        var gen = ShuffleUtil.createRandomDataGenerator(Optional.of(42L));
        ShuffleUtil.shuffleArray(secondMappedToOriginal, gen);
        var secondOriginalToMappedBuilder = HugeSparseLongArray.builder(nodeCount);
        for (long nodeId = 0; nodeId < nodeCount; nodeId++) {
            secondOriginalToMappedBuilder.set(secondMappedToOriginal.get(nodeId), nodeId);
        }

        var secondIdMap = ComposedIdMap.of(
            new ArrayIdMap(
                secondMappedToOriginal,
                secondOriginalToMappedBuilder.build(),
                nodeCount,
                nodeCount - 1
            ), LabelInformationBuilders.singleLabel(NodeLabel.of("hello")).build(nodeCount, secondMappedToOriginal::get)
        );
        RelationshipsBuilder secondRelationshipsBuilder = GraphFactory.initRelationshipsBuilder()
            .nodes(secondIdMap)
            .relationshipType(RelationshipType.of("REL"))
            .orientation(Orientation.UNDIRECTED)
            .build();

        var random = new SplittableRandom(42);
        for (long nodeId = 0; nodeId < nodeCount; nodeId++) {
            for (int j = 0; j < degree; j++) {
                long target = random.nextLong(nodeCount);
                firstRelationshipsBuilder.add(nodeId, target);
                secondRelationshipsBuilder.add(nodeId, target);
            }
        }

        var firstRelationships = firstRelationshipsBuilder.build();
        var secondRelationships = secondRelationshipsBuilder.build();

        var firstGraph = GraphFactory.create(firstIdMap, firstRelationships);
        var firstGraphStore = CSRGraphStoreUtil.createFromGraph(
            DatabaseId.random(),
            firstGraph,
            Optional.empty(),
            new Concurrency(1)
        );
        var firstNodeSeeder = firstGraphStore.nodeSeeder(firstGraph.rootNodeMapping());
        var firstNodeTranslator = firstGraphStore.nodeTranslator(firstGraph.rootNodeMapping());
        var secondGraph = GraphFactory.create(secondIdMap, secondRelationships);
        var secondGraphStore = CSRGraphStoreUtil.createFromGraph(
            DatabaseId.random(),
            secondGraph,
            Optional.empty(),
            new Concurrency(1)
        );
        var secondNodeSeeder = secondGraphStore.nodeSeeder(secondGraph.rootNodeMapping());
        var secondNodeTranslator = secondGraphStore.nodeTranslator(secondGraph.rootNodeMapping());

        var config = HashGNNStreamConfigImpl
            .builder()
            .embeddingDensity(8)
            .generateFeatures(Map.of("dimension", embeddingDimension, "densityLevel", 2))
            .iterations(2)
            .randomSeed(42L)
            .build();

        var parameters = HashGNNConfigTransformer.toParameters(config);
        var firstEmbeddings = new HashGNN(
            Log.noOpLog(),
            firstGraph,
            firstNodeSeeder,
            firstNodeTranslator,
            parameters,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        ).compute().embeddings();
        var secondEmbeddings = new HashGNN(
            Log.noOpLog(),
            secondGraph,
            secondNodeSeeder,
            secondNodeTranslator,
            parameters,
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        ).compute().embeddings();

        double cosineSum = 0;
        for (long originalNodeId = 0; originalNodeId < nodeCount; originalNodeId++) {
            var firstVector = firstEmbeddings.doubleArrayValue(firstGraph.toMappedNodeId(originalNodeId));
            var secondVector = secondEmbeddings.doubleArrayValue(secondGraph.toMappedNodeId(originalNodeId));
            double cosine = Intersections.cosine(firstVector, secondVector, secondVector.length);
            cosineSum += cosine;
        }
        Assertions.assertThat(cosineSum / nodeCount).isCloseTo(1, Offset.offset(0.000001));
    }
}
