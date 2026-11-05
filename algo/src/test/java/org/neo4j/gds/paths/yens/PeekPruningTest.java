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
package org.neo4j.gds.paths.yens;

import org.junit.jupiter.api.Test;
import org.neo4j.gds.TranslatedInputNode;
import org.neo4j.gds.TestGraph;
import org.neo4j.gds.TestProgressTracker;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.beta.generator.PropertyProducer;
import org.neo4j.gds.beta.generator.RandomGraphGeneratorBuilder;
import org.neo4j.gds.beta.generator.RelationshipDistribution;
import org.neo4j.gds.compat.TestLog;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.concurrency.DefaultPool;
import org.neo4j.gds.core.utils.logging.LoggerForProgressTrackingAdapter;
import org.neo4j.gds.extension.GdlExtension;
import org.neo4j.gds.extension.GdlGraph;
import org.neo4j.gds.extension.Inject;
import org.neo4j.gds.extension.MappedIdFunction;
import org.neo4j.gds.logging.GdsTestLog;
import org.neo4j.gds.paths.PathResult;
import org.neo4j.gds.progress.registration.EmptyTaskRegistryFactory;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.DoubleStream;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.gds.assertj.Extractors.removingThreadId;
import static org.neo4j.gds.assertj.Extractors.replaceTimings;

@GdlExtension
public class PeekPruningTest {
    @GdlGraph(indexInverse = true)
    private static final String DB_CYPHER = "CREATE" +
        "  (c:C {id: 0})" +
        ", (d:D {id: 1})" +
        ", (e:E {id: 2})" +
        ", (f:F {id: 3})" +
        ", (g:G {id: 4})" +
        ", (h:H {id: 5})" +
        ", (i:I {id: 6})" +
        ", (z:Z {id: 7})" +
        ", (c)-[:REL {cost: 3.0}]->(d)" +
        ", (c)-[:REL {cost: 2.0}]->(e)" +
        ", (c)-[:REL {cost: 4.0}]->(i)" +
        ", (d)-[:REL {cost: 4.0}]->(f)" +
        ", (e)-[:REL {cost: 1.0}]->(d)" +
        ", (e)-[:REL {cost: 2.0}]->(f)" +
        ", (e)-[:REL {cost: 3.0}]->(g)" +
        ", (f)-[:REL {cost: 2.0}]->(g)" +
        ", (f)-[:REL {cost: 1.0}]->(h)" +
        ", (g)-[:REL {cost: 2.0}]->(h)" +
        ", (i)-[:REL {cost: 4.0}]->(h)";

    @Inject
    private TestGraph graph;

    @Inject
    private MappedIdFunction mappedIdFunction;

    @Test
    void testPruning() {
        long nodeCount = graph.nodeCount();
        String[] originalNames = new String[]{"c", "d", "e", "f", "g", "h", "i", "z"};
        String[] names = new String[(int) nodeCount];
        for (var name : originalNames) {
            names[(int) mappedIdFunction.of(name)] = name;
        }
        long sourceNode = mappedIdFunction.of("c");
        double cutoff = 7.0;
        var nodeIncluded = new boolean[]{false, true, false, true, true, true, true, false};
        var forwardDistance = new double[]{0.0, 0.0, 3.0, 2.0, 4.0, 5.0, 5.0, 4.0};
        var backwardDistance = new double[]{0.0, 5.0, 5.0, 3.0, 1.0, 2.0, 0.0, 4.0};
        var pruned = PeekPruning.createPrunedGraph(
            graph,
            sourceNode,
            cutoff,
            n -> forwardDistance[(int) n],
            n -> backwardDistance[(int) n],
            n -> nodeIncluded[(int) n],
            new Concurrency(1),
            ProgressTracker.NULL_TRACKER,
            TerminationFlag.RUNNING_TRUE
        );
        var filtered = pruned.graph();
        var filteredNodeTranslator = pruned.nodeTranslator();
        assertThat(filtered.nodeCount()).isEqualTo(5);
        assertThat(filteredNodeTranslator.toMappedNodeId(mappedIdFunction.of("i"))).isEqualTo(NodeTranslator.NOT_FOUND);
        assertThat(filteredNodeTranslator.toMappedNodeId(mappedIdFunction.of("c")))
            .isNotEqualTo(NodeTranslator.NOT_FOUND);
        Map<String, Set<String>> expectedGraph = Map.of(
            "c",
            Set.of("e"),
            "e",
            Set.of("f", "g"),
            "f",
            Set.of("h"),
            "g",
            Set.of("h"),
            "h",
            Set.of()
        );
        Function<Long, String> originalName = (node) -> names[(int) filteredNodeTranslator.toOriginalNodeId(node)];
        filtered.forEachNode(node -> {
            var set = new HashSet<String>();
            filtered.forEachRelationship(node, (source, target) -> {
                set.add(originalName.apply(target));
                return true;
            });
            String key = originalName.apply(node);
            assertThat(expectedGraph).containsKey(key);
            assertThat(set).containsExactlyInAnyOrder(expectedGraph.get(key).toArray(String[]::new));
            return true;
        });
    }

    @Test
    void testReachability() {
        var concurrency = new Concurrency(1);
        var executorService = DefaultPool.INSTANCE;
        var terminationFlag = TerminationFlag.RUNNING_TRUE;

        BiFunction<String, String, Long> reachableFrom = (source, target) -> PeekPruning.pathsAndReachability(
            graph,
            mappedIdFunction.of(source),
            mappedIdFunction.of(target),
            PeekPruning.deltaStep(concurrency, executorService, ProgressTracker.NULL_TRACKER, terminationFlag)
        )
            .reachable()
            .cardinality();

        assertThat(reachableFrom.apply("c", "z")).isEqualTo(0);
        assertThat(reachableFrom.apply("c", "h")).isEqualTo(7);
        assertThat(reachableFrom.apply("h", "c")).isEqualTo(0);
        assertThat(reachableFrom.apply("d", "h")).isEqualTo(4);
    }

    @Test
    void testSorting() {
        var nodeIncluded = new boolean[]{false, true, false, true, true, true, true, false};
        var forwardDistance = new double[]{0.0, 0.0, 3.0, 2.5, 4.0, 5.0, 3.0, 4.5};
        var backwardDistance = new double[]{0.0, 4.0, 5.0, 3.0, 1.0, 2.0, 1.5, 4.0};
        var combinedPaths = PeekPruning.sortedCombinedPathCosts(
            8,
            5,
            n -> nodeIncluded[(int) n],
            n -> forwardDistance[(int) n],
            n -> backwardDistance[(int) n]
        );
        DoubleStream.Builder costs = DoubleStream.builder();
        LongStream.Builder indices = LongStream.builder();
        for (int n = 0; n < combinedPaths.paths().size(); n++) {
            var path = combinedPaths.paths().get(n);
            costs.add(path.value());
            indices.add(path.nodeId());
        }
        assertThat(costs.build().toArray()).isEqualTo(new double[]{4.0, 4.5, 5.0, 5.5, 7.0});
        assertThat(indices.build().toArray()).isEqualTo(new long[]{1, 6, 4, 3, 5});
    }

    @Test
    void testEndToEnd() {
        var nodeCount = 10000L;
        var randomGraph = new RandomGraphGeneratorBuilder()
            .seed(6)
            .nodeCount(nodeCount)
            .averageDegree(10)
            .inverseIndex(true)
            .relationshipDistribution(RelationshipDistribution.POWER_LAW)
            .relationshipPropertyProducer(PropertyProducer.randomDouble("weight", 1.0, 20.0))
            .build()
            .generate();

        int k = 5;
        long sourceNode = 1;
        long targetNode = nodeCount - 1;
        var concurrency = new Concurrency(1);
        var executorService = DefaultPool.INSTANCE;
        var terminationFlag = TerminationFlag.RUNNING_TRUE;

        var yen = Yens.sourceTarget(
            randomGraph,
            new YensParameters(
                new TranslatedInputNode(sourceNode),
                new TranslatedInputNode(targetNode),
                k,
                concurrency
            ),
            ProgressTracker.NULL_TRACKER,
            terminationFlag
        ).compute();

        var prunedYen = new PeekPruningYens(
            randomGraph,
            new TranslatedInputNode(sourceNode),
            new TranslatedInputNode(targetNode),
            k,
            concurrency,
            executorService,
            ProgressTracker.NULL_TRACKER,
            terminationFlag
        ).compute();

        var yenPaths = yen.paths().toArray(PathResult[]::new);
        var prunedPaths = prunedYen.paths().toArray(PathResult[]::new);
        assertThat(Arrays.stream(yenPaths).mapToLong(PathResult::sourceNode).toArray())
            .containsExactly(Arrays.stream(prunedPaths).mapToLong(PathResult::sourceNode).toArray());
        assertThat(Arrays.stream(yenPaths).mapToLong(PathResult::targetNode).toArray())
            .containsExactly(Arrays.stream(prunedPaths).mapToLong(PathResult::targetNode).toArray());
        assertThat(Arrays.stream(yenPaths).mapToDouble(PathResult::totalCost).toArray())
            .containsExactly(Arrays.stream(prunedPaths).mapToDouble(PathResult::totalCost).toArray());
        assertThat(Arrays.stream(yenPaths).map(PathResult::nodeIds).toArray(long[][]::new))
            .isEqualTo(Arrays.stream(prunedPaths).map(PathResult::nodeIds).toArray(long[][]::new));
        assertThat(Arrays.stream(yenPaths).map(PathResult::costs).toArray(double[][]::new))
            .isEqualTo(Arrays.stream(prunedPaths).map(PathResult::costs).toArray(double[][]::new));
    }

    @Test
    void progressWithUnreachable() {
        var parameters = new YensParameters(
            new TranslatedInputNode(mappedIdFunction.of("c")),
            new TranslatedInputNode(mappedIdFunction.of("z")),
            3,
            new Concurrency(1)
        );

        var log = new GdsTestLog();
        var testTracker = TestProgressTracker.create(
            log,
            new LoggerForProgressTrackingAdapter(log),
            YensProgressTask.createYensWithPruning(new Concurrency(4), graph.nodeCount(), graph.relationshipCount(), 3),
            new Concurrency(4),
            EmptyTaskRegistryFactory.INSTANCE
        );

        PeekPruningYens.sourceTarget(graph, parameters, DefaultPool.INSTANCE, testTracker, TerminationFlag.RUNNING_TRUE)
            .compute()
            .pathSet();

        assertThat(log.getMessages(TestLog.INFO))
            .extracting(removingThreadId())
            .extracting(replaceTimings())
            .containsExactly(
                "Yens :: Start",
                "Yens :: Peek pruning :: Start",
                "Yens :: Peek pruning :: Shortest path from source :: Start",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 1 :: Start",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 1 100%",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 1 :: Finished",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 1 :: Start",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 1 100%",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 1 :: Finished",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 2 :: Start",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 2 100%",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 2 :: Finished",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 2 :: Start",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 2 100%",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 2 :: Finished",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 3 :: Start",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 3 100%",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 3 :: Finished",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 3 :: Start",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 3 100%",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 3 :: Finished",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 4 :: Start",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 4 100%",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 4 :: Finished",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 4 :: Start",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 4 100%",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 4 :: Finished",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 5 :: Start",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 5 100%",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 5 :: Finished",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 5 :: Start",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 5 100%",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 5 :: Finished",
                "Yens :: Peek pruning :: Shortest path from source :: Finished",
                "Yens :: Peek pruning :: Shortest path to target :: Start",
                "Yens :: Peek pruning :: Shortest path to target :: RELAX 1 :: Start",
                "Yens :: Peek pruning :: Shortest path to target :: RELAX 1 100%",
                "Yens :: Peek pruning :: Shortest path to target :: RELAX 1 :: Finished",
                "Yens :: Peek pruning :: Shortest path to target :: SYNC 1 :: Start",
                "Yens :: Peek pruning :: Shortest path to target :: SYNC 1 100%",
                "Yens :: Peek pruning :: Shortest path to target :: SYNC 1 :: Finished",
                "Yens :: Peek pruning :: Shortest path to target :: Finished",
                "Yens :: Peek pruning :: Finished",
                "Yens :: Finished"
            );
    }

    @Test
    void shouldLogProgress() {
        var parameters = new YensParameters(
            new TranslatedInputNode(mappedIdFunction.of("c")),
            new TranslatedInputNode(mappedIdFunction.of("h")),
            3,
            new Concurrency(1)
        );

        var log = new GdsTestLog();
        var testTracker = TestProgressTracker.create(
            log,
            new LoggerForProgressTrackingAdapter(log),
            YensProgressTask.createYensWithPruning(new Concurrency(4), graph.nodeCount(), graph.relationshipCount(), 3),
            new Concurrency(4),
            EmptyTaskRegistryFactory.INSTANCE
        );

        PeekPruningYens.sourceTarget(graph, parameters, DefaultPool.INSTANCE, testTracker, TerminationFlag.RUNNING_TRUE)
            .compute()
            .pathSet();

        assertThat(log.getMessages(TestLog.INFO))
            .extracting(removingThreadId())
            .extracting(replaceTimings())
            .containsExactly(
                "Yens :: Start",
                "Yens :: Peek pruning :: Start",
                "Yens :: Peek pruning :: Shortest path from source :: Start",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 1 :: Start",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 1 100%",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 1 :: Finished",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 1 :: Start",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 1 100%",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 1 :: Finished",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 2 :: Start",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 2 100%",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 2 :: Finished",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 2 :: Start",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 2 100%",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 2 :: Finished",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 3 :: Start",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 3 100%",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 3 :: Finished",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 3 :: Start",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 3 100%",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 3 :: Finished",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 4 :: Start",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 4 100%",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 4 :: Finished",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 4 :: Start",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 4 100%",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 4 :: Finished",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 5 :: Start",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 5 100%",
                "Yens :: Peek pruning :: Shortest path from source :: RELAX 5 :: Finished",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 5 :: Start",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 5 100%",
                "Yens :: Peek pruning :: Shortest path from source :: SYNC 5 :: Finished",
                "Yens :: Peek pruning :: Shortest path from source :: Finished",
                "Yens :: Peek pruning :: Shortest path to target :: Start",
                "Yens :: Peek pruning :: Shortest path to target :: RELAX 1 :: Start",
                "Yens :: Peek pruning :: Shortest path to target :: RELAX 1 100%",
                "Yens :: Peek pruning :: Shortest path to target :: RELAX 1 :: Finished",
                "Yens :: Peek pruning :: Shortest path to target :: SYNC 1 :: Start",
                "Yens :: Peek pruning :: Shortest path to target :: SYNC 1 100%",
                "Yens :: Peek pruning :: Shortest path to target :: SYNC 1 :: Finished",
                "Yens :: Peek pruning :: Shortest path to target :: RELAX 2 :: Start",
                "Yens :: Peek pruning :: Shortest path to target :: RELAX 2 100%",
                "Yens :: Peek pruning :: Shortest path to target :: RELAX 2 :: Finished",
                "Yens :: Peek pruning :: Shortest path to target :: SYNC 2 :: Start",
                "Yens :: Peek pruning :: Shortest path to target :: SYNC 2 100%",
                "Yens :: Peek pruning :: Shortest path to target :: SYNC 2 :: Finished",
                "Yens :: Peek pruning :: Shortest path to target :: RELAX 3 :: Start",
                "Yens :: Peek pruning :: Shortest path to target :: RELAX 3 100%",
                "Yens :: Peek pruning :: Shortest path to target :: RELAX 3 :: Finished",
                "Yens :: Peek pruning :: Shortest path to target :: SYNC 3 :: Start",
                "Yens :: Peek pruning :: Shortest path to target :: SYNC 3 100%",
                "Yens :: Peek pruning :: Shortest path to target :: SYNC 3 :: Finished",
                "Yens :: Peek pruning :: Shortest path to target :: Finished",
                "Yens :: Peek pruning :: Filter nodes :: Start",
                "Yens :: Peek pruning :: Filter nodes 12%",
                "Yens :: Peek pruning :: Filter nodes 25%",
                "Yens :: Peek pruning :: Filter nodes 37%",
                "Yens :: Peek pruning :: Filter nodes 50%",
                "Yens :: Peek pruning :: Filter nodes 62%",
                "Yens :: Peek pruning :: Filter nodes 75%",
                "Yens :: Peek pruning :: Filter nodes 87%",
                "Yens :: Peek pruning :: Filter nodes 100%",
                "Yens :: Peek pruning :: Filter nodes :: Finished",
                "Yens :: Peek pruning :: Create pruned graph :: Start",
                "Yens :: Peek pruning :: Create pruned graph 9%",
                "Yens :: Peek pruning :: Create pruned graph 18%",
                "Yens :: Peek pruning :: Create pruned graph 27%",
                "Yens :: Peek pruning :: Create pruned graph 36%",
                "Yens :: Peek pruning :: Create pruned graph 45%",
                "Yens :: Peek pruning :: Create pruned graph 54%",
                "Yens :: Peek pruning :: Create pruned graph 63%",
                "Yens :: Peek pruning :: Create pruned graph 72%",
                "Yens :: Peek pruning :: Create pruned graph 81%",
                "Yens :: Peek pruning :: Create pruned graph 90%",
                "Yens :: Peek pruning :: Create pruned graph 100%",
                "Yens :: Peek pruning :: Create pruned graph :: Finished",
                "Yens :: Peek pruning :: Finished",
                "Yens :: Yens :: Start",
                "Yens :: Yens :: Dijkstra :: Start",
                "Yens :: Yens :: Dijkstra 27%",
                "Yens :: Yens :: Dijkstra 54%",
                "Yens :: Yens :: Dijkstra 63%",
                "Yens :: Yens :: Dijkstra 72%",
                "Yens :: Yens :: Dijkstra 90%",
                "Yens :: Yens :: Dijkstra 100%",
                "Yens :: Yens :: Dijkstra :: Finished",
                "Yens :: Yens :: Path growing :: Start",
                "Yens :: Yens :: Path growing 50%",
                "Yens :: Yens :: Path growing 100%",
                "Yens :: Yens :: Path growing :: Finished",
                "Yens :: Yens :: Finished",
                "Yens :: Finished"
            );
    }
}
