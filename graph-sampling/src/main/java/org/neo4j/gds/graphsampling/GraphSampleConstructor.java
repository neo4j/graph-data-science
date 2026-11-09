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
package org.neo4j.gds.graphsampling;

import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodes.NodeStore;
import org.neo4j.gds.api.nodes.LabelInformation;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.api.nodes.OriginalIdSpace;
import org.neo4j.gds.beta.filter.GraphStoreFilter;
import org.neo4j.gds.beta.filter.NodesFilter;
import org.neo4j.gds.beta.filter.RelationshipsFilter;
import org.neo4j.gds.beta.filter.expression.EvaluationContext;
import org.neo4j.gds.beta.filter.expression.Expression;
import org.neo4j.gds.config.GraphSampleAlgoConfig;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.concurrency.RunWithConcurrency;
import org.neo4j.gds.core.loading.CSRGraphStore;
import org.neo4j.gds.core.loading.RelationshipImportResult;
import org.neo4j.gds.core.loading.construction.GraphFactory;
import org.neo4j.gds.core.loading.construction.NodeLabelTokens;
import org.neo4j.gds.core.loading.construction.NodesBuilder;
import org.neo4j.gds.core.utils.paged.HugeAtomicBitSet;
import org.neo4j.gds.core.utils.partition.Partition;
import org.neo4j.gds.core.utils.partition.PartitionUtils;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.progress.tasks.Task;
import org.neo4j.gds.progress.tasks.Tasks;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.termination.TerminationFlag;
import org.neo4j.gds.utils.StringFormatting;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

public class GraphSampleConstructor {
    private final Log log;
    private final GraphSampleAlgoConfig config;
    private final Concurrency concurrency;
    private final GraphStore inputGraphStore;
    private final NodesSampler nodesSampler;
    private final ProgressTracker progressTracker;
    private final TerminationFlag terminationFlag;

    public GraphSampleConstructor(
        Log log,
        GraphSampleAlgoConfig config,
        GraphStore inputGraphStore,
        NodesSampler nodesSampler,
        ProgressTracker progressTracker,
        TerminationFlag terminationFlag
    ) {
        this.log = log;
        this.config = config;
        this.concurrency = config.concurrency();
        this.inputGraphStore = inputGraphStore;
        this.nodesSampler = nodesSampler;
        this.progressTracker = progressTracker;
        this.terminationFlag = terminationFlag;
    }

    public GraphStore compute() {
        progressTracker.beginSubTask();

        var inputGraph = inputGraphStore.getGraph(
            config.nodeLabelIdentifiers(inputGraphStore),
            config.internalRelationshipTypes(inputGraphStore),
            config.relationshipWeightProperty()
        );
        var nodeTranslator = inputGraphStore.nodeTranslator(inputGraph.rootNodeMapping());
        nodesSampler.setTerminationFlag(terminationFlag);
        var originalIdSpace = inputGraphStore.originalIdSpace();

        var sampledNodesBitSet = nodesSampler.compute(inputGraph, nodeTranslator, progressTracker);

        progressTracker.beginSubTask(/*Construct graph*/);

        var nodeStore = computeNodeStore(inputGraph, nodeTranslator, originalIdSpace, sampledNodesBitSet);

        var nodePropertyStore = NodesFilter.filterNodeProperties(
            inputGraphStore,
            nodeStore.nodeTranslator(),
            config.concurrency(),
            progressTracker
        );

        var relTypeFilterExpression = new Expression() {
            private final List<String> types = config
                .internalRelationshipTypes(inputGraphStore)
                .stream()
                .map(RelationshipType::name)
                .collect(Collectors.toList());

            @Override
            public double evaluate(EvaluationContext context) {
                return context.hasLabelsOrTypes(types) ? Expression.TRUE : Expression.FALSE;
            }
        };
        var filteredRelationships = RelationshipsFilter.filterRelationships(
            inputGraphStore,
            relTypeFilterExpression,
            inputGraphStore.nodeTranslator(),
            nodeStore.nodeTranslator(),
            config.concurrency(),
            Map.of(),
            progressTracker
        );

        var filteredSchema = GraphStoreFilter.filterSchema(
            inputGraphStore.schema(),
            new NodesFilter.FilteredNodes(nodeStore, nodePropertyStore),
            filteredRelationships.keySet()
        );

        var relationshipImportResult = new RelationshipImportResult(filteredRelationships);

        var outputGraphStore = CSRGraphStore.of(
            inputGraphStore.databaseInfo(),
            inputGraphStore.capabilities(),
            filteredSchema,
            new org.neo4j.gds.core.loading.Nodes(filteredSchema.nodeSchema(), nodeStore, nodePropertyStore),
            relationshipImportResult,
            concurrency
        );

        log.info(
            StringFormatting.formatWithLocale(
                "Sampled Graph: {nodes: {count: %d, propertyCount: %d, labelCount: %d}, relationships: {count: %d, typeCount: %d, propertyCount: %d}}",
                outputGraphStore.nodeCount(),
                outputGraphStore.nodePropertyKeys().size(),
                outputGraphStore.nodeLabels().size(),
                outputGraphStore.relationshipCount(),
                outputGraphStore.relationshipTypes().size(),
                outputGraphStore.relationshipPropertyKeys().size()
            )
        );

        progressTracker.endSubTask(/*Construct graph*/);

        progressTracker.endSubTask();

        return outputGraphStore;
    }

    private NodeStore computeNodeStore(
        Graph inputGraph,
        NodeTranslator nodeTranslator,
        OriginalIdSpace originalIdSpace,
        HugeAtomicBitSet sampledNodesBitSet
    ) {
        progressTracker.beginSubTaskWithSteps(/*Construct node id map*/inputGraph.nodeCount());

        boolean hasLabelInformation = !inputGraphStore.nodeLabels().isEmpty();
        var nodesBuilder = GraphFactory.initNodesBuilder()
            .concurrency(concurrency)
            .maxOriginalId(originalIdSpace.highestOriginalId())
            .hasLabelInformation(hasLabelInformation)
            .deduplicateIds(false)
            .build();
        var tasks = PartitionUtils.rangePartition(
            concurrency,
            inputGraph.nodeCount(),
            partition -> new IdMapSampleTask(
                nodesBuilder,
                sampledNodesBitSet,
                inputGraph.labelInformation(),
                nodeTranslator,
                hasLabelInformation,
                partition,
                progressTracker
            ),
            Optional.empty()
        );
        RunWithConcurrency.builder()
            .concurrency(concurrency)
            .tasks(tasks)
            .run();
        var nodeStore = nodesBuilder.build().nodeStore();
        progressTracker.endSubTask(/*Construct node id map*/);

        return nodeStore;
    }

    static class IdMapSampleTask implements Runnable {
        private final NodesBuilder nodesBuilder;
        private final HugeAtomicBitSet nodesBitSet;
        private final LabelInformation nodeLabels;
        private final NodeTranslator nodeTranslator;
        private final boolean hasLabelInformation;
        private final Partition partition;
        private final ProgressTracker progressTracker;

        IdMapSampleTask(
            NodesBuilder nodesBuilder,
            HugeAtomicBitSet nodesBitSet,
            LabelInformation nodeLabels,
            NodeTranslator nodeTranslator,
            boolean hasLabelInformation,
            Partition partition,
            ProgressTracker progressTracker
        ) {
            this.nodesBuilder = nodesBuilder;
            this.nodesBitSet = nodesBitSet;
            this.nodeLabels = nodeLabels;
            this.nodeTranslator = nodeTranslator;
            this.hasLabelInformation = hasLabelInformation;
            this.partition = partition;
            this.progressTracker = progressTracker;
        }

        @Override
        public void run() {
            for (long mappedId = partition.startNode(); mappedId < partition.startNode() + partition
                .nodeCount(); mappedId++) {
                if (!nodesBitSet.get(mappedId)) {
                    continue;
                }

                long originalId = nodeTranslator.toOriginalNodeId(mappedId);
                if (hasLabelInformation) {
                    var nodeLabelToken = NodeLabelTokens.of(nodeLabels.nodeLabelsForNodeId(mappedId));
                    nodesBuilder.addNode(originalId, nodeLabelToken);
                } else {
                    nodesBuilder.addNode(originalId);
                }
            }

            progressTracker.onSteps(partition.nodeCount());
        }
    }

    public static Task progressTask(GraphStore graphStore, NodesSampler nodesSampler, Concurrency concurrency) {
        var nodeCount = graphStore.nodeCount();
        var relationshipCount = graphStore.relationshipCount();
        var numRelTypes = graphStore.relationshipTypes().size();

        return Tasks.task(
            nodesSampler.progressTaskName(),
            concurrency,
            nodesSampler.progressTask(graphStore),
            Tasks.task(
                "Construct graph",
                concurrency,
                Tasks.leaf("Construct node id map", concurrency, nodeCount),
                Tasks.leaf("Filter node properties", concurrency, nodeCount),
                Tasks.iterativeFixed(
                    "Filter relationship properties",
                    concurrency,
                    () -> List.of(Tasks.leaf("Relationship type", concurrency, relationshipCount)),
                    numRelTypes
                )
            )
        );
    }
}
