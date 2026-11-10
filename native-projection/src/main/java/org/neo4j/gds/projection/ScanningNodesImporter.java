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

import com.carrotsearch.hppc.procedures.ObjectProcedure;
import org.jetbrains.annotations.Nullable;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.PropertyMapping;
import org.neo4j.gds.PropertyMappings;
import org.neo4j.gds.api.PropertyState;
import org.neo4j.gds.api.nodes.LabelInformation;
import org.neo4j.gds.api.properties.nodes.NodePropertyValues;
import org.neo4j.gds.core.GraphDimensions;
import org.neo4j.gds.core.IdMapBehaviorServiceProvider;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.loading.NodeTranslatorBuilder;
import org.neo4j.gds.core.loading.ImportSizing;
import org.neo4j.gds.core.loading.LabelInformationBuilders;
import org.neo4j.gds.core.loading.NodeImporter;
import org.neo4j.gds.core.loading.Nodes;
import org.neo4j.gds.core.utils.NodeStores;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.termination.TerminationFlag;
import org.neo4j.gds.transaction.TransactionContext;

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;

final class ScanningNodesImporter extends ScanningRecordsImporter<NodeReference, Nodes> {
    private final Map<NodeLabel, PropertyMappings> propertyMappingsByLabel;
    private final NodeTranslatorBuilder nodeTranslatorBuilder;
    private final LabelInformation.Builder labelInformationBuilder;
    private final NativeNodePropertyImporter nodePropertyImporter;

    public static ScanningNodesImporter scanningNodesImporter(
        GraphProjectFromStoreConfig graphProjectConfig,
        Log log,
        TransactionContext transactionContext,
        TerminationFlag terminationFlag,
        GraphDimensions dimensions,
        long highestNodeId,
        ProgressTracker progressTracker,
        ExecutorService executorService,
        Concurrency concurrency
    ) {
        var expectedCapacity = highestNodeId + 1;

        var scannerFactory = scannerFactory(transactionContext, dimensions, log);

        var nodeTranslatorBuilder = IdMapBehaviorServiceProvider
            .idMapBehavior()
            .create(
                concurrency,
                Optional.of(highestNodeId),
                Optional.of(dimensions.nodeCount())
            );

        LabelInformation.Builder labelInformationBuilder;
        if (graphProjectConfig.nodeProjections().allProjections().size() == 1) {
            var singleLabel = graphProjectConfig.nodeProjections().projections().keySet().iterator().next();
            labelInformationBuilder = LabelInformationBuilders.singleLabel(singleLabel);
        } else {
            labelInformationBuilder = LabelInformationBuilders.multiLabelWithCapacityAndLabelInformation(
                expectedCapacity,
                availableNodeLabelsFromDimensions(dimensions),
                starNodeLabelMappings(dimensions)
            );
        }

        var loadablePropertyMappings = LoadablePropertyMappings.of(graphProjectConfig);

        var nodePropertyImporter = initializeNodePropertyImporter(
            loadablePropertyMappings,
            dimensions,
            concurrency
        );

        return new ScanningNodesImporter(
            scannerFactory,
            log,
            transactionContext,
            terminationFlag,
            dimensions,
            progressTracker,
            executorService,
            concurrency,
            loadablePropertyMappings,
            nodePropertyImporter,
            nodeTranslatorBuilder,
            labelInformationBuilder
        );
    }

    static Collection<NodeLabel> availableNodeLabelsFromDimensions(GraphDimensions dimensions) {
        var nodeLabels = new HashSet<NodeLabel>();
        if (dimensions.tokenNodeLabelMapping() == null) return nodeLabels;
        dimensions.tokenNodeLabelMapping().values().forEach((ObjectProcedure<List<NodeLabel>>) nodeLabels::addAll);
        return nodeLabels;
    }

    static Collection<NodeLabel> starNodeLabelMappings(GraphDimensions dimensions) {
        if (dimensions.tokenNodeLabelMapping() == null) return Collections.emptyList();
        if (!dimensions.tokenNodeLabelMapping().containsKey(GraphDimensions.ANY_LABEL)) return Collections.emptyList();
        return dimensions.tokenNodeLabelMapping().get(GraphDimensions.ANY_LABEL);
    }

    private ScanningNodesImporter(
        StoreScanner.Factory<NodeReference> scannerFactory,
        Log log,
        TransactionContext transactionContext,
        TerminationFlag terminationFlag,
        GraphDimensions dimensions,
        ProgressTracker progressTracker,
        ExecutorService executorService,
        Concurrency concurrency,
        LoadablePropertyMappings loadablePropertyMappings,
        NativeNodePropertyImporter nodePropertyImporter,
        NodeTranslatorBuilder nodeTranslatorBuilder,
        LabelInformation.Builder labelInformationBuilder
    ) {
        super(
            scannerFactory,
            log,
            transactionContext,
            terminationFlag,
            dimensions,
            progressTracker,
            executorService,
            concurrency
        );

        this.propertyMappingsByLabel = loadablePropertyMappings.storedProperties();
        this.nodePropertyImporter = nodePropertyImporter;
        this.nodeTranslatorBuilder = nodeTranslatorBuilder;
        this.labelInformationBuilder = labelInformationBuilder;
    }

    private static StoreScanner.Factory<NodeReference> scannerFactory(
        TransactionContext transaction,
        GraphDimensions dimensions,
        Log log
    ) {
        var tokenNodeLabelMapping = dimensions.tokenNodeLabelMapping();
        assert tokenNodeLabelMapping != null : "Only null in Cypher loader";

        long nodeCount = dimensions.nodeCount();
        int[] labelIds = tokenNodeLabelMapping.keys().toArray();
        return NodeScannerFactory.create(transaction, nodeCount, labelIds, log);
    }

    @Override
    public RecordScannerTaskRunner.RecordScannerTaskFactory recordScannerTaskFactory(
        long nodeCount,
        ImportSizing sizing,
        StoreScanner<NodeReference> storeScanner
    ) {
        var nodeImporter = new NodeImporter(
            nodeTranslatorBuilder,
            labelInformationBuilder,
            Optional.of(dimensions.tokenNodeLabelMapping()),
            nodePropertyImporter != null
        );

        return NodesScannerTask.factory(
            transactionContext,
            storeScanner,
            dimensions.highestNodeId().orElseThrow(),
            dimensions.nodeLabelTokens(),
            progressTracker,
            nodeImporter,
            nodePropertyImporter,
            terminationFlag
        );
    }

    @Override
    public Nodes build() {
        var nodeStore = NodeStores.build(
            nodeTranslatorBuilder,
            labelInformationBuilder,
            concurrency
        );

        Map<PropertyMapping, NodePropertyValues> nodeProperties = nodePropertyImporter == null
            ? new HashMap<>()
            : nodePropertyImporter.result(nodeStore.nodeTranslator());

        return Nodes.of(
            nodeStore,
            this.propertyMappingsByLabel,
            nodeProperties,
            PropertyState.PERSISTENT
        );
    }

    private static @Nullable NativeNodePropertyImporter initializeNodePropertyImporter(
        LoadablePropertyMappings propertyMappings,
        GraphDimensions dimensions,
        Concurrency concurrency
    ) {
        var propertyMappingsByLabel = propertyMappings.storedProperties();
        boolean loadProperties = propertyMappingsByLabel
            .values()
            .stream()
            .anyMatch(mappings -> mappings.count() > 0);

        if (loadProperties) {
            return NativeNodePropertyImporter
                .builder()
                .concurrency(concurrency)
                .dimensions(dimensions)
                .propertyMappings(propertyMappingsByLabel)
                .build();
        }

        return null;
    }
}
