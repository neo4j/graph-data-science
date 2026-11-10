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

import com.carrotsearch.hppc.ObjectIntHashMap;
import com.carrotsearch.hppc.ObjectIntMap;
import com.carrotsearch.hppc.cursors.IntObjectCursor;
import org.neo4j.gds.RelationshipProjection;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.core.GraphDimensions;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.loading.ImportSizing;
import org.neo4j.gds.core.loading.RelationshipImportResult;
import org.neo4j.gds.core.loading.SingleTypeRelationshipImporter;
import org.neo4j.gds.core.loading.SingleTypeRelationshipImporter.SingleTypeRelationshipImportContext;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.termination.TerminationFlag;
import org.neo4j.gds.transaction.TransactionContext;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.function.Consumer;
import java.util.stream.Collectors;

final class ScanningRelationshipsImporter extends
    ScanningRecordsImporter<RelationshipReference, RelationshipImportResult> {

    private final GraphProjectFromStoreConfig graphProjectConfig;
    private final NodeTranslator nodeTranslator;
    private final ObjectIntMap<RelationshipType> relationshipTypeTokenMapping;
    private List<SingleTypeRelationshipImportContext> importContexts;

    static ScanningRelationshipsImporter of(
        GraphProjectFromStoreConfig graphProjectConfig,
        Log log,
        TransactionContext transactionContext,
        TerminationFlag terminationFlag,
        GraphDimensions dimensions,
        ProgressTracker progressTracker,
        ExecutorService executorService,
        Concurrency concurrency,
        NodeTranslator nodeTranslator
    ) {
        return new ScanningRelationshipsImporter(
            graphProjectConfig,
            log,
            transactionContext,
            terminationFlag,
            dimensions,
            progressTracker,
            executorService,
            concurrency,
            nodeTranslator
        );
    }

    private ScanningRelationshipsImporter(
        GraphProjectFromStoreConfig graphProjectConfig,
        Log log,
        TransactionContext transactionContext,
        TerminationFlag terminationFlag,
        GraphDimensions dimensions,
        ProgressTracker progressTracker,
        ExecutorService executorService,
        Concurrency concurrency,
        NodeTranslator nodeTranslator
    ) {
        super(
            RelationshipScanCursorBasedScanner.factory(
                Math.max(
                    dimensions.relationshipCounts()
                        .values()
                        .stream()
                        .mapToLong(Long::longValue)
                        .sum(),
                    dimensions.relCountUpperBound()
                )
            ),
            log,
            transactionContext,
            terminationFlag,
            dimensions,
            progressTracker,
            executorService,
            concurrency
        );
        this.graphProjectConfig = graphProjectConfig;
        this.nodeTranslator = nodeTranslator;
        this.relationshipTypeTokenMapping = relationshipTypeTokenMapping(dimensions);
    }

    @Override
    public RecordScannerTaskRunner.RecordScannerTaskFactory recordScannerTaskFactory(
        long nodeCount,
        ImportSizing sizing,
        StoreScanner<RelationshipReference> storeScanner
    ) {
        this.importContexts = graphProjectConfig
            .relationshipProjections()
            .projections()
            .entrySet()
            .stream()
            .flatMap(
                entry -> {
                    var relationshipType = entry.getKey();
                    var projection = entry.getValue();

                    var importMetaData = SingleTypeRelationshipImporter.ImportMetaData.of(
                        projection,
                        relationshipTypeTokenMapping.get(relationshipType),
                        dimensions.relationshipPropertyTokens(),
                        !graphProjectConfig.validateRelationships()
                    );

                    var importer = SingleTypeRelationshipImporter.of(importMetaData, dimensions::nodeCount, sizing);

                    var contexts = new ArrayList<SingleTypeRelationshipImportContext>();

                    contexts.add(SingleTypeRelationshipImportContext.of(relationshipType, projection, importer));

                    if (projection.indexInverse()) {
                        contexts.add(createInverseImporterContext(sizing, relationshipType, projection));
                    }

                    return contexts.stream();
                }
            )
            .collect(Collectors.toList());

        return RelationshipsScannerTask.factory(
            transactionContext,
            progressTracker,
            nodeTranslator,
            storeScanner,
            this.importContexts
                .stream()
                .map(SingleTypeRelationshipImportContext::singleTypeRelationshipImporter)
                .collect(Collectors.toList()),
            terminationFlag
        );
    }

    static ObjectIntMap<RelationshipType> relationshipTypeTokenMapping(GraphDimensions dimensions) {
        var relationshipTypeTypeTokenMapping = new ObjectIntHashMap<RelationshipType>();
        if (dimensions.tokenRelationshipTypeMapping() == null) return relationshipTypeTypeTokenMapping;
        dimensions.tokenRelationshipTypeMapping().forEach((Consumer<? super IntObjectCursor<List<RelationshipType>>>) cursor -> {
            var typeToken = cursor.key;
            var relationshipTypes = cursor.value;
            relationshipTypes.forEach(relationshipType -> relationshipTypeTypeTokenMapping.put(relationshipType, typeToken));
        });
        return relationshipTypeTypeTokenMapping;
    }

    private SingleTypeRelationshipImportContext createInverseImporterContext(
        ImportSizing sizing,
        RelationshipType relationshipType,
        RelationshipProjection projection
    ) {
        var inverseProjection = projection.inverse();

        var inverseImportMetaData = SingleTypeRelationshipImporter.ImportMetaData.of(
            inverseProjection,
            relationshipTypeTokenMapping.get(relationshipType),
            dimensions.relationshipPropertyTokens(),
            !graphProjectConfig.validateRelationships()
        );

        var inverseImporter = SingleTypeRelationshipImporter.of(inverseImportMetaData, dimensions::nodeCount, sizing);

        return SingleTypeRelationshipImportContext
            .of(relationshipType, inverseProjection, inverseImporter, relationshipType);
    }

    @Override
    public RelationshipImportResult build() {
        return RelationshipImportResult.of(importContexts);
    }
}
