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
package org.neo4j.gds.applications.algorithms.machinery;

import org.neo4j.gds.api.DegreeFunction;
import org.neo4j.gds.api.ExportRelationships;
import org.neo4j.gds.api.ExportedRelationship;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.api.ResultStore;
import org.neo4j.gds.api.nodeproperties.ValueType;
import org.neo4j.gds.applications.algorithms.metadata.RelationshipsWritten;
import org.neo4j.gds.core.JobId;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.utils.logging.LoggerForProgressTrackingAdapter;
import org.neo4j.gds.progress.tracking.TaskProgressTracker;
import org.neo4j.gds.core.write.RelationshipExporter;
import org.neo4j.gds.core.write.RelationshipExporterBuilder;
import org.neo4j.gds.core.write.RelationshipStreamExporter;
import org.neo4j.gds.core.write.RelationshipStreamExporterBuilder;
import org.neo4j.gds.logging.Log;

import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

final class Neo4jDatabaseRelationshipWriter {

    static RelationshipsWritten writeRelationships(
        String writeRelationshipType,
        String writeProperty,
        RequestScopedDependencies requestScopedDependencies,
        RelationshipExporterBuilder relationshipExporterBuilder,
        ExportRelationships relationships,
        DegreeFunction degreeFunction,
        NodeTranslator nodeTranslator,
        Log log,
        String taskName,
        Optional<ResultStore> resultStore,
        JobId jobId
    ) {
        var taskRegistry = requestScopedDependencies.taskRegistryFactory().newInstance(jobId);

        var progressTracker = TaskProgressTracker.create(
            log,
            new LoggerForProgressTrackingAdapter(log),
            RelationshipExporter.baseTask(
                taskName,
                RelationshipExporterBuilder.TYPED_DEFAULT_WRITE_CONCURRENCY,
                relationships.relationshipCount()
            ),
            RelationshipExporterBuilder.TYPED_DEFAULT_WRITE_CONCURRENCY,
            requestScopedDependencies.correlationId(),
            taskRegistry
        );

        var exporter = relationshipExporterBuilder
            .withNodeTranslator(nodeTranslator)
            .withRelationships(relationships, degreeFunction)
            .withTerminationFlag(requestScopedDependencies.terminationFlag())
            .withProgressTracker(progressTracker)
            .withResultStore(resultStore)
            .withJobId(jobId)
            .build();

        try {
            exporter.write(
                writeRelationshipType,
                writeProperty
            );
        } catch (Exception e) {
            progressTracker.endSubTaskWithFailure();
            throw e;
        } finally {
            progressTracker.release();
        }

        return new RelationshipsWritten(relationships.relationshipCount());
    }

    static RelationshipsWritten writeRelationshipsFromStream(
        String writeRelationshipType,
        List<String> properties,
        List<ValueType> valueTypes,
        RequestScopedDependencies requestScopedDependencies,
        RelationshipStreamExporterBuilder relationshipStreamExporterBuilder,
        Stream<ExportedRelationship> relationshipStream,
        NodeTranslator nodeTranslator,
        Log log,
        String taskName,
        Optional<ResultStore> maybeResultStore,
        JobId jobId
    ) {
        var taskRegistry = requestScopedDependencies.taskRegistryFactory().attach(jobId);

        var progressTracker = TaskProgressTracker.create(
            log,
            new LoggerForProgressTrackingAdapter(log),
            RelationshipStreamExporter.baseTask(taskName, new Concurrency(1)),
            new Concurrency(1),
            requestScopedDependencies.correlationId(),
            taskRegistry
        );

        // When we are writing to the result store, the result stream might not be consumed
        // inside the current transaction. This causes the stream to immediately return an empty stream
        // as the termination flag, which is bound to the current transaction is set to true. We therefore
        // need to collect the stream and trigger an eager computation.
        var maybeCollectedStream = maybeResultStore
            .map(__ -> relationshipStream.toList().stream())
            .orElse(relationshipStream);

        // configure the exporter
        var relationshipStreamExporter = relationshipStreamExporterBuilder
            .withResultStore(maybeResultStore)
            .withNodeTranslator(nodeTranslator)
            .withProgressTracker(progressTracker)
            .withRelationships(maybeCollectedStream)
            .withTerminationFlag(requestScopedDependencies.terminationFlag())
            .withJobId(jobId)
            .build();

        var relationshipsWritten = relationshipStreamExporter.write(
            writeRelationshipType,
            properties,
            valueTypes
        );

        return new RelationshipsWritten(relationshipsWritten);
    }


    private Neo4jDatabaseRelationshipWriter() {
    }
}
