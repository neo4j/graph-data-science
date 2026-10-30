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
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.api.ResultStore;
import org.neo4j.gds.api.nodeproperties.ValueType;
import org.neo4j.gds.applications.algorithms.metadata.RelationshipsWritten;
import org.neo4j.gds.core.JobId;
import org.neo4j.gds.logging.Log;

import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

public class WriteRelationshipService {
    private final Log log;
    private final RequestScopedDependencies requestScopedDependencies;
    private final WriteContext writeContext;

    public WriteRelationshipService(
        Log log,
        RequestScopedDependencies requestScopedDependencies,
        WriteContext writeContext
    ) {
        this.log = log;
        this.requestScopedDependencies = requestScopedDependencies;
        this.writeContext = writeContext;
    }

    public RelationshipsWritten writeFromGraph(
        String writeRelationshipType,
        String writeProperty,
        Graph writeGraph,
        NodeTranslator nodeTranslator,
        String taskName,
        Optional<ResultStore> resultStore,
        JobId jobId
    ) {
        return writeFromRelationships(
            writeRelationshipType,
            writeProperty,
            ExportRelationships.of(writeGraph),
            writeGraph::degree,
            nodeTranslator,
            taskName,
            resultStore,
            jobId
        );
    }

    public RelationshipsWritten writeFromRelationships(
        String writeRelationshipType,
        String writeProperty,
        ExportRelationships relationships,
        DegreeFunction degreeFunction,
        NodeTranslator nodeTranslator,
        String taskName,
        Optional<ResultStore> resultStore,
        JobId jobId
    ) {
        return Neo4jDatabaseRelationshipWriter.writeRelationships(
            writeRelationshipType,
            writeProperty,
            requestScopedDependencies,
            writeContext.relationshipExporterBuilder(),
            relationships,
            degreeFunction,
            nodeTranslator,
            log,
            taskName,
            resultStore,
            jobId
        );
    }

    public RelationshipsWritten writeFromRelationshipStream(
        String writeRelationshipType,
        List<String> properties,
        List<ValueType> valueTypes,
        Stream<ExportedRelationship> relationshipStream,
        NodeTranslator nodeTranslator,
        String taskName,
        Optional<ResultStore> resultStore,
        JobId jobId
    ) {

        return Neo4jDatabaseRelationshipWriter.writeRelationshipsFromStream(
            writeRelationshipType,
            properties,
            valueTypes,
            requestScopedDependencies,
            writeContext.relationshipStreamExporterBuilder(),
            relationshipStream,
            nodeTranslator,
            log,
            taskName,
            resultStore,
            jobId
        );
    }


}
