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
package org.neo4j.gds.core.write.resultstore;

import org.neo4j.gds.api.ExportRelationships;
import org.neo4j.gds.api.ResultStore;
import org.neo4j.gds.api.ResultStoreEntry;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.core.JobId;
import org.neo4j.gds.core.write.RelationshipExporter;

public class ResultStoreRelationshipExporter implements RelationshipExporter {

    private final JobId jobId;
    private final ResultStore resultStore;
    private final ExportRelationships relationships;
    private final NodeTranslator nodeTranslator;

    ResultStoreRelationshipExporter(
        JobId jobId,
        ResultStore resultStore,
        ExportRelationships relationships,
        NodeTranslator nodeTranslator
    ) {
        this.jobId = jobId;
        this.resultStore = resultStore;
        this.relationships = relationships;
        this.nodeTranslator = nodeTranslator;
    }

    @Override
    public void write(String relationshipType) {
        resultStore.add(jobId, new ResultStoreEntry.RelationshipTopology(relationshipType, relationships, nodeTranslator));
    }

    @Override
    public void write(
        String relationshipType,
        String propertyKey
    ) {
        resultStore.add(jobId, new ResultStoreEntry.RelationshipsFromGraph(relationshipType, propertyKey, relationships, nodeTranslator));
    }
}
