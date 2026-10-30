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
package org.neo4j.gds.similarity;

import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.DegreeFunction;
import org.neo4j.gds.api.ExportRelationships;
import org.neo4j.gds.api.nodeproperties.ValueType;
import org.neo4j.gds.api.nodes.RootNodeMapping;
import org.neo4j.gds.api.properties.relationships.RelationshipProperty;
import org.neo4j.gds.api.properties.relationships.RelationshipPropertyStore;
import org.neo4j.gds.api.schema.MutableRelationshipSchemaEntry;
import org.neo4j.gds.api.schema.RelationshipPropertySchema;
import org.neo4j.gds.core.huge.SingleTypeRelationshipIterator;
import org.neo4j.gds.core.loading.SingleTypeRelationships;

import java.util.Map;

public class HugeSimilarityGraph extends SimilarityGraph {

    private final SingleTypeRelationships relationships;
    private final RootNodeMapping rootNodeMapping;
    private final Map<String, Object> similarityDistribution;

    /**
     * @param relationships   the similarity relationships with a single property
     * @param rootNodeMapping maps the node ids of the relationships to the root id space
     */
    public HugeSimilarityGraph(
        SingleTypeRelationships relationships,
        RootNodeMapping rootNodeMapping,
        Map<String, Object> similarityDistribution
    ) {
        this.relationships = relationships;
        this.rootNodeMapping = rootNodeMapping;
        this.similarityDistribution = similarityDistribution;
    }

    @Override
    SingleTypeRelationships relationships(String relationshipType, String similarityPropertyName) {
        var properties = relationships.properties()
            .orElseThrow(IllegalStateException::new)
            .values()
            .iterator()
            .next()
            .values();
        var propertySchema = RelationshipPropertySchema.of(similarityPropertyName, ValueType.DOUBLE);
        var relationshipProperty = new RelationshipProperty(properties, propertySchema);
        var schemaEntry = new MutableRelationshipSchemaEntry(
            RelationshipType.of(relationshipType),
            relationships.relationshipSchemaEntry().direction()
        ).addProperty(similarityPropertyName, propertySchema);
        var relationshipPropertyStore = new RelationshipPropertyStore(similarityPropertyName, relationshipProperty);
        return new SingleTypeRelationships(relationships.topology(), schemaEntry, relationshipPropertyStore);
    }

    @Override
    public ExportRelationships exportRelationships() {
        return SingleTypeRelationshipIterator.exportRelationships(relationships, rootNodeMapping);
    }

    @Override
    public DegreeFunction degreeFunction() {
        return relationships.adjacencyList()::degree;
    }

    @Override
    public Map<String, Object> similarityDistribution() {
        return similarityDistribution;
    }
}
