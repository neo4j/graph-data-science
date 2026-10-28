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
package org.neo4j.gds.api;

import org.neo4j.gds.api.nodeproperties.ValueType;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.api.properties.nodes.NodePropertyValues;

import java.util.List;
import java.util.function.LongFunction;
import java.util.stream.Stream;

public sealed interface ResultStoreEntry {

    <T> T accept(Visitor<T> visitor);

    interface Visitor<T> {
        T nodeLabel(String nodeLabel, long nodeCount, NodeTranslator nodeTranslator);

        T nodeProperties(
            List<String> nodeLabels,
            List<String> propertyKeys,
            List<NodePropertyValues> propertyValues,
            NodeTranslator nodeTranslator
        );

        T relationshipTopology(
            String relationshipType,
            ExportRelationships relationships,
            NodeTranslator nodeTranslator
        );

        T relationships(
            String relationshipType,
            String propertyKey,
            ExportRelationships relationships,
            NodeTranslator nodeTranslator
        );

        T relationshipStream(
            String relationshipType,
            List<String> propertyKeys,
            List<ValueType> propertyTypes,
            Stream<ExportedRelationship> relationshipStream,
            NodeTranslator nodeTranslator
        );

        T relationshipIterators(
            String relationshipType,
            List<String> propertyKeys,
            CompositeRelationshipIterator relationshipIterator,
            NodeTranslator nodeTranslator,
            long nodeCount
        );

        T tableEntry(
            long rows,
            List<String> columns,
            List<ValueType> valueTypes,
            List<LongFunction<Object>> valueProducers
        );
    }

    record NodeLabel(String nodeLabel, long nodeCount, NodeTranslator nodeTranslator) implements ResultStoreEntry {
        @Override
        public <T> T accept(Visitor<T> visitor) {
            return visitor.nodeLabel(nodeLabel, nodeCount, nodeTranslator);
        }
    }

    record NodeProperties(
        List<String> nodeLabels,
        List<String> propertyKeys,
        List<NodePropertyValues> propertyValues,
        NodeTranslator nodeTranslator
    ) implements ResultStoreEntry {
        @Override
        public <T> T accept(Visitor<T> visitor) {
            return visitor.nodeProperties(nodeLabels, propertyKeys, propertyValues, nodeTranslator);
        }
    }

    record RelationshipTopology(
        String relationshipType,
        ExportRelationships relationships,
        NodeTranslator nodeTranslator
    ) implements ResultStoreEntry {
        @Override
        public <T> T accept(Visitor<T> visitor) {
            return visitor.relationshipTopology(relationshipType, relationships, nodeTranslator);
        }
    }

    record RelationshipsFromGraph(
        String relationshipType,
        String propertyKey,
        ExportRelationships relationships,
        NodeTranslator nodeTranslator
    ) implements ResultStoreEntry {
        @Override
        public <T> T accept(Visitor<T> visitor) {
            return visitor.relationships(relationshipType, propertyKey, relationships, nodeTranslator);
        }
    }

    record RelationshipStream(
        String relationshipType,
        List<String> propertyKeys,
        List<ValueType> propertyTypes,
        Stream<ExportedRelationship> relationshipStream,
        NodeTranslator nodeTranslator
    ) implements ResultStoreEntry {
        @Override
        public <T> T accept(Visitor<T> visitor) {
            return visitor.relationshipStream(
                relationshipType,
                propertyKeys,
                propertyTypes,
                relationshipStream,
                nodeTranslator
            );
        }
    }

    record RelationshipIterators(
        String relationshipType,
        List<String> propertyKeys,
        CompositeRelationshipIterator relationshipIterator,
        NodeTranslator nodeTranslator,
        long nodeCount
    ) implements ResultStoreEntry {
        @Override
        public <T> T accept(Visitor<T> visitor) {
            return visitor.relationshipIterators(
                relationshipType,
                propertyKeys,
                relationshipIterator,
                nodeTranslator,
                nodeCount
            );
        }
    }

    record TableEntry(
        long rows,
        List<String> columns,
        List<ValueType> valueTypes,
        List<LongFunction<Object>> valueProducers
    ) implements ResultStoreEntry {
        @Override
        public <T> T accept(Visitor<T> visitor) {
            return visitor.tableEntry(
                rows,
                columns,
                valueTypes,
                valueProducers
            );
        }
    }
}
