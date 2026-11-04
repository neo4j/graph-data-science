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
package org.neo4j.gds.beta.filter.expression;

import com.carrotsearch.hppc.ObjectIntMap;
import com.carrotsearch.hppc.ObjectIntScatterMap;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.DefaultValue;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodeproperties.ValueType;
import org.neo4j.gds.api.properties.nodes.NodePropertyValues;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public abstract class EvaluationContext {

    private final Map<String, Object> parameterMap;

    protected EvaluationContext(Map<String, Object> parameterMap) {
        this.parameterMap = parameterMap;
    }

    Object resolveParameter(String parameterName) {
        return this.parameterMap.get(parameterName);
    }

    <T> T resolveParameter(String parameterName, Class<T> type) {
        return type.cast(this.parameterMap.get(parameterName));
    }

    abstract double getProperty(String propertyKey, ValueType propertyType);

    abstract long[] longArrayProperty(Expression.UnaryExpression.Property property);

    abstract double[] doubleArrayProperty(Expression.UnaryExpression.Property property);

    abstract float[] floatArrayProperty(Expression.UnaryExpression.Property property);

    public abstract boolean hasNodeLabels(List<NodeLabel> labels);

    public abstract boolean hasRelationshipTypes(List<RelationshipType> types);

    public abstract boolean hasLabelsOrTypes(List<String> labelsOrTypes);

    public abstract int degree(Collection<RelationshipType> typeSelection);

    public static class NodeEvaluationContext extends EvaluationContext {

        private final GraphStore graphStore;
        private long nodeId;

        public NodeEvaluationContext(
            GraphStore graphStore,
            Map<String, Object> parameterMap
        ) {
            super(parameterMap);
            this.graphStore = graphStore;
        }

        @Override
        double getProperty(String propertyKey, ValueType propertyType) {

            if (!graphStore.hasNodeProperty(propertyKey)) {
                return DefaultValue.DOUBLE_DEFAULT_FALLBACK;
            } else {
                NodePropertyValues nodePropertyValues = graphStore.nodeProperty(propertyKey).values();
                return propertyType == ValueType.LONG
                    ? Double.longBitsToDouble(nodePropertyValues.longValue(nodeId))
                    : nodePropertyValues.doubleValue(nodeId);
            }
        }

        @Override
        double[] doubleArrayProperty(Expression.UnaryExpression.Property property) {
            if (!graphStore.hasNodeProperty(property.propertyKey())) {
                return DefaultValue.DOUBLE_ARRAY_DEFAULT_FALLBACK;
            } else {
                var nodePropertyValues = graphStore.nodeProperty(property.propertyKey()).values();
                return nodePropertyValues.doubleArrayValue(nodeId);
            }
        }

        @Override
        long[] longArrayProperty(Expression.UnaryExpression.Property property) {
            if (!graphStore.hasNodeProperty(property.propertyKey())) {
                return DefaultValue.LONG_ARRAY_DEFAULT_FALLBACK;
            } else {
                var nodePropertyValues = graphStore.nodeProperty(property.propertyKey()).values();
                return nodePropertyValues.longArrayValue(nodeId);
            }
        }

        @Override
        float[] floatArrayProperty(Expression.UnaryExpression.Property property) {
            if (!graphStore.hasNodeProperty(property.propertyKey())) {
                return DefaultValue.FLOAT_ARRAY_DEFAULT_FALLBACK;
            } else {
                var nodePropertyValues = graphStore.nodeProperty(property.propertyKey()).values();
                return nodePropertyValues.floatArrayValue(nodeId);
            }
        }

        @Override
        public boolean hasNodeLabels(List<NodeLabel> labels) {
            boolean hasAllLabels = true;
            for (NodeLabel label : labels) {
                hasAllLabels &= graphStore.nodes().labelInformation().hasLabel(nodeId, label);
            }
            return hasAllLabels;
        }

        @Override
        public boolean hasRelationshipTypes(List<RelationshipType> types) {
            return false;
        }

        @Override
        public boolean hasLabelsOrTypes(List<String> labels) {
            boolean hasAllLabels = true;
            for (String label : labels) {
                hasAllLabels &= graphStore.nodes().labelInformation().hasLabel(nodeId, NodeLabel.of(label));
            }
            return hasAllLabels;
        }

        @Override
        public int degree(Collection<RelationshipType> typeSelection) {
            return typeSelection.isEmpty()
                ? graphStore.getUnion().degree(nodeId)
                : graphStore.getGraph(typeSelection, Optional.empty()).degree(nodeId);
        }

        public void init(long nodeId) {
            this.nodeId = nodeId;
        }
    }

    public static class RelationshipEvaluationContext extends EvaluationContext {

        private RelationshipType relType;

        private double[] properties;

        private final ObjectIntMap<String> propertyIndices;

        public RelationshipEvaluationContext(
            Map<String, Integer> propertyIndices,
            Map<String, Object> parameterMap
        ) {
            super(parameterMap);
            this.propertyIndices = new ObjectIntScatterMap<>();
            propertyIndices.forEach(this.propertyIndices::put);
        }

        @Override
        double getProperty(String propertyKey, ValueType propertyType) {
            return properties[propertyIndices.get(propertyKey)];
        }

        @Override
        double[] doubleArrayProperty(Expression.UnaryExpression.Property property) {
            throw new UnsupportedOperationException("Relationships do not support list properties");
        }

        @Override
        long[] longArrayProperty(Expression.UnaryExpression.Property property) {
            throw new UnsupportedOperationException("Relationships do not support list properties");
        }

        @Override
        float[] floatArrayProperty(Expression.UnaryExpression.Property property) {
            throw new UnsupportedOperationException("Relationships do not support list properties");
        }

        @Override
        public boolean hasNodeLabels(List<NodeLabel> labels) {
            return false;
        }

        @Override
        public boolean hasRelationshipTypes(List<RelationshipType> types) {
            boolean hasAnyType = false;
            for (RelationshipType relType : types) {
                hasAnyType |= this.relType.equals(relType);
            }
            return hasAnyType;
        }

        @Override
        public boolean hasLabelsOrTypes(List<String> relTypes) {
            boolean hasAnyType = false;
            for (String relType : relTypes) {
                hasAnyType |= this.relType.name.equals(relType);
            }
            return hasAnyType;
        }

        @Override
        public int degree(Collection<RelationshipType> typeSelection) {
            throw new UnsupportedOperationException("Degree is not supported for relationship evaluation context");
        }

        public void init(RelationshipType relType) {
            this.relType = relType;
            this.properties = null;
        }

        public void init(RelationshipType relType, double[] properties) {
            this.relType = relType;
            this.properties = properties;
        }

    }
}
