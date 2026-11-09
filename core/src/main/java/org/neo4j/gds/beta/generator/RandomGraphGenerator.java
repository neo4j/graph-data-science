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
package org.neo4j.gds.beta.generator;

import org.jetbrains.annotations.Nullable;
import org.neo4j.gds.Aggregation;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.DatabaseId;
import org.neo4j.gds.api.DefaultValue;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodeproperties.ValueType;
import org.neo4j.gds.api.nodes.LabelInformation;
import org.neo4j.gds.api.properties.nodes.NodePropertyValues;
import org.neo4j.gds.api.properties.nodes.NodePropertyValuesAdapter;
import org.neo4j.gds.api.schema.Direction;
import org.neo4j.gds.api.schema.MutableGraphSchema;
import org.neo4j.gds.api.schema.MutableRelationshipSchema;
import org.neo4j.gds.api.schema.NodeSchema;
import org.neo4j.gds.collections.cursor.HugeCursor;
import org.neo4j.gds.collections.ha.HugeArray;
import org.neo4j.gds.collections.ha.HugeDoubleArray;
import org.neo4j.gds.collections.ha.HugeLongArray;
import org.neo4j.gds.collections.ha.HugeObjectArray;
import org.neo4j.gds.config.RandomGraphGeneratorConfig.AllowSelfLoops;
import org.neo4j.gds.core.IdentityNodeTranslator;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.huge.HugeGraph;
import org.neo4j.gds.core.loading.CSRGraphStoreUtil;
import org.neo4j.gds.core.loading.construction.GraphFactory;
import org.neo4j.gds.core.loading.construction.NodesBuilder;
import org.neo4j.gds.core.loading.construction.RelationshipsBuilder;
import org.neo4j.gds.core.utils.shuffle.ShuffleUtil;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PrimitiveIterator;
import java.util.Random;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.function.Function;
import java.util.function.LongUnaryOperator;
import java.util.stream.Stream;

import static java.util.stream.Collectors.toMap;
import static org.neo4j.gds.utils.StringFormatting.formatWithLocale;

public final class RandomGraphGenerator {

    private final long nodeCount;
    private final long averageDegree;
    private final Random random;
    private final Random propertyValueRandom;

    private final RelationshipType relationshipType;
    private final RelationshipDistribution relationshipDistribution;
    private final Aggregation aggregation;
    private final Direction direction;
    private final AllowSelfLoops allowSelfLoops;
    private final boolean inverseIndex;

    private final Optional<NodeLabelProducer> maybeNodeLabelProducer;
    private final List<PropertyProducer<double[]>> relationshipPropertyProducers;
    private final Map<NodeLabel, Set<PropertyProducer<?>>> nodePropertyProducers;
    private final String idMapBuilderType;
    private final boolean forceDag;
    private final HugeLongArray randomDagMapping;

    RandomGraphGenerator(
        long nodeCount,
        long averageDegree,
        RelationshipType relationshipType,
        RelationshipDistribution relationshipDistribution,
        long seed,
        Optional<NodeLabelProducer> maybeNodeLabelProducer,
        Map<NodeLabel, Set<PropertyProducer<?>>> nodePropertyProducers,
        List<PropertyProducer<double[]>> relationshipPropertyProducers,
        Aggregation aggregation,
        Direction direction,
        AllowSelfLoops allowSelfLoops,
        String idMapBuilderType,
        boolean forceDag,
        boolean inverseIndex
    ) {
        this.relationshipType = relationshipType;
        this.relationshipDistribution = relationshipDistribution;
        this.maybeNodeLabelProducer = maybeNodeLabelProducer;
        this.nodePropertyProducers = nodePropertyProducers;
        this.relationshipPropertyProducers = relationshipPropertyProducers;
        this.nodeCount = nodeCount;
        this.averageDegree = averageDegree;
        this.aggregation = aggregation;
        this.direction = direction;
        this.allowSelfLoops = allowSelfLoops;
        this.idMapBuilderType = idMapBuilderType;
        this.forceDag = forceDag;
        this.random = new Random(seed);
        this.propertyValueRandom = new Random(seed);
        this.randomDagMapping = generateRandomMapping(seed);
        this.inverseIndex = inverseIndex;
    }

    public static RandomGraphGeneratorBuilder builder() {
        return new RandomGraphGeneratorBuilder();
    }

    public HugeGraph generate() {
        if (listRelationshipPropertyProducers().size() > 1) {
            throw new IllegalArgumentException(
                "Cannot generate a graph object if multiple relationship properties have been specified"
            );
        }
        var specs = generateSpecs();
        return GraphFactory.create(
            specs.graphSchema(),
            specs.nodeStore().nodeCount(),
            specs.nodeStore().labelInformation(),
            specs.nodePropertyValues(),
            specs.relationships()
        );
    }

    public GraphStore generateGraphstore(DatabaseId databaseId, Concurrency concurrency) {
        var specs = generateSpecs();
        return CSRGraphStoreUtil.createFromSchema(
            databaseId,
            specs.graphSchema(),
            new IdentityNodeTranslator(nodeCount),
            specs.nodeStore().labelInformation(),
            specs.nodePropertyValues()::get,
            (relationshipType) -> specs.relationships(),
            concurrency
        );

    }

    private RandomGraphSpecs generateSpecs() {
        var nodesBuilder = GraphFactory.initNodesBuilder()
            .maxOriginalId(nodeCount)
            .idMapBuilderType(idMapBuilderType)
            .hasLabelInformation(maybeNodeLabelProducer.isPresent())
            .build();

        if (maybeNodeLabelProducer.isPresent()) {
            generateNodes(nodesBuilder, maybeNodeLabelProducer.get());
        } else {
            generateNodes(nodesBuilder);
        }

        var nodeStore = nodesBuilder.build().nodeStore();
        var nodePropertiesAndSchema = generateNodeProperties(nodeStore.labelInformation());

        var relationshipsBuilder = GraphFactory.initRelationshipsBuilder()
            .nodes(nodeStore)
            .relationshipType(relationshipType)
            .orientation(direction.toOrientation())
            .propertyConfigs(
                relationshipPropertyProducers.stream()
                    .map(
                        propertyProducer -> new GraphFactory.PropertyConfig(
                            propertyProducer.getPropertyName(),
                            aggregation
                        )
                    )
                    .toList()
            )
            .indexInverse(inverseIndex)
            .globalAggregation(aggregation)
            .build();

        generateRelationships(relationshipsBuilder);

        var relationships = relationshipsBuilder.build();

        var relationshipSchema = MutableRelationshipSchema.empty();
        relationshipSchema.set(relationships.relationshipSchemaEntry());

        var graphSchema = MutableGraphSchema.of(
            nodePropertiesAndSchema.nodeSchema(),
            relationshipSchema
        );

        return new RandomGraphSpecs(
            graphSchema,
            nodeStore,
            nodePropertiesAndSchema.nodeProperties(),
            relationships
        );
    }

    public RelationshipDistribution getRelationshipDistribution() {
        return relationshipDistribution;
    }

    public List<PropertyProducer<double[]>> listRelationshipPropertyProducers() {
        return relationshipPropertyProducers;
    }

    private void generateNodes(NodesBuilder nodesBuilder, NodeLabelProducer nodeLabelProducer) {
        for (long i = 0; i < nodeCount; i++) {
            nodesBuilder.addNode(i, nodeLabelProducer.labels(i));
        }
    }

    private void generateNodes(NodesBuilder nodesBuilder) {
        for (long i = 0; i < nodeCount; i++) {
            nodesBuilder.addNode(i);
        }
    }

    private void fillRelationshipProperty(long nodeId, double[] property) {
        for (var index = 0; index < relationshipPropertyProducers.size(); ++index) {
            var propertyProducer = relationshipPropertyProducers.get(index);
            propertyProducer.setProperty(nodeId, property, index, propertyValueRandom);
        }
    }

    private void generateRelationships(RelationshipsBuilder relationshipsImporter) {
        LongUnaryOperator degreeProducer = relationshipDistribution.degreeProducer(nodeCount, averageDegree, random);
        LongUnaryOperator relationshipProducer = relationshipDistribution.relationshipProducer(
            nodeCount,
            averageDegree,
            random
        );

        long degree, targetId;

        double[] property = new double[Math.max(1, relationshipPropertyProducers.size())];

        for (long nodeId = 0; nodeId < nodeCount; nodeId++) {
            degree = degreeProducer.applyAsLong(nodeId);

            for (int j = 0; j < degree; j++) {
                targetId = relationshipProducer.applyAsLong(nodeId);
                if (!allowSelfLoops.value()) {
                    while (targetId == nodeId) {
                        targetId = relationshipProducer.applyAsLong(nodeId);
                    }
                }
                assert (targetId < nodeCount);

                fillRelationshipProperty(nodeId, property);
                if (forceDag) {
                    addDagRelationship(relationshipsImporter, nodeId, targetId, property);
                }
                // For POWER_LAW, we generate a normal distributed out-degree value
                // and connect to nodes where the target is power-law-distributed.
                // In order to have the out degree follow a power-law distribution,
                // we have to swap the relationship.
                else if (relationshipDistribution == RelationshipDistribution.POWER_LAW) {
                    addRelationship(relationshipsImporter, targetId, nodeId, property);
                } else {
                    addRelationship(relationshipsImporter, nodeId, targetId, property);
                }
            }
        }
    }

    public boolean hasSingleRelationshipProperty() {
        return listRelationshipPropertyProducers().size() == 1;
    }

    public String getSingleRelationshipProperty() {
        return listRelationshipPropertyProducers().getFirst().getPropertyName();
    }

    private void addRelationship(
        RelationshipsBuilder relationshipsImporter,
        long nodeId,
        long targetId,
        double[] property
    ) {
        if (property.length == 1) {
            relationshipsImporter.addFromInternal(nodeId, targetId, property[0]);
        } else {
            relationshipsImporter.addFromInternal(nodeId, targetId, property);
        }
    }

    private void addDagRelationship(
        RelationshipsBuilder relationshipsImporter,
        long nodeId,
        long targetId,
        double[] property
    ) {
        if (targetId > nodeId) {
            addRelationship(
                relationshipsImporter,
                randomDagMapping.get(nodeId),
                randomDagMapping.get(targetId),
                property
            );
        } else {
            addRelationship(
                relationshipsImporter,
                randomDagMapping.get(targetId),
                randomDagMapping.get(nodeId),
                property
            );
        }
    }

    record NodePropertiesAndSchema(
        NodeSchema nodeSchema,
        Map<String, NodePropertyValues> nodeProperties
    ) {
    }

    private NodePropertiesAndSchema generateNodeProperties(LabelInformation labelInformation) {
        if (this.nodePropertyProducers.isEmpty()) {
            var nodeSchemaBuilder = NodeSchema.builder();
            labelInformation.availableNodeLabels().forEach(nodeLabel -> nodeSchemaBuilder.addLabel(nodeLabel.name()));
            return new NodePropertiesAndSchema(nodeSchemaBuilder.build(), Map.of());
        }

        var propertyNameToLabels = new HashMap<String, List<NodeLabel>>();
        var propertyNameToProducers = new HashMap<String, PropertyProducer<?>>();

        this.nodePropertyProducers.forEach((nodeLabel, propertyProducers) -> {
            if (nodeLabel != NodeLabel.ALL_NODES && !labelInformation.availableNodeLabels().contains(nodeLabel)) {
                return;
            }

            propertyProducers.forEach(propertyProducer -> {
                // map property names to all labels for that property
                propertyNameToLabels
                    .computeIfAbsent(propertyProducer.getPropertyName(), ignore -> new ArrayList<>())
                    .add(nodeLabel);
                // group producers by property name
                propertyNameToProducers.merge(
                    propertyProducer.getPropertyName(),
                    propertyProducer,
                    (first, second) -> {
                        if (!first.equals(second)) {
                            throw new IllegalArgumentException(
                                formatWithLocale(
                                    "Duplicate node properties with name [%s]. The first property producer is [%s], the second one is [%s].",
                                    first.getPropertyName(),
                                    first,
                                    second
                                )
                            );
                        }
                        return first;
                    }
                );
            });
        }
        );

        Map<String, NodePropertyValues> generatedProperties = propertyNameToProducers.entrySet()
            .stream()
            .collect(
                toMap(
                    Map.Entry::getKey,
                    entry -> {
                        var nodeLabels = new HashSet<>(propertyNameToLabels.get(entry.getKey()));
                        var nodes = labelInformation.nodeIterator(nodeLabels);
                        return generateProperties(nodes, entry.getValue());
                    }
                )
            );

        record PropertyRow(
            String label,
            String propertyKey,
            ValueType valueType
        ) {
        }
        Function<String, Stream<NodeLabel>> getLabelsFunc = propertyKey -> propertyNameToLabels.get(propertyKey)
            .stream()
            .flatMap(
                nodeLabel -> nodeLabel == NodeLabel.ALL_NODES
                    ? labelInformation.availableNodeLabels().stream()
                    : Stream.of(nodeLabel)
            );

        var nodeSchema = generatedProperties.entrySet()
            .stream()
            .flatMap(
                entry -> getLabelsFunc.apply(entry.getKey())
                    .map(nodeLabel -> new PropertyRow(nodeLabel.name(), entry.getKey(), entry.getValue().valueType()))
            )
            .collect(
                NodeSchema::builder,
                (builder, row) -> builder.addProperty(row.label, row.propertyKey, row.valueType),
                NodeSchema.NodeSchemaBuilder::addBuilder
            )
            .build();
        return new NodePropertiesAndSchema(nodeSchema, generatedProperties);
    }

    @SuppressWarnings("unchecked")
    private NodePropertyValues generateProperties(
        PrimitiveIterator.OfLong nodes,
        PropertyProducer<?> propertyProducer
    ) {
        return switch (propertyProducer.propertyType()) {
            case LONG -> {
                var longValues = HugeLongArray.newArray(nodeCount);
                longValues.fill(DefaultValue.forLong().longValue());
                yield generateProperties(
                    nodes,
                    longValues,
                    (PropertyProducer<long[]>) propertyProducer,
                    NodePropertyValuesAdapter::adapt
                );
            }
            case DOUBLE -> {
                var doubleValues = HugeDoubleArray.newArray(nodeCount);
                doubleValues.fill(DefaultValue.forDouble().doubleValue());
                yield generateProperties(
                    nodes,
                    doubleValues,
                    (PropertyProducer<double[]>) propertyProducer,
                    NodePropertyValuesAdapter::adapt
                );
            }
            case DOUBLE_ARRAY -> generateProperties(
                nodes,
                HugeObjectArray.newArray(double[].class, nodeCount),
                (PropertyProducer<double[][]>) propertyProducer,
                NodePropertyValuesAdapter::adapt
            );
            case FLOAT_ARRAY -> generateProperties(
                nodes,
                HugeObjectArray.newArray(float[].class, nodeCount),
                (PropertyProducer<float[][]>) propertyProducer,
                NodePropertyValuesAdapter::adapt
            );
            case LONG_ARRAY -> generateProperties(
                nodes,
                HugeObjectArray.newArray(long[].class, nodeCount),
                (PropertyProducer<long[][]>) propertyProducer,
                NodePropertyValuesAdapter::adapt
            );

            case STRING, UNTYPED_ARRAY, FLOAT_VECTOR, DOUBLE_VECTOR, UNKNOWN -> throw new UnsupportedOperationException(
                "properties producer must not implemetend for " + propertyProducer.propertyType()
            );
        };
    }

    private <T, A extends HugeArray<T, ?, A>> NodePropertyValues generateProperties(
        PrimitiveIterator.OfLong nodes,
        A values,
        PropertyProducer<T> propertyProducer,
        Function<A, NodePropertyValues> toProperties
    ) {
        var cursor = values.initCursor(values.newCursor());
        while (nodes.hasNext()) {
            var nodeId = nodes.nextLong();
            var i = seek(nodeId, cursor);
            propertyProducer.setProperty(nodeId, cursor.array, i, random);
        }
        return toProperties.apply(values);
    }

    private <T> int seek(long targetNode, HugeCursor<T> cursor) {
        while (cursor.base < targetNode && cursor.base + cursor.limit < targetNode) {
            if (!cursor.next()) {
                throw new IllegalStateException("");
            }
        }
        return Math.toIntExact(targetNode - cursor.base);
    }

    private @Nullable HugeLongArray generateRandomMapping(long seed) {
        if (forceDag) {
            var randomDagMapping = HugeLongArray.newArray(nodeCount);
            randomDagMapping.setAll(i -> i);
            ShuffleUtil.shuffleArray(randomDagMapping, new SplittableRandom(seed));
            return randomDagMapping;
        } else {
            return null;
        }
    }

}
