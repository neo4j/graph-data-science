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
package org.neo4j.gds.core.io;

import org.neo4j.batchimport.api.InputIterator;
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.batchimport.api.input.Input;
import org.neo4j.batchimport.api.input.InputChunk;
import org.neo4j.batchimport.api.input.InputEntityVisitor;
import org.neo4j.batchimport.api.input.ReadableGroups;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.RelationshipType;
import org.neo4j.gds.api.CompositeRelationshipIterator;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.api.properties.nodes.NodePropertyValues;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.io.GraphStoreExporter.IdMapFunction;
import org.neo4j.gds.core.loading.Capabilities;
import org.neo4j.internal.batchimport.cache.idmapping.string.LongEncoder;
import org.neo4j.internal.batchimport.input.Groups;
import org.neo4j.internal.id.IdValidator;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public final class GraphStoreInput {

    private final MetaDataStore metaDataStore;
    private final NodeExportStore nodeExportStore;
    private final RelationshipStore relationshipStore;

    private final int batchSize;
    private final Concurrency concurrency;
    private final IdMapFunction idMapFunction;
    private final IdMode idMode;
    private final Capabilities capabilities;

    enum IdMode implements Supplier<EntityLongIdVisitor> {
        MAPPING(IdType.INTEGER, new Groups()) {
            @Override
            public EntityLongIdVisitor get() {
                return EntityLongIdVisitor.mapping(this.readableGroups);
            }
        },
        ACTUAL(IdType.ACTUAL, ReadableGroups.EMPTY) {
            @Override
            public EntityLongIdVisitor get() {
                return EntityLongIdVisitor.ACTUAL;
            }
        };

        private final IdType idType;
        final ReadableGroups readableGroups;

        IdMode(IdType idType, ReadableGroups readableGroups) {
            this.idType = idType;
            this.readableGroups = readableGroups;
        }
    }

    public static GraphStoreInput of(
        MetaDataStore metaDataStore,
        NodeExportStore nodeExportStore,
        RelationshipStore relationshipStore,
        Capabilities capabilities,
        int batchSize,
        Concurrency concurrency,
        GraphStoreExporter.IdMappingType idMappingType
    ) {
        // Neo reserves node id 2^32 - 1 for handling special internal cases.
        // If our id space is below that value, we can use actual mapping, i.e.,
        // we directly forward the internal GDS ids to the batch importer.
        // If the GDS ids contain the reserved id, we need to fall back to Neo's
        // id mapping functionality. This however, is limited to external ids up
        // until 2^58, which is why we need to ensure that we don't exceed that.

        // This check is correct for now but will not work if Neo adds
        // more reserved ids. Their API in `IdValidator` seems to be
        // prepared for more reserved ids. The only other option would
        // be to scan through all original ids in the id map and
        // perform individual checks with `IdValidator#isReservedId`.
        if (idMappingType
            .highestId(nodeExportStore.nodeStore.nodeTranslator()) >= IdValidator.INTEGER_MINUS_ONE && idMappingType
                .contains(nodeExportStore.nodeStore.nodeTranslator(), IdValidator.INTEGER_MINUS_ONE)) {
            try {
                // We try to encode the highest mapped neo id in order to check if we
                // exceed the limit. This is the encoder used when using IdType.INTEGER
                new LongEncoder().encode(idMappingType.highestId(nodeExportStore.nodeStore.nodeTranslator()));
            } catch (IllegalArgumentException e) {
                throw new RuntimeException("The range of original ids specified in the graph exceeds the limit", e);
            }
            return new GraphStoreInput(
                metaDataStore,
                nodeExportStore,
                relationshipStore,
                capabilities,
                batchSize,
                concurrency,
                idMappingType,
                IdMode.MAPPING
            );
        } else {
            return new GraphStoreInput(
                metaDataStore,
                nodeExportStore,
                relationshipStore,
                capabilities,
                batchSize,
                concurrency,
                idMappingType,
                IdMode.ACTUAL
            );
        }
    }

    private GraphStoreInput(
        MetaDataStore metaDataStore,
        NodeExportStore nodeExportStore,
        RelationshipStore relationshipStore,
        Capabilities capabilities,
        int batchSize,
        Concurrency concurrency,
        IdMapFunction idMapFunction,
        IdMode idMode
    ) {
        this.metaDataStore = metaDataStore;
        this.nodeExportStore = nodeExportStore;
        this.relationshipStore = relationshipStore;
        this.batchSize = batchSize;
        this.concurrency = concurrency;
        this.idMapFunction = idMapFunction;
        this.idMode = idMode;
        this.capabilities = capabilities;
    }

    public Input toInput() {
        long numberOfNodeProperties = nodeExportStore.propertyCount();
        long numberOfRelationshipProperties = relationshipStore.propertyCount();

        var estimate = Estimates.knownEstimates(
            nodeExportStore.nodeCount,
            relationshipStore.relationshipCount,
            numberOfNodeProperties,
            numberOfRelationshipProperties,
            numberOfNodeProperties * Double.BYTES,
            numberOfRelationshipProperties * Double.BYTES,
            nodeExportStore.labelCount()
        );
        return Input.input(
            () -> new NodeImporter(nodeExportStore, batchSize, idMode.get(), idMapFunction),
            () -> new RelationshipImporter(relationshipStore, batchSize, idMode.get(), idMapFunction),
            this.idMode.idType,
            estimate,
            this.idMode.readableGroups,
            false
        );
    }

    public MetaDataStore metaDataStore() {
        return metaDataStore;
    }

    public Capabilities capabilities() {
        return capabilities;
    }

    public IdentifierMapper<NodeLabel> labelMapping() {
        return nodeExportStore.labelMapping();
    }

    public IdentifierMapper<RelationshipType> typeMapping() {
        return relationshipStore.typeMapping();
    }

    abstract static class GraphImporter implements InputIterator {

        private final long nodeCount;
        private final int batchSize;
        final EntityLongIdVisitor inputEntityIdVisitor;
        final IdMapFunction idMapFunction;

        private long id;

        GraphImporter(
            long nodeCount,
            int batchSize,
            EntityLongIdVisitor inputEntityIdVisitor,
            IdMapFunction idMapFunction
        ) {
            this.nodeCount = nodeCount;
            this.batchSize = batchSize;
            this.inputEntityIdVisitor = inputEntityIdVisitor;
            this.idMapFunction = idMapFunction;
        }

        @Override
        public synchronized boolean next(InputChunk chunk) {
            if (id >= nodeCount) {
                return false;
            }
            long startId = id;
            id = Math.min(nodeCount, startId + batchSize);

            assert chunk instanceof EntityChunk;
            ((EntityChunk) chunk).initialize(startId, id);
            return true;
        }

        @Override
        public void close() {
        }
    }

    static class NodeImporter extends GraphImporter {

        private final NodeExportStore nodeExportStore;

        NodeImporter(
            NodeExportStore nodeExportStore,
            int batchSize,
            EntityLongIdVisitor inputEntityIdVisitor,
            IdMapFunction idMapFunction
        ) {
            super(nodeExportStore.nodeCount, batchSize, inputEntityIdVisitor, idMapFunction);
            this.nodeExportStore = nodeExportStore;
        }

        @Override
        public InputChunk newChunk() {
            return new NodeChunk(nodeExportStore, inputEntityIdVisitor, idMapFunction);
        }
    }

    static class RelationshipImporter extends GraphImporter {

        private final RelationshipStore relationshipStore;

        RelationshipImporter(
            RelationshipStore relationshipStore,
            int batchSize,
            EntityLongIdVisitor inputEntityIdVisitor,
            IdMapFunction idMapFunction
        ) {
            super(relationshipStore.nodeCount, batchSize, inputEntityIdVisitor, idMapFunction);
            this.relationshipStore = relationshipStore;
        }

        @Override
        public InputChunk newChunk() {
            return new RelationshipChunk(relationshipStore.concurrentCopy(), inputEntityIdVisitor, idMapFunction);
        }
    }

    public interface LastProgress {
        long lastProgress();
    }

    public abstract static class EntityChunk implements InputChunk, LastProgress {

        final EntityLongIdVisitor inputEntityIdVisitor;

        long id;
        long endId;

        EntityChunk(EntityLongIdVisitor inputEntityIdVisitor) {
            this.inputEntityIdVisitor = inputEntityIdVisitor;
        }

        void initialize(long startId, long endId) {
            this.id = startId;
            this.endId = endId;
        }

        @Override
        public void close() {
        }
    }

    static class NodeChunk extends EntityChunk {

        private final NodeExportStore nodeExportStore;

        private final boolean hasLabels;
        private final boolean hasProperties;
        private final IdMapFunction idMapFunction;
        private final Map<String, Map<String, NodePropertyValues>> labelToNodeProperties;

        NodeChunk(
            NodeExportStore nodeExportStore,
            EntityLongIdVisitor inputEntityIdVisitor,
            IdMapFunction idMapFunction
        ) {
            super(inputEntityIdVisitor);
            this.nodeExportStore = nodeExportStore;
            this.hasLabels = nodeExportStore.hasLabels();
            this.hasProperties = nodeExportStore.hasProperties();
            this.idMapFunction = idMapFunction;
            this.labelToNodeProperties = nodeExportStore.labelToNodeProperties();
        }

        @Override
        public boolean next(InputEntityVisitor visitor) throws IOException {
            if (id < endId) {
                inputEntityIdVisitor
                    .visitNodeId(visitor, idMapFunction.getId(nodeExportStore.nodeStore.nodeTranslator(), id));

                if (hasLabels) {
                    String[] labels = nodeExportStore.labels(id);
                    visitor.labels(labels);

                    if (hasProperties) {
                        exportProperties(
                            visitor,
                            Arrays.stream(labels).map(label -> this.labelToNodeProperties.getOrDefault(label, Map.of()))
                        );
                    }
                } else if (hasProperties) { // no label information, but node properties
                    exportProperties(visitor, this.labelToNodeProperties.values().stream());
                }

                nodeExportStore.additionalProperties.forEach((propertyKey, propertyFn) -> {
                    var value = propertyFn.apply(id);
                    if (value != null) {
                        visitor.property(propertyKey, value, false);
                    }
                });

                visitor.endOfEntity();
                id++;
                return true;
            }
            return false;
        }

        private void exportProperties(
            InputEntityVisitor visitor,
            Stream<Map<String, NodePropertyValues>> propertyStores
        ) {
            var propertyProducers = new HashMap<String, NodePropertyValues>();
            propertyStores.forEach(map -> map.forEach((propertyKey, properties) -> {
                var previousProducer = propertyProducers.get(propertyKey);
                if (previousProducer != null) {
                    if (previousProducer != properties) {
                        throw new IllegalStateException(
                            "Different producers for the same property, property keys must be unique per node, not per label."
                        );
                    }

                    return;
                }

                var property = nodeExportStore.nodePropertyValueReader.read(properties, id);
                if (property != null) {
                    propertyProducers.put(propertyKey, properties);
                    visitor.property(propertyKey, property, false);
                }
            }));
        }

        @Override
        public long lastProgress() {
            return 1;
        }
    }

    static class RelationshipChunk extends EntityChunk {

        private final RelationshipStore relationshipStore;
        private final Map<RelationshipType, RelationshipConsumer> relationshipConsumers;
        private long lastProcessed;

        RelationshipChunk(
            RelationshipStore relationshipStore,
            EntityLongIdVisitor inputEntityIdVisitor,
            IdMapFunction idMapFunction
        ) {
            super(inputEntityIdVisitor);
            this.relationshipStore = relationshipStore;

            this.relationshipConsumers = relationshipStore.relationshipIterators
                .entrySet()
                .stream()
                .collect(
                    Collectors.toMap(
                        Map.Entry::getKey,
                        e -> new RelationshipConsumer(
                            relationshipStore.nodeStore().nodeTranslator(),
                            e.getKey().name,
                            e.getValue().propertyKeys(),
                            inputEntityIdVisitor,
                            idMapFunction
                        )
                    )
                );
        }

        @Override
        public boolean next(InputEntityVisitor visitor) {
            lastProcessed = 0;

            if (id < endId) {
                for (var entry : relationshipStore.relationshipIterators.entrySet()) {
                    var relationshipType = entry.getKey();
                    var relationshipIterator = entry.getValue();
                    var relationshipConsumer = relationshipConsumers.get(relationshipType);
                    relationshipConsumer.setVisitor(visitor);

                    lastProcessed += relationshipIterator.degree(id);

                    relationshipIterator.forEachRelationship(id, relationshipConsumer);
                }
                id++;
                return true;
            }
            return false;
        }

        @Override
        public long lastProgress() {
            return lastProcessed;
        }

        private static final class RelationshipConsumer implements CompositeRelationshipIterator.RelationshipConsumer {
            private final NodeTranslator nodeTranslator;
            private final String relationshipType;
            private final String[] propertyKeys;
            private final EntityLongIdVisitor inputEntityIdVisitor;
            private final IdMapFunction idMapFunction;
            private InputEntityVisitor visitor;

            private RelationshipConsumer(
                NodeTranslator nodeTranslator,
                String relationshipType,
                String[] propertyKeys,
                EntityLongIdVisitor inputEntityIdVisitor,
                IdMapFunction idMapFunction
            ) {
                this.nodeTranslator = nodeTranslator;
                this.relationshipType = relationshipType;
                this.propertyKeys = propertyKeys;
                this.inputEntityIdVisitor = inputEntityIdVisitor;
                this.idMapFunction = idMapFunction;
            }

            private void setVisitor(InputEntityVisitor visitor) {
                this.visitor = visitor;
            }

            @Override
            public boolean consume(long source, long target, double[] properties) {
                inputEntityIdVisitor.visitSourceId(visitor, idMapFunction.getId(nodeTranslator, source));
                inputEntityIdVisitor.visitTargetId(visitor, idMapFunction.getId(nodeTranslator, target));
                visitor.type(relationshipType);

                for (int propertyIdx = 0; propertyIdx < propertyKeys.length; propertyIdx++) {
                    visitor.property(
                        propertyKeys[propertyIdx],
                        properties[propertyIdx],
                        false
                    );
                }

                try {
                    visitor.endOfEntity();
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }

                return true;
            }
        }
    }
}
