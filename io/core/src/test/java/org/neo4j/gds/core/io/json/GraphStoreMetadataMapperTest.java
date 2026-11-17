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
package org.neo4j.gds.core.io.json;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.neo4j.gds.Aggregation;
import org.neo4j.gds.api.DatabaseId;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.core.io.file.GraphInfo;
import org.neo4j.gds.core.io.file.GraphInfoBuilder;
import org.neo4j.gds.core.loading.Capabilities;
import org.neo4j.gds.extension.GdlExtension;
import org.neo4j.gds.extension.GdlGraph;
import org.neo4j.gds.extension.Inject;
import org.neo4j.gds.gdl.GdlFactory;
import org.neo4j.gds.gdl.GraphProjectFromGdlConfigImpl;

import java.util.function.Function;
import java.util.stream.Collectors;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;

@GdlExtension
class GraphStoreMetadataMapperTest {

    @GdlGraph
    public static final String GDL = """
            (a:Label1 {prop1: 42, prop2: 4.2}),
            (b:Label2 {prop3: [1L, 3L, 3L, 7L], prop4: [1.0f, 3.0f, 3.0f, 7.0f]}),
            (c:Label3),
            (d:Label3),
            (a)-[:REL_TYPE1 {relProp1: 13.37}]->(b),
            (b)-[:REL_TYPE1 {relProp1: 1.337}]->(c),
            (a)-[:REL_TYPE2]->(c)
            (a)-[:REL_TYPE2]->(d)
        """;

    @Inject
    private GraphStore graphStore;

    @Test
    void toGraphInfo() {
        var config = createAllConfig(graphStore);
        var graphStoreMetadata = GraphStoreMetadataFactory.fromGraphStore(graphStore, config);

        var result = GraphStoreMetadataMapper.toGraphInfo(graphStoreMetadata);

        var expected = getGraphInfo(graphStore);
        assertThat(result).isEqualTo(expected);
    }

    @Test
    void toGraphInfoWithRemote() {
        var graphStore = GdlFactory.builder()
            .graphName("my_graph")
            .databaseId(DatabaseId.of("another_custom_name"))
            .databaseLocation(org.neo4j.gds.api.DatabaseInfo.DatabaseLocation.REMOTE)
            .remoteDatabaseId(DatabaseId.of("my_remote_db"))
            .graphCapabilities(new Capabilities(Capabilities.WriteMode.REMOTE))
            .gdlGraph("()-->()")
            .build()
            .build();
        var config = createAllConfig(graphStore);
        var graphStoreMetadata = GraphStoreMetadataFactory.fromGraphStore(graphStore, config);

        var result = GraphStoreMetadataMapper.toGraphInfo(graphStoreMetadata);

        var expected = getGraphInfo(graphStore);
        assertThat(result).isEqualTo(expected);
    }

    @Test
    void toCapabilities() {
        var config = createAllConfig(graphStore);
        var graphStoreMetadata = GraphStoreMetadataFactory.fromGraphStore(graphStore, config);

        var result = GraphStoreMetadataMapper.toCapabilities(graphStoreMetadata);

        var expected = graphStore.capabilities();
        assertThat(result).isEqualTo(expected);
    }

    @Test
    void toCapabilitiesWithRemote() {
        var graphStore = GdlFactory.builder()
            .graphName("my_graph")
            .databaseId(DatabaseId.of("another_custom_name"))
            .databaseLocation(org.neo4j.gds.api.DatabaseInfo.DatabaseLocation.REMOTE)
            .remoteDatabaseId(DatabaseId.of("my_remote_db"))
            .graphCapabilities(new Capabilities(Capabilities.WriteMode.REMOTE))
            .gdlGraph("()-->()")
            .build()
            .build();
        var config = createAllConfig(graphStore);
        var graphStoreMetadata = GraphStoreMetadataFactory.fromGraphStore(graphStore, config);

        var result = GraphStoreMetadataMapper.toCapabilities(graphStoreMetadata);

        var expected = graphStore.capabilities();
        assertThat(result).isEqualTo(expected);
    }

    @Test
    void toNodeShema() {
        var config = createAllConfig(graphStore);
        var graphStoreMetadata = GraphStoreMetadataFactory.fromGraphStore(graphStore, config);

        var result = GraphStoreMetadataMapper.toNodeSchema(graphStoreMetadata);

        var expected = graphStore.schema().nodeSchema();
        assertThat(result).isEqualTo(expected);
    }

    @Test
    void toNodeSchemaWithManyNodePropertyTypes() {
        var graphStore = GdlFactory.builder()
            .graphName("my_graph")
            .databaseId(DatabaseId.of("another_custom_name"))
            .databaseLocation(org.neo4j.gds.api.DatabaseInfo.DatabaseLocation.REMOTE)
            .remoteDatabaseId(DatabaseId.of("my_remote_db"))
            .graphCapabilities(new Capabilities(Capabilities.WriteMode.REMOTE))
            .gdlGraph(
                "(a:A {propertyA: 42L})-[]->(b:B {propertyB: 0.1337}), (c:C {propertyC: [1.0]})-[]->(d:D {propertyD: [42L]})"
            )
            .build()
            .build();
        var config = createAllConfig(graphStore);
        var graphStoreMetadata = GraphStoreMetadataFactory.fromGraphStore(graphStore, config);

        var result = GraphStoreMetadataMapper.toNodeSchema(graphStoreMetadata);

        var expected = graphStore.schema().nodeSchema();
        assertThat(result).isEqualTo(expected);
    }

    @Test
    void toNodeSchemaWithVectorProperties() {
        var graphStore = GdlFactory.builder()
            .gdlGraph(
                "(a:A {floatEmbedding: vector([1.0f, 3.0f, 3.0f])})-[]->(b:B {doubleEmbedding: vector([1.0d, 3.0d])})"
            )
            .build()
            .build();
        var config = createAllConfig(graphStore);
        var graphStoreMetadata = GraphStoreMetadataFactory.fromGraphStore(graphStore, config);

        var result = GraphStoreMetadataMapper.toNodeSchema(graphStoreMetadata);

        var expected = graphStore.schema().nodeSchema();
        assertThat(result).isEqualTo(expected);
    }

    @Test
    void toNodeSchemaWithVectorAndArrayPropertiesOnSameLabel() {
        var graphStore = GdlFactory.builder()
            .gdlGraph("(a:A {embedding: vector([1.0f, 3.0f, 3.0f]), weights: [1.0f, 3.0f]})-[]->(b:B)")
            .build()
            .build();
        var config = createAllConfig(graphStore);
        var graphStoreMetadata = GraphStoreMetadataFactory.fromGraphStore(graphStore, config);

        var result = GraphStoreMetadataMapper.toNodeSchema(graphStoreMetadata);

        var expected = graphStore.schema().nodeSchema();
        assertThat(result).isEqualTo(expected);
    }

    @Test
    void toRelationshipSchema() {
        var config = createAllConfig(graphStore);
        var graphStoreMetadata = GraphStoreMetadataFactory.fromGraphStore(graphStore, config);

        var result = GraphStoreMetadataMapper.toRelationshipSchema(graphStoreMetadata);

        var expected = graphStore.schema().relationshipSchema();
        assertThat(result).isEqualTo(expected);
    }

    @ParameterizedTest
    @EnumSource
    void toRelationshipSchemaWithManyRelationshipProperties(Aggregation aggregation) {
        var graphStore = GdlFactory.builder()
            .graphProjectConfig(
                GraphProjectFromGdlConfigImpl.builder()
                    .gdlGraph("()-[:REL1 {aProp: 42L, bProp: 1337L}]->(), ()-[:REL2 {cProp: 1.0, dProp: 2.0}]->()")
                    .aggregation(aggregation)
                    .graphName("test")
                    .build()
            )
            .build()
            .build();
        var config = createAllConfig(graphStore);
        var graphStoreMetadata = GraphStoreMetadataFactory.fromGraphStore(graphStore, config);

        var result = GraphStoreMetadataMapper.toRelationshipSchema(graphStoreMetadata);

        var expected = graphStore.schema().relationshipSchema();
        assertThat(result).isEqualTo(expected);
    }

    private static GraphInfo getGraphInfo(GraphStore graphStore) {
        return GraphInfoBuilder
            .builder()
            .databaseInfo(graphStore.databaseInfo())
            .idMapBuilderType(graphStore.nodeTranslator().typeId())
            .nodeCount(graphStore.nodeCount())
            .maxOriginalId(graphStore.originalIdSpace().highestOriginalId())
            .relationshipTypeCounts(
                graphStore
                    .relationshipTypes()
                    .stream()
                    .collect(
                        Collectors.toMap(
                            Function.identity(),
                            graphStore::relationshipCount
                        )
                    )
            )
            .inverseIndexedRelationshipTypes(graphStore.inverseIndexedRelationshipTypes())
            .build();
    }

    private GraphStoreMetadataFactory.Config createAllConfig(GraphStore graphStore) {
        var relationships = graphStore.relationshipTypes()
            .stream()
            .collect(
                Collectors.toMap(
                    Function.identity(),
                    relationshipType -> graphStore.relationshipPropertyKeys(relationshipType)
                )
            );
        return new GraphStoreMetadataFactory.Config(graphStore.nodePropertyKeys(), relationships);
    }
}
