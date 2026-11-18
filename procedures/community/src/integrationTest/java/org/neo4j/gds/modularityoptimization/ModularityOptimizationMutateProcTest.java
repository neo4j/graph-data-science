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
package org.neo4j.gds.modularityoptimization;

import org.assertj.core.data.Offset;
import org.jetbrains.annotations.NotNull;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.gds.BaseProcTest;
import org.neo4j.gds.GdsCypher;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.NodeProjection;
import org.neo4j.gds.NodeProjections;
import org.neo4j.gds.Orientation;
import org.neo4j.gds.PropertyMapping;
import org.neo4j.gds.PropertyMapping.Key;
import org.neo4j.gds.PropertyMappings;
import org.neo4j.gds.QueryRunner;
import org.neo4j.gds.RelationshipProjection;
import org.neo4j.gds.RelationshipProjections;
import org.neo4j.gds.StoreLoaderBuilder;
import org.neo4j.gds.TestNativeGraphLoader;
import org.neo4j.gds.TestSupport;
import org.neo4j.gds.api.DatabaseId;
import org.neo4j.gds.api.DefaultValue;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.GraphLoaderContext;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.ProcedureReturnColumns;
import org.neo4j.gds.api.User;
import org.neo4j.gds.api.nodeproperties.ValueType;
import org.neo4j.gds.applications.ApplicationsFacade;
import org.neo4j.gds.applications.algorithms.execution.machinery.DefaultAlgorithmProcessingFacade;
import org.neo4j.gds.applications.algorithms.execution.machinery.Synchroniser;
import org.neo4j.gds.applications.algorithms.machinery.DefaultAlgorithmProcessingTemplate;
import org.neo4j.gds.applications.algorithms.machinery.MemoryGuard;
import org.neo4j.gds.applications.algorithms.machinery.MutateNodePropertyService;
import org.neo4j.gds.applications.algorithms.machinery.MutateRelationshipService;
import org.neo4j.gds.applications.algorithms.machinery.ProgressTrackerCreator;
import org.neo4j.gds.applications.algorithms.machinery.RequestScopedDependencies;
import org.neo4j.gds.applications.algorithms.machinery.WriteContext;
import org.neo4j.gds.catalog.GraphProjectProc;
import org.neo4j.gds.catalog.GraphWriteNodePropertiesProc;
import org.neo4j.gds.compat.GraphDatabaseApiProxy;
import org.neo4j.gds.config.GraphProjectConfig;
import org.neo4j.gds.configuration.DefaultsConfiguration;
import org.neo4j.gds.configuration.LimitsConfiguration;
import org.neo4j.gds.core.GraphLoader;
import org.neo4j.gds.core.PlainSimpleRequestCorrelationId;
import org.neo4j.gds.core.Username;
import org.neo4j.gds.core.loading.GraphStoreCatalog;
import org.neo4j.gds.core.loading.GraphStoreCatalogService;
import org.neo4j.gds.core.utils.logging.GdsLoggers;
import org.neo4j.gds.core.utils.logging.LoggerForProgressTrackingAdapter;
import org.neo4j.gds.domain.services.GloballyScopedDependenciesBuilder;
import org.neo4j.gds.extension.Neo4jGraph;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.metrics.algorithms.AlgorithmMetricsService;
import org.neo4j.gds.metrics.procedures.DeprecatedProceduresMetricService;
import org.neo4j.gds.metrics.projections.ProjectionMetricsService;
import org.neo4j.gds.metrics.telemetry.TelemetryLogger;
import org.neo4j.gds.modes.CommunityModes;
import org.neo4j.gds.modes.shared.ConfigurationProductsFactory;
import org.neo4j.gds.procedures.GraphDataScienceProcedures;
import org.neo4j.gds.procedures.algorithms.AlgorithmsProcedureFacade;
import org.neo4j.gds.procedures.algorithms.community.LocalCommunityProcedureFacade;
import org.neo4j.gds.procedures.algorithms.configuration.ConfigurationParser;
import org.neo4j.gds.procedures.algorithms.configuration.UserSpecificConfigurationParser;
import org.neo4j.gds.procedures.algorithms.stubs.GenericStub;
import org.neo4j.gds.progress.registration.TaskRegistryFactory;
import org.neo4j.gds.projection.GraphProjectFromStoreConfig;
import org.neo4j.gds.projection.GraphProjectFromStoreConfigImpl;
import org.neo4j.gds.projection.GraphStoreFactorySuppliers;
import org.neo4j.gds.projection.NativeProjectionGraphStoreFactorySupplier;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.InstanceOfAssertFactories.DOUBLE;
import static org.assertj.core.api.InstanceOfAssertFactories.LONG;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.neo4j.gds.ElementProjection.PROJECT_ALL;
import static org.neo4j.gds.GdlSupport.fromGdl;
import static org.neo4j.gds.GdsCypher.ExecutionModes.MUTATE;
import static org.neo4j.gds.NodeLabel.ALL_NODES;
import static org.neo4j.gds.RelationshipType.ALL_RELATIONSHIPS;
import static org.neo4j.gds.utils.StringFormatting.formatWithLocale;

class ModularityOptimizationMutateProcTest extends BaseProcTest {

    private static final String TEST_USERNAME = Username.EMPTY_USERNAME.username();
    private static final String TEST_GRAPH_NAME = "myGraph";
    private static final String MUTATE_PROPERTY = "community";

    @Neo4jGraph
    static final String DB_CYPHER =
        "CREATE" +
            "  (a:Node {name:'a', seed1: 0, seed2: 1})" +
            ", (b:Node {name:'b', seed1: 0, seed2: 1})" +
            ", (c:Node {name:'c', seed1: 2, seed2: 1})" +
            ", (d:Node {name:'d', seed1: 2, seed2: 42})" +
            ", (e:Node {name:'e', seed1: 2, seed2: 42})" +
            ", (f:Node {name:'f', seed1: 2, seed2: 42})" +
            ", (a)-[:TYPE {weight: 0.01}]->(b)" +
            ", (a)-[:TYPE {weight: 5.0}]->(e)" +
            ", (a)-[:TYPE {weight: 5.0}]->(f)" +
            ", (b)-[:TYPE {weight: 5.0}]->(c)" +
            ", (b)-[:TYPE {weight: 5.0}]->(d)" +
            ", (c)-[:TYPE {weight: 0.01}]->(e)" +
            ", (f)-[:TYPE {weight: 0.01}]->(d)";


    @BeforeEach
    void setup() throws Exception {
        registerProcedures(
            ModularityOptimizationMutateProc.class,
            GraphProjectProc.class,
            // this is needed by `MutateNodePropertyTest.testWriteBackGraphMutationOnFilteredGraph` 🤨
            GraphWriteNodePropertiesProc.class
        );

        runQuery(graphProjectQuery());
    }

    @AfterEach
    void tearDown() {
        GraphStoreCatalog.removeAllLoadedGraphs();
    }

    @Test
    void testMutate() {
        String query = GdsCypher.call(TEST_GRAPH_NAME)
            .algo("gds", "beta", "modularityOptimization")
            .mutateMode()
            .addParameter("mutateProperty", MUTATE_PROPERTY)
            .yields();

        runQueryWithRowConsumer(query, row -> {
            assertThat(row.getBoolean("didConverge")).isTrue();
            assertThat(row.getNumber("modularity"))
                .asInstanceOf(DOUBLE)
                .isEqualTo(0.12244, Offset.offset(0.001));
            assertThat(row.getNumber("communityCount"))
                .asInstanceOf(LONG)
                .isEqualTo(2);
            assertThat(row.getNumber("ranIterations"))
                .asInstanceOf(LONG)
                .isLessThanOrEqualTo(3);
        });
    }

    @Test
    void testMutateWeighted() {
        String query = GdsCypher.call(TEST_GRAPH_NAME).algo("gds", "beta", "modularityOptimization")
            .mutateMode()
            .addParameter("relationshipWeightProperty", "weight")
            .addParameter("mutateProperty", MUTATE_PROPERTY)
            .yields();

        runQueryWithRowConsumer(query, row -> {
            assertThat(row.getBoolean("didConverge")).isTrue();
            assertThat(row.getNumber("modularity"))
                .asInstanceOf(DOUBLE)
                .isEqualTo(0.4985, Offset.offset(0.001));
            assertThat(row.getNumber("communityCount"))
                .asInstanceOf(LONG)
                .isEqualTo(2);
            assertThat(row.getNumber("ranIterations"))
                .asInstanceOf(LONG)
                .isLessThanOrEqualTo(3);
        });
    }

    @Test
    void testMutateSeeded() {
        String query = GdsCypher.call(TEST_GRAPH_NAME).algo("gds", "beta", "modularityOptimization")
            .mutateMode()
            .addParameter("seedProperty", "seed1")
            .addParameter("mutateProperty", MUTATE_PROPERTY)
            .yields();

        runQuery(query);

        GraphStore mutatedGraph = GraphStoreCatalog.get(
            getUsername(),
            DatabaseId.of(db.databaseName()),
            TEST_GRAPH_NAME
        ).graphStore();
        var communities = mutatedGraph.nodeProperty(MUTATE_PROPERTY).values();
        var seeds = mutatedGraph.nodeProperty("seed1").values();
        for (int i = 0; i < mutatedGraph.nodeCount(); i++) {
            assertEquals(communities.longValue(i), seeds.longValue(i));
        }
    }

    @Test
    void testMutateTolerance() {
        String query = GdsCypher.call(TEST_GRAPH_NAME).algo("gds", "beta", "modularityOptimization")
            .mutateMode()
            .addParameter("tolerance", 1)
            .addParameter("mutateProperty", MUTATE_PROPERTY)
            .yields();

        runQueryWithRowConsumer(query, (row) -> {
            assertThat(row.getBoolean("didConverge")).isTrue();

            // Cannot converge after one iteration,
            // because it doesn't have anything to compare the computed modularity against.
            assertThat(row.getNumber("ranIterations"))
                .asInstanceOf(LONG)
                .isEqualTo(2);
        });
    }

    @Test
    void testMutateIterations() {
        String query = GdsCypher.call(TEST_GRAPH_NAME).algo("gds", "beta", "modularityOptimization")
            .mutateMode()
            .addParameter("maxIterations", 1)
            .addParameter("mutateProperty", MUTATE_PROPERTY)
            .yields();

        runQueryWithRowConsumer(query, (row) -> {
            assertThat(row.getBoolean("didConverge")).isFalse();
            assertThat(row.getNumber("ranIterations"))
                .asInstanceOf(LONG)
                .isEqualTo(1);
        });
    }

    // This should not be tested here...
    @Test
    void testMutateEstimate() {
        String query = GdsCypher.call(TEST_GRAPH_NAME).algo("gds", "beta", "modularityOptimization")
            .estimationMode(MUTATE)
            .addParameter("mutateProperty", MUTATE_PROPERTY)
            .yields();

        runQueryWithRowConsumer(query, (row) -> {
            assertThat(row.getNumber("bytesMin"))
                .asInstanceOf(LONG)
                .isPositive();
            assertThat(row.getNumber("bytesMax"))
                .asInstanceOf(LONG)
                .isPositive();
        });
    }

    @Test
    void testWriteBackGraphMutationOnFilteredGraph() {
        runQuery("MATCH (n) DETACH DELETE n");
        GraphStoreCatalog.removeAllLoadedGraphs();

        runQuery("CREATE (a1: A), (a2: A), (b: B), (:B), (a1)-[:REL1]->(a2), (a2)-[:REL2]->(b)");

        var graphStoreFactorySuppliers = new GraphStoreFactorySuppliers(
            Log.noOpLog(),
            Map.of(
                GraphProjectFromStoreConfig.class, NativeProjectionGraphStoreFactorySupplier::create
            )
        );

        StoreLoaderBuilder storeLoaderBuilder = new StoreLoaderBuilder()
            .databaseService(db)
            .graphStoreFactorySuppliers(graphStoreFactorySuppliers)
            .graphName(TEST_GRAPH_NAME)
            .addNodeProjection(new NodeProjection("A", PropertyMappings.of()))
            .addNodeProjection(new NodeProjection("B", PropertyMappings.of()));
        RelationshipProjections.ALL.projections().forEach((relationshipType, projection) ->
            storeLoaderBuilder.putRelationshipProjectionsWithIdentifier(relationshipType.name(), projection));
        GraphLoader loader = storeLoaderBuilder.build();
        GraphStoreCatalog.set(loader.projectConfig(), loader.graphStore());

        var procedure = new ModularityOptimizationMutateProc();
        procedure.facade = createFacade();

        Map<String, Object> config = Map.of(
            "nodeLabels", Collections.singletonList("B"),
            "mutateProperty", MUTATE_PROPERTY
        );

        procedure.mutate(TEST_GRAPH_NAME, config);

        String graphWriteQuery =
            "CALL gds.graph.nodeProperties.write(" +
                "   $graph, " +
                "   [$property]" +
                ") YIELD writeMillis, graphName, nodeProperties, propertiesWritten";
        runQuery(graphWriteQuery, Map.of("graph", TEST_GRAPH_NAME, "property", MUTATE_PROPERTY));

        String checkNeo4jGraphNegativeQuery = formatWithLocale("MATCH (n:A) RETURN n.%s AS property", MUTATE_PROPERTY);
        QueryRunner.runQueryWithRowConsumer(
            db,
            checkNeo4jGraphNegativeQuery,
            Map.of(),
            ((transaction, resultRow) -> assertNull(resultRow.get("property")))
        );

        String checkNeo4jGraphPositiveQuery = formatWithLocale("MATCH (n:B) RETURN n.%s AS property", MUTATE_PROPERTY);
        QueryRunner.runQueryWithRowConsumer(
            db,
            checkNeo4jGraphPositiveQuery,
            Map.of(),
            ((transaction, resultRow) -> assertNotNull(resultRow.get("property")))
        );
    }

    @Test
    void testGraphMutation() {
        GraphStore graphStore = runMutation(ensureGraphExists(), Map.of("mutateProperty", MUTATE_PROPERTY));
        TestSupport.assertGraphEquals(fromGdl(expectedMutatedGraph()), graphStore.getUnion());

        var containsMutateProperty =  graphStore.schema().nodeSchema()
            .allProperties().stream()
            .anyMatch(propertySchema ->
                propertySchema.key().equals(MUTATE_PROPERTY)
                    && propertySchema.valueType() == ValueType.LONG
            );
        assertThat(containsMutateProperty).isTrue();
    }

    @Test
    void testGraphMutationOnFilteredGraph() {
        runQuery("MATCH (n) DETACH DELETE n");
        GraphStoreCatalog.removeAllLoadedGraphs();

        runQuery("CREATE (a1: A), (a2: A), (b: B), (a1)-[:REL]->(a2)");
        var graphStore = new TestNativeGraphLoader(db)
            .withLabels("A", "B")
            .withNodeProperties(PropertyMappings.of())
            .withDefaultOrientation(Orientation.NATURAL)
            .graphStore();

        var graphProjectConfig = withAllNodesAndRelationshipsProjectConfig(TEST_GRAPH_NAME);
        GraphStoreCatalog.set(graphProjectConfig, graphStore);

        Map<String, Object> config = Map.of(
            "nodeLabels", Collections.singletonList("A"),
            "mutateProperty", MUTATE_PROPERTY
        );
        runMutation(TEST_GRAPH_NAME, config);

        var mutatedGraph = GraphStoreCatalog.get(TEST_USERNAME, DatabaseId.of(db.databaseName()), TEST_GRAPH_NAME)
            .graphStore();

        var expectedProperties = Set.of(MUTATE_PROPERTY);
        assertEquals(expectedProperties, mutatedGraph.nodePropertyKeys(NodeLabel.of("A")));
        assertEquals(new HashSet<>(), mutatedGraph.nodePropertyKeys(NodeLabel.of("B")));
    }

    @Test
    void testMutateFailsOnExistingToken() {
        String graphName = ensureGraphExists();

        // mutate first time
        // mutate second time using same `mutateProperty`
        var procedure = new ModularityOptimizationMutateProc();
        procedure.facade = createFacade();

        Map<String, Object> config = Map.of("mutateProperty", MUTATE_PROPERTY);

        procedure.mutate(graphName, config);

        try {
            procedure.mutate(graphName, config);

            fail();
        } catch (IllegalArgumentException e) {
            assertThat(e).hasMessage(formatWithLocale(
                "Node property `%s` already exists in the in-memory graph.",
                MUTATE_PROPERTY
            ));
        }

        Graph mutatedGraph = GraphStoreCatalog.get(TEST_USERNAME, DatabaseId.of(db.databaseName()), graphName)
            .graphStore()
            .getUnion();
        TestSupport.assertGraphEquals(fromGdl(expectedMutatedGraph()), mutatedGraph);
    }

    @Test
    void testRunOnEmptyGraph() {
        // Create a dummy node with label "X" so that "X" is a valid label to put use for property mappings later
        var proc = new ModularityOptimizationMutateProc();
        proc.facade = createFacade();

        // Create a dummy node with label "X" so that "X" is a valid label to put use for property mappings later
        runQuery("CALL db.createLabel('X')");
        runQuery("MATCH (n) DETACH DELETE n");
        GraphStoreCatalog.removeAllLoadedGraphs();

        var graphProjectConfig = GraphProjectFromStoreConfigImpl.builder()
            .graphName(TEST_GRAPH_NAME)
            .username(TEST_USERNAME)
            .nodeProjections(
                new NodeProjections(
                    Map.of(NodeLabel.of("X"), new NodeProjection("X", PropertyMappings.of()))
                )
            )
            .relationshipProjections(RelationshipProjections.ALL)
            .build();
        var graphStore = graphLoader(graphProjectConfig).graphStore();
        GraphStoreCatalog.set(graphProjectConfig, graphStore);

        Map<String, Object> configMap = Map.of("mutateProperty", MUTATE_PROPERTY);
        var result = proc.mutate(TEST_GRAPH_NAME, configMap);
        assertEquals(1, result.count());
    }

    private static String graphProjectQuery() {
        GraphProjectFromStoreConfig config = GraphProjectFromStoreConfigImpl
            .builder()
            .graphName("")
            .username("")
            .nodeProjections(NodeProjections.all())
            .nodeProperties(PropertyMappings.fromObject(Arrays.asList("seed1", "seed2")))
            .relationshipProjections(RelationshipProjections.single(
                    ALL_RELATIONSHIPS,
                    new RelationshipProjection(
                        "TYPE",
                        Orientation.UNDIRECTED,
                        PropertyMappings.of(
                            PropertyMapping.of(Key.simple("weight"), DefaultValue.of(1D))
                        )
                    )
                )
            ).build();

        return GdsCypher
            .call(TEST_GRAPH_NAME)
            .graphProject()
            .withGraphProjectConfig(config)
            .yields();
    }

    private String expectedMutatedGraph() {
        return
            "  (a { community: 4 }) " +
                ", (b { community: 4 }) " +
                ", (c { community: 4 }) " +
                ", (d { community: 3 }) " +
                ", (e { community: 4 }) " +
                ", (f { community: 3 }) " +
                ", (a)-[]->(b)" +
                ", (a)-[]->(e)" +
                ", (a)-[]->(f)" +
                ", (b)-[]->(c)" +
                ", (b)-[]->(d)" +
                ", (c)-[]->(e)" +
                ", (f)-[]->(d)";
    }

    @NotNull
    private String ensureGraphExists() {
        String loadedGraphName = "loadGraph";
        GraphProjectConfig graphProjectConfig = withAllNodesAndRelationshipsProjectConfig(loadedGraphName);
        GraphStoreCatalog.set(graphProjectConfig, graphLoader(graphProjectConfig).graphStore());
        return loadedGraphName;
    }

    @NotNull
    private GraphStore runMutation(String graphName, Map<String, Object> config) {
        var procedure = new ModularityOptimizationMutateProc();
        procedure.facade = createFacade();
        procedure.mutate(graphName, config);
        return GraphStoreCatalog.get(TEST_USERNAME, DatabaseId.of(db.databaseName()), graphName).graphStore();
    }

    @NotNull
    private GraphLoader graphLoader(GraphProjectConfig graphProjectConfig) {
        var dependencyResolver = GraphDatabaseApiProxy.dependencyResolver(db);

        var graphLoaderContext = new GraphLoaderContext(
            TestSupport.fullAccessTransaction(db),
            DatabaseId.of(db.databaseName())
        );

        var graphStoreFactorySuppliers = new GraphStoreFactorySuppliers(
            Log.noOpLog(),
            Map.of(
                GraphProjectFromStoreConfig.class, NativeProjectionGraphStoreFactorySupplier::create
            )
        );

        var graphStoreFactorySupplier = graphStoreFactorySuppliers.find(graphProjectConfig);
        var graphStoreFactory = graphStoreFactorySupplier.get(
            graphLoaderContext,
            dependencyResolver,
            PlainSimpleRequestCorrelationId.create()
        );
        return new GraphLoader(graphProjectConfig, graphStoreFactory);
    }

    private GraphProjectFromStoreConfig withAllNodesAndRelationshipsProjectConfig(String graphName) {
        return GraphProjectFromStoreConfigImpl.builder()
            .username(TEST_USERNAME)
            .graphName(graphName)
            .nodeProjections(
                NodeProjections.create(Map.of(
                    ALL_NODES,
                    new NodeProjection(PROJECT_ALL, PropertyMappings.of())
                ))
            )
            .relationshipProjections(RelationshipProjections.ALL)
            .build();
    }

    private GraphDataScienceProcedures createFacade() {
        var logMock = mock(org.neo4j.gds.logging.Log.class);

        final GraphStoreCatalogService graphStoreCatalogService = new GraphStoreCatalogService();
        var requestScopedDependencies = RequestScopedDependencies.builder()
            .correlationId(PlainSimpleRequestCorrelationId.create())
            .databaseId(DatabaseId.of(db.databaseName()))
            .taskRegistryFactory(TaskRegistryFactory.empty())
            .terminationFlag(TerminationFlag.RUNNING_TRUE)
            .user(new User(getUsername(), false))
            .build();

        var configurationParser = new UserSpecificConfigurationParser(new ConfigurationParser(
            DefaultsConfiguration.Instance,
            LimitsConfiguration.Instance
        ), requestScopedDependencies.user());

        var genericStub = new GenericStub(configurationParser, null);
        var algorithmProcessingFacade = DefaultAlgorithmProcessingFacade.create(
            logMock,
            graphStoreCatalogService,
            Executors.newVirtualThreadPerTaskExecutor(),
            MemoryGuard.DISABLED,
            AlgorithmMetricsService.DISABLED,
            TelemetryLogger.DISABLED
        );
        var algorithmProcessingTemplate = DefaultAlgorithmProcessingTemplate.create(
            logMock,
            AlgorithmMetricsService.DISABLED,
            TelemetryLogger.DISABLED,
            graphStoreCatalogService,
            MemoryGuard.DISABLED,
            requestScopedDependencies
        );

        var loggers = new GdsLoggers(logMock, new LoggerForProgressTrackingAdapter(logMock));

        var mutateNodePropertyService = new MutateNodePropertyService(loggers.log());
        var mutateRelationshipService = new MutateRelationshipService(loggers.log());
        var synchroniser = Synchroniser.create(loggers.log());

        var applicationsFacade = ApplicationsFacade.create(
            loggers,
            new GloballyScopedDependenciesBuilder().with(graphStoreCatalogService).build(),
            null,
            Optional.empty(),
            Optional.empty(),
            null,
            null,
            ProjectionMetricsService.DISABLED,
            requestScopedDependencies,
            WriteContext.builder().build(),
            null,
            null,
            null,
            ProgressTrackerCreator.construct(
                logMock,
                new LoggerForProgressTrackingAdapter(logMock),
                requestScopedDependencies.correlationId(),
                requestScopedDependencies.taskRegistryFactory()
            ),
            null,
            algorithmProcessingFacade,
            algorithmProcessingTemplate,
            mutateNodePropertyService,
            mutateRelationshipService,
            synchroniser
        );
        var communityModes = CommunityModes.create(
            mutateNodePropertyService,
            null,
            ConfigurationProductsFactory.create(logMock),
            null,
            synchroniser
        );
        var communityProcedureFacade = LocalCommunityProcedureFacade.create(
            applicationsFacade,
            communityModes,
            genericStub,
            null,
            ProcedureReturnColumns.EMPTY,
            new UserSpecificConfigurationParser(
                new ConfigurationParser(DefaultsConfiguration.Instance, LimitsConfiguration.Instance),
                User.DEFAULT
            )
        );

        var graphDataScienceProceduresMock = mock(GraphDataScienceProcedures.class);
        var algorithmsProcedureFacade = new AlgorithmsProcedureFacade(null, communityProcedureFacade, null, null, null, null, null);
        when(graphDataScienceProceduresMock.algorithms()).thenReturn(algorithmsProcedureFacade);
        when(graphDataScienceProceduresMock.deprecatedProcedures()).thenReturn(DeprecatedProceduresMetricService.DISABLED);
        return graphDataScienceProceduresMock;
    }
}
