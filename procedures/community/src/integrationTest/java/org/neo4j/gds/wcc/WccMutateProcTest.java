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
package org.neo4j.gds.wcc;

import org.intellij.lang.annotations.Language;
import org.jetbrains.annotations.NotNull;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.gds.Aggregation;
import org.neo4j.gds.BaseProcTest;
import org.neo4j.gds.GdsCypher;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.NodeProjection;
import org.neo4j.gds.NodeProjections;
import org.neo4j.gds.Orientation;
import org.neo4j.gds.PropertyMapping;
import org.neo4j.gds.PropertyMapping.Key;
import org.neo4j.gds.PropertyMappings;
import org.neo4j.gds.RelationshipProjections;
import org.neo4j.gds.StoreLoaderBuilder;
import org.neo4j.gds.TestNativeGraphLoader;
import org.neo4j.gds.TestSupport;
import org.neo4j.gds.api.DatabaseId;
import org.neo4j.gds.api.DefaultValue;
import org.neo4j.gds.api.GraphLoaderContext;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.ProcedureReturnColumns;
import org.neo4j.gds.api.User;
import org.neo4j.gds.api.nodeproperties.ValueType;
import org.neo4j.gds.api.schema.GraphSchema;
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
import org.neo4j.gds.procedures.algorithms.community.WccMutateResult;
import org.neo4j.gds.procedures.algorithms.configuration.ConfigurationParser;
import org.neo4j.gds.procedures.algorithms.configuration.UserSpecificConfigurationParser;
import org.neo4j.gds.procedures.algorithms.stubs.GenericStub;
import org.neo4j.gds.progress.registration.TaskRegistryFactory;
import org.neo4j.gds.projection.GraphProjectFromStoreConfig;
import org.neo4j.gds.projection.GraphProjectFromStoreConfigImpl;
import org.neo4j.gds.projection.GraphStoreFactorySuppliers;
import org.neo4j.gds.projection.NativeProjectionGraphStoreFactorySupplier;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.util.Collections.singletonMap;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.InstanceOfAssertFactories.LONG;
import static org.assertj.core.api.InstanceOfAssertFactories.MAP;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.neo4j.gds.ElementProjection.PROJECT_ALL;
import static org.neo4j.gds.NodeLabel.ALL_NODES;
import static org.neo4j.gds.utils.StringFormatting.formatWithLocale;

class WccMutateProcTest extends BaseProcTest {

    private static final String TEST_USERNAME = Username.EMPTY_USERNAME.username();
    private static final String MUTATE_PROPERTY = "componentId";
    private static final String GRAPH_NAME = "loadGraph";
    private static final List<List<String>> EXPECTED_COMPONENTS = List.of(
        List.of("nA", "nB", "nC", "nD", "nE", "nF", "nG"),
        List.of("nH", "nI"),
        List.of("nJ")
    );
    @Neo4jGraph
    @Language("Cypher")
    static final String DB_CYPHER =
        "CREATE" +
            " (nA:Label {nodeId: 0, seedId: 42})" +
            ",(nB:Label {nodeId: 1, seedId: 42})" +
            ",(nC:Label {nodeId: 2, seedId: 42})" +
            ",(nD:Label {nodeId: 3, seedId: 42})" +
            ",(nE:Label2 {nodeId: 4})" +
            ",(nF:Label2 {nodeId: 5})" +
            ",(nG:Label2 {nodeId: 6})" +
            ",(nH:Label2 {nodeId: 7})" +
            ",(nI:Label2 {nodeId: 8})" +
            ",(nJ:Label2 {nodeId: 9})" +
            // {A, B, C, D}
            ",(nA)-[:TYPE]->(nB)" +
            ",(nB)-[:TYPE]->(nC)" +
            ",(nC)-[:TYPE]->(nD)" +
            ",(nD)-[:TYPE {cost:4.2}]->(nE)" + // threshold UF should split here
            // {E, F, G}
            ",(nE)-[:TYPE]->(nF)" +
            ",(nF)-[:TYPE]->(nG)" +
            // {H, I}
            ",(nH)-[:TYPE]->(nI)";

    @BeforeEach
    void setupGraph() throws Exception {
        registerProcedures(
            WccMutateProc.class,
            GraphProjectProc.class,
            GraphWriteNodePropertiesProc.class
        );
    }

    @AfterEach
    void removeAllLoadedGraphs() {
        GraphStoreCatalog.removeAllLoadedGraphs();
    }

    @Test
    void testMutateAndWriteWithSeeding() throws Exception {
        registerProcedures(WccWriteProc.class);
        var testGraphName = "wccGraph";

        var graphStoreFactorySuppliers = new GraphStoreFactorySuppliers(
            Log.noOpLog(),
            Map.of(
                GraphProjectFromStoreConfig.class, NativeProjectionGraphStoreFactorySupplier::create
            )
        );

        var initialGraphStore = new StoreLoaderBuilder().databaseService(db)
            .graphStoreFactorySuppliers(graphStoreFactorySuppliers)
            .build()
            .graphStore();

        GraphStoreCatalog.set(
            withNameAndRelationshipProjections(testGraphName, RelationshipProjections.ALL),
            initialGraphStore
        );

        var mutateQuery = GdsCypher
            .call(testGraphName)
            .algo("wcc")
            .mutateMode()
            .addParameter("mutateProperty", MUTATE_PROPERTY)
            .yields();

        runQuery(mutateQuery);

        var writeQuery = GdsCypher
            .call(testGraphName)
            .algo("wcc")
            .writeMode()
            .addParameter("seedProperty", MUTATE_PROPERTY)
            .addParameter("writeProperty", MUTATE_PROPERTY)
            .yields();

        runQuery(writeQuery);

        var updatedGraphStore = new StoreLoaderBuilder().databaseService(db)
            .graphStoreFactorySuppliers(graphStoreFactorySuppliers)
            .addNodeProperty(PropertyMapping.of(Key.simple(MUTATE_PROPERTY), DefaultValue.of(42.0), Aggregation.NONE))
            .build()
            .graphStore();

        assertExpectedComponents(updatedGraphStore);
    }

    @Test
    void testMutateYields() {
        var graphStoreFactorySuppliers = new GraphStoreFactorySuppliers(
            Log.noOpLog(),
            Map.of(
                GraphProjectFromStoreConfig.class, NativeProjectionGraphStoreFactorySupplier::create
            )
        );

        var initialGraphStore = new StoreLoaderBuilder().databaseService(db)
            .graphStoreFactorySuppliers(graphStoreFactorySuppliers)
            .build()
            .graphStore();

        GraphStoreCatalog.set(
            withNameAndRelationshipProjections(GRAPH_NAME, RelationshipProjections.ALL),
            initialGraphStore
        );

        String query = GdsCypher
            .call(GRAPH_NAME)
            .algo("wcc")
            .mutateMode()
            .addParameter("mutateProperty", MUTATE_PROPERTY)
            .yields(
                "nodePropertiesWritten",
                "preProcessingMillis",
                "computeMillis",
                "mutateMillis",
                "postProcessingMillis",
                "componentCount",
                "componentDistribution",
                "configuration"
            );

        runQueryWithRowConsumer(
            query,
            row -> {
                assertThat(row.getNumber("nodePropertiesWritten"))
                    .asInstanceOf(LONG)
                    .isEqualTo(10L);

                assertThat(row.getNumber("preProcessingMillis"))
                    .asInstanceOf(LONG)
                    .isGreaterThanOrEqualTo(0L);

                assertThat(row.getNumber("computeMillis"))
                    .asInstanceOf(LONG)
                    .isGreaterThanOrEqualTo(0L);

                assertThat(row.getNumber("postProcessingMillis"))
                    .asInstanceOf(LONG)
                    .isGreaterThanOrEqualTo(0L);

                assertThat(row.getNumber("mutateMillis"))
                    .asInstanceOf(LONG)
                    .isGreaterThanOrEqualTo(0L);

                assertThat(row.getNumber("componentCount"))
                    .asInstanceOf(LONG)
                    .as("wrong component count")
                    .isEqualTo(3L);

                assertUserInput(row, "threshold", 0D);
                assertUserInput(row, "consecutiveIds", false);

                assertThat(row.get("componentDistribution"))
                    .isInstanceOf(Map.class)
                    .asInstanceOf(MAP)
                    .containsKeys("p1", "p5", "p10", "p25")
                    .containsAllEntriesOf(
                        Map.of(
                            "p99", 7L,
                            "min", 1L,
                            "max", 7L,
                            "mean", 3.3333333333333335D,
                            "p999", 7L,
                            "p95", 7L,
                            "p90", 7L,
                            "p75", 7L,
                            "p50", 2L
                        )
                    );
            }
        );
    }

    @Test
    void zeroCommunitiesInEmptyGraph() {
        runQuery("CALL db.createLabel('VeryTemp')");
        runQuery("CALL db.createRelationshipType('VERY_TEMP')");

        String graphName = "emptyGraph";
        var loadQuery = GdsCypher.call(graphName)
            .graphProject()
            .withNodeLabel("VeryTemp")
            .withRelationshipType("VERY_TEMP")
            .yields();
        runQuery(loadQuery);

        String query = GdsCypher
            .call(graphName)
            .algo("wcc")
            .mutateMode()
            .addParameter("mutateProperty", "foo")
            .yields("componentCount");

        runQueryWithRowConsumer(query, row -> assertThat(row.getNumber("componentCount"))
            .asInstanceOf(LONG)
            .isEqualTo(0));
    }

    @Test
    void testWriteBackGraphMutationOnFilteredGraph() {
        runQuery("MATCH (n) DETACH DELETE n");
        GraphStoreCatalog.removeAllLoadedGraphs();

        runQuery("CREATE (a1: A), (a2: A), (b: B), (:B), (a1)-[:REL1]->(a2), (a2)-[:REL2]->(b)");
        String graphName = "myGraph";

        var graphStoreFactorySuppliers = new GraphStoreFactorySuppliers(
            Log.noOpLog(),
            Map.of(
                GraphProjectFromStoreConfig.class, NativeProjectionGraphStoreFactorySupplier::create
            )
        );

        StoreLoaderBuilder storeLoaderBuilder = new StoreLoaderBuilder()
            .databaseService(db)
            .graphStoreFactorySuppliers(graphStoreFactorySuppliers)
            .graphName(graphName)
            .addNodeProjection(new NodeProjection("A", PropertyMappings.of()))
            .addNodeProjection(new NodeProjection("B", PropertyMappings.of()));
        RelationshipProjections.ALL.projections().forEach((relationshipType, projection) ->
            storeLoaderBuilder.putRelationshipProjectionsWithIdentifier(relationshipType.name(), projection));
        GraphLoader loader = storeLoaderBuilder.build();
        GraphStoreCatalog.set(loader.projectConfig(), loader.graphStore());

        var facade = constructGraphDataScienceProcedures();

        var wccMutateProc = new WccMutateProc();
        wccMutateProc.facade = facade;

        wccMutateProc.mutate(graphName, Map.of(
            "nodeLabels", List.of("B"),
            "mutateProperty", MUTATE_PROPERTY
        ));

        String graphWriteQuery =
            "CALL gds.graph.nodeProperties.write(" +
                "   $graph, " +
                "   [$property]" +
                ") YIELD writeMillis, graphName, nodeProperties, propertiesWritten";

        runQuery(graphWriteQuery, Map.of("graph", graphName, "property", MUTATE_PROPERTY));

        String checkNeo4jGraphNegativeQuery = formatWithLocale("MATCH (n:A) RETURN n.%s AS property", MUTATE_PROPERTY);

        runQueryWithRowConsumer(
            checkNeo4jGraphNegativeQuery,
            ((transaction, resultRow) -> assertNull(resultRow.get("property")))
        );

        String checkNeo4jGraphPositiveQuery = formatWithLocale("MATCH (n:B) RETURN n.%s AS property", MUTATE_PROPERTY);

        runQueryWithRowConsumer(
            checkNeo4jGraphPositiveQuery,
            ((transaction, resultRow) -> assertNotNull(resultRow.get("property")))
        );
    }

    @Test
    void testGraphMutation() {
        GraphStore graphStore = runMutation(ensureGraphExists(), Map.of());
        assertExpectedComponents(graphStore);
        GraphSchema schema = graphStore.schema();

        var containsMutateProperty =  graphStore.schema().nodeSchema()
            .allProperties().stream()
            .anyMatch(propertySchema ->
                propertySchema.key().equals(MUTATE_PROPERTY)
                    && propertySchema.valueType() == ValueType.LONG
            );
        assertTrue(containsMutateProperty);
    }

    @Test
    void testGraphMutationOnFilteredGraph() {
        runQuery("MATCH (n) DETACH DELETE n");
        GraphStoreCatalog.removeAllLoadedGraphs();

        runQuery("CREATE (a1: A), (a2: A), (b: B), (a1)-[:REL]->(a2)");
        var relationshipProjections = RelationshipProjections.ALL;
        var orientation = Orientation.NATURAL;
        GraphStore graphStore = new TestNativeGraphLoader(db)
            .withLabels("A", "B")
            .withNodeProperties(PropertyMappings.of())
            .withDefaultOrientation(orientation)
            .graphStore();

        String graphName = "myGraph";
        var graphProjectConfig = withNameAndRelationshipProjections(
            graphName,
            relationshipProjections
        );
        GraphStoreCatalog.set(graphProjectConfig, graphStore);

        var filterConfig = Map.<String, Object>of(
            "nodeLabels",
            Collections.singletonList("A")
        );

        runMutation(graphName, filterConfig);

        GraphStore mutatedGraph = GraphStoreCatalog.get(TEST_USERNAME, DatabaseId.of(db.databaseName()), graphName)
            .graphStore();

        var expectedProperties = new ArrayList<String>();
        expectedProperties.add(MUTATE_PROPERTY);
        assertEquals(new HashSet<>(expectedProperties), mutatedGraph.nodePropertyKeys(NodeLabel.of("A")));
        assertEquals(new HashSet<>(), mutatedGraph.nodePropertyKeys(NodeLabel.of("B")));
    }

    @Test
    void testMutateFailsOnExistingToken() {
        String graphName = ensureGraphExists();

        var facade = constructGraphDataScienceProcedures();
        var wccMutateProc = new WccMutateProc();
        wccMutateProc.facade = facade;

        // plant the name in the system
        wccMutateProc.mutate(graphName, Map.of("mutateProperty", MUTATE_PROPERTY));

        try {
            // now fail because name already there
            wccMutateProc.mutate(graphName, Map.of("mutateProperty", MUTATE_PROPERTY));

            fail();
        } catch (IllegalArgumentException e) {
            assertThat(e).hasMessage(formatWithLocale(
                "Node property `%s` already exists in the in-memory graph.",
                MUTATE_PROPERTY
            ));
        }

        var mutatedGraphStore = GraphStoreCatalog.get(TEST_USERNAME, DatabaseId.of(db.databaseName()), graphName)
            .graphStore();
        assertExpectedComponents(mutatedGraphStore);
    }

    @Test
    void testRunOnEmptyGraph() {
        var facade = constructGraphDataScienceProcedures();
        var wccMutateProc = new WccMutateProc();
        wccMutateProc.facade = facade;

        // Create a dummy node with label "X" so that "X" is a valid label to put use for property mappings later
        runQuery("CALL db.createLabel('X')");
        runQuery("MATCH (n) DETACH DELETE n");
        GraphStoreCatalog.removeAllLoadedGraphs();

        var graphProjectConfig = GraphProjectFromStoreConfigImpl.builder()
            .username(TEST_USERNAME)
            .graphName(GRAPH_NAME)
            .nodeProjections(
                new NodeProjections(
                    Map.of(NodeLabel.of("X"), new NodeProjection("X", PropertyMappings.of()))
                )
            ).relationshipProjections(RelationshipProjections.ALL)
            .build();
        GraphStoreCatalog.set(graphProjectConfig, graphLoader(graphProjectConfig).graphStore());

        Map<String, Object> configMap = Map.of("mutateProperty", MUTATE_PROPERTY);
        Stream<WccMutateResult> result = wccMutateProc.mutate(GRAPH_NAME, configMap);
        assertEquals(1, result.count());
    }

    private void assertExpectedComponents(GraphStore graphStore) {
        var graph = graphStore.getUnion();
        var nodeTranslator = graphStore.nodeTranslator();
        assertThat(graph.nodeCount()).isEqualTo(10);
        assertThat(graph.relationshipCount()).isEqualTo(7);

        var componentIds = graph.nodeProperties(MUTATE_PROPERTY);
        var distinctComponentIds = new HashSet<Double>();

        for (var component : EXPECTED_COMPONENTS) {
            var componentIdsInComponent = component.stream()
                .map(variable -> nodeFunction.of(variable).getId())
                .map(nodeTranslator::toMappedNodeId)
                .map(componentIds::doubleValue)
                .collect(Collectors.toSet());

            assertThat(componentIdsInComponent)
                .as("Nodes %s must share the same component id", component)
                .hasSize(1);

            distinctComponentIds.addAll(componentIdsInComponent);
        }

        assertThat(distinctComponentIds)
            .as("Components must be distinct from each other")
            .hasSize(EXPECTED_COMPONENTS.size());
    }

    @NotNull
    private String ensureGraphExists() {
        GraphProjectConfig graphProjectConfig = withNameAndRelationshipProjections(
            GRAPH_NAME,
            RelationshipProjections.ALL
        );
        GraphStoreCatalog.set(graphProjectConfig, graphLoader(graphProjectConfig).graphStore());
        return GRAPH_NAME;
    }

    @NotNull
    private GraphStore runMutation(String graphName, Map<String, Object> additionalConfig) {
        var facade = constructGraphDataScienceProcedures();
        var wccMutateProc = new WccMutateProc();
        wccMutateProc.facade = facade;
        Map<String, Object> config = new HashMap<>(additionalConfig);
        config.put("mutateProperty", MUTATE_PROPERTY);
        wccMutateProc.mutate(graphName, config);

        return GraphStoreCatalog.get(TEST_USERNAME, DatabaseId.of(db.databaseName()), graphName).graphStore();
    }

    private GraphProjectFromStoreConfig withNameAndRelationshipProjections(
        String graphName,
        RelationshipProjections rels
    ) {
        return GraphProjectFromStoreConfigImpl.builder()
            .username(TEST_USERNAME)
            .graphName(graphName)
            .nodeProjections(
                NodeProjections.create(singletonMap(
                    ALL_NODES,
                    new NodeProjection(PROJECT_ALL, PropertyMappings.of())
                ))
            ).relationshipProjections(rels)
            .build();
    }

    @Test
    void testMutateTwiceWithComputedSeed() {
        var projectQuery = GdsCypher.call(DEFAULT_GRAPH_NAME)
            .graphProject()
            .loadEverything(Orientation.NATURAL)
            .yields();
        runQuery(projectQuery);
        String query = GdsCypher
            .call(DEFAULT_GRAPH_NAME)
            .algo("wcc")
            .mutateMode()
            .addParameter("mutateProperty", MUTATE_PROPERTY)
            .yields("componentCount");

        runQueryWithRowConsumer(query, row -> {
            assertThat(row.getNumber("componentCount"))
                .asInstanceOf(LONG)
                .isEqualTo(3L);
        });

        String secondQuery = GdsCypher
            .call(DEFAULT_GRAPH_NAME)
            .algo("wcc")
            .mutateMode()
            .addParameter("seedProperty", MUTATE_PROPERTY)
            .addParameter("mutateProperty", "foo")
            .yields("componentCount");

        assertThatNoException().isThrownBy(() -> {
                runQueryWithRowConsumer(secondQuery, row -> {
                    assertThat(row.getNumber("componentCount"))
                        .asInstanceOf(LONG)
                        .isEqualTo(3L);
                });
            }
        );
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

    /**
     * Construct just enough scaffolding to power this test
     */
    private GraphDataScienceProcedures constructGraphDataScienceProcedures() {
        var logMock = mock(Log.class);

        var graphStoreCatalogService = new GraphStoreCatalogService();
        var requestScopedDependencies = RequestScopedDependencies.builder()
            .correlationId(PlainSimpleRequestCorrelationId.create())
            .databaseId(DatabaseId.of(db.databaseName()))
            .graphLoaderContext(GraphLoaderContext.NULL_CONTEXT)
            .taskRegistryFactory(TaskRegistryFactory.empty())
            .terminationFlag(TerminationFlag.RUNNING_TRUE)
            .user(new User(getUsername(), false))
            .build();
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
        GraphStoreFactorySuppliers graphStoreFactorySuppliers = null; // die please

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
            graphStoreFactorySuppliers,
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

        var configurationParser = new UserSpecificConfigurationParser(new ConfigurationParser(
            DefaultsConfiguration.Instance,
            LimitsConfiguration.Instance
        ), requestScopedDependencies.user());

        var genericStub = new GenericStub(configurationParser, null);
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
        when(graphDataScienceProceduresMock.algorithms())
            .thenReturn(algorithmsProcedureFacade);
        when(graphDataScienceProceduresMock.deprecatedProcedures()).thenReturn(DeprecatedProceduresMetricService.DISABLED);
        return graphDataScienceProceduresMock;
    }
}
