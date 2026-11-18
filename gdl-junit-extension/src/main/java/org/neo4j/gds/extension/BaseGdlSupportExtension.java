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
package org.neo4j.gds.extension;

import org.junit.jupiter.api.extension.ExtensionConfigurationException;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.neo4j.gds.Aggregation;
import org.neo4j.gds.OffsetIdSupplier;
import org.neo4j.gds.Orientation;
import org.neo4j.gds.annotation.GenerateBuilder;
import org.neo4j.gds.api.CSRGraph;
import org.neo4j.gds.api.DatabaseId;
import org.neo4j.gds.api.EphemeralResultStore;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.PropertyState;
import org.neo4j.gds.api.ResultStore;
import org.neo4j.gds.api.nodes.NodeSeeder;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.api.nodes.OriginalIdSpace;
import org.neo4j.gds.core.GraphDimensions;
import org.neo4j.gds.core.loading.CSRGraphStore;
import org.neo4j.gds.core.loading.CatalogRequest;
import org.neo4j.gds.core.loading.GraphStoreCatalog;
import org.neo4j.gds.gdl.GdlFactory;
import org.neo4j.gds.gdl.GraphProjectFromGdlConfigImpl;

import java.lang.reflect.Field;
import java.util.Collection;
import java.util.HashSet;
import java.util.Locale;
import java.util.stream.Stream;

import static java.util.Arrays.stream;

public abstract class BaseGdlSupportExtension {

    void beforeAction(ExtensionContext context) {
        Class<?> requiredTestClass = context.getRequiredTestClass();
        gdlGraphs(requiredTestClass).forEach(setup -> injectGraphStore(setup, context));
    }

    void afterAction(ExtensionContext context) {
        GraphStoreCatalog.removeAllLoadedGraphs();
    }

    private static Collection<GdlGraphSetup> gdlGraphs(Class<?> testClass) {
        var setups = new HashSet<GdlGraphSetup>();

        do {
            stream(testClass.getDeclaredFields())
                .filter(f -> f.isAnnotationPresent(GdlGraph.class) || f.isAnnotationPresent(GdlGraphs.class))
                .flatMap(BaseGdlSupportExtension::gdlGraphsForField)
                .peek(setup -> {
                    if (setups.contains(setup)) {
                        throw new ExtensionConfigurationException(String.format(
                            Locale.ENGLISH,
                            "Graph names prefixes must be unique. Found duplicate graph name prefixes '%s'.",
                            setup.graphNamePrefix()
                        ));
                    }
                })
                .forEach(setups::add);

            testClass = testClass.getSuperclass();
        } while (testClass != null);

        if (setups.isEmpty()) {
            throw new ExtensionConfigurationException(String.format(
                Locale.ENGLISH,
                "At least one field must be annotated with %s.",
                GdlGraph.class.getTypeName()
            ));
        }

        return setups;
    }

    private static Stream<GdlGraphSetup> gdlGraphsForField(Field field) {
        String gdl = ExtensionUtil.getStringValueOfField(field);

        var annotations = field.isAnnotationPresent(GdlGraph.class)
            ? Stream.of(field.getAnnotation(GdlGraph.class))
            : stream(field.getAnnotation(GdlGraphs.class).value());

        return annotations
            .map(annotation -> GdlGraphSetupBuilder.builder()
                .graphNamePrefix(annotation.graphNamePrefix())
                .gdlGraph(gdl)
                .username(annotation.username())
                .orientation(annotation.orientation())
                .aggregation(annotation.aggregation())
                .propertyState(annotation.propertyState())
                .indexInverse(annotation.indexInverse())
                .idOffset(annotation.idOffset())
                .addToCatalog(annotation.addToCatalog())
                .databaseId(DatabaseId.of(annotation.databaseName()))
                .build()
            );
    }

    private static void injectGraphStore(GdlGraphSetup gdlGraphSetup, ExtensionContext context) {
        String graphNamePrefix = gdlGraphSetup.graphNamePrefix();
        String graphName = graphNamePrefix.isBlank() ? "graph" : graphNamePrefix + "Graph";

        var graphProjectConfig = GraphProjectFromGdlConfigImpl.builder()
            .username(gdlGraphSetup.username())
            .graphName(graphName)
            .gdlGraph(gdlGraphSetup.gdlGraph())
            .orientation(gdlGraphSetup.orientation())
            .aggregation(gdlGraphSetup.aggregation())
            .indexInverse(gdlGraphSetup.indexInverse())
            .propertyState(gdlGraphSetup.propertyState())
            .build();

        var nodeIdFunction = new OffsetIdSupplier(gdlGraphSetup.idOffset());

        GdlFactory gdlFactory = GdlFactory
            .builder()
            .nodeIdFunction(nodeIdFunction)
            .graphProjectConfig(graphProjectConfig)
            .databaseId(gdlGraphSetup.databaseId())
            .build();

        GraphDimensions dimensions = gdlFactory.dimensions();
        CSRGraphStore graphStore = gdlFactory.build();
        CSRGraph graph = graphStore.getUnion();
        IdFunction idFunction = gdlFactory::nodeId;
        var nodeTranslator = graphStore.nodeTranslator(graph.rootNodeMapping());
        var nodeSeeder = graphStore.nodeSeeder(graph.rootNodeMapping());
        MappedIdFunction mappedIdFunction = variable -> nodeTranslator.toMappedNodeId(idFunction.of(variable));
        org.neo4j.gds.TestGraph testGraph = new org.neo4j.gds.TestGraph(graph, idFunction, nodeTranslator, graphName);

        ResultStore resultStore;
        if (gdlGraphSetup.addToCatalog()) {
            GraphStoreCatalog.set(graphProjectConfig, graphStore);
            resultStore = GraphStoreCatalog.get(
                CatalogRequest.of(
                    graphProjectConfig.username(),
                    graphStore.databaseInfo().databaseId()
                ), graphName
            ).resultStore();
        } else {
            resultStore = new EphemeralResultStore();
        }

        context.getRequiredTestInstances().getAllInstances().forEach(testInstance -> {
            ExtensionUtil.injectInstance(testInstance, graphNamePrefix, graph, Graph.class, "Graph");
            ExtensionUtil.injectInstance(testInstance, graphNamePrefix, graph, CSRGraph.class, "Graph");
            ExtensionUtil.injectInstance(
                testInstance,
                graphNamePrefix,
                testGraph,
                org.neo4j.gds.TestGraph.class,
                "Graph"
            );
            ExtensionUtil.injectInstance(testInstance, graphNamePrefix, graphStore, GraphStore.class, "GraphStore");
            ExtensionUtil.injectInstance(testInstance, graphNamePrefix, resultStore, ResultStore.class, "ResultStore");
            ExtensionUtil.injectInstance(testInstance, graphNamePrefix, idFunction, IdFunction.class, "IdFunction");
            ExtensionUtil.injectInstance(
                testInstance,
                graphNamePrefix,
                mappedIdFunction,
                MappedIdFunction.class,
                "MappedIdFunction"
            );
            ExtensionUtil.injectInstance(
                testInstance,
                graphNamePrefix,
                nodeTranslator,
                NodeTranslator.class,
                "NodeTranslator"
            );
            ExtensionUtil.injectInstance(
                testInstance,
                graphNamePrefix,
                nodeSeeder,
                NodeSeeder.class,
                "NodeSeeder"
            );
            ExtensionUtil.injectInstance(
                testInstance,
                graphNamePrefix,
                dimensions,
                GraphDimensions.class,
                "GraphDimensions"
            );
            ExtensionUtil.injectInstance(
                testInstance,
                graphNamePrefix,
                graphStore.originalIdSpace(),
                OriginalIdSpace.class,
                "OriginalIdSpace"
            );
        });
    }

    @GenerateBuilder
    record GdlGraphSetup(
        String graphNamePrefix,
        String gdlGraph,
        String username,
        Orientation orientation,
        Aggregation aggregation,
        PropertyState propertyState,
        boolean indexInverse,
        long idOffset,
        boolean addToCatalog,
        DatabaseId databaseId
    ) {
    }
}
