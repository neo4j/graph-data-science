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
package org.neo4j.gds.procedures;

import org.neo4j.common.DependencyResolver;
import org.neo4j.gds.LicenseDetails;
import org.neo4j.gds.api.ProcedureReturnColumns;
import org.neo4j.gds.applications.ApplicationsFacade;
import org.neo4j.gds.applications.algorithms.execution.machinery.AlgorithmProcessingFacade;
import org.neo4j.gds.applications.algorithms.execution.machinery.DefaultAlgorithmProcessingFacade;
import org.neo4j.gds.applications.algorithms.execution.machinery.Synchroniser;
import org.neo4j.gds.applications.algorithms.machinery.AlgorithmEstimationTemplate;
import org.neo4j.gds.applications.algorithms.machinery.AlgorithmProcessingTemplate;
import org.neo4j.gds.applications.algorithms.machinery.DatabaseAlgorithmEstimationService;
import org.neo4j.gds.applications.algorithms.machinery.DefaultAlgorithmProcessingTemplate;
import org.neo4j.gds.applications.algorithms.machinery.FictitiousAlgorithmEstimationService;
import org.neo4j.gds.applications.algorithms.machinery.MemoryGuard;
import org.neo4j.gds.applications.algorithms.machinery.MutateNodePropertyService;
import org.neo4j.gds.applications.algorithms.machinery.MutateRelationshipService;
import org.neo4j.gds.applications.algorithms.machinery.ProgressTrackerCreator;
import org.neo4j.gds.applications.algorithms.machinery.ProjectedAlgorithmEstimationService;
import org.neo4j.gds.applications.algorithms.machinery.RequestScopedDependencies;
import org.neo4j.gds.applications.algorithms.machinery.WriteContext;
import org.neo4j.gds.applications.algorithms.machinery.WriteNodePropertyService;
import org.neo4j.gds.applications.algorithms.machinery.WriteRelationshipService;
import org.neo4j.gds.applications.graphstorecatalog.ExportLocation;
import org.neo4j.gds.applications.graphstorecatalog.GraphCatalogApplications;
import org.neo4j.gds.applications.modelcatalog.ModelCatalogApplications;
import org.neo4j.gds.applications.modelcatalog.ModelRepository;
import org.neo4j.gds.applications.operations.FeatureTogglesRepository;
import org.neo4j.gds.configuration.DefaultsConfiguration;
import org.neo4j.gds.configuration.LimitsConfiguration;
import org.neo4j.gds.core.loading.GraphStoreCatalogService;
import org.neo4j.gds.core.utils.logging.GdsLoggers;
import org.neo4j.gds.domain.services.GloballyScopedDependencies;
import org.neo4j.gds.executor.MemoryEstimationContext;
import org.neo4j.gds.functions.FunctionsFacade;
import org.neo4j.gds.functions.LocalFunctionsFacade;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.memest.DatabaseGraphStoreEstimationService;
import org.neo4j.gds.memest.FictitiousGraphStoreEstimationService;
import org.neo4j.gds.memory.tracking.MemoryTracker;
import org.neo4j.gds.metrics.Metrics;
import org.neo4j.gds.metrics.algorithms.AlgorithmMetricsService;
import org.neo4j.gds.metrics.procedures.DeprecatedProceduresMetricService;
import org.neo4j.gds.metrics.telemetry.TelemetryLogger;
import org.neo4j.gds.modes.Modes;
import org.neo4j.gds.modes.shared.ConfigurationProductsFactory;
import org.neo4j.gds.procedures.algorithms.AlgorithmsProcedureFacade;
import org.neo4j.gds.procedures.algorithms.configuration.ConfigurationParser;
import org.neo4j.gds.procedures.algorithms.configuration.UserSpecificConfigurationParser;
import org.neo4j.gds.procedures.catalog.GraphCatalogProcedureFacade;
import org.neo4j.gds.procedures.modelcatalog.LocalModelCatalogProcedureFacade;
import org.neo4j.gds.procedures.modelcatalog.ModelCatalogProcedureFacade;
import org.neo4j.gds.procedures.operations.LocalOperationsProcedureFacade;
import org.neo4j.gds.procedures.operations.Neo4jIntegration;
import org.neo4j.gds.procedures.operations.OperationsProcedureFacade;
import org.neo4j.gds.procedures.pipelines.LocalPipelinesProcedureFacade;
import org.neo4j.gds.procedures.pipelines.PipelineRepository;
import org.neo4j.gds.procedures.pipelines.PipelinesProcedureFacade;
import org.neo4j.gds.projection.GraphStoreFactorySuppliers;
import org.neo4j.gds.transaction.TransactionCloseableResourceRegistry;
import org.neo4j.graphdb.GraphDatabaseService;
import org.neo4j.graphdb.Transaction;
import org.neo4j.kernel.api.KernelTransaction;

import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Function;

public class LocalGraphDataScienceProcedures implements GraphDataScienceProcedures {
    private final Log log;

    private final AlgorithmsProcedureFacade algorithmsProcedureFacade;
    private final FunctionsFacade functionsFacade;
    private final GraphCatalogProcedureFacade graphCatalogProcedureFacade;
    private final ModelCatalogProcedureFacade modelCatalogProcedureFacade;
    private final OperationsProcedureFacade operationsProcedureFacade;
    private final PipelinesProcedureFacade pipelinesProcedureFacade;

    private final DeprecatedProceduresMetricService deprecatedProceduresMetricService;

    /**
     * Keeping this package private to encourage use of @{@link GraphDataScienceProceduresBuilder}
     */
    LocalGraphDataScienceProcedures(
        Log log,
        AlgorithmsProcedureFacade algorithmsProcedureFacade,
        FunctionsFacade functionsFacade,
        GraphCatalogProcedureFacade graphCatalogProcedureFacade,
        ModelCatalogProcedureFacade modelCatalogProcedureFacade,
        OperationsProcedureFacade operationsProcedureFacade,
        PipelinesProcedureFacade pipelinesProcedureFacade,
        DeprecatedProceduresMetricService deprecatedProceduresMetricService
    ) {
        this.log = log;
        this.algorithmsProcedureFacade = algorithmsProcedureFacade;
        this.functionsFacade = functionsFacade;
        this.graphCatalogProcedureFacade = graphCatalogProcedureFacade;
        this.modelCatalogProcedureFacade = modelCatalogProcedureFacade;
        this.operationsProcedureFacade = operationsProcedureFacade;
        this.pipelinesProcedureFacade = pipelinesProcedureFacade;
        this.deprecatedProceduresMetricService = deprecatedProceduresMetricService;
    }

    public static GraphDataScienceProcedures create(
        GdsLoggers loggers,
        GloballyScopedDependencies globallyScopedDependencies,
        TelemetryLogger telemetryLogger,
        DefaultsConfiguration defaultsConfiguration,
        ExportLocation exportLocation,
        GraphCatalogProcedureFacadeFactory graphCatalogProcedureFacadeFactory,
        FeatureTogglesRepository featureTogglesRepository,
        GraphStoreFactorySuppliers graphStoreFactorySuppliers,
        LicenseDetails licenseDetails,
        LimitsConfiguration limitsConfiguration,
        MemoryGuard memoryGuard,
        MemoryEstimationContext memoryEstimationContext,
        Metrics metrics,
        ModelRepository modelRepository,
        PipelineRepository pipelineRepository,
        GraphDatabaseService graphDatabaseService,
        KernelTransaction kernelTransaction,
        ProcedureReturnColumns procedureReturnColumns,
        RequestScopedDependencies requestScopedDependencies,
        DependencyResolver dependencyResolver,
        Transaction procedureTransaction,
        WriteContext writeContext,
        Optional<Function<AlgorithmProcessingTemplate, AlgorithmProcessingTemplate>> algorithmProcessingTemplateDecorator,
        Optional<Function<AlgorithmProcessingFacade, AlgorithmProcessingFacade>> algorithmProcessingFacadeDecorator,
        Optional<Function<GraphCatalogApplications, GraphCatalogApplications>> graphCatalogApplicationsDecorator,
        Optional<Function<ModelCatalogApplications, ModelCatalogApplications>> modelCatalogApplicationsDecorator,
        MemoryTracker memoryTracker
    ) {
        var closeableResourceRegistry = new TransactionCloseableResourceRegistry(kernelTransaction);

        var databaseGraphStoreEstimationService = new DatabaseGraphStoreEstimationService(
            requestScopedDependencies.graphLoaderContext(),
            graphStoreFactorySuppliers,
            dependencyResolver
        );

        var databaseGraphStoreAlgorithmEstimationService = new DatabaseAlgorithmEstimationService(
            databaseGraphStoreEstimationService
        );

        var fictitiousAlgorithmEstimationService = new FictitiousAlgorithmEstimationService(
            new FictitiousGraphStoreEstimationService(graphStoreFactorySuppliers)
        );

        var algorithmEstimationTemplate = new AlgorithmEstimationTemplate(
            fictitiousAlgorithmEstimationService,
            databaseGraphStoreAlgorithmEstimationService,
            new ProjectedAlgorithmEstimationService(
                globallyScopedDependencies.graphStoreCatalogService()
            ),
            requestScopedDependencies
        );

        // in normal mode, we let rip and have no bound on concurrent work (other than algorithm concurrency)
        var executorService = Executors.newVirtualThreadPerTaskExecutor();

        var algorithmProcessingFacade = createAlgorithmProcessingFacade(
            algorithmProcessingFacadeDecorator,
            loggers,
            globallyScopedDependencies,
            telemetryLogger,
            memoryGuard,
            metrics,
            executorService
        );
        var algorithmProcessingTemplate = createAlgorithmProcessingTemplate(
            loggers.log(),
            telemetryLogger,
            algorithmProcessingTemplateDecorator,
            globallyScopedDependencies.graphStoreCatalogService(),
            memoryGuard,
            metrics.algorithmMetrics(),
            requestScopedDependencies
        );

        var progressTrackerCreator = ProgressTrackerCreator.construct(
            loggers.log(),
            loggers.loggerForProgressTracking(),
            requestScopedDependencies.correlationId(),
            requestScopedDependencies.taskRegistryFactory()
        );

        var mutateNodePropertyService = new MutateNodePropertyService(loggers.log());
        var mutateRelationshipService = new MutateRelationshipService(loggers.log());
        var synchroniser = Synchroniser.create(loggers.log());

        var applicationsFacade = ApplicationsFacade.create(
            loggers,
            globallyScopedDependencies,
            exportLocation,
            graphCatalogApplicationsDecorator,
            modelCatalogApplicationsDecorator,
            featureTogglesRepository,
            graphStoreFactorySuppliers,
            metrics.projectionMetrics(),
            requestScopedDependencies,
            writeContext,
            modelRepository,
            graphDatabaseService,
            procedureTransaction,
            progressTrackerCreator,
            algorithmEstimationTemplate,
            algorithmProcessingFacade,
            algorithmProcessingTemplate,
            mutateNodePropertyService,
            mutateRelationshipService,
            synchroniser
        );

        var configurationProductsFactory = ConfigurationProductsFactory.create(loggers.log());
        var writeRelationshipService = new WriteRelationshipService(
            loggers.log(),
            requestScopedDependencies,
            writeContext
        );
        var writeNodePropertyService = new WriteNodePropertyService(
            loggers.log(),
            requestScopedDependencies,
            writeContext
        );
        var modes = Modes.create(
            mutateNodePropertyService,
            mutateRelationshipService,
            writeNodePropertyService,
            writeRelationshipService,
            configurationProductsFactory,
            synchroniser,
            applicationsFacade,
            requestScopedDependencies.terminationFlag()
        );

        // merge these two
        var configurationParser = new ConfigurationParser(defaultsConfiguration, limitsConfiguration);
        var userSpecificConfigurationParser = new UserSpecificConfigurationParser(
            configurationParser,
            requestScopedDependencies.user()
        );

        var algorithmsProcedureFacade = AlgorithmsProcedureFacadeFactory.create(
            userSpecificConfigurationParser,
            requestScopedDependencies,
            kernelTransaction,
            applicationsFacade,
            modes,
            procedureReturnColumns,
            algorithmEstimationTemplate
        );

        var functionsFacade = new LocalFunctionsFacade(kernelTransaction, requestScopedDependencies);

        var graphCatalogProcedureFacade = graphCatalogProcedureFacadeFactory.createGraphCatalogProcedureFacade(
            applicationsFacade,
            graphDatabaseService,
            kernelTransaction,
            procedureTransaction,
            requestScopedDependencies,
            writeContext,
            procedureReturnColumns,
            memoryTracker
        );

        var modelCatalogProcedureFacade = new LocalModelCatalogProcedureFacade(applicationsFacade);

        var neo4jIntegration = new Neo4jIntegration(licenseDetails);
        var operationsProcedureFacade = new LocalOperationsProcedureFacade(applicationsFacade, neo4jIntegration);

        var pipelinesProcedureFacade = LocalPipelinesProcedureFacade.create(
            loggers,
            globallyScopedDependencies,
            modelRepository,
            pipelineRepository,
            closeableResourceRegistry,
            memoryEstimationContext,
            metrics,
            procedureReturnColumns,
            requestScopedDependencies,
            writeContext,
            progressTrackerCreator,
            algorithmsProcedureFacade,
            algorithmEstimationTemplate,
            algorithmProcessingTemplate
        );

        return new GraphDataScienceProceduresBuilder(loggers.log())
            .with(algorithmsProcedureFacade)
            .with(functionsFacade)
            .with(graphCatalogProcedureFacade)
            .with(modelCatalogProcedureFacade)
            .with(operationsProcedureFacade)
            .with(pipelinesProcedureFacade)
            .with(metrics.deprecatedProcedures())
            .build();
    }

    public Log log() {
        return log;
    }

    public AlgorithmsProcedureFacade algorithms() {
        return algorithmsProcedureFacade;
    }

    @Override
    public FunctionsFacade functions() {
        return functionsFacade;
    }

    public GraphCatalogProcedureFacade graphCatalog() {
        return graphCatalogProcedureFacade;
    }

    public ModelCatalogProcedureFacade modelCatalog() {
        return modelCatalogProcedureFacade;
    }

    public OperationsProcedureFacade operations() {
        return operationsProcedureFacade;
    }

    public PipelinesProcedureFacade pipelines() {
        return pipelinesProcedureFacade;
    }

    public DeprecatedProceduresMetricService deprecatedProcedures() {
        return deprecatedProceduresMetricService;
    }

    private static AlgorithmProcessingTemplate createAlgorithmProcessingTemplate(
        Log log,
        TelemetryLogger telemetryLogger,
        Optional<Function<AlgorithmProcessingTemplate, AlgorithmProcessingTemplate>> algorithmProcessingTemplateDecorator,
        GraphStoreCatalogService graphStoreCatalogService,
        MemoryGuard memoryGuard,
        AlgorithmMetricsService algorithmMetricsService,
        RequestScopedDependencies requestScopedDependencies
    ) {
        var algorithmProcessingTemplate = DefaultAlgorithmProcessingTemplate.create(
            log,
            algorithmMetricsService,
            telemetryLogger,
            graphStoreCatalogService,
            memoryGuard,
            requestScopedDependencies
        );

        if (algorithmProcessingTemplateDecorator.isEmpty()) return algorithmProcessingTemplate;

        return algorithmProcessingTemplateDecorator.get().apply(algorithmProcessingTemplate);
    }

    private static AlgorithmProcessingFacade createAlgorithmProcessingFacade(
        Optional<Function<AlgorithmProcessingFacade, AlgorithmProcessingFacade>> decorator,
        GdsLoggers loggers,
        GloballyScopedDependencies globallyScopedDependencies,
        TelemetryLogger telemetryLogger,
        MemoryGuard memoryGuard,
        Metrics metrics,
        ExecutorService executorService
    ) {
        var facade = DefaultAlgorithmProcessingFacade.create(
            loggers.log(),
            globallyScopedDependencies.graphStoreCatalogService(),
            executorService,
            memoryGuard,
            metrics.algorithmMetrics(),
            telemetryLogger
        );

        if (decorator.isEmpty()) return facade;

        return decorator.get().apply(facade);
    }
}
