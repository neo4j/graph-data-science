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
package org.neo4j.gds.procedures.algorithms.pathfinding.stubs;

import org.neo4j.gds.applications.algorithms.machinery.MemoryEstimateResult;
import org.neo4j.gds.applications.algorithms.pathfinding.MaxFlowEstimationParameters;
import org.neo4j.gds.applications.algorithms.pathfinding.MinCostMaxFlowEstimationParameters;
import org.neo4j.gds.applications.algorithms.pathfinding.PathFindingAlgorithmsEstimationModeBusinessFacade;
import org.neo4j.gds.mcmf.MCMFMutateConfig;
import org.neo4j.gds.mem.MemoryEstimation;
import org.neo4j.gds.modes.mutate.PathFindingMutateMode;
import org.neo4j.gds.procedures.algorithms.pathfinding.MCMFMutateResult;
import org.neo4j.gds.procedures.algorithms.stubs.GenericStub;

import java.util.Map;
import java.util.stream.Stream;

public class LocalMCMFMutateStub implements MCMFMutateStub {
    private final GenericStub genericStub;
    private final PathFindingMutateMode mutateMode;
    private final PathFindingAlgorithmsEstimationModeBusinessFacade estimationModeBusinessFacade;

    public LocalMCMFMutateStub(
        GenericStub genericStub,
        PathFindingMutateMode mutateMode,
        PathFindingAlgorithmsEstimationModeBusinessFacade estimationModeBusinessFacade
    ) {
        this.genericStub = genericStub;
        this.mutateMode = mutateMode;
        this.estimationModeBusinessFacade = estimationModeBusinessFacade;
    }
    @Override
    public MCMFMutateConfig parseConfiguration(Map<String, Object> configuration) {
        return genericStub.parseConfiguration(MCMFMutateConfig::of, configuration);
    }

    @Override
    public MemoryEstimation getMemoryEstimation(String username, Map<String, Object> rawConfiguration) {
        return genericStub.getMemoryEstimation(
            rawConfiguration,
            MCMFMutateConfig::of,
            configuration -> {
                var estimationParameters = new MaxFlowEstimationParameters(
                    configuration.sourceNodes().size(),
                    configuration.targetNodes().size(),
                    configuration.useGapRelabelling(),
                    configuration.nodeCapacityProperty().isPresent()
                );

                return estimationModeBusinessFacade.maxFlow(estimationParameters);
            }
        );
    }

    @Override
    public Stream<MemoryEstimateResult> estimate(Object graphName, Map<String, Object> rawConfiguration) {
        return genericStub.estimate(
            graphName,
            rawConfiguration,
            MCMFMutateConfig::of,
            configuration -> {
                var estimationParameters = new MinCostMaxFlowEstimationParameters(
                    configuration.sourceNodes().size(),
                    configuration.targetNodes().size(),
                    configuration.nodeCapacityProperty().isPresent()
                );

                return estimationModeBusinessFacade.minCostMaxFlow(estimationParameters);
            }
        );
    }

    @Override
    public Stream<MCMFMutateResult> execute(String graphName, Map<String, Object> configuration) {
        var resultBuilder = new MCMFResultBuilderForMutateMode();

        return genericStub.execute(
            graphName,
            configuration,
            MCMFMutateConfig::of,
            mutateMode::minCostMaxFlow,
            resultBuilder
        );
    }
}
