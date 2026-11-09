/*
 * Copyright (c) "Neo4j"
 * Neo4j Sweden AB [http://neo4j.com]
 * This file contains proprietary code that is only available via a commercial license from Neo4j.
 * For more information, see https://neo4j.com/contact-us/
 */
package org.neo4j.gds.modes.stream;

import org.neo4j.gds.api.GraphName;
import org.neo4j.gds.applications.algorithms.execution.ConfigurationProductsFactory;
import org.neo4j.gds.applications.algorithms.execution.machinery.Synchroniser;
import org.neo4j.gds.applications.algorithms.machinery.StreamResultBuilder;
import org.neo4j.gds.applications.algorithms.machinery.StreamResultRenderer;
import org.neo4j.gds.applications.algorithms.pathfinding.InstrumentedPathFindingAlgorithms;
import org.neo4j.gds.applications.algorithms.pathfinding.PathFindingConfigurationConversions;
import org.neo4j.gds.steiner.SteinerTreeBaseConfig;
import org.neo4j.gds.steiner.SteinerTreeResult;

import java.util.Optional;
import java.util.stream.Stream;

public final class PathFindingStreamMode {
    private final PathFindingConfigurationConversions configurationConversions;
    private final Synchroniser synchroniser;
    private final InstrumentedPathFindingAlgorithms instrumentedPathFindingAlgorithms;

    private PathFindingStreamMode(
        PathFindingConfigurationConversions configurationConversions,
        Synchroniser synchroniser,
        InstrumentedPathFindingAlgorithms instrumentedPathFindingAlgorithms
    ) {
        this.configurationConversions = configurationConversions;
        this.synchroniser = synchroniser;
        this.instrumentedPathFindingAlgorithms = instrumentedPathFindingAlgorithms;
    }

    public static PathFindingStreamMode create(
        ConfigurationProductsFactory configurationProductsFactory,
        Synchroniser synchroniser,
        InstrumentedPathFindingAlgorithms instrumentedPathFindingAlgorithms
    ) {
        var configurationConversions = new PathFindingConfigurationConversions(configurationProductsFactory);

        return new PathFindingStreamMode(
            configurationConversions,
            synchroniser,
            instrumentedPathFindingAlgorithms
        );
    }

    public <RESULT> Stream<RESULT> steinerTree(
        GraphName graphName,
        SteinerTreeBaseConfig configuration,
        StreamResultBuilder<SteinerTreeResult, RESULT> resultBuilder
    ) {
        return synchroniser.synchronise(
            () -> instrumentedPathFindingAlgorithms.steinerTree(
                graphName,
                configurationConversions.steinerTree(configuration),
                Optional.empty(),
                new StreamResultRenderer<>(resultBuilder)
            )
        );
    }
}
