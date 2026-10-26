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
package org.neo4j.gds.paths.dijkstra;

import org.neo4j.gds.TranslatedInputNode;
import org.neo4j.gds.TranslatedInputNodes;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.Optional;

public class DijkstraFactory {

    public static Dijkstra sourceTarget(
        Graph graph,
        TranslatedInputNode sourceNode,
        TranslatedInputNodes targetsList,
        boolean trackRelationships,
        Optional<Dijkstra.HeuristicFunction> heuristicFunction,
        ProgressTracker progressTracker,
        TerminationFlag terminationFlag
    ) {
        return new Dijkstra(
            graph,
            sourceNode,
            Targets.of(targetsList),
            trackRelationships,
            heuristicFunction,
            progressTracker,
            terminationFlag
        );
    }

    /**
     * Configure Dijkstra to compute all single-source shortest path.
     */
    public static Dijkstra singleSource(
        Graph graph,
        TranslatedInputNode sourceNode,
        boolean trackRelationships,
        Optional<Dijkstra.HeuristicFunction> heuristicFunction,
        ProgressTracker progressTracker,
        TerminationFlag terminationFlag
    ) {
        return new Dijkstra(
            graph,
            sourceNode,
            new AllTargets(),
            trackRelationships,
            heuristicFunction,
            progressTracker,
            terminationFlag
        );
    }
}
