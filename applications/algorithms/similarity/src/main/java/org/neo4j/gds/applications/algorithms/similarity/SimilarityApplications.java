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
package org.neo4j.gds.applications.algorithms.similarity;

import org.neo4j.gds.applications.algorithms.execution.LaunchConvenience;
import org.neo4j.gds.applications.algorithms.machinery.AlgorithmEstimationTemplate;
import org.neo4j.gds.applications.algorithms.machinery.ProgressTrackerCreator;
import org.neo4j.gds.applications.algorithms.machinery.RequestScopedDependencies;

public final class SimilarityApplications {
    private final SimilarityEstimations estimations;
    private final InstrumentedSimilarityAlgorithms algorithms;

    private SimilarityApplications(
        SimilarityEstimations estimations,
        InstrumentedSimilarityAlgorithms algorithms
    ) {
        this.estimations = estimations;
        this.algorithms = algorithms;
    }

    public static SimilarityApplications create(
        RequestScopedDependencies requestScopedDependencies,
        AlgorithmEstimationTemplate algorithmEstimationTemplate,
        ProgressTrackerCreator progressTrackerCreator,
        LaunchConvenience launchConvenience
    ) {
        var estimations = new SimilarityEstimations(algorithmEstimationTemplate);

        var algorithms = InstrumentedSimilarityAlgorithms.create(
            estimations,
            launchConvenience,
            progressTrackerCreator,
            requestScopedDependencies.terminationFlag()
        );

        return new SimilarityApplications(estimations, algorithms);
    }

    public SimilarityEstimations estimate() {
        return estimations;
    }

    public InstrumentedSimilarityAlgorithms algorithms() {
        return algorithms;
    }
}
