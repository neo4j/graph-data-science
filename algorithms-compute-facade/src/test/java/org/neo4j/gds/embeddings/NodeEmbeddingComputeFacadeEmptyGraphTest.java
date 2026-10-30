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
package org.neo4j.gds.embeddings;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.async.AsyncAlgorithmCaller;
import org.neo4j.gds.core.JobId;
import org.neo4j.gds.core.loading.GraphResources;
import org.neo4j.gds.embeddings.node2vec.Node2VecParameters;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.progress.tracking.ProgressTrackerFactory;
import org.neo4j.gds.termination.TerminationFlag;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Answers.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class NodeEmbeddingComputeFacadeEmptyGraphTest {
    @Mock
    private Graph graph;

    @Mock
    private ProgressTrackerFactory progressTrackerFactoryMock;

    @Mock
    private AsyncAlgorithmCaller algorithmCallerMock;

    @Mock
    private JobId jobIdMock;

    private NodeEmbeddingComputeFacade facade;

    @BeforeEach
    void setUp() {
        when(graph.isEmpty()).thenReturn(true);
        facade = new NodeEmbeddingComputeFacade(
            Log.noOpLog(),
            algorithmCallerMock,
            progressTrackerFactoryMock
        );
    }

    @Test
    void node2Vec() {
        var graphResources = new GraphResources(null, graph, null);

        var parameters = mock(Node2VecParameters.class, RETURNS_DEEP_STUBS);
        when(parameters.trainParameters().embeddingDimension()).thenReturn(128);

        var future = facade.node2Vec(
            graphResources,
            parameters,
            jobIdMock,
            true,
            TerminationFlag.RUNNING_TRUE
        );
        var result = future.join();
        var algorithmResult = result.result();
        assertThat(algorithmResult.embeddings().size()).isZero();
        assertThat(algorithmResult.lossPerIteration()).isEmpty();
        // the dimension comes from the configuration, so an empty graph still yields a vector-typed result
        assertThat(algorithmResult.embeddingDimension()).isEqualTo(128);

        verifyNoInteractions(progressTrackerFactoryMock);
        verifyNoInteractions(algorithmCallerMock);
    }

}
