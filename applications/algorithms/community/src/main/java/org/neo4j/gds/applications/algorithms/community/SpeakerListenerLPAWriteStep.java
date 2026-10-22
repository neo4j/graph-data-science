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
package org.neo4j.gds.applications.algorithms.community;

import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.ResultStore;
import org.neo4j.gds.api.properties.nodes.NodePropertyValues;
import org.neo4j.gds.api.properties.nodes.NodePropertyValuesAdapter;
import org.neo4j.gds.applications.algorithms.machinery.Label;
import org.neo4j.gds.applications.algorithms.machinery.WriteNodePropertyService;
import org.neo4j.gds.applications.algorithms.machinery.WriteStep;
import org.neo4j.gds.applications.algorithms.metadata.NodePropertiesWritten;
import org.neo4j.gds.beta.pregel.PregelResult;
import org.neo4j.gds.core.JobId;
import org.neo4j.gds.sllpa.SpeakerListenerLPA;
import org.neo4j.gds.sllpa.SpeakerListenerLPAWriteConfig;

class SpeakerListenerLPAWriteStep implements WriteStep<PregelResult, NodePropertiesWritten> {
    private final WriteNodePropertyService writeNodePropertyService;
    private final SpeakerListenerLPAWriteConfig configuration;
    private final Label label;

    SpeakerListenerLPAWriteStep(
        WriteNodePropertyService writeNodePropertyService,
        SpeakerListenerLPAWriteConfig configuration,
        Label label
    ) {
        this.writeNodePropertyService = writeNodePropertyService;
        this.configuration = configuration;
        this.label = label;
    }

    @Override
    public NodePropertiesWritten execute(
        Graph graph,
        GraphStore graphStore,
        ResultStore resultStore,
        PregelResult result,
        JobId jobId
    ) {
        return writeNodePropertyService.perform(
            graphStore.nodeTranslator(graph.rootNodeMapping()),
            graph.availableNodeLabels(),
            graphStore,
            resultStore,
            configuration,
            label,
            jobId,
            nodePropertyValues(result)
        );
    }

    private NodePropertyValues nodePropertyValues(PregelResult pregelResult){
        return NodePropertyValuesAdapter.adapt(pregelResult.nodeValues().longArrayProperties(SpeakerListenerLPA.LABELS_PROPERTY));
    }
}
