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
package org.neo4j.gds.core.loading.validation;

import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.TranslatedInputNodes;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.config.ConfigNodesValidations;

import java.util.Collection;

import static org.neo4j.gds.config.ConfigNodesValidations.nodesNotNegative;

public class SourceNodesValidation implements GraphLoadedETL {
    private static final String SOURCE_NODES_KEY = "sourceNodes";

    private final TranslatedInputNodes sourceNodes;

    public SourceNodesValidation(TranslatedInputNodes sourceNodes) {
        this.sourceNodes = sourceNodes;
    }

    @Override
    public void onGraphLoaded(
        GraphStore graphStore,
        Collection<NodeLabel> selectedLabels,
        Graph graph,
        NodeTranslator nodeTranslator
    ) {
        nodesNotNegative(sourceNodes.inputNodes(), SOURCE_NODES_KEY);

        ConfigNodesValidations.nodesExistInGraph(
            graphStore,
            selectedLabels,
            sourceNodes,
            SOURCE_NODES_KEY
        );
    }
}
