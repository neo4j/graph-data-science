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

public class TargetNodesValidation implements GraphLoadedETL {
    private static final String TARGET_NODES_KEY = "targetNodes";

    private final TranslatedInputNodes targetNodes;

    public TargetNodesValidation(TranslatedInputNodes targetNodes) {
        this.targetNodes = targetNodes;
    }

    @Override
    public void onGraphLoaded(
        GraphStore graphStore,
        Collection<NodeLabel> selectedLabels,
        Graph graph,
        NodeTranslator nodeTranslator
    ) {
        verifyTargetNodes(graphStore, selectedLabels, targetNodes);
    }

    static void verifyTargetNodes(
        GraphStore graphStore,
        Collection<NodeLabel> selectedLabels,
        TranslatedInputNodes targetNodes
    ) {
        nodesNotNegative(targetNodes.inputNodes(), TARGET_NODES_KEY);

        ConfigNodesValidations.nodesExistInGraph(
            graphStore,
            selectedLabels,
            targetNodes,
            TARGET_NODES_KEY
        );
    }
}
