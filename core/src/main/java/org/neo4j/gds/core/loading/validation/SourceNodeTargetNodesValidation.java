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

import org.apache.commons.lang3.tuple.Pair;
import org.neo4j.gds.InputNodes;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.api.Graph;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodes.NodeTranslator;

import java.util.Collection;
import java.util.function.Function;

public class SourceNodeTargetNodesValidation implements GraphLoadedETL {
    private final Function<NodeTranslator, Pair<Long, InputNodes>> parameterTranslationAndSelection;

    public SourceNodeTargetNodesValidation(Function<NodeTranslator, Pair<Long, InputNodes>> parameterTranslationAndSelection) {
        this.parameterTranslationAndSelection = parameterTranslationAndSelection;
    }

    @Override
    public void onGraphLoaded(GraphStore graphStore, Collection<NodeLabel> labels, Graph graph) {
        var parameters = parameterTranslationAndSelection.apply(graph);

        SourceNodeRequirement.verifySourceNode(graphStore, labels, parameters.getLeft());

        TargetNodesRequirement.verifyTargetNodes(graphStore, labels, parameters.getRight());
    }
}
