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
package org.neo4j.gds.similarity;

import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.api.GraphStore;
import org.neo4j.gds.api.nodes.LabelInformation;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.similarity.filtering.NodeFilter;

import java.util.Collection;

/**
 * A {@code NodeFilterSpec} is a partially constructed {@link org.neo4j.gds.similarity.filtering.NodeFilter}. Because we cannot fully construct the
 * {@link org.neo4j.gds.similarity.filtering.NodeFilter} from user inputs alone, we parse and validate what we can, and prepare for completing the
 * construction once the rest is available.
 *
 * There are two types of node filters: ones based on a list of node IDs, and ones based on labels.
 * There are therefore two types of node filter specs, accordingly.
 *
 * The spec is created using {@code org.neo4j.gds.similarity.filtering.NodeFilterSpecFactory.create(Object);}
 * and the {@link org.neo4j.gds.similarity.filtering.NodeFilter} is then created
 * using {@link NodeFilterSpec#toNodeFilter(org.neo4j.gds.api.nodes.NodeTranslator, org.neo4j.gds.api.nodes.LabelInformation)}.
 */
public interface NodeFilterSpec {
    NodeFilter toNodeFilter(NodeTranslator nodeTranslator, LabelInformation labelInformation);

    NodeFilterSpec noOp = new NodeFilterSpec() {
        @Override
        public NodeFilter toNodeFilter(NodeTranslator nodeTranslator, LabelInformation labelInformation) {
            return NodeFilter.ALLOW_EVERYTHING;
        }

        @Override
        public String render() {
            return "NodeFilter[NoOp]";
        }

        @Override
        public void validate(GraphStore graphStore, Collection<NodeLabel> selectedLabels, String nodeFilterType) {}
    };

    String render();

    void validate(GraphStore graphStore, Collection<NodeLabel> selectedLabels, String nodeFilterType) throws IllegalArgumentException;
}
