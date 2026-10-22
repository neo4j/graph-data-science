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
package org.neo4j.gds.pagerank;

import org.neo4j.gds.InputNodes;
import org.neo4j.gds.annotation.Configuration;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.beta.pregel.Partitioning;
import org.neo4j.gds.beta.pregel.PregelConfig;
import org.neo4j.gds.config.SourceNodesWithPropertiesConfig;
import org.neo4j.gds.config.ToleranceConfig;
import org.neo4j.gds.scaling.ScalerFactory;
import org.neo4j.gds.scaling.ScalerType;

@Configuration("RankConfigImpl")
public interface RankConfig extends
    PregelConfig,
    ToleranceConfig,
    SourceNodesWithPropertiesConfig
{
    @Configuration.ConvertWith(method = "org.neo4j.gds.config.SourceNodesWithPropertiesConfig.SourceNodesFactory#parse")
    @Configuration.ToMapValue("org.neo4j.gds.config.SourceNodesWithPropertiesConfig.SourceNodesFactory#toMapOutput")
    default InputNodes sourceNodes() {
        return InputNodes.EMPTY_INPUT_NODES;
    }

    @Configuration.Ignore
    default RankParameters toRankParameters(NodeTranslator nodeTranslator) {
        return new RankParameters(sourceNodes().translate(nodeTranslator));
    }

    @Override
    @Configuration.DoubleRange(min = 0D)
    default double tolerance() {
        return 1E-7;
    }

    @Override
    @Configuration.IntegerRange(min = 1)
    default int maxIterations() {
        return 20;
    }

    @Configuration.ConvertWith(method = "org.neo4j.gds.scaling.ScalerParser#parse")
    @Configuration.ToMapValue("org.neo4j.gds.scaling.ScalerFactory#toString")
    default ScalerFactory scaler() {
        return ScalerFactory.of(ScalerType.None);
    }

    @Override
    @Configuration.Ignore
    default boolean isAsynchronous() {
        return false;
    }

    @Override
    @Configuration.Ignore
    default Partitioning partitioning() {
        return Partitioning.AUTO;
    }
}
