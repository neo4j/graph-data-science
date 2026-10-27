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
package org.neo4j.gds.indirectExposure;

import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.api.properties.nodes.LongNodePropertyValues;
import org.neo4j.gds.api.properties.nodes.NodePropertyValues;
import org.neo4j.gds.api.properties.nodes.NodePropertyValuesAdapter;
import org.neo4j.gds.collections.ha.HugeDoubleArray;
import org.neo4j.gds.collections.ha.HugeLongArray;

/**
 * {@code roots} and {@code parents} hold internal node ids, or -1 for nodes
 * that are not exposed. Use {@link #rootValues(NodeTranslator)} and
 * {@link #parentValues(NodeTranslator)} to read them as original node ids.
 */
public record IndirectExposureResult(
    HugeDoubleArray exposures,
    HugeLongArray roots,
    HugeLongArray parents,
    HugeLongArray hops,
    int iterations,
    boolean didConverge
) {
    public NodePropertyValues exposureValues() {
        return NodePropertyValuesAdapter.adapt(exposures);
    }

    public NodePropertyValues hopValues() {
        return NodePropertyValuesAdapter.adapt(hops);
    }

    public NodePropertyValues parentValues(NodeTranslator nodeTranslator) {
        return originalIdValues(parents, nodeTranslator);
    }

    public NodePropertyValues rootValues(NodeTranslator nodeTranslator) {
        return originalIdValues(roots, nodeTranslator);
    }

    private static NodePropertyValues originalIdValues(HugeLongArray internalIds, NodeTranslator nodeTranslator) {
        var undefined = IndirectExposureComputation.UNDEFINED.longValue();
        return new LongNodePropertyValues() {
            @Override
            public long longValue(long nodeId) {
                var internalId = internalIds.get(nodeId);
                return internalId == undefined ? undefined : nodeTranslator.toOriginalNodeId(internalId);
            }

            @Override
            public long nodeCount() {
                return internalIds.size();
            }
        };
    }

    public static IndirectExposureResult EMPTY = new IndirectExposureResult(
        HugeDoubleArray.newArray(0),
        HugeLongArray.newArray(0),
        HugeLongArray.newArray(0),
        HugeLongArray.newArray(0),
        0,
        false
    );
}
