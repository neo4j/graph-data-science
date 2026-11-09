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
package org.neo4j.gds.core;

import com.carrotsearch.hppc.BitSet;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.loading.FilteredIdMapFactory;
import org.neo4j.gds.core.loading.NodeTranslatorBuilder;
import org.neo4j.gds.mem.MemoryEstimation;

import java.util.Optional;

public interface IdMapBehavior {
    NodeTranslatorBuilder create(
        Concurrency concurrency,
        Optional<Long> maxOriginalId,
        Optional<Long> nodeCount
    );

    /**
     * Attempts to create an IdMapBuilder identified by the given id.
     * <p>
     * If the id is not recognized, we fall back to the default behavior
     * using {@link #create(org.neo4j.gds.core.concurrency.Concurrency, Optional, Optional)}.
     *
     * @param id the id of the IdMapBuilder to create
     */
    NodeTranslatorBuilder create(
        String id,
        Concurrency concurrency,
        Optional<Long> maxOriginalId,
        Optional<Long> nodeCount
    );

    MemoryEstimation memoryEstimation();

    /**
     * Builds the filtered node translator over {@code unionBitSet} (the selected subset of a
     * root translator's dense mapped id space). The community default is array-backed;
     * enterprise overrides this to produce a denser bit-set-backed translator.
     */
    default NodeTranslator filteredNodeTranslator(BitSet unionBitSet, long rootNodeCount, Concurrency concurrency) {
        return FilteredIdMapFactory.arrayBasedTranslator(unionBitSet, rootNodeCount, concurrency);
    }
}
