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
package org.neo4j.gds.core.loading;

import org.neo4j.gds.api.nodes.NodeStore;
import org.neo4j.gds.api.nodes.NodeTranslator;
import org.neo4j.gds.core.IdentityNodeTranslator;
import org.neo4j.gds.core.concurrency.Concurrency;

import java.util.concurrent.atomic.LongAdder;

/**
 * Builds a {@link NodeStore} backed by an {@link IdentityNodeTranslator}. Only counts the
 * inserted nodes, so the inserted ids must already form the dense id space {@code 0..n-1}.
 */
public final class IdentityNodeTranslatorBuilder implements NodeTranslatorBuilder {

    public static final String ID = "identity";

    private final LongAdder nodeCount;

    public IdentityNodeTranslatorBuilder() {
        this.nodeCount = new LongAdder();
    }

    @Override
    public NodeTranslatorAllocator allocate(int batchLength) {
        return new NodeTranslatorAllocator() {
            @Override
            public int allocatedSize() {
                return batchLength;
            }

            @Override
            public void insert(long[] nodeIds) {
                nodeCount.add(batchLength);
            }
        };
    }

    @Override
    public NodeTranslator build(long highestNodeId, Concurrency concurrency) {
        var nodeCount = this.nodeCount.longValue();
        return new IdentityNodeTranslator(nodeCount);
    }
}
