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
package org.neo4j.gds.projection;

import com.carrotsearch.hppc.IntHashSet;
import com.carrotsearch.hppc.IntObjectHashMap;
import com.carrotsearch.hppc.IntObjectMap;
import com.carrotsearch.hppc.IntSet;
import org.neo4j.gds.ElementIdentifier;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.RelationshipType;

import java.util.ArrayList;
import java.util.List;

import static org.neo4j.gds.core.GraphDimensions.ANY_LABEL;
import static org.neo4j.gds.core.GraphDimensions.ANY_RELATIONSHIP_TYPE;

public final class TokenElementIdentifierMap<T extends ElementIdentifier> {
    private final IntObjectMap<List<T>> mappings;
    private final boolean hasOnlyAllTokens;

    private TokenElementIdentifierMap(IntObjectMap<List<T>> mappings, boolean hasOnlyAllTokens) {
        this.mappings = mappings;
        this.hasOnlyAllTokens = hasOnlyAllTokens;
    }

    /**
     * @return The element identifier tokens mapped by this instance. The {@code allToken} or "ANY_" token is
     *     treated special: if it is the only token, an empty token set is returned. If it is present together with
     *     some other token, then both are returned.
     */
    IntSet tokens() {
        if (hasOnlyAllTokens) return new IntHashSet();
        return new IntHashSet(mappings.keys());
    }

    IntObjectMap<List<T>> mappings() {
        return this.mappings;
    }

    boolean hasOnlyAllTokens() {
        return hasOnlyAllTokens;
    }

    static Builder<RelationshipType> builderForRelationshipTypeTokenMap() {
        return new Builder<>(ANY_RELATIONSHIP_TYPE);
    }

    static Builder<NodeLabel> builderForNodeLabelTokenMap() {
        return new Builder<>(ANY_LABEL);
    }

    public static class Builder<T extends ElementIdentifier> {
        private final int allToken;
        private final IntObjectMap<List<T>> mappings;

        Builder(int allToken) {
            this.allToken = allToken;
            this.mappings = new IntObjectHashMap<>();
        }

        public void put(int key, T value) {
            if (!this.mappings.containsKey(key)) {
                this.mappings.put(key, new ArrayList<>());
            }
            this.mappings.get(key).add(value);
        }

        public TokenElementIdentifierMap<T> build() {
            var hasOnlyAllTokens = mappings.containsKey(allToken) && mappings.size() == 1;
            return new TokenElementIdentifierMap<>(mappings, hasOnlyAllTokens);
        }
    }
}
