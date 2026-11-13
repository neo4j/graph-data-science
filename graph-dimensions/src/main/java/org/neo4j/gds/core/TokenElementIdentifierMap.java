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

import com.carrotsearch.hppc.IntHashSet;
import com.carrotsearch.hppc.IntObjectHashMap;
import com.carrotsearch.hppc.IntObjectMap;
import com.carrotsearch.hppc.IntSet;
import com.carrotsearch.hppc.ObjectIntHashMap;
import com.carrotsearch.hppc.ObjectIntMap;
import com.carrotsearch.hppc.cursors.ObjectCursor;
import org.neo4j.gds.ElementIdentifier;
import org.neo4j.gds.NodeLabel;
import org.neo4j.gds.RelationshipType;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.neo4j.gds.core.GraphDimensions.ANY_LABEL;
import static org.neo4j.gds.core.GraphDimensions.ANY_RELATIONSHIP_TYPE;

public record TokenElementIdentifierMap<T extends ElementIdentifier>(IntObjectMap<List<T>> mappings, int allToken) {

    public boolean hasOnlyAllToken() { return mappings.size() == 1 && mappings.containsKey(allToken); }

    /**
     * @return The element identifier tokens mapped by this instance. The {@code allToken} or "ANY_" token is
     *     treated special: if it is the only token, an empty token set is returned. If it is present together with
     *     some other token, then both are returned.
     */
    public IntSet tokens() {
        return hasOnlyAllToken() ? new IntHashSet() : new IntHashSet(mappings.keys());
    }

    public boolean hasToken(int token) {
        return mappings.containsKey(token);
    }

    public Set<T> elements() {
        Set<T> result = new HashSet<>();
        for (ObjectCursor<List<T>> it : mappings.values()) {
            result.addAll(it.value);
        }
        return result;
    }

    public Set<T> elementsForAllToken() {
        Set<T> result = new HashSet<>();
        for (var it : mappings) {
            if (it.key == allToken) result.addAll(it.value);
        }
        return result;
    }

    public ObjectIntMap<T> elementToTokenMap() {
        var elementToTokenMap = new ObjectIntHashMap<T>();
        for (var mapping : mappings) {
            for (var it : mapping.value) {
                elementToTokenMap.put(it, mapping.key);
            }
        }
        return elementToTokenMap;
    }

    public boolean isEmpty() {
        return mappings.isEmpty();
    }

    public static Builder<RelationshipType> builderForRelationshipTypeTokenMap() {
        return new Builder<>(ANY_RELATIONSHIP_TYPE);
    }

    public static Builder<NodeLabel> builderForNodeLabelTokenMap() {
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

        public void put(int key, Collection<T> value) {
            if (!this.mappings.containsKey(key)) {
                this.mappings.put(key, new ArrayList<>());
            }
            this.mappings.get(key).addAll(value);
        }

        public TokenElementIdentifierMap<T> build() {
            return new TokenElementIdentifierMap<>(mappings, allToken);
        }
    }
}
