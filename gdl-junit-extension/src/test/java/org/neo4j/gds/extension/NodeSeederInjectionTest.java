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
package org.neo4j.gds.extension;

import org.junit.jupiter.api.Test;
import org.neo4j.gds.api.nodes.NodeSeeder;

import static org.assertj.core.api.Assertions.assertThat;

@GdlExtension
class NodeSeederInjectionTest {

    @GdlGraph(idOffset = 1337)
    private static final String GRAPH = "(a)-[:REL]->(b)";

    @GdlGraph(graphNamePrefix = "other", idOffset = 42)
    private static final String OTHER_GRAPH = "(a)-[:REL]->(b)";

    @Inject
    private NodeSeeder nodeSeeder;

    @Inject
    private MappedIdFunction mappedIdFunction;

    @Inject
    private NodeSeeder otherNodeSeeder;

    @Inject
    private MappedIdFunction otherMappedIdFunction;

    @Test
    void shouldInjectNodeSeeder() {
        assertThat(nodeSeeder.seedValue(mappedIdFunction.of("a"))).isEqualTo(1337);
        assertThat(nodeSeeder.seedValue(mappedIdFunction.of("b"))).isEqualTo(1338);
    }

    @Test
    void shouldInjectNodeSeederWithPrefix() {
        assertThat(otherNodeSeeder.seedValue(otherMappedIdFunction.of("a"))).isEqualTo(42);
        assertThat(otherNodeSeeder.seedValue(otherMappedIdFunction.of("b"))).isEqualTo(43);
    }
}
