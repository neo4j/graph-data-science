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
package org.neo4j.gds.applications.algorithms.execution.machinery;

import org.neo4j.gds.logging.Log;

import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

/**
 * Given we have an asynchronous backend,
 * the first thing we need is a way to make the asynchronous calls synchronous again,
 * because plugin
 */
public final class Synchroniser {
    private final CompletionConvenience completionConvenience;

    private Synchroniser(CompletionConvenience completionConvenience) {
        this.completionConvenience = completionConvenience;
    }

    public static Synchroniser create(Log log) {
        var completionConvenience = new CompletionConvenience(log);

        return new Synchroniser(completionConvenience);
    }

    public <RESULT> RESULT synchronise(Supplier<CompletableFuture<RESULT>> supplier) {
        var future = supplier.get();

        return completionConvenience.completeWork(future);
    }
}
