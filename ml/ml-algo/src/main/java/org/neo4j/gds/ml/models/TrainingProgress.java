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
package org.neo4j.gds.ml.models;

import org.neo4j.gds.progress.tasks.Task;

/**
 * Splits the volume of a progress task evenly over a known number of units of work (trees, epochs, ...),
 * for use with {@link org.neo4j.gds.progress.tracking.ProgressTracker#onProgress(java.util.function.Function)},
 * which hands out the actual volume of the current task.
 * <p>
 * The share of a unit is the difference of two cumulative shares, so rounding never loses progress:
 * the increments for units {@code 1..total} add up to exactly {@code volume}.
 */
public final class TrainingProgress {

    private TrainingProgress() {}

    public static long increment(long volume, long done, long total) {
        return share(volume, done, total) - share(volume, done - 1, total);
    }

    private static long share(long volume, long done, long total) {
        // an unknown volume cannot be divided up
        if (volume <= 0 || volume == Task.UNKNOWN_VOLUME) {
            return 0;
        }
        return volume * done / total;
    }
}
