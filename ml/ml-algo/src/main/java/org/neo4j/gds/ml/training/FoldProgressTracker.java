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
package org.neo4j.gds.ml.training;

import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.progress.tracking.ProgressTrackerAdapter;

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

/**
 * Lets a trainer report progress for one validation fold, as if the fold were the whole task.
 * <p>
 * The task that is actually advanced covers all folds, so the volume the trainer sees is divided by the number of folds.
 * Use one instance per fold. What was forwarded is remembered, so that whoever owns the task can top up the rest of the fold's share
 * (evaluation, early stopping, trainers that report nothing).
 */
final class FoldProgressTracker extends ProgressTrackerAdapter {
    private final ProgressTracker delegate;
    private final int folds;
    private final AtomicLong reported = new AtomicLong();

    FoldProgressTracker(ProgressTracker delegate, int folds) {
        super(delegate);
        this.delegate = delegate;
        this.folds = folds;
    }

    @Override
    public void onProgress(long value) {
        reported.addAndGet(value);
        delegate.onProgress(value);
    }

    @Override
    public void onProgress(Function<Long, Long> valueCalculator) {
        delegate.onProgress(volume -> {
            long progress = valueCalculator.apply(volume / folds);
            reported.addAndGet(progress);
            return progress;
        });
    }

    /**
     * Progress forwarded so far.
     */
    long reported() {
        return reported.get();
    }
}
