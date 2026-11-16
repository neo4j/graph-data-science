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

import org.junit.jupiter.api.Test;
import org.neo4j.gds.TestProgressTracker;
import org.neo4j.gds.compat.TestLog;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.utils.logging.LoggerForProgressTrackingAdapter;
import org.neo4j.gds.logging.GdsTestLog;
import org.neo4j.gds.ml.models.TrainingProgress;
import org.neo4j.gds.progress.registration.EmptyTaskRegistryFactory;
import org.neo4j.gds.progress.tasks.Tasks;
import org.neo4j.gds.progress.tracking.ProgressTracker;

import java.util.List;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.gds.assertj.Extractors.removingThreadId;

class FoldProgressTrackerTest {

    @Test
    void shouldReportRelativeToTheVolumeOfOneFold() {
        var log = new GdsTestLog();
        var delegate = progressTracker(log, 60);
        var foldTracker = new FoldProgressTracker(delegate, 3);

        foldTracker.onProgress(volume -> TrainingProgress.increment(volume, 1, 2));
        foldTracker.onProgress(volume -> TrainingProgress.increment(volume, 2, 2));

        // the trainer did all of its work, which is one fold out of three
        assertThat(foldTracker.reported()).isEqualTo(20);
        assertThat(log.getMessages(TestLog.INFO))
            .extracting(removingThreadId())
            .contains("root :: Train 16%", "root :: Train 33%");
    }

    @Test
    void shouldCountRawProgress() {
        var foldTracker = new FoldProgressTracker(progressTracker(new GdsTestLog(), 60), 3);

        foldTracker.onProgress(5);

        assertThat(foldTracker.reported()).isEqualTo(5);
    }

    @Test
    void shouldAddUpToExactlyOneFoldWhenReportedConcurrently() {
        var foldTracker = new FoldProgressTracker(progressTracker(new GdsTestLog(), 3_000), 3);

        // every unit of work is reported once, from any thread and in any order
        IntStream.rangeClosed(1, 100)
            .parallel()
            .forEach(done -> foldTracker.onProgress(volume -> TrainingProgress.increment(volume, done, 100)));

        assertThat(foldTracker.reported()).isEqualTo(1_000);
    }

    @Test
    void shouldNotFailWithoutATask() {
        var foldTracker = new FoldProgressTracker(ProgressTracker.NULL_TRACKER, 3);

        foldTracker.onProgress(volume -> TrainingProgress.increment(volume, 1, 2));

        assertThat(foldTracker.reported()).isZero();
    }

    private static TestProgressTracker progressTracker(GdsTestLog log, long volume) {
        var progressTracker = TestProgressTracker.create(
            log,
            new LoggerForProgressTrackingAdapter(log),
            Tasks.task("root", new Concurrency(1), List.of(Tasks.leaf("Train", new Concurrency(1), volume))),
            new Concurrency(1),
            EmptyTaskRegistryFactory.INSTANCE
        );
        progressTracker.beginSubTask();
        progressTracker.beginSubTask();
        return progressTracker;
    }
}
