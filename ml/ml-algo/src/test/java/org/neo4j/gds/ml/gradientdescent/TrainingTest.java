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
package org.neo4j.gds.ml.gradientdescent;

import org.junit.jupiter.api.Test;
import org.neo4j.gds.TestProgressTracker;
import org.neo4j.gds.compat.TestLog;
import org.neo4j.gds.core.concurrency.Concurrency;
import org.neo4j.gds.core.utils.logging.LoggerForProgressTrackingAdapter;
import org.neo4j.gds.logging.GdsTestLog;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.progress.registration.EmptyTaskRegistryFactory;
import org.neo4j.gds.progress.tasks.Tasks;
import org.neo4j.gds.progress.tracking.ProgressTracker;
import org.neo4j.gds.ml.core.Variable;
import org.neo4j.gds.ml.core.batch.Batch;
import org.neo4j.gds.ml.core.batch.BatchQueue;
import org.neo4j.gds.ml.core.functions.Constant;
import org.neo4j.gds.ml.core.functions.ElementSum;
import org.neo4j.gds.ml.core.functions.Sigmoid;
import org.neo4j.gds.ml.core.functions.Weights;
import org.neo4j.gds.ml.core.tensor.Scalar;
import org.neo4j.gds.ml.core.tensor.Tensor;
import org.neo4j.gds.ml.core.tensor.Vector;
import org.neo4j.gds.termination.TerminatedException;
import org.neo4j.gds.termination.TerminationFlag;

import java.util.List;
import java.util.PrimitiveIterator;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.gds.assertj.Extractors.removingThreadId;

class TrainingTest {

    @Test
    void parallel() {
        var config = GradientDescentConfigImpl.builder()
            .maxEpochs(10)
            .patience(10)
            .build();

        var training = new Training(Log.noOpLog(), config, 100L, TerminationFlag.RUNNING_TRUE, ProgressTracker.NULL_TRACKER);
        var singleThreadedTraining = new Training(Log.noOpLog(), config, 100L, TerminationFlag.RUNNING_TRUE, ProgressTracker.NULL_TRACKER);

        var objective = new TestTrainingObjective();
        var singleThreadedObjective = new TestTrainingObjective();

        Supplier<BatchQueue> queueSupplier = () -> BatchQueue.consecutive(100, 10);

        training.train(objective, queueSupplier, new Concurrency(4));
        singleThreadedTraining.train(singleThreadedObjective, queueSupplier, new Concurrency(1));

        assertThat(objective.weights()).usingRecursiveComparison().isEqualTo(singleThreadedObjective.weights());
    }

    @Test
    void shouldReportProgressPerEpoch() {
        var config = GradientDescentConfigImpl.builder()
            .maxEpochs(10)
            .patience(10)
            .build();

        var log = new GdsTestLog();
        var progressTracker = progressTracker(log, 100);

        new Training(Log.noOpLog(), config, 100L, TerminationFlag.RUNNING_TRUE, progressTracker)
            .train(new TestTrainingObjective(), () -> BatchQueue.consecutive(100, 10), new Concurrency(4));

        // an epoch is a tenth of the volume of the task, whatever that volume is
        assertThat(log.getMessages(TestLog.INFO))
            .extracting(removingThreadId())
            .contains(
                "root :: Train 10%",
                "root :: Train 20%",
                "root :: Train 50%",
                "root :: Train 90%",
                "root :: Train 100%"
            );
    }

    @Test
    void shouldNotReportMoreThanTheEpochsRun() {
        // every epoch counts as unproductive, so training stops long before the maximum number of epochs
        var config = GradientDescentConfigImpl.builder()
            .maxEpochs(100)
            .minEpochs(1)
            .patience(1)
            .tolerance(1e6)
            .build();

        var log = new GdsTestLog();
        var progressTracker = progressTracker(log, 100);

        new Training(Log.noOpLog(), config, 100L, TerminationFlag.RUNNING_TRUE, progressTracker)
            .train(new TestTrainingObjective(), () -> BatchQueue.consecutive(100, 10), new Concurrency(1));

        // the owner of the task completes it, so here it is still short of 100%
        assertThat(log.getMessages(TestLog.INFO))
            .extracting(removingThreadId())
            .contains("root :: Train 1%")
            .doesNotContain("root :: Train 100%");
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

    @Test
    void checksTerminationFlag() {
        TerminationFlag terminationFlag = () -> false;

        var config = GradientDescentConfigImpl.builder()
            .patience(10)
            .maxEpochs(10)
            .build();

        var training = new Training(Log.noOpLog(), config, 100L, terminationFlag, ProgressTracker.NULL_TRACKER);

        var objective = new TestTrainingObjective();

        assertThatThrownBy(() -> training.train(objective, () -> BatchQueue.consecutive(100, 10), new Concurrency(4)))
            .isInstanceOf(TerminatedException.class)
            .hasMessageContaining("The execution has been terminated.");
    }

    public static class TestTrainingObjective implements Objective<Long> {

        private final Weights<Vector> weights;

        private final Scalar expectedValue;

        TestTrainingObjective() {
            this.weights = new Weights<>(Vector.create(0d, 5));
            this.expectedValue = new Scalar(-1D);
        }

        @Override
        public List<Weights<? extends Tensor<?>>> weights() {
            return List.of(weights);
        }

        @Override
        public Variable<Scalar> loss(Batch batch, long trainSize) {
            var nodeIdsInBatch = new double[batch.size()];
            var batchIdx = 0;
            PrimitiveIterator.OfLong iterator = batch.elementIds();
            while (iterator.hasNext()) {
                nodeIdsInBatch[batchIdx++] = iterator.nextLong();
            }

            Vector nodeVector = new Vector(nodeIdsInBatch);

            return new Sigmoid<>(new ElementSum(
                List.of(
                    new Constant<>(elementwiseProduct(weights.data(), nodeVector)),
                    new Constant<>(expectedValue),
                    weights
                )
            ));
        }

        @Override
        public Long modelData() {
            return Long.MIN_VALUE;
        }
    }

    private static Vector elementwiseProduct(Vector a, Vector b) {
        var result = a.createWithSameDimensions();
        for (int i = 0; i < a.data().length; i++) {
            result.data()[i] = a.data()[i] * b.data()[i];
        }
        return result;
    }
}
