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
package org.neo4j.gds.core.concurrency;

import org.jetbrains.annotations.Nullable;
import org.neo4j.gds.termination.TerminationFlag;

import java.time.Duration;
import java.util.Iterator;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.stream.Stream;

/**
 * Parameters for {@link org.neo4j.gds.core.concurrency.ParallelUtil#runWithConcurrency(RunWithConcurrency)}.
 * <p>
 * Create an instance by using the {@link #builder() Builder}.
 *
 * @param concurrency The maximum concurrency for running the tasks.
 * <p>
 * If the concurrency is 1, the tasks are run sequentially on the calling thread
 * until all tasks are finished or the first Exception is thrown.
 * @param tasks The tasks that will be executed.
 * <p>
 * The tasks are submitted to the {@link #executor()} only if they can be immediately
 * scheduled and executed. The iterator is only iterated to at most one item in advance.
 * If the task iterator creates the tasks lazily upon iteration, we can avoid creating all tasks upfront.
 * We can support thousands, even millions of tasks without resource exhaustion that way.
 * <p>
 * We will try to submit tasks as long as no more than {@link #concurrency()} are already started
 * and then continue to submit tasks one-by-one, after a previous tasks has finished,
 * so that no more than {@code concurrency} tasks are running in the provided {@code executor}.
 * <p>
 * We will try to submit tasks as long as the {@code executor} can directly start new tasks, that is,
 * we want to avoid creating tasks and put them into the waiting queue if it may never be executed afterwards.
 * <p>
 * Running tasks on the calling thread will exit early once an exception is thrown from a task.
 * Running tasks on the executor will collect all exceptions and run all non failing tasks.
 * <p>
 * The default value is {@code false} and will let tasks run on the calling thread.
 * @param waitTime If the {@link #executor()} is not able to accept any more tasks, we will wait and retry submitting the task.
 * The time to wait is set by {@code waitTime}.
 * The number of retries is set by {@link #maxWaitRetries()}.
 * <p>
 * After {@code maxWaitRetries} have been exhausted, execution of all further tasks is abandoned and
 * a {@link java.lang.IllegalThreadStateException} is thrown.
 * <p>
 * The default is to retry every 1 microsecond for about 3 days.
 * @param maxWaitRetries If the {@link #executor()} is not able to accept any more tasks, we will wait and retry submitting the task.
 * The time to wait is set by {@code waitTime}.
 * The number of retries is set by {@code maxWaitRetries}.
 * <p>
 * After {@code maxWaitRetries} have been exhausted, execution of all further tasks is abandoned and
 * a {@link java.lang.IllegalThreadStateException} is thrown.
 * <p>
 * The default is to retry every 1 microsecond for about 3 days.
 * @param terminationFlag Provide a {@link org.neo4j.gds.termination.TerminationFlag} to support graceful early termination.
 * <p>
 * After the initial number of {@link #concurrency()} tasks have been submitted,
 * the termination flag is checked before submitting any further tasks.
 * If the termination flag triggers, running tasks are asked to stop and outstanding tasks will be abandoned.
 * <p>
 * It is up to the task implementation to also respect the termination flag.
 * <p>
 * The default flag will never trigger.
 * @param mayInterruptIfRunning If the {@link #terminationFlag()} triggers or the calling thread is {@link Thread#interrupt() interrupted},
 * all running tasks are cancelled.
 * This flag is passed to {@link java.util.concurrent.Future#cancel(boolean)}.
 * <p>
 * If {@code mayInterruptIfRunning} is {@code true}, running tasks are interrupted and may exit early if the
 * {@link java.lang.InterruptedException} is handled properly.
 * If {@code mayInterruptIfRunning} is {@code false}, running tasks are allowed to finish on their own.
 * <p>
 * In either case, tasks that have not been started will never start.
 * <p>
 * The default behavior is to interrupt running tasks ({@code true}).
 * @param executor The executor that will run the tasks.
 * <p>
 * If the executor is terminated, tasks are run on the calling thread,
 * even for {@link #concurrency() concurrencies} greater than 1.
 * <p>
 * The default executor is {@link DefaultPool#INSTANCE}.
 */

public record RunWithConcurrency(
    Concurrency concurrency,
    Iterator<? extends Runnable> tasks,
    Duration waitTime,
    long maxWaitRetries,
    TerminationFlag terminationFlag,
    boolean mayInterruptIfRunning,
    @Nullable ExecutorService executor
) {

    /**
     * Default value for how often a task is retried before giving up.
     * The default is so that retrying every {@link #waitTime()} will stop after about 3 days.
     *
     * @see #maxWaitRetries()
     */
    private static final long DEFAULT_MAX_NUMBER_OF_RETRIES = (long) 2.5e11; // about 3 days in micros

    public RunWithConcurrency {
        Objects.requireNonNull(concurrency, "[concurrency] is required");
        Objects.requireNonNull(tasks, "[tasks] is required");
        Objects.requireNonNull(terminationFlag, "[terminationFlag]");
        Objects.requireNonNull(waitTime, "[waitTime] is required");
        if (waitTime.isNegative()) {
            throw new IllegalArgumentException("[waitTime] must be at least 0, but got " + waitTime);
        }

        if (concurrency.value() < 0) {
            throw new IllegalArgumentException("[concurrency] must be at least 0, but got " + concurrency);
        }
    }

    public long waitNanos() {
        return waitTime.toNanos();
    }

    /**
     * Try to run all tasks for their side effects using at most {@link #concurrency()} threads at once.
     */
    public void run() {
        ParallelUtil.runWithConcurrency(this);
    }

    /**
     * Returns a new {@link org.neo4j.gds.core.concurrency.RunWithConcurrency.Builder}.
     */
    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        // required, no default
        private @Nullable Concurrency concurrency;
        private @Nullable Iterator<? extends Runnable> tasks;
        // defaults
        private  Duration waitTime = Duration.ofNanos(1000L);
        private long maxWaitRetries = DEFAULT_MAX_NUMBER_OF_RETRIES;
        private TerminationFlag terminationFlag = TerminationFlag.RUNNING_TRUE;
        private boolean mayInterruptIfRunning = true;
        private @Nullable ExecutorService executor = DefaultPool.INSTANCE;

        private Builder() {}

        public Builder concurrency(Concurrency concurrency) { this.concurrency = concurrency; return this; }
        public Builder tasks(Iterator<? extends Runnable> tasks) { this.tasks = tasks; return this; }
        public Builder tasks(Iterable<? extends Runnable> tasks) { return tasks(tasks.iterator()); }
        public Builder tasks(Stream<? extends Runnable> tasks) { return tasks(tasks.iterator()); }
        public Builder waitTime(Duration duration) { this.waitTime = duration; return this; }
        public Builder maxWaitRetries(long v) { this.maxWaitRetries = v; return this; }
        public Builder terminationFlag(TerminationFlag v) { this.terminationFlag = v; return this; }
        public Builder mayInterruptIfRunning(boolean v) { this.mayInterruptIfRunning = v; return this; }
        public Builder executor(@Nullable ExecutorService v) { this.executor = v; return this; }

        public RunWithConcurrency build() {
            if (concurrency == null) throw new IllegalStateException("Cannot build RunWithConcurrency, attribute 'concurrency' is not set");
            if (tasks == null) throw new IllegalStateException("Cannot build RunWithConcurrency, attribute 'tasks' is not set");
            return new RunWithConcurrency(
                concurrency,
                tasks,
                waitTime,
                maxWaitRetries,
                terminationFlag,
                mayInterruptIfRunning,
                executor
            );
        }

        public void run() { build().run(); }
    }
}
