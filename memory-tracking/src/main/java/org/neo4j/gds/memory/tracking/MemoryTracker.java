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
package org.neo4j.gds.memory.tracking;

import org.neo4j.gds.api.graph.store.catalog.GraphStoreAddedEvent;
import org.neo4j.gds.api.graph.store.catalog.GraphStoreAddedEventListener;
import org.neo4j.gds.api.graph.store.catalog.GraphStoreRemovedEvent;
import org.neo4j.gds.api.graph.store.catalog.GraphStoreRemovedEventListener;
import org.neo4j.gds.core.JobId;
import org.neo4j.gds.logging.Log;
import org.neo4j.gds.progress.registration.StoredTask;
import org.neo4j.gds.progress.registration.TaskStoreListener;

import java.util.stream.Stream;

import static org.neo4j.gds.utils.StringFormatting.formatWithLocale;

public final class MemoryTracker implements TaskStoreListener, GraphStoreAddedEventListener, GraphStoreRemovedEventListener {
    public static final MemoryTracker DISABLED = new MemoryTracker(Log.noOpLog(), Long.MAX_VALUE);

    private final GraphStoreMemoryContainer graphStoreMemoryContainer = new GraphStoreMemoryContainer();
    private final TaskMemoryContainer taskMemoryContainer = new TaskMemoryContainer();

    private final Log log;
    private final long initialMemory;

    MemoryTracker(Log log, long initialMemory) {
        this.log = log;
        this.initialMemory = initialMemory;
    }

    public static MemoryTracker create(Log log, long initialMemory) {
        assertPositiveInitialMemory(initialMemory);

        return new MemoryTracker(log, initialMemory);
    }

    public synchronized void track(String username, String taskName, JobId jobId, long memoryEstimate) {
        log.debug("Tracking %s:  %s bytes", jobId.value(), memoryEstimate);
        taskMemoryContainer.reserve(username, taskName, jobId, memoryEstimate);
        log.debug("Available memory after tracking task: %s bytes", availableMemory());
    }

    public boolean loadIsNotFeasible(
        long memoryEstimate
    ){
        return  memoryEstimate > initialMemory;
    }

    public long initialMemory(){
        return initialMemory;
    }

    public synchronized void tryToReserve(
        String username,
        String taskName,
        JobId jobId,
        long memoryEstimate
    ) throws MemoryGuardException {

        if (loadIsNotFeasible(memoryEstimate)){
            throw new TotalMemoryReservationExceededException(taskName, memoryEstimate, initialMemory);
        }
        var availableMemory = availableMemory();
        log.debug("Trying to track %s:  %s bytes. Available memory: %s bytes", jobId.value(), memoryEstimate, availableMemory);
        if (memoryEstimate > availableMemory) {
            throw new AvailableMemoryReservationExceededException(taskName, memoryEstimate, availableMemory);
        }
        track(username, taskName, jobId, memoryEstimate);
    }

    public synchronized void unreserve(String username, JobId jobId){
        taskMemoryContainer.unreserve(username, jobId);
    }

    public synchronized long availableMemory() {
        return initialMemory - graphStoreMemoryContainer.graphStoreReservedMemory() - taskMemoryContainer.taskReservedMemory();
    }

    public Stream<UserEntityMemory> listUser(String username) {
        return Stream.concat(taskMemoryContainer.listTasks(username), graphStoreMemoryContainer.listGraphs(username));
    }

    public Stream<UserEntityMemory> listAll() {
        return Stream.concat(taskMemoryContainer.listTasks(), graphStoreMemoryContainer.listGraphs());
    }

    public UserMemorySummary memorySummary(String username) {
        return new UserMemorySummary(
            username,
            graphStoreMemoryContainer.memoryOfGraphs(username),
            taskMemoryContainer.memoryOfTasks(username)
        );
    }

    public Stream<UserMemorySummary> memorySummary() {
        var usernames = graphStoreMemoryContainer.graphUsers();
        usernames = taskMemoryContainer.taskUsers(usernames);

        return usernames.stream()
            .map(username -> new UserMemorySummary(
                username,
                graphStoreMemoryContainer.memoryOfGraphs(username),
                taskMemoryContainer.memoryOfTasks(username)
            ));
    }

    @Override
    public void onTaskAdded(StoredTask storedTask) {
        // do nothing, we add the memory explicitly prior to execution
    }

    @Override
    public synchronized void onTaskCompleted(StoredTask storedTask) {
        var taskDescription = storedTask.task().description();
        log.debug("Removing task: %s", taskDescription);
        var jobId = storedTask.jobId();
        var removed = taskMemoryContainer.removeTask(storedTask);
        log.debug("Removed task %s (%s):  %s bytes", taskDescription, jobId.value(), removed);
        log.debug("Available memory after removing task: %s bytes", availableMemory());
        log.debug("Done removing task: %s", taskDescription);
    }

    @Override
    public void onGraphStoreAdded(GraphStoreAddedEvent graphStoreAddedEvent) {
        var graphsMemory = graphStoreMemoryContainer.addGraph(graphStoreAddedEvent);
        log.debug(
            "Added graph %s, which added another %s bytes, now there are %s bytes occupied by projected graphs",
            graphStoreAddedEvent.graphName(),
            graphStoreAddedEvent.memoryInBytes(),
            graphsMemory
        );
    }

    @Override
    public void onGraphStoreRemoved(GraphStoreRemovedEvent graphStoreRemovedEvent) {
        var graphsMemoryAfterRemoval = graphStoreMemoryContainer.removeGraph(graphStoreRemovedEvent);
        log.debug(
            "Removed graph %s, which freed %s bytes, there are still %s bytes occupied by projected graphs",
            graphStoreRemovedEvent.graphName(),
            graphStoreRemovedEvent.memoryInBytes(),
            graphsMemoryAfterRemoval
        );
    }

    private static void assertPositiveInitialMemory(long initialMemory) {
        if (initialMemory < 0) {
            throw new IllegalArgumentException(
                formatWithLocale("Negative values are not allowed. Trying to use: `%s`", initialMemory)
            );
        }
    }
}
