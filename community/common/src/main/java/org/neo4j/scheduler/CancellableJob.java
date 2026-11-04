/*
 * Copyright (c) "Neo4j"
 * Neo4j Sweden AB [https://neo4j.com]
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
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package org.neo4j.scheduler;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import org.neo4j.internal.helpers.Cancelable;
import org.neo4j.internal.helpers.CancellationRequest;

/**
 * A job run on a {@link JobScheduler} that supports cooperative cancellation, and waiting for the job to actually
 * terminate.
 * <p>
 * Cancelling a {@link JobHandle} only prevents a job that has not started yet from running, does not stop a running
 * job, and reports the job as done straight away. {@link #cancel()} additionally signals a running job to stop
 * through the {@link CancellationRequest} handed to it, which the job is expected to check regularly, and
 * {@link #awaitTermination()} does not return until the job has really finished, or is guaranteed never to run.
 */
public final class CancellableJob implements Cancelable, CancellationRequest {
    private final AtomicBoolean claimed = new AtomicBoolean();
    private final CountDownLatch terminated = new CountDownLatch(1);
    private volatile boolean cancelled;
    private final JobHandle<?> handle;

    private CancellableJob(
            JobScheduler scheduler,
            Group group,
            JobMonitoringParams jobMonitoringParams,
            Consumer<CancellationRequest> job) {
        this.handle = scheduler.schedule(group, jobMonitoringParams, () -> run(job));
    }

    /**
     * Schedule {@code job} to run on the given {@code group}.
     *
     * @param job the work to run, which should return early once the given {@link CancellationRequest} reports that
     * cancellation has been requested.
     */
    public static CancellableJob schedule(
            JobScheduler scheduler,
            Group group,
            JobMonitoringParams jobMonitoringParams,
            Consumer<CancellationRequest> job) {
        return new CancellableJob(scheduler, group, jobMonitoringParams, job);
    }

    private void run(Consumer<CancellationRequest> job) {
        // Losing the race against cancel() means the job must never run, and termination has already been signalled.
        if (!claimed.compareAndSet(false, true)) {
            return;
        }
        try {
            job.accept(this);
        } finally {
            terminated.countDown();
        }
    }

    /**
     * Request cancellation. A job that has not started yet will never run, and a running job is signalled to stop.
     * Does not wait for a running job to terminate, see {@link #awaitTermination()}.
     */
    @Override
    public void cancel() {
        cancelled = true;
        if (claimed.compareAndSet(false, true)) {
            try {
                handle.cancel();
            } finally {
                terminated.countDown();
            }
        }
    }

    @Override
    public boolean cancellationRequested() {
        return cancelled;
    }

    /**
     * @return {@code true} if the job has finished running, or has been cancelled before it started.
     */
    public boolean isTerminated() {
        return terminated.getCount() == 0;
    }

    /**
     * Wait for the job to finish running, or to be cancelled before it started.
     */
    public void awaitTermination() throws InterruptedException {
        terminated.await();
    }

    /**
     * Wait for the job to finish running, or to be cancelled before it started.
     *
     * @return {@code true} if the job terminated, or {@code false} if the timeout elapsed first.
     */
    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        return terminated.await(timeout, unit);
    }
}
