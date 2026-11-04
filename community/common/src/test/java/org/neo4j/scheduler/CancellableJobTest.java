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

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.neo4j.scheduler.JobMonitoringParams.NOT_MONITORED;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.internal.helpers.CancellationRequest;

class CancellableJobTest {
    private final JobScheduler scheduler = mock(JobScheduler.class);
    private final JobHandle<?> handle = mock(JobHandle.class);
    private final AtomicReference<Runnable> scheduled = new AtomicReference<>();

    @BeforeEach
    void setUp() {
        when(scheduler.schedule(any(Group.class), any(JobMonitoringParams.class), any(Runnable.class)))
                .thenAnswer(invocation -> {
                    scheduled.set(invocation.getArgument(2));
                    return handle;
                });
    }

    @Test
    void runsJobAndTerminates() {
        AtomicBoolean ran = new AtomicBoolean();
        var job = schedule(cancellation -> ran.set(true));
        assertThat(job.isTerminated()).isFalse();

        scheduled.get().run();

        assertThat(ran).isTrue();
        assertThat(job.isTerminated()).isTrue();
        assertThat(job.cancellationRequested()).isFalse();
    }

    @Test
    void cancelBeforeStartPreventsJobFromRunning() {
        AtomicBoolean ran = new AtomicBoolean();
        var job = schedule(cancellation -> ran.set(true));

        job.cancel();

        assertThat(job.isTerminated()).isTrue();
        verify(handle).cancel();
        scheduled.get().run();
        assertThat(ran).isFalse();
    }

    @Test
    void cancelSignalsRunningJobAndAwaitTerminationWaitsForIt() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean observedCancellation = new AtomicBoolean();
        var job = schedule(cancellation -> {
            started.countDown();
            while (!cancellation.cancellationRequested()) {
                Thread.onSpinWait();
            }
            observedCancellation.set(true);
            awaitUninterruptibly(release);
        });
        Thread runner = new Thread(scheduled.get());
        runner.start();
        started.await();

        job.cancel();

        assertThat(job.cancellationRequested()).isTrue();
        assertThat(job.awaitTermination(100, MILLISECONDS)).isFalse();
        release.countDown();
        assertThat(job.awaitTermination(1, MINUTES)).isTrue();
        assertThat(observedCancellation).isTrue();
        runner.join();
    }

    @Test
    void terminatesWhenJobThrows() {
        var job = schedule(cancellation -> {
            throw new IllegalStateException("boom");
        });

        assertThatThrownBy(() -> scheduled.get().run()).isInstanceOf(IllegalStateException.class);

        assertThat(job.isTerminated()).isTrue();
    }

    private CancellableJob schedule(Consumer<CancellationRequest> task) {
        return CancellableJob.schedule(scheduler, Group.FILE_IO_HELPER, NOT_MONITORED, task);
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }
}
