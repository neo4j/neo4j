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
package org.neo4j.internal.blockformat.importer;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.eclipse.collections.api.factory.Lists;
import org.junit.jupiter.api.Test;
import org.neo4j.internal.blockformat.importer.RangedActionsExecutor.TaskType;
import org.neo4j.logging.NullLog;

class RangedActionsExecutorTest {

    private static final long TIMEOUT_MILLIS = TimeUnit.SECONDS.toMillis(10);

    private static final int SOME_RANGES = 3;

    @Test
    void shouldSortTheActionsAccordingToType() throws Exception {
        var actualMessages = Lists.mutable.<String>empty();

        var errors = new ImportError(NullLog.getInstance());
        try (var executor = new RangedActionsExecutor(1, SOME_RANGES, errors)) {
            var latch = new CountDownLatch(SOME_RANGES);
            for (int i = 0; i < SOME_RANGES; i++) {
                int rangeIx = i;
                var finalProcessor = executor.createRangeProcessor(rangeIx, e -> {
                    actualMessages.add(rangeIx + ": final done");
                    executor.execute(rangeIx, TaskType.MERGE, () -> {
                        actualMessages.add(rangeIx + ": merge done");
                        latch.countDown();
                    });
                });

                var initialProcessor = executor.createRangeProcessor(rangeIx, e1 -> {
                    actualMessages.add(rangeIx + ": initial done");
                    executor.execute(rangeIx, TaskType.SPLIT_FINAL, () -> {
                        finalProcessor.subTask(() -> actualMessages.add(rangeIx + ": final task 1"));
                        finalProcessor.subTask(() -> actualMessages.add(rangeIx + ": final task 2"));
                        finalProcessor.complete(e2 -> actualMessages.add(rangeIx + ": final complete"));
                    });
                });

                executor.execute(rangeIx, TaskType.SPLIT_INITIAL, () -> {
                    initialProcessor.subTask(() -> actualMessages.add(rangeIx + ": initial task 1"));
                    initialProcessor.subTask(() -> actualMessages.add(rangeIx + ": initial task 2"));
                    initialProcessor.complete(e -> actualMessages.add(rangeIx + ": initial complete"));
                });
            }

            assertThat(latch.await(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)).isTrue();
        }

        // 4 initial messages, 4 final messages, 1 merge message
        int messagesPerRange = 9;
        assertThat(actualMessages).hasSize(SOME_RANGES * messagesPerRange);
        for (int i = 0; i < SOME_RANGES; i++) {
            int startIx = i * messagesPerRange;
            var messagesForRange = actualMessages.subList(startIx, startIx + messagesPerRange);
            assertThat(messagesForRange.subList(0, 2))
                    .containsExactlyInAnyOrder(i + ": initial task 1", i + ": initial task 2");
            assertThat(messagesForRange.get(2)).isEqualTo(i + ": initial complete");
            assertThat(messagesForRange.get(3)).isEqualTo(i + ": initial done");
            assertThat(messagesForRange.subList(4, 6))
                    .containsExactlyInAnyOrder(i + ": final task 1", i + ": final task 2");
            assertThat(messagesForRange.get(6)).isEqualTo(i + ": final complete");
            assertThat(messagesForRange.get(7)).isEqualTo(i + ": final done");
            assertThat(messagesForRange.get(8)).isEqualTo(i + ": merge done");
        }
    }

    @Test
    void shouldCaptureErrorsFromAnAction() throws Exception {
        var actualMessages = Lists.mutable.<String>empty();

        var errors = new ImportError(NullLog.getInstance());
        try (var executor = new RangedActionsExecutor(1, SOME_RANGES, errors)) {
            var latch = new CountDownLatch(1);
            for (int i = 0; i < SOME_RANGES; i++) {
                int rangeIx = i;
                var finalProcessor = executor.createRangeProcessor(rangeIx, e -> {
                    actualMessages.add(rangeIx + ": final done");
                    executor.execute(rangeIx, TaskType.MERGE, () -> actualMessages.add(rangeIx + ": merge done"));
                });

                var initialProcessor = executor.createRangeProcessor(rangeIx, e1 -> {
                    if (e1) {
                        actualMessages.add(rangeIx + ": initial errors");
                        latch.countDown();
                    } else {
                        actualMessages.add(rangeIx + ": initial done");
                    }

                    executor.execute(rangeIx, TaskType.SPLIT_FINAL, () -> {
                        finalProcessor.subTask(() -> actualMessages.add(rangeIx + ": final task 1"));
                        finalProcessor.subTask(() -> actualMessages.add(rangeIx + ": final task 2"));
                        finalProcessor.complete(e2 -> actualMessages.add(rangeIx + ": final complete"));
                    });
                });

                executor.execute(rangeIx, TaskType.SPLIT_INITIAL, () -> {
                    initialProcessor.subTask(() -> actualMessages.add(rangeIx + ": initial task 1"));
                    initialProcessor.subTask(() -> {
                        throw new IllegalStateException("boom");
                    });
                    initialProcessor.complete(e -> actualMessages.add(rangeIx + ": initial complete"));
                });
            }

            assertThat(latch.await(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)).isTrue();
            assertThat(errors.hasError()).isTrue();
        }

        assertThat(actualMessages).hasSizeBetween(2, 3);
        if (actualMessages.size() == 2) {
            // might not execute the first sub-task depending on the order of execution
            assertThat(actualMessages).containsExactly("0: initial complete", "0: initial errors");
        } else {
            assertThat(actualMessages).containsExactly("0: initial task 1", "0: initial complete", "0: initial errors");
        }
    }

    @Test
    void manyWorkersManyTasks() throws Exception {
        int ranges = 1234;
        var taskOffsets = new int[ranges][3];
        try (var executor = new RangedActionsExecutor(64, ranges, new ImportError(NullLog.getInstance()))) {
            var latch = new CountDownLatch(ranges);

            for (int i = 0; i < ranges; i++) {
                int rangeIx = i;
                var taskId = new AtomicInteger();
                var finalProcessor = executor.createRangeProcessor(
                        rangeIx,
                        errors -> executor.execute(rangeIx, TaskType.MERGE, () -> {
                            taskOffsets[rangeIx][2] = taskId.getAndIncrement();
                            latch.countDown();
                        }));

                var initialProcessor = executor.createRangeProcessor(
                        rangeIx,
                        errors -> executor.execute(rangeIx, TaskType.SPLIT_FINAL, () -> {
                            var subTasks = ThreadLocalRandom.current().nextInt(1, 100);
                            for (int j = 0; j < subTasks; j++) {
                                finalProcessor.subTask(taskId::getAndIncrement);
                            }
                            finalProcessor.complete(e -> taskOffsets[rangeIx][1] = taskId.getAndIncrement());
                        }));

                executor.execute(rangeIx, TaskType.SPLIT_INITIAL, () -> {
                    var subTasks = ThreadLocalRandom.current().nextInt(1, 100);
                    for (int j = 0; j < subTasks; j++) {
                        initialProcessor.subTask(taskId::getAndIncrement);
                    }

                    initialProcessor.complete(e -> taskOffsets[rangeIx][0] = taskId.getAndIncrement());
                });
            }

            assertThat(latch.await(TIMEOUT_MILLIS, TimeUnit.SECONDS)).isTrue();
        }

        for (int i = 0; i < ranges; i++) {
            var offsets = taskOffsets[i];
            assertThat(offsets[0]).isLessThan(offsets[1]);
            assertThat(offsets[1]).isLessThan(offsets[2]);
        }
    }
}
