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

import java.io.IOException;
import java.util.Comparator;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.neo4j.function.ThrowingConsumer;

/**
 * Executes the actions required to import relationships during an import. A potential usage could be as follows:
 * <ul>
 *     <li>loop over all the ranges and submit a {@link TaskType#SPLIT_INITIAL} job</li>
 *     <li>this job in turn will create {@link RangedActionProcessor} to sort and chunk that range of relationships
 *     and when completed, submit a {@link TaskType#SPLIT_FINAL} job to execute when appropriate (i.e. all previous
 *     initial pass ranges have completed)
 *     </li>
 *     <li>this job in turn will create {@link RangedActionProcessor} to sort and chunk that range of relationships
 *     and when completed, submit a {@link TaskType#MERGE} job to execute and apply the now sorted chunks of
 *     relationships to the store in node order
 *     </li>
 * </ul>
 */
class RangedActionsExecutor implements AutoCloseable {

    private static final int RANGE_MULTIPLIER = ActionType.values().length;

    private final ImportError errors;

    private final ThreadPoolExecutor executor;

    RangedActionsExecutor(int numberOfWorkerThreads, int numberOfNodeRanges, ImportError errors) {
        this.errors = errors;
        this.executor =
                new ThreadPoolExecutor(
                        numberOfWorkerThreads,
                        numberOfWorkerThreads,
                        0,
                        TimeUnit.MILLISECONDS,
                        new PriorityBlockingQueue<>(numberOfNodeRanges * RANGE_MULTIPLIER, Comparator.comparing(r ->
                                ((RangedRunnable) r)))) {
                    @Override
                    protected void afterExecute(Runnable runnable, Throwable error) {
                        if (error != null) {
                            assert runnable instanceof RangedRunnable;
                            var task = (RangedRunnable) runnable;
                            logError(task.order, task.type, errors, error);
                        }
                    }
                };
    }

    /**
     * @param rangeIx the range of the action being executed
     * @param taskType the type of action being executed
     * @param job the action to be executed
     */
    void execute(int rangeIx, TaskType taskType, RangedAction job) {
        executor.execute(new RangedRunnable(rangeToOrder(rangeIx), ActionType.from(taskType), errors, true, job));
    }

    /**
     * @param rangeIx the range of the action that will be executing sub-tasks
     * @param completionAction the action to run when the process has been completed. The boolean argument passed
     *                         into this completion action is to indicate whether an error has occurred elsewhere in the
     *                         import - see {@link ImportError#hasError()}
     * @return the processor for submitting sub-tasks of a particular action for a particular range
     */
    RangedActionProcessor createRangeProcessor(int rangeIx, ThrowingConsumer<Boolean, IOException> completionAction) {
        return new RangedActionProcessor() {
            @Override
            public void subTask(RangedAction action) {
                executor.execute(new RangedRunnable(rangeToOrder(rangeIx), ActionType.SUB_TASK, errors, true, action));
            }

            @Override
            public void complete(ThrowingConsumer<BooleanSupplier, IOException> completionCallback) {
                // don't skip on the errors as we need this action to ALWAYS run the completionCallback
                executor.execute(new RangedRunnable(
                        rangeToOrder(rangeIx) + 1, ActionType.SUB_TASK, errors, false, () -> {
                            try {
                                completionCallback.accept(errors::hasError);
                            } catch (Exception ex) {
                                errors.error(ex);
                            } finally {
                                completionAction.accept(errors.hasError());
                            }
                        }));
            }
        };
    }

    @Override
    public void close() {
        executor.close();
    }

    private static int rangeToOrder(int rangeIx) {
        return rangeIx * 2;
    }

    private static int orderToRange(int order) {
        return order / 2;
    }

    private static void logError(int order, ActionType type, ImportError errors, Throwable ex) {
        boolean isLastSort = order % 2 == 1;
        errors.captureWithMessage(
                ex,
                "Error occurred in %s of range=%d [type=%s]"
                        .formatted(isLastSort ? "last task" : "task", orderToRange(order), type));
    }

    @FunctionalInterface
    interface RangedAction extends AutoCloseable {
        void execute() throws IOException;

        @Override
        default void close() throws IOException {}
    }

    /**
     * A processor that acts as a delegate to the executor for submitting sub-tasks for a particular range
     */
    interface RangedActionProcessor {
        /**
         * @param action the sub-task to execute
         */
        void subTask(RangedAction action);

        /**
         * @param completionAction the action to execute before the processor completes. It accepts a
         *                         <code>boolean</code> in the action so long-running sub-tasks can check if there
         *                         have been any errors elsewhere in the import - see {@link ImportError#hasError()}
         */
        void complete(ThrowingConsumer<BooleanSupplier, IOException> completionAction);
    }

    /**
     * The type of tasks that the executor will execute
     */
    enum TaskType {
        /**
         * The type used to capture the operation of splitting a range worth of initial pass relationships into chunks
         */
        SPLIT_INITIAL,
        /**
         * The type used to capture the operation of splitting a range worth of final pass relationships into chunks
         */
        SPLIT_FINAL,
        /**
         * The type used to capture the operation of merging relationships and applying them to store
         */
        MERGE
    }

    /**
     * The ordinal of this enum determines the order that an action will get run, i.e. lower ordinal is executed
     * preferentially
     * <br>
     * This is the same as {@link TaskType} but with an added <code>SUB_TASK</code> value - to capture the fact that
     * a 'higher' action type might spawn sub-tasks and we want these scheduled before any other actions for the same
     * range.
     */
    private enum ActionType {
        SUB_TASK,
        MERGE,
        SPLIT_FINAL,
        SPLIT_INITIAL;

        private static ActionType from(TaskType taskType) {
            return switch (taskType) {
                case MERGE -> MERGE;
                case SPLIT_FINAL -> SPLIT_FINAL;
                case SPLIT_INITIAL -> SPLIT_INITIAL;
            };
        }
    }

    private record RangedRunnable(
            int order, ActionType type, ImportError errors, boolean skipOnErrors, RangedAction action)
            implements Runnable, Comparable<RangedRunnable> {
        @Override
        public void run() {
            try (action) {
                if (skipOnErrors && errors.hasError()) {
                    // skip if we've seen errors
                    return;
                }

                action.execute();
            } catch (Exception ex) {
                logError(order, type, errors, ex);
            }
        }

        @Override
        public int compareTo(RangedRunnable other) {
            int c = type.compareTo(other.type);
            if (c == 0) {
                c = Integer.compare(order, other.order);
            }
            return c;
        }
    }
}
