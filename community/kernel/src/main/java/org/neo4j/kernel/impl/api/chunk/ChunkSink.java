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
package org.neo4j.kernel.impl.api.chunk;

import static org.neo4j.configuration.GraphDatabaseInternalSettings.multi_version_transaction_chunk_size;

import java.util.function.Supplier;
import org.neo4j.configuration.Config;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.api.KernelTransaction;
import org.neo4j.kernel.impl.api.LeaseClient;
import org.neo4j.kernel.impl.api.TransactionClockContext;
import org.neo4j.kernel.impl.api.commit.TransactionCommitter;
import org.neo4j.kernel.impl.api.state.TxState;
import org.neo4j.kernel.impl.coreapi.DefaultTransactionExceptionMapper;
import org.neo4j.kernel.impl.monitoring.TransactionMonitor;
import org.neo4j.kernel.impl.newapi.TransactionStateCompleter;
import org.neo4j.kernel.impl.transaction.tracing.TransactionEvent;
import org.neo4j.kernel.internal.event.TransactionEventListeners;
import org.neo4j.lock.LockTracer;
import org.neo4j.logging.Log;
import org.neo4j.logging.LogProvider;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.monitoring.ExceptionHandlerService;
import org.neo4j.storageengine.api.CommandCreationContext;
import org.neo4j.storageengine.api.TransactionApplicationMode;

public final class ChunkSink implements ChunkedTransactionSink {
    private final TransactionEventListeners eventListeners;
    private final TransactionClockContext clocks;
    private final long chunkSize;
    private final TransactionCommitter committer;
    private final CommandCreationContext commandCreationContext;

    private CursorContext cursorContext;
    private LeaseClient leaseClient;
    private long startTimeMillis;
    private long lastTransactionIdWhenStarted;
    private Supplier<LockTracer> lockTracerSupplier;
    private Supplier<TransactionApplicationMode> applicationModeSupplier;
    private final Log log;
    private final ExceptionHandlerService exceptionHandlerService;
    private final TransactionMonitor transactionMonitor;
    private final TransactionStateCompleter txStateCompleter;

    public ChunkSink(
            TransactionCommitter committer,
            CommandCreationContext commandCreationContext,
            TransactionEventListeners eventListeners,
            TransactionClockContext clocks,
            Config config,
            LogProvider logProvider,
            ExceptionHandlerService exceptionHandlerService,
            TransactionMonitor transactionMonitor,
            TransactionStateCompleter txStateCompleter) {
        this.committer = committer;
        this.commandCreationContext = commandCreationContext;
        this.eventListeners = eventListeners;
        this.clocks = clocks;
        this.chunkSize = config.get(multi_version_transaction_chunk_size);
        this.log = logProvider.getLog(getClass());
        this.exceptionHandlerService = exceptionHandlerService;
        this.transactionMonitor = transactionMonitor;
        this.txStateCompleter = txStateCompleter;
    }

    @Override
    public void write(TxState txState, TransactionEvent transactionEvent) {
        MemoryTracker memoryTracker = txState.memoryTracker();
        if (memoryTracker.estimatedHeapMemory() > chunkSize) {
            if (txState.markAsMultiChunk()) {
                transactionMonitor.transactionMarkedMultiChunk();
            }
            try (var chunkWriteEvent = transactionEvent.beginChunkWriteEvent()) {
                txStateCompleter.completeTxState(txState);
                eventListeners.beforeCommit(txState, false);

                committer.commit(
                        chunkWriteEvent,
                        leaseClient,
                        cursorContext,
                        memoryTracker,
                        KernelTransaction.NO_MONITOR,
                        lockTracerSupplier.get(),
                        clocks.systemClock().millis(),
                        startTimeMillis,
                        lastTransactionIdWhenStarted,
                        false,
                        applicationModeSupplier.get());
                txState.reset();
                commandCreationContext.resetCaches();
            } catch (Exception e) {
                throw DefaultTransactionExceptionMapper.INSTANCE.mapException(e, log, exceptionHandlerService);
            }
        }
    }

    @Override
    public void initialize(
            LeaseClient leaseClient,
            CursorContext cursorContext,
            Supplier<LockTracer> lockTracerSupplier,
            long startTimeMillis,
            long lastTransactionIdWhenStarted,
            Supplier<TransactionApplicationMode> applicationModeSupplier) {
        this.cursorContext = cursorContext;
        this.leaseClient = leaseClient;
        this.lockTracerSupplier = lockTracerSupplier;
        this.startTimeMillis = startTimeMillis;
        this.lastTransactionIdWhenStarted = lastTransactionIdWhenStarted;
        this.applicationModeSupplier = applicationModeSupplier;
    }
}
