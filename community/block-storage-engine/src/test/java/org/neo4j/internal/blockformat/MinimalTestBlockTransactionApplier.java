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
package org.neo4j.internal.blockformat;

import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.storageengine.AppendIndexProvider.BASE_APPEND_INDEX;
import static org.neo4j.storageengine.AppendIndexProvider.UNKNOWN_APPEND_INDEX;

import java.io.IOException;
import java.util.function.Consumer;
import org.neo4j.common.Subject;
import org.neo4j.internal.blockformat.BlockCommand.Dispatcher;
import org.neo4j.kernel.KernelVersionRepository;
import org.neo4j.kernel.impl.api.DatabaseSchemaState;
import org.neo4j.logging.NullLogProvider;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.storageengine.api.IndexUpdateListener;
import org.neo4j.storageengine.api.LogMetadataProvider;
import org.neo4j.storageengine.api.StorageCommand;
import org.neo4j.storageengine.api.TransactionApplicationMode;
import org.neo4j.storageengine.api.TransactionIdStore;
import org.neo4j.storageengine.util.IdUpdateListener;

/**
 * A real {@link BlockTransactionApplier} with lots of convenience around it so that it works as a stand-alone applier,
 * given only a {@link Stores} instance. It manages transaction IDs automatically.
 */
class MinimalTestBlockTransactionApplier extends BlockTransactionApplier implements Consumer<StorageCommand> {
    static final BlockCommand.Dispatcher NO_MONITOR = new BlockCommand.Dispatcher.Adapter();
    private final BlockCommand.Dispatcher monitor;
    private final TransactionIdStore transactionIdStore;
    private final long transactionId;
    private final KernelVersionRepository kernelVersionRepository;
    private final BlockCommandSerialization commandSerialization;

    MinimalTestBlockTransactionApplier(
            Stores stores,
            Dispatcher monitor,
            BlockCachedStoreCursors storeCursors,
            LogMetadataProvider logMetadataProvider) {
        // Using void like index update listener
        super(
                stores,
                logMetadataProvider.kernelVersion(),
                new DatabaseSchemaState(NullLogProvider.getInstance()),
                new IndexUpdateListener.Adapter(),
                null,
                TransactionApplicationMode.EXTERNAL,
                ctx -> IdUpdateListener.IGNORE,
                null,
                NULL_CONTEXT,
                storeCursors,
                EmptyMemoryTracker.INSTANCE,
                new ZeroRelationshipDegreesLatches(),
                logMetadataProvider,
                Subject.AUTH_DISABLED,
                false);
        this.transactionIdStore = logMetadataProvider;
        this.monitor = monitor;
        this.transactionId = transactionIdStore.nextCommittingTransactionId();
        this.kernelVersionRepository = logMetadataProvider;
        beginTx(transactionId, UNKNOWN_APPEND_INDEX, true);
        this.transactionIdStore.transactionCommitted(transactionId, transactionId + 5, 0);
        this.commandSerialization = BlockCommandReaderFactory.INSTANCE.get(kernelVersionRepository.kernelVersion());
    }

    @Override
    public boolean visit(StorageCommand command) throws IOException {
        command = BlockStorageEngineForTest.serializeAndDeserialize(command, commandSerialization.kernelVersion());
        boolean result = super.visit(command);
        ((BlockCommand) command).accept(monitor);
        return result;
    }

    @Override
    public void accept(StorageCommand storageCommand) {
        try {
            visit(storageCommand);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public void close() {
        try {
            super.close();
            transactionIdStore.transactionClosed(
                    transactionId, BASE_APPEND_INDEX, kernelVersionRepository.kernelVersion(), 0, 0, 0);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
