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

import static org.assertj.core.api.Assertions.fail;
import static org.neo4j.io.ByteUnit.kibiBytes;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.storageengine.AppendIndexProvider.UNKNOWN_APPEND_INDEX;
import static org.neo4j.storageengine.api.LogPositionMetadata.NO_METADATA;
import static org.neo4j.storageengine.api.TransactionIdStore.UNKNOWN_CHUNK_ID;
import static org.neo4j.wal.LastAppendBatchInfoProvider.EMPTY_LAST_APPEND_BATCH_INFO_PROVIDER;
import static org.neo4j.wal.LogTermProvider.UNKNOWN_TERM_PROVIDER;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.BufferOverflowException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongConsumer;
import org.apache.commons.lang3.mutable.MutableObject;
import org.neo4j.common.EmptyDependencyResolver;
import org.neo4j.common.Subject;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.exceptions.KernelException;
import org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector;
import org.neo4j.internal.id.DefaultIdGeneratorFactory;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.internal.schema.IndexConfigCompleter;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.StorageEngineIndexingBehaviour;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.prefetch.PagePrefetcher;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.DatabaseCreationOptions;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.KernelVersionProvider;
import org.neo4j.kernel.impl.api.DatabaseSchemaState;
import org.neo4j.lock.LockTracer;
import org.neo4j.lock.ResourceLocker;
import org.neo4j.logging.InternalLogProvider;
import org.neo4j.logging.NullLogProvider;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.monitoring.DatabaseHealth;
import org.neo4j.monitoring.ExceptionHandlerService;
import org.neo4j.monitoring.HealthEventGenerator;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.storageengine.api.CommandBatch;
import org.neo4j.storageengine.api.CommandCreationContext;
import org.neo4j.storageengine.api.Leases;
import org.neo4j.storageengine.api.LogMetadataProviderImpl;
import org.neo4j.storageengine.api.LogPositionMetadata;
import org.neo4j.storageengine.api.StandardConstraintRuleAccessor;
import org.neo4j.storageengine.api.StorageCommand;
import org.neo4j.storageengine.api.StorageEngineTransaction;
import org.neo4j.storageengine.api.StoreIdentifier;
import org.neo4j.storageengine.api.TransactionApplicationMode;
import org.neo4j.storageengine.api.TransactionIdStore;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.api.txstate.TxStateVisitor;
import org.neo4j.string.Mask;
import org.neo4j.test.LatestVersions;
import org.neo4j.test.scheduler.OtherThreadJobScheduler;
import org.neo4j.time.Clocks;
import org.neo4j.token.CreatingTokenHolder;
import org.neo4j.token.TokenCreator;
import org.neo4j.token.TokenHolders;
import org.neo4j.token.api.TokenHolder;
import org.neo4j.wal.CheckpointInfo;
import org.neo4j.wal.CompleteCommandBatch;
import org.neo4j.wal.EmptyLogTailMetadata;
import org.neo4j.wal.InMemoryClosableChannel;
import org.neo4j.wal.LogPosition;
import org.neo4j.wal.LogTailMetadata;
import org.neo4j.wal.files.LogTailInformation;

public class BlockStorageEngineForTest {
    private static HealthEventGenerator failOnPanic() {
        return new HealthEventGenerator.Adaptor() {

            @Override
            public void panic(Throwable causeOfPanic) {
                fail("Should not panic", causeOfPanic);
            }
        };
    }

    private static class SimpleTokenCreator implements TokenCreator {
        private final AtomicInteger highId = new AtomicInteger(1);

        @Override
        public int createToken(String name, boolean internal) {
            return highId.incrementAndGet();
        }
    }

    private static class NoopIndexConfigCompletor implements IndexConfigCompleter {
        @Override
        public IndexDescriptor completeConfiguration(
                IndexDescriptor index, StorageEngineIndexingBehaviour indexingBehaviour) {
            return index;
        }
    }

    public interface TransactionContext {
        void accept(TxStateVisitor target, CommandCreationContext context, StoreCursors storeCursors) throws Exception;
    }

    public static StorageEngineTransaction createAndApplyTransaction(
            BlockStorageEngine storageEngine, TransactionContext transaction) throws Exception {
        return createAndApplyTransactions(storageEngine, TransactionApplicationMode.INTERNAL, transaction);
    }

    public static StorageEngineTransaction createAndApplyTransaction(
            BlockStorageEngine storageEngine,
            TransactionContext transaction,
            KernelVersionProvider kernelVersionProvider)
            throws Exception {
        return createAndApplyTransactions(
                storageEngine, TransactionApplicationMode.INTERNAL, kernelVersionProvider, transaction);
    }

    public static StorageEngineTransaction createAndApplyTransactions(
            BlockStorageEngine storageEngine,
            TransactionApplicationMode applicationMode,
            TransactionContext... transactions)
            throws Exception {
        return createAndApplyTransactions(
                storageEngine, applicationMode, LatestVersions.LATEST_KERNEL_VERSION_PROVIDER, transactions);
    }

    public static StorageEngineTransaction createAndApplyTransactions(
            BlockStorageEngine storageEngine,
            TransactionApplicationMode applicationMode,
            KernelVersionProvider kernelVersionProvider,
            TransactionContext... transactions)
            throws Exception {
        try (var context = storageEngine.newCommandCreationContext(false, INSTANCE);
                var storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                var reader = storageEngine.newReader()) {
            List<SingleTxToApply> builtTransactions = new ArrayList<>();
            for (var transaction : transactions) {
                builtTransactions.add(
                        toTx(storageEngine, context, storageCursors, reader, transaction, kernelVersionProvider));
            }
            var tx = asLinkedBatch(builtTransactions);
            storageEngine.apply(tx, applicationMode, EmptyMemoryTracker.INSTANCE);
            for (var builtTransaction : builtTransactions) {
                builtTransaction.commit();
                builtTransaction.close();
            }
            return tx;
        }
    }

    static SingleTxToApply toTx(
            BlockStorageEngine storageEngine,
            CommandCreationContext context,
            BlockCachedStoreCursors storageCursors,
            BlockStorageReader reader,
            TransactionContext transaction,
            KernelVersionProvider kernelVersionProvider)
            throws KernelException {
        context.initialize(
                kernelVersionProvider,
                NULL_CONTEXT,
                storageCursors,
                CommandCreationContext.NO_TRANSACTION_SEQUENCE_NUMBER,
                CommandCreationContext.NO_STARTTIME_OF_OLDEST_TRANSACTION,
                ResourceLocker.IGNORE,
                () -> LockTracer.NONE);
        var transactionState = new StubReadableTransactionState(
                txStateVisitor -> transaction.accept(txStateVisitor, context, storageCursors));
        var commands = storageEngine.createCommands(
                transactionState,
                reader,
                context,
                LockTracer.NONE,
                TxStateVisitor.NO_DECORATION,
                NULL_CONTEXT,
                storageCursors,
                EmptyMemoryTracker.INSTANCE);
        smokeTestDumpCommands(commands);
        commands = roundTripThroughSerializationAndDeserialization(commands, kernelVersionProvider.kernelVersion());
        var metaDataProvider = storageEngine.logMetadataProvider();
        return new SingleTxToApply(
                commands,
                storageCursors,
                metaDataProvider,
                kernelVersionProvider.kernelVersion(),
                metaDataProvider.nextCommittingTransactionId());
    }

    private static List<StorageCommand> roundTripThroughSerializationAndDeserialization(
            List<StorageCommand> commands, KernelVersion kernelVersion) {
        return commands.stream()
                .map(cmd -> serializeAndDeserialize(cmd, kernelVersion))
                .toList();
    }

    public static StorageCommand serializeAndDeserialize(StorageCommand command, KernelVersion kernelVersion) {
        try {
            var serialization = BlockCommandReaderFactory.INSTANCE.get(kernelVersion);
            int bufferSize = (int) kibiBytes(32);
            while (true) {
                try {
                    var channel = new InMemoryClosableChannel(bufferSize);
                    command.serialize(channel);
                    var readCommand = serialization.read(channel, EmptyMemoryTracker.INSTANCE);
                    if (!readCommand.equals(command)) {
                        throw new IllegalStateException(String.format(
                                "Deserialized command%n%s%ndoes not match original command%n%s", readCommand, command));
                    }
                    return readCommand;
                } catch (BufferOverflowException | BufferFullException e) {
                    bufferSize *= 2;
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Do a very broad-stroke test to see if the command.toString() method works w/o throwing any exception.
     */
    private static void smokeTestDumpCommands(List<StorageCommand> commands) {
        for (var command : commands) {
            command.toString(Mask.NO);
            command.toString(Mask.YES);
        }
    }

    public static SingleTxToApply createTransaction(BlockStorageEngine storageEngine, TransactionContext transaction)
            throws KernelException {
        try (var context = storageEngine.newCommandCreationContext(false, INSTANCE);
                var storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                var reader = storageEngine.newReader()) {
            return toTx(
                    storageEngine,
                    context,
                    storageCursors,
                    reader,
                    transaction,
                    LatestVersions.LATEST_KERNEL_VERSION_PROVIDER);
        }
    }

    public static SingleTxToApply withStoreCursors(SingleTxToApply tx, StoreCursors storeCursors) {
        return tx.withStoreCursors(storeCursors);
    }

    private static StorageEngineTransaction asLinkedBatch(List<SingleTxToApply> transactions) {
        SingleTxToApply prev = null;
        for (SingleTxToApply transaction : transactions) {
            if (prev != null) {
                prev.setNext(transaction);
            }
            prev = transaction;
        }
        return transactions.get(0);
    }

    public static LogTailMetadata captureLogTailMetaData(BlockStorageEngine storageEngine) {
        var logPosition = new LogPosition(0, 0);
        var storeId = storageEngine.metadataProvider().getStoreId();
        return new LogTailInformation(
                new CheckpointInfo(
                        logPosition,
                        logPosition,
                        storeId,
                        logPosition,
                        logPosition,
                        logPosition,
                        KernelVersion.DEFAULT_BOOTSTRAP_VERSION,
                        KernelVersion.DEFAULT_BOOTSTRAP_VERSION.version(),
                        storageEngine.logMetadataProvider().getLastCommittedTransaction(),
                        storageEngine.logMetadataProvider().getLastAppendIndex(),
                        storageEngine
                                .logMetadataProvider()
                                .getLastCommittedBatch()
                                .consensusIndex(),
                        storageEngine
                                .logMetadataProvider()
                                .getLastCommittedBatch()
                                .checksum(),
                        KernelVersion.DEFAULT_BOOTSTRAP_VERSION,
                        "capture"),
                false,
                -1,
                false,
                0,
                (byte) 0,
                StoreIdentifier.newStoreIdentifier(storeId),
                KernelVersionProvider.THROWING_PROVIDER,
                LatestVersions.LATEST_LOG_FORMAT_PROVIDER,
                UNKNOWN_TERM_PROVIDER,
                EMPTY_LAST_APPEND_BATCH_INFO_PROVIDER);
    }

    static class SingleTxToApply implements StorageEngineTransaction {
        private final List<StorageCommand> commands;
        private final StoreCursors storeCursors;
        private final TransactionIdStore transactionIdStore;
        private final KernelVersion kernelVersion;
        private final long transactionId;
        private final CommandBatch commandBatch;
        private SingleTxToApply next;

        SingleTxToApply(
                List<StorageCommand> commands,
                StoreCursors storeCursors,
                TransactionIdStore transactionIdStore,
                KernelVersion kernelVersion,
                long transactionId) {
            this.commands = commands;
            this.storeCursors = storeCursors;
            this.transactionIdStore = transactionIdStore;
            this.kernelVersion = kernelVersion;
            this.transactionId = transactionId;
            this.commandBatch = new CompleteCommandBatch(
                    commands, 0, 0, 0, 0, 0, Leases.NO_LEASES, kernelVersion, Subject.AUTH_DISABLED);
            this.commandBatch.setAppendIndex(transactionId + 5);
        }

        SingleTxToApply withStoreCursors(StoreCursors storeCursors) {
            return new SingleTxToApply(commands, storeCursors, transactionIdStore, kernelVersion, transactionId);
        }

        @Override
        public long transactionId() {
            return transactionId;
        }

        @Override
        public long transactionId(long externalId) {
            throw new IllegalStateException("This impl isn't relevant for this test and should never be called.");
        }

        @Override
        public long chunkId() {
            return UNKNOWN_CHUNK_ID;
        }

        @Override
        public long previousBatchAppendIndex() {
            return UNKNOWN_APPEND_INDEX;
        }

        @Override
        public CursorContext cursorContext() {
            return NULL_CONTEXT;
        }

        @Override
        public StoreCursors storeCursors() {
            return storeCursors;
        }

        @Override
        public StorageEngineTransaction next() {
            return next;
        }

        @Override
        public void next(StorageEngineTransaction next) {}

        @Override
        public void onClose(LongConsumer closedCallback) {}

        @Override
        public void commit() {
            transactionIdStore.transactionCommitted(transactionId, commandBatch.appendIndex(), 0);
        }

        @Override
        public CommandBatch commandBatch() {
            return commandBatch;
        }

        @Override
        public LogPositionMetadata logPositionMetadata() {
            return NO_METADATA;
        }

        @Override
        public void batchAppended(
                long appendIndex, LogPosition beforeCommit, LogPosition positionAfter, int checksum) {}

        @Override
        public void updateClusteredInfo(long transactionId, long appendIndex, long chunkId) {}

        @Override
        public void close() {
            transactionIdStore.transactionClosed(transactionId, commandBatch.appendIndex(), kernelVersion, 0, 0, 0);
        }

        @Override
        public Subject subject() {
            return Subject.AUTH_DISABLED;
        }

        void setNext(SingleTxToApply transaction) {
            this.next = transaction;
        }
    }

    public static IdGeneratorFactory makeDefaultIdFactory(FileSystemAbstraction fs) {
        return new DefaultIdGeneratorFactory(
                fs, RecoveryCleanupWorkCollector.immediate(), PageCacheTracer.NULL, "my db");
    }

    public static class Builder {

        private final FileSystemAbstraction fs;
        private final BlockDatabaseLayout layout;
        private final PageCache pageCache;
        private IdGeneratorFactory idGeneratorFactory;
        private CursorAccessPatternTracer cursorAccessPatternTracer =
                CursorAccessPatternTracer.decidedByFeatureToggle();
        private BlockStoreVersions supportedVersions = BlockStoreVersions.INSTANCE;
        private Stores.BaseRecordUnitSizes baseRecordUnitSizes = Stores.DEFAULT_RECORD_SIZES;
        private InternalLogProvider logProvider = NullLogProvider.getInstance();
        private Config config;
        private boolean multiVersion;
        private final JobScheduler jobScheduler = new OtherThreadJobScheduler();

        public Builder(FileSystemAbstraction fs, BlockDatabaseLayout layout, PageCache pageCache) {
            this.fs = fs;
            this.layout = layout;
            this.pageCache = pageCache;
            this.config = Config.defaults();
        }

        Builder with(CursorAccessPatternTracer cursorAccessPatternTracer) {
            this.cursorAccessPatternTracer = cursorAccessPatternTracer;
            return this;
        }

        Builder with(BlockStoreVersions supportedVersions) {
            this.supportedVersions = supportedVersions;
            return this;
        }

        Builder with(Stores.BaseRecordUnitSizes baseRecordUnitSizes) {
            this.baseRecordUnitSizes = baseRecordUnitSizes;
            return this;
        }

        Builder with(InternalLogProvider logProvider) {
            this.logProvider = logProvider;
            return this;
        }

        Builder with(IdGeneratorFactory idGeneratorFactory) {
            this.idGeneratorFactory = idGeneratorFactory;
            return this;
        }

        public Builder with(Config config) {
            this.config = config;
            return this;
        }

        Builder multiVersion() {
            this.multiVersion = true;
            return this;
        }

        public BlockStorageEngine build() throws IOException {
            fs.mkdirs(layout.databaseDirectory());
            var tokenHolders = new TokenHolders(
                    new CreatingTokenHolder(new SimpleTokenCreator(), TokenHolder.TYPE_PROPERTY_KEY),
                    new CreatingTokenHolder(new SimpleTokenCreator(), TokenHolder.TYPE_LABEL),
                    new CreatingTokenHolder(new SimpleTokenCreator(), TokenHolder.TYPE_RELATIONSHIP_TYPE));
            DatabaseHealth databaseHealth = new DatabaseHealth(failOnPanic(), logProvider.getLog(DatabaseHealth.class));
            var memoryTracker = EmptyMemoryTracker.INSTANCE;
            var clock = Clocks.systemClock();
            var logTailMetadata = new EmptyLogTailMetadata(config);
            var vectorStores = new MutableObject<VectorStoreHolder>();
            config.setIfNotSet(GraphDatabaseSettings.db_format, BlockStorageEngineFactory.NAME);
            final var blockStorageEngine = new BlockStorageEngine(
                    fs,
                    clock,
                    layout,
                    config,
                    pageCache,
                    tokenHolders,
                    new DatabaseSchemaState(logProvider),
                    new StandardConstraintRuleAccessor(),
                    new NoopIndexConfigCompletor(),
                    idGeneratorFactory == null ? makeDefaultIdFactory(fs) : idGeneratorFactory,
                    databaseHealth,
                    jobScheduler,
                    logProvider,
                    RecoveryCleanupWorkCollector.immediate(),
                    CursorContextFactory.NULL_CONTEXT_FACTORY,
                    PageCacheTracer.NULL,
                    cursorAccessPatternTracer,
                    memoryTracker,
                    new LogMetadataProviderImpl(logTailMetadata),
                    supportedVersions,
                    PagePrefetcher.DISABLED,
                    EmptyDependencyResolver.EMPTY_RESOLVER,
                    b -> b.with(baseRecordUnitSizes),
                    new ExceptionHandlerService(logProvider),
                    VectorStoreHolderFactory.defaultWith(DirectVectorStoreCreator.of(vectorStores::get)),
                    multiVersion,
                    DatabaseCreationOptions.EMPTY_CREATION_OPTIONS);
            vectorStores.setValue(blockStorageEngine.stores().vectorStores);

            return blockStorageEngine;
        }
    }
}
