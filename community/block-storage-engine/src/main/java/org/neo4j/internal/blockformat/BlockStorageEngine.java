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

import static org.neo4j.internal.blockformat.BlockStorageEngineFactory.ID;
import static org.neo4j.internal.blockformat.BlockStorageEngineFactory.NAME;
import static org.neo4j.kernel.lifecycle.LifecycleAdapter.onInit;
import static org.neo4j.token.api.TokenConstants.ANY_LABEL;
import static org.neo4j.token.api.TokenConstants.ANY_RELATIONSHIP_TYPE;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.time.Clock;
import java.util.Collection;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Function;
import org.eclipse.collections.api.set.ImmutableSet;
import org.eclipse.collections.api.set.primitive.LongSet;
import org.neo4j.collection.diffset.LongDiffSets;
import org.neo4j.collection.trackable.HeapTrackingArrayList;
import org.neo4j.collection.trackable.HeapTrackingCollections;
import org.neo4j.common.DependencyResolver;
import org.neo4j.common.Subject;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.counts.CountsStore;
import org.neo4j.exceptions.KernelException;
import org.neo4j.exceptions.UnderlyingStorageException;
import org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector;
import org.neo4j.internal.blockformat.indexcommand.BlockIndexUpdateCommandApplier;
import org.neo4j.internal.blockformat.indexcommand.BlockIndexUpdatesState;
import org.neo4j.internal.blockformat.indexcommand.DirectIndexUpdatesListener;
import org.neo4j.internal.blockformat.indexcommand.NodeBasedTransactionToIndexUpdateVisitor;
import org.neo4j.internal.blockformat.indexcommand.NoopBlockIndexUpdateCommandApplier;
import org.neo4j.internal.diagnostics.DiagnosticsLogger;
import org.neo4j.internal.diagnostics.DiagnosticsManager;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.internal.id.IdType;
import org.neo4j.internal.kernel.api.exceptions.TransactionApplyKernelException;
import org.neo4j.internal.schema.IndexConfigCompleter;
import org.neo4j.internal.schema.SchemaState;
import org.neo4j.internal.schema.StorageEngineIndexingBehaviour;
import org.neo4j.io.async.AsyncBlockAccessor;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.prefetch.PagePrefetcher;
import org.neo4j.io.pagecache.tracing.DatabaseFlushEvent;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.DatabaseCreationOptions;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.impl.store.stats.StoreEntityCounters;
import org.neo4j.kernel.lifecycle.LifeContainer;
import org.neo4j.kernel.lifecycle.Lifecycle;
import org.neo4j.kernel.recovery.RecoveryStartupChecker;
import org.neo4j.lock.LockService;
import org.neo4j.lock.LockTracer;
import org.neo4j.lock.ResourceLocker;
import org.neo4j.logging.InternalLog;
import org.neo4j.logging.InternalLogProvider;
import org.neo4j.logging.LogProvider;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.monitoring.DatabaseHealth;
import org.neo4j.monitoring.ExceptionHandlerService;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.storageengine.api.CommandBatch;
import org.neo4j.storageengine.api.CommandCreationContext;
import org.neo4j.storageengine.api.CommandReaderFactory;
import org.neo4j.storageengine.api.ConstraintRuleAccessor;
import org.neo4j.storageengine.api.CountsDelta;
import org.neo4j.storageengine.api.IndexUpdateListener;
import org.neo4j.storageengine.api.IndexUpdatesListener;
import org.neo4j.storageengine.api.LogMetadataProvider;
import org.neo4j.storageengine.api.MetadataProvider;
import org.neo4j.storageengine.api.StorageCommand;
import org.neo4j.storageengine.api.StorageEngine;
import org.neo4j.storageengine.api.StorageEngineCharacteristics;
import org.neo4j.storageengine.api.StorageEngineTransaction;
import org.neo4j.storageengine.api.StorageFileSelection;
import org.neo4j.storageengine.api.StorageLocks;
import org.neo4j.storageengine.api.StorageReader;
import org.neo4j.storageengine.api.TransactionApplicationMode;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.api.enrichment.Enrichment;
import org.neo4j.storageengine.api.enrichment.EnrichmentCommand;
import org.neo4j.storageengine.api.txstate.ReadableTransactionState;
import org.neo4j.storageengine.api.txstate.TransactionCountingStateVisitor;
import org.neo4j.storageengine.api.txstate.TransactionStateBehaviour;
import org.neo4j.storageengine.api.txstate.TxStateVisitor;
import org.neo4j.storageengine.api.txstate.TxStateVisitor.Decorator;
import org.neo4j.storageengine.api.txstate.validation.TransactionValidatorFactory;
import org.neo4j.storageengine.util.IdGeneratorUpdatesWorkSync;
import org.neo4j.storageengine.util.IndexUpdatesWorkSync;
import org.neo4j.token.TokenHolders;
import org.neo4j.wal.entry.LogFormat;

/**
 * <pre>
 *            %OO(
 *         *OOOOOO(
 *        (OOOOOOOO%
 *       *%/OOOOOOOO&
 *      /O&(OOOOOOOOOO
 *      ,OOOOOOOOOOOOOOO,
 *       (OOOOOOOOOOOOOOOOO,
 *        OOOOOOOOOOOOOOOOOOO.
 *        &OOOOOOOOOOOOOOOOOOO,
 *        /OOOOOOOOOOOOOOOOOOOO,
 *         OOOOOOOOOOOOOOOOOOOOO
 *         OOOOOOOOOOOOOOOOOOOOO#
 *        (OOOOOOOOOOOOOOOOOOOOOOOO#
 *        &OOOOOOOOOOOOOOOOOOOOOOOOOOO.
 *       .OOOOOOOOOOOOOOOOOOOOOOOOOOOOOO,
 *       (OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO
 *       &OOOOOOOOOOOOOOOOOOOOOOOOOOOOOO#
 *      .OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO#
 *      (OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO*
 *      OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO(
 *     ,OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO%.
 *     OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO&
 *    .&*OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO(
 *    #  OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO#
 *       %.OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO,
 *       *..OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO*
 *          /OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO
 *           (OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO(
 *            *OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO&,
 *              OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO%
 *               %OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO(
 *                 OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO&(
 *                  *OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO&.
 *                    /OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO*
 *                     (OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO#
 *                      &OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO*
 *                       OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO%
 *                       .OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO*
 *                        .OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO(.
 *                         ,OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO%/.         ,
 *                          ,OOOOOOOOOOOOOO.O/*OOOOOOOO/           ,(&OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO%OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO.
 *                            OOOOOOOOO*#O#   .OOOOOOOO*                OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO(  ,&OOOOOOOOOOOOOOOOOOOOOOOOOO*
 *                             #OOOOOOO* .     OOOOOOOO.                #OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO&      .OOOOOOOOOOOOOOOOOOO(
 *                              OOOOOOO,       &OOOOOOO                  OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO          .#OOOOOOO&(,
 *                              OOOOOOO,       #OOOOOO&                  .OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO#                ./%&OOO&*
 *                              OOOOOOO.       /OOOOOO&                   ,OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO*
 *                             ,OOOOOOO        ,OOOOOO#                     OOOOOOOOOOOOOOOO(OOOOOOOOOOOOOOOO%
 *                             %OOOOOOO         OOOOOO(                      (OOOOOOOOOOOOOO   /OOOOOOOOOOOOOOOO.
 *                             OOOOOOO#         &OOOOO*                        OOOOOOOOOOOOO      ,OOOOOOOOOOOOOOO
 *                            OOOOOOO#          OOOOOO.                          &OOOOOOOOOO         .OOOOOOOOOOOOO
 *                           &OOOOOO/          %OOOOOO                             %OOOOOOOO/           #OOOOOOOOOO,
 *                          &OOOOOO*          &OOOOOO,                               .OOOOOOO.           .OOOOOOOOO&
 *                    .#&O&OOOOOOO,         ,OOOOOOO%                                 #OOOOOOO.            &OOOOOOOO*
 *                  .OOOOOOOOOOOO(      *OOOOOOOOOOO                                  /OOOOOOO#             /OOOOOOOO
 *             OOOOOOOOOOOOOOOOOO*.    OOOOOOOOOOOO*                                  *OOOOOOO                OOOOOOO&
 *            &OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO&&#(/*.                             (OOOOOO*                 &OOOOOO#
 *           /OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO,             &OOOOO&                   %OOOOOO/
 *          .OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO&,       *OOOOOO#                   .OOOOOOO*
 *          %OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO&OOOOOOOOOO,                   *OOOOOOO&
 *         ,OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO.                   OOOOOOOO*
 *         OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO&%/,            %OOOOOOOOO&
 *        %OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO,
 *       ,OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO(
 *       OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO*
 *    ,OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO,
 * ,OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO.
 * OOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOOO&
 * </pre>
 *
 * The Block storage engine, formerly known as the Freki storage engine
 */
public class BlockStorageEngine extends LifeContainer implements StorageEngine {
    private final Config config;
    private final TokenHolders tokenHolders;
    private final SchemaState schemaState;
    private final ConstraintRuleAccessor constraintSemantics;
    private final IdGeneratorFactory idGeneratorFactory;
    private final DatabaseHealth databaseHealth;
    private final CursorContextFactory contextFactory;
    private final CursorAccessPatternTracer cursorAccessPatternTracer;
    private final MemoryTracker otherMemoryTracker; // TODO we should probably track some memory
    private final LogMetadataProvider logMetadataProvider;

    private final Stores stores;
    private final IdGeneratorUpdatesWorkSync idGeneratorUpdatesWorkSync;
    private final boolean doLockVerification;
    private final ZeroRelationshipDegreesLatches zeroRelationshipDegreesLatches = new ZeroRelationshipDegreesLatches();
    private final ThrottledOldestLivingTxSupplier sharedThrottlerForStartTimeOfOldestTx;
    private final Clock clock;
    private IndexUpdatesWorkSync indexUpdatesWorkSync;
    private IndexUpdateListener indexUpdateListener;
    private final InternalErrorTracer internalErrorTracer;
    private final PagePrefetcher pagePrefetcher;
    private final boolean multiVersion;
    private final TransactionStateBehaviour txStateBehaviour;
    private final LogProvider logProvider;

    protected BlockStorageEngine(
            FileSystemAbstraction fs,
            Clock clock,
            BlockDatabaseLayout databaseLayout,
            Config config,
            PageCache pageCache,
            TokenHolders tokenHolders,
            SchemaState schemaState,
            ConstraintRuleAccessor constraintSemantics,
            IndexConfigCompleter indexConfigCompleter,
            IdGeneratorFactory plainIdGeneratorFactory,
            DatabaseHealth databaseHealth,
            JobScheduler jobScheduler,
            InternalLogProvider logProvider,
            RecoveryCleanupWorkCollector recoveryCleanupWorkCollector,
            CursorContextFactory contextFactory,
            PageCacheTracer pageCacheTracer,
            CursorAccessPatternTracer cursorAccessPatternTracer,
            MemoryTracker otherMemoryTracker,
            LogMetadataProvider logMetadataProvider,
            BlockStoreVersions supportedVersions,
            PagePrefetcher pagePrefetcher,
            DependencyResolver databaseDependencies,
            Function<Stores.Builder, Stores.Builder> storeCustomizations,
            ExceptionHandlerService exceptionHandlerService,
            VectorStoreHolderFactory vectorStoreHolderFactory,
            boolean multiVersion,
            DatabaseCreationOptions databaseCreationOptions)
            throws IOException {
        this.clock = clock;
        this.config = config;
        this.tokenHolders = tokenHolders;
        this.schemaState = schemaState;
        this.constraintSemantics = constraintSemantics;
        this.databaseHealth = databaseHealth;
        this.contextFactory = contextFactory;
        this.cursorAccessPatternTracer = cursorAccessPatternTracer;
        this.otherMemoryTracker = otherMemoryTracker;
        this.logMetadataProvider = logMetadataProvider;
        this.pagePrefetcher = pagePrefetcher;
        this.idGeneratorUpdatesWorkSync = new IdGeneratorUpdatesWorkSync();
        this.idGeneratorFactory =
                new WorkSyncRegisteringIdGeneratorFactory(plainIdGeneratorFactory, idGeneratorUpdatesWorkSync);
        RecoveryStartupChecker recoveryStartupChecker = databaseDependencies
                .resolveOptionalDependency(RecoveryStartupChecker.class)
                .orElse(RecoveryStartupChecker.EMPTY_CHECKER);

        this.multiVersion = multiVersion;
        this.stores = storeCustomizations
                .apply(Stores.blockStores(fs, databaseLayout, pageCache, supportedVersions, logMetadataProvider)
                        .with(vectorStoreHolderFactory)
                        .with(config)
                        .with(this.idGeneratorFactory)
                        .with(contextFactory)
                        .with(pageCacheTracer)
                        .with(recoveryCleanupWorkCollector)
                        .with(constraintSemantics)
                        .with(indexConfigCompleter)
                        .with(otherMemoryTracker)
                        .with(cursorAccessPatternTracer)
                        .with(logProvider)
                        .with(databaseDependencies)
                        .with(databaseHealth)
                        .with(jobScheduler)
                        .with(databaseCreationOptions)
                        .with(recoveryStartupChecker))
                .build();
        this.doLockVerification =
                config.get(GraphDatabaseInternalSettings.additional_lock_verification) && !multiVersion;
        life.add(stores);
        // Throttling access to start time of oldest active transaction makes sure that it is not evaluated too often.
        this.sharedThrottlerForStartTimeOfOldestTx = new ThrottledOldestLivingTxSupplier(clock, 1_000L, 0L);
        this.internalErrorTracer = config.get(GraphDatabaseInternalSettings.trace_internal_transaction_errors)
                ? new InternalErrorTracer.Impl(logProvider, exceptionHandlerService)
                : InternalErrorTracer.NO_TRACER;
        this.txStateBehaviour = new BlockTransactionStateBehaviour(multiVersion);
        this.logProvider = logProvider;
    }

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public byte id() {
        return ID;
    }

    @Override
    public CommandCreationContext newCommandCreationContext(boolean multiVersioned, MemoryTracker memoryTracker) {
        Tombstones tombstones = multiVersioned
                ? new TransactionTombstonesFormat()
                : new TimestampTombstonesFormat(clock, sharedThrottlerForStartTimeOfOldestTx);
        return new BlockCommandCreationContext(
                stores,
                idGeneratorFactory,
                tombstones,
                internalErrorTracer,
                memoryTracker,
                cursorAccessPatternTracer,
                multiVersioned);
    }

    @Override
    public TransactionValidatorFactory createTransactionValidatorFactory(Config config) {
        return multiVersion
                ? new BlockTransactionCommandValidatorFactory(stores, config, logProvider)
                : TransactionValidatorFactory.EMPTY_VALIDATOR_FACTORY;
    }

    @Override
    public StorageLocks createStorageLocks(ResourceLocker locker) {
        return new BlockStorageLocks(locker);
    }

    @Override
    public StoreEntityCounters storeEntityCounters() {
        return new EntityCounters(idGeneratorFactory, stores.countsStore, stores.schemaCache);
    }

    @Override
    public void addIndexUpdateListener(IndexUpdateListener indexUpdateListener) {
        this.indexUpdateListener = indexUpdateListener;
        if (!multiVersion) {
            this.indexUpdatesWorkSync = new IndexUpdatesWorkSync(
                    indexUpdateListener, config.get(GraphDatabaseInternalSettings.parallel_index_updates_apply));
        }
    }

    @Override
    public List<StorageCommand> createCommands(
            ReadableTransactionState state,
            StorageReader storageReader,
            CommandCreationContext creationContext,
            LockTracer lockTracer,
            Decorator additionalTxStateVisitor,
            CursorContext cursorContext,
            StoreCursors storeCursors,
            MemoryTracker memoryTracker)
            throws KernelException {
        var target = HeapTrackingCollections.<StorageCommand>newArrayList(memoryTracker);
        var blockCommandCreationContext = (BlockCommandCreationContext) creationContext;
        var locks = blockCommandCreationContext.getLocks();
        var serialization = BlockCommandReaderFactory.INSTANCE.get(blockCommandCreationContext.kernelVersion());
        var commandConsumer = createCommandConsumer(state, target, locks);
        var main = new CommandCreator(
                blockCommandCreationContext,
                serialization,
                commandConsumer,
                stores,
                constraintSemantics,
                storeCursors,
                cursorContext,
                memoryTracker,
                multiVersion,
                state.isFinalChunk(),
                state.addedAndRemovedRelationships().getRemovedFromAdded());
        var withCounts = trackCounts(
                serialization,
                commandConsumer,
                main,
                state,
                blockCommandCreationContext,
                storageReader,
                cursorContext,
                storeCursors,
                memoryTracker);
        var withTracing = withErrorTracing(withCounts);
        var complete = withIndexCommands(
                withTracing, storageReader, cursorContext, storeCursors, memoryTracker, commandConsumer, serialization);

        extractCommandsFromTxState(
                stores, locks, storeCursors, lockTracer, memoryTracker, state, complete, additionalTxStateVisitor);
        return target;
    }

    protected void extractCommandsFromTxState(
            Stores stores,
            ResourceLocker locks,
            StoreCursors storeCursors,
            LockTracer lockTracer,
            MemoryTracker memoryTracker,
            ReadableTransactionState state,
            TxStateVisitor createCommandsVisitor,
            Decorator additionalTxStateVisitor)
            throws KernelException {
        try (var lockHelper = new LockHelper(stores, locks, storeCursors, lockTracer, memoryTracker);
                var visitor = additionalTxStateVisitor.apply(createCommandsVisitor)) {
            state.accept(lockHelper);
            state.accept(visitor);
        }
    }

    private TxStateVisitor withIndexCommands(
            TxStateVisitor visitor,
            StorageReader storageReader,
            CursorContext cursorContext,
            StoreCursors storeCursors,
            MemoryTracker memoryTracker,
            Consumer<StorageCommand> commandConsumer,
            BlockCommandSerialization serialization) {
        if (txStateBehaviour.useIndexCommands()) {
            return new NodeBasedTransactionToIndexUpdateVisitor(
                    visitor,
                    new BlockIndexUpdatesState(commandConsumer, serialization, memoryTracker),
                    storageReader,
                    cursorContext,
                    storeCursors,
                    memoryTracker);
        }
        return visitor;
    }

    private TxStateVisitor withErrorTracing(TxStateVisitor visitor) {
        if (internalErrorTracer == InternalErrorTracer.NO_TRACER) {
            return visitor;
        }
        return new ExceptionReportingCommandCreator(visitor, internalErrorTracer);
    }

    private Consumer<StorageCommand> createCommandConsumer(
            ReadableTransactionState state, HeapTrackingArrayList<StorageCommand> target, ResourceLocker locks) {
        Consumer<StorageCommand> commandConsumer = target::add;
        if (doLockVerification) {
            return commandConsumer.andThen(createLockVerification(locks, state)::verifySufficientlyLocked);
        }
        return commandConsumer;
    }

    protected CommandLockVerification createLockVerification(ResourceLocker locker, ReadableTransactionState txState) {
        return new CommandLockVerification.Impl(locker, txState);
    }

    @Override
    public StorageCommand.VersionUpgradeCommand createUpgradeCommand(
            KernelVersion from, KernelVersion to, LogFormat logFormatTo) {
        BlockCommandSerialization serialization = BlockCommandReaderFactory.INSTANCE.get(from);
        return BlockCommand.UpgradeCommand.create(serialization, from, to, logFormatTo, otherMemoryTracker);
    }

    @Override
    public EnrichmentCommand createEnrichmentCommand(KernelVersion kernelVersion, Enrichment enrichment) {
        var serialization = BlockCommandReaderFactory.INSTANCE.get(kernelVersion);
        return new BlockEnrichmentCommand(serialization, enrichment);
    }

    private TxStateVisitor trackCounts(
            BlockCommandSerialization serialization,
            Consumer<StorageCommand> commandConsumer,
            TxStateVisitor main,
            ReadableTransactionState state,
            BlockCommandCreationContext creationContext,
            StorageReader storageReader,
            CursorContext cursorContext,
            StoreCursors storeCursors,
            MemoryTracker memoryTracker) {
        return new CountCommandsVisitor(
                main,
                storageReader,
                state,
                new CountsDelta(),
                cursorContext,
                storeCursors,
                memoryTracker,
                creationContext,
                commandConsumer,
                serialization);
    }

    @Override
    public void apply(StorageEngineTransaction batch, TransactionApplicationMode mode, MemoryTracker memoryTracker)
            throws Exception {
        while (batch != null) {
            try {
                if (batch.commandBatch().allocatesTransactionId()) {
                    // Have these command appliers as separate try-with-resource to have better control over
                    // point between closing this and the locks above
                    try (var batchMemoryTracker = memoryTracker.getScopedMemoryTracker();
                            var txApplier = createApplier(
                                    batch.cursorContext(),
                                    batch.storeCursors(),
                                    batch.subject(),
                                    mode,
                                    batch.commandBatch().kernelVersion(),
                                    batchMemoryTracker)) {
                        txApplier.beginTx(
                                batch.transactionId(),
                                batch.commandBatch().appendIndex(),
                                batch.commandBatch().isLast());
                        batch.commandBatch().accept(txApplier);
                    }
                }
                batch = batch.next();
            } catch (Throwable cause) {
                internalErrorTracer.traceWriteError(cause);
                TransactionApplyKernelException kernelException = TransactionApplyKernelException.internalError(
                        cause, this.getClass().getSimpleName(), "Failed to apply transaction: %s", batch);
                databaseHealth.panic(kernelException);
                throw kernelException;
            }
        }
    }

    @Override
    public void release(
            ReadableTransactionState txState,
            CursorContext cursorContext,
            CommandCreationContext commandCreationContext,
            boolean rolledBack) {
        if (rolledBack && !txState.isMultiChunk() && commandCreationContext.resetIds()) {
            return;
        }
        // Extract allocated IDs from created nodes/relationships from txState
        // (optionally) flick through the commands to try and salvage other types of IDs, like property/dynamic record
        // IDs, but that's way less bang for your buck.
        unallocateIds(txState.addedAndRemovedNodes(), BlockStoreIdType.X1, cursorContext, rolledBack);
        unallocateIds(
                txState.addedAndRemovedRelationships(),
                BlockStoreIdType.MAPPED_RELATIONSHIP,
                cursorContext,
                rolledBack);
    }

    private void unallocateIds(LongDiffSets ids, IdType idType, CursorContext cursorContext, boolean rolledBack) {
        // Free those that were created
        if (rolledBack) {
            unallocateIds(ids.getAdded(), idType, cursorContext);
        }
        // Free those that were created and then deleted
        unallocateIds(ids.getRemovedFromAdded(), idType, cursorContext);
    }

    private void unallocateIds(LongSet ids, IdType idType, CursorContext cursorContext) {
        if (!ids.isEmpty()) {
            try (var marker = idGeneratorFactory.get(idType).transactionalMarker(cursorContext)) {
                // Relationship ids needs to be treated differently. Most of those are local
                // to the node and does not need to be marked. Some are allocated from the
                // mapped store and they should be marked as free.
                if (idType == BlockStoreIdType.MAPPED_RELATIONSHIP) {
                    ids.forEach(id -> {
                        if (RelationshipId.isMapped(id)) {
                            marker.markUnallocated(id);
                        }
                    });
                } else {
                    ids.forEach(marker::markUnallocated);
                }
            }
        }
    }

    public BlockApplier createApplier(
            CursorContext cursorContext,
            StoreCursors storeCursors,
            Subject subject,
            TransactionApplicationMode mode,
            KernelVersion kernelVersion,
            MemoryTracker memoryTracker) {
        boolean useIndexCommands = txStateBehaviour.useIndexCommands();
        var baseApplier = createBaseApplier(
                cursorContext,
                storeCursors,
                subject,
                mode,
                kernelVersion,
                indexUpdateListenerFactoryForBase(useIndexCommands),
                memoryTracker);
        if (useIndexCommands && indexUpdateListener != null && mode.needsAuxiliaryStores()) {
            return new BlockIndexUpdateCommandApplier(
                    baseApplier,
                    new DirectIndexUpdatesListener(indexUpdateListener, cursorContext),
                    stores.schemaCache,
                    mode,
                    stores,
                    cursorContext);
        }
        return new NoopBlockIndexUpdateCommandApplier(baseApplier);
    }

    private Function<CursorContext, IndexUpdatesListener> indexUpdateListenerFactoryForBase(boolean useIndexCommands) {
        if (!useIndexCommands && indexUpdatesWorkSync != null) {
            return indexUpdatesWorkSync::newBatch;
        }
        return null;
    }

    private BlockTransactionApplier createBaseApplier(
            CursorContext cursorContext,
            StoreCursors storeCursors,
            Subject subject,
            TransactionApplicationMode mode,
            KernelVersion kernelVersion,
            Function<CursorContext, IndexUpdatesListener> indexUpdateListenerFactory,
            MemoryTracker memoryTracker) {
        return new BlockTransactionApplier(
                stores,
                kernelVersion,
                schemaState,
                indexUpdateListener,
                tokenHolders,
                mode,
                context -> idGeneratorUpdatesWorkSync.newBatch(
                        context, mode == TransactionApplicationMode.MVCC_INCOMPLETE_REVERSE_RECOVERY),
                indexUpdateListenerFactory,
                cursorContext,
                storeCursors,
                memoryTracker,
                zeroRelationshipDegreesLatches,
                logMetadataProvider,
                subject,
                multiVersion);
    }

    @Override
    public void lockRecoveryCommands(
            CommandBatch commands, LockService.Client lockService, TransactionApplicationMode mode) {
        for (var command : commands) {
            if (command instanceof BlockCommand blockCommand) {
                blockCommand.lockForParallelRecovery(lockService, mode);
            } else {
                throw new IllegalArgumentException("StorageCommand of type "
                        + command.getClass().getSimpleName() + " is not supported by this storage engine");
            }
        }
    }

    @Override
    public void checkpoint(
            DatabaseFlushEvent flushEvent, AsyncBlockAccessor asyncBlockAccessor, CursorContext cursorContext)
            throws IOException {
        stores.checkpoint(flushEvent, asyncBlockAccessor, cursorContext);
    }

    @Override
    public long compact(
            DatabaseFlushEvent flushEvent, AsyncBlockAccessor asyncBlockAccessor, CursorContext cursorContext)
            throws IOException {
        return stores.compact(flushEvent, asyncBlockAccessor, cursorContext);
    }

    @Override
    public void dumpDiagnostics(InternalLog errorLog, DiagnosticsLogger diagnosticsLogger) {
        DiagnosticsManager.dump(new Diagnostics.Id(stores), errorLog, diagnosticsLogger);
        DiagnosticsManager.dump(new Diagnostics.Metadata(stores), errorLog, diagnosticsLogger);
    }

    @Override
    public Collection<Path> listStorageFiles(StorageFileSelection selection) {
        return stores.listStorageFiles(selection);
    }

    @Override
    public Lifecycle schemaAndTokensLifecycle(boolean ignoreUnreadable) {
        return onInit(() -> {
            try (var cursorContext = contextFactory.create("Init tokens")) {
                loadTokens(ignoreUnreadable, cursorContext);
                stores.reloadSchemaCache(ignoreUnreadable);
            }
        });
    }

    private void loadTokens(boolean ignoreUnreadable, CursorContext cursorContext) {
        tokenHolders.labelTokens().setInitialTokens(stores.labelTokenStore.loadTokens(ignoreUnreadable, cursorContext));
        tokenHolders
                .relationshipTypeTokens()
                .setInitialTokens(stores.relationshipTypeTokenStore.loadTokens(ignoreUnreadable, cursorContext));
        tokenHolders
                .propertyKeyTokens()
                .setInitialTokens(stores.propertyKeyTokenStore.loadTokens(ignoreUnreadable, cursorContext));
    }

    public BlockStatistics statistics() {
        return new BlockStatistics(stores, stores.memoryTracker);
    }

    @Override
    public MetadataProvider metadataProvider() {
        return stores.metaDataStore;
    }

    @Override
    public LogMetadataProvider logMetadataProvider() {
        return logMetadataProvider;
    }

    @Override
    public CountsStore countsAccessor() {
        return stores.countsStore;
    }

    @Override
    public BlockStorageReader newReader() {
        return new BlockStorageReader(
                stores, internalErrorTracer, cursorAccessPatternTracer, tokenHolders, contextFactory);
    }

    @Override
    public TransactionStateBehaviour transactionStateBehaviour() {
        return txStateBehaviour;
    }

    @Override
    public BlockCachedStoreCursors createStorageCursors(CursorContext initialContext) {
        return new BlockCachedStoreCursors(stores, initialContext);
    }

    public Stores stores() {
        return stores;
    }

    @Override
    public long estimateAvailableReservedSpace() {
        return stores.estimateAvailableReservedSpace();
    }

    @Override
    public void shutdown() {
        super.shutdown();
        cursorAccessPatternTracer.close();
    }

    @Override
    public StorageEngineIndexingBehaviour indexingBehaviour() {
        return stores.indexingBehaviour;
    }

    @Override
    public ImmutableSet<OpenOption> getOpenOptions() {
        return stores.openOptions;
    }

    @Override
    public void preAllocateStoreFilesForCommands(StorageEngineTransaction batch, TransactionApplicationMode mode) {
        // FIXME ODP Pre allocation in Block is not implemented yet - will be tackled after it works in record storage
        // engine
    }

    @Override
    public void prefetchPagesForCommands(StorageEngineTransaction batch, TransactionApplicationMode mode) {
        if (!mode.isReverseStep() && batch != null) {
            try (var txApplier = createPrefetchingApplier()) {
                while (batch != null) {
                    batch.commandBatch().accept(txApplier);
                    batch = batch.next();
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            } catch (Exception e) {
                throw new UnderlyingStorageException(e);
            }
        }
    }

    protected BlockApplier createPrefetchingApplier() {
        return new BlockPrefetchingTransactionApplier(pagePrefetcher, stores);
    }

    @Override
    public StorageEngineCharacteristics characteristics() {
        return stores.characteristics;
    }

    @Override
    public CommandReaderFactory commandReaderFactory() {
        return BlockCommandReaderFactory.INSTANCE;
    }

    private record BlockTransactionStateBehaviour(boolean useIndexCommands) implements TransactionStateBehaviour {
        @Override
        public boolean keepMetaDataForDeletedRelationship() {
            return true;
        }

        @Override
        public boolean supportsOntology() {
            return true;
        }
    }

    private class CountCommandsVisitor extends TransactionCountingStateVisitor implements CountsDelta.Visitor {
        private final CountsDelta countsDelta;
        private final boolean finalChunk;
        private final BlockCommandCreationContext creationContext;
        private final Consumer<StorageCommand> commandConsumer;
        private final BlockCommandSerialization serialization;
        private final MemoryTracker memoryTracker;

        CountCommandsVisitor(
                TxStateVisitor main,
                StorageReader storageReader,
                ReadableTransactionState state,
                CountsDelta countsDelta,
                CursorContext cursorContext,
                StoreCursors storeCursors,
                MemoryTracker memoryTracker,
                BlockCommandCreationContext creationContext,
                Consumer<StorageCommand> commandConsumer,
                BlockCommandSerialization serialization) {
            super(main, storageReader, state, countsDelta, cursorContext, storeCursors, memoryTracker);
            this.countsDelta = countsDelta;
            this.finalChunk = state.isFinalChunk();
            this.creationContext = creationContext;
            this.commandConsumer = commandConsumer;
            this.serialization = serialization;
            this.memoryTracker = memoryTracker;
        }

        @Override
        public void finishVisit() throws KernelException {
            if (multiVersion && finalChunk) {
                countsDelta.incrementNodeCount(ANY_LABEL, creationContext.totalNodesDelta);
                countsDelta.incrementRelationshipCount(
                        ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL, creationContext.totalRelationshipsDelta);
                creationContext.totalNodesDelta = 0;
                creationContext.totalRelationshipsDelta = 0;
            }
            countsDelta.accept(this);
            super.finishVisit();
        }

        @Override
        public void visitNodeCount(int labelId, long count) {
            if (multiVersion && !finalChunk && labelId == ANY_LABEL) {
                creationContext.totalNodesDelta += count;
            } else if (count != 0) {
                commandConsumer.accept(BlockCommand.NodeCount.create(serialization, labelId, count, memoryTracker));
            }
        }

        @Override
        public void visitRelationshipCount(int startLabelId, int typeId, int endLabelId, long count) {
            if (multiVersion
                    && !finalChunk
                    && startLabelId == ANY_LABEL
                    && typeId == ANY_RELATIONSHIP_TYPE
                    && endLabelId == ANY_LABEL) {
                creationContext.totalRelationshipsDelta += count;
            } else if (count != 0) {
                commandConsumer.accept(BlockCommand.RelationshipCount.create(
                        serialization, startLabelId, typeId, endLabelId, count, memoryTracker));
            }
        }
    }
}
