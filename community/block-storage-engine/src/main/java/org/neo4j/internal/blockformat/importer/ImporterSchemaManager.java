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

import static java.lang.System.currentTimeMillis;
import static org.neo4j.internal.blockformat.CursorAccessPatternTracer.NO_TRACING;

import java.io.IOException;
import java.io.PrintStream;
import java.io.Serializable;
import java.nio.file.OpenOption;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Function;
import java.util.function.LongFunction;
import java.util.function.Predicate;
import org.apache.commons.lang3.mutable.MutableInt;
import org.eclipse.collections.api.factory.Lists;
import org.eclipse.collections.api.factory.Sets;
import org.eclipse.collections.api.factory.primitive.IntSets;
import org.eclipse.collections.api.factory.primitive.LongObjectMaps;
import org.eclipse.collections.api.list.MutableList;
import org.eclipse.collections.api.map.primitive.LongObjectMap;
import org.eclipse.collections.api.map.primitive.MutableLongObjectMap;
import org.eclipse.collections.api.set.ImmutableSet;
import org.eclipse.collections.api.set.MutableSet;
import org.neo4j.batchimport.api.ConstraintsValidator;
import org.neo4j.batchimport.api.DetailedProgressReportBase;
import org.neo4j.batchimport.api.IndexImporterFactory;
import org.neo4j.batchimport.api.IndexesLifecycleManager;
import org.neo4j.batchimport.api.IndexesLifecycleManager.CreationListener;
import org.neo4j.batchimport.api.IndexesLifecycleManager.DropListener;
import org.neo4j.batchimport.api.input.ApplicationMode;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.common.EntityType;
import org.neo4j.configuration.Config;
import org.neo4j.exceptions.KernelException;
import org.neo4j.function.ThrowingSupplier;
import org.neo4j.internal.blockformat.BlockCachedStoreCursors;
import org.neo4j.internal.blockformat.BlockStorageReader;
import org.neo4j.internal.blockformat.InternalErrorTracer;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.importer.BlockBatchImporterLogic.BatchingTokens.Client;
import org.neo4j.internal.helpers.Format;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.internal.schema.ConstraintDescriptor;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.IndexType;
import org.neo4j.internal.schema.SchemaCommand;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand;
import org.neo4j.internal.schema.SchemaCommand.GraphType;
import org.neo4j.internal.schema.SchemaCommand.IndexCommand;
import org.neo4j.internal.schema.SchemaRule;
import org.neo4j.internal.schema.SchemaTokens;
import org.neo4j.internal.schema.StorageEngineIndexingBehaviour;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.KernelVersionProvider;
import org.neo4j.kernel.api.index.KernelSchemaLifecycleContext;
import org.neo4j.logging.InternalLog;
import org.neo4j.logging.internal.LogService;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.storageengine.api.ReadableStorageEngine;
import org.neo4j.storageengine.api.StorageEngineCharacteristics;
import org.neo4j.storageengine.api.StorageReader;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.token.TokenHolders;
import org.neo4j.values.ElementIdMapper;

public class ImporterSchemaManager implements AutoCloseable {
    static final SchemaRuleIdAllocation ALLOCATE_NEW = new SchemaRuleIdAllocation() {
        @Override
        public OptionalLong indexId(String name) {
            return OptionalLong.empty();
        }

        @Override
        public OptionalLong constraintId(String name) {
            return OptionalLong.empty();
        }
    };
    static final SchemaRuleIdAllocation NO_ALLOCATION = new SchemaRuleIdAllocation() {
        @Override
        public OptionalLong indexId(String name) {
            throw new IllegalStateException("No index ID allocation should be required");
        }

        @Override
        public OptionalLong constraintId(String name) {
            throw new IllegalStateException("No constraint ID allocation should be required");
        }
    };

    private final Stores stores;
    private final TokenHolders tokenHolders;
    private final Collector badCollector;
    private final LongFunction<ProgressListener> progressFactory;
    private final IndexesLifecycleManager indexesLifecycleManager;
    private final ConstraintsValidator constraintsValidator;
    private final InternalLog log;
    private final DetailedProgressReportBase detailedProgressReport;
    private final KernelVersionProvider kernelVersionProvider;

    ImporterSchemaManager(
            Config config,
            FileSystemAbstraction fileSystem,
            DatabaseLayout databaseLayout,
            Stores stores,
            TokenHolders tokenHolders,
            CursorContextFactory contextFactory,
            IndexImporterFactory indexImporterFactory,
            Function<KernelSchemaLifecycleContext, ConstraintsValidator> constraintsValidatorFactory,
            PageCache pageCache,
            KernelVersionProvider kernelVersionProvider,
            JobScheduler jobScheduler,
            PageCacheTracer pageCacheTracer,
            LogService logService,
            Collector badCollector,
            LongFunction<ProgressListener> progressFactory,
            MemoryTracker memoryTracker,
            DetailedProgressReportBase detailedProgressReport)
            throws IOException {
        this.stores = stores;
        this.tokenHolders = tokenHolders;
        this.badCollector = badCollector;
        this.progressFactory = progressFactory;
        this.log = logService.getInternalLog(getClass());
        this.detailedProgressReport = detailedProgressReport;
        this.kernelVersionProvider = kernelVersionProvider;

        final var lifecycleContext = new KernelSchemaLifecycleContext(
                config,
                readableStorageEngine(stores, tokenHolders, contextFactory),
                databaseLayout,
                fileSystem,
                pageCache,
                kernelVersionProvider,
                jobScheduler,
                tokenHolders,
                ElementIdMapper.PLACEHOLDER,
                contextFactory,
                pageCacheTracer,
                logService,
                badCollector,
                memoryTracker);
        this.indexesLifecycleManager = indexImporterFactory.getLifecycleManager(lifecycleContext);
        this.constraintsValidator = constraintsValidatorFactory.apply(lifecycleContext);
    }

    SchemaResults update(
            SchemaUpdates updatesToPerform,
            Predicate<IndexDescriptor> indexPopulationChecker,
            SchemaRuleIdAllocation schemaRuleIdAllocation,
            PrintStream progressOutput,
            CursorContext cursorContext) {
        detailedProgressReport.schemaTimer().start();
        try (var indexingProgress = progressFactory.apply(updatesToPerform.estimateTotal)) {
            final var rollback = new RollbackProcess();

            final var backingIndexesToDelete = LongObjectMaps.mutable.<String>empty();
            final var failedConstraintDrops = performOperationAndTrackFailures(
                    progressOutput,
                    "drop constraints",
                    () -> dropConstraints(
                            updatesToPerform.constraintsToDrop,
                            backingIndexesToDelete,
                            progressOutput,
                            indexingProgress,
                            cursorContext));

            final var failedIndexDrops = performOperationAndTrackFailures(
                    progressOutput,
                    "drop indexes",
                    () -> dropIndexes(
                            updatesToPerform.indexesToDrop,
                            backingIndexesToDelete,
                            progressOutput,
                            indexingProgress,
                            cursorContext));

            final var indexesToCreate = Lists.mutable.<IndexDescriptor>empty();
            final var constraintsToCreateThenValidate = Lists.mutable.<ConstraintDescriptor>empty();
            // this is updating the schema store with the relevant indexes to be created / constraints to be validated
            final var schemaStoreCreationResult = updateSchemaStoreBeforeAddingIndexesAndConstraints(
                    updatesToPerform,
                    indexPopulationChecker,
                    indexesToCreate,
                    constraintsToCreateThenValidate,
                    schemaRuleIdAllocation,
                    progressOutput,
                    cursorContext);

            final var failedIndexCreates = schemaStoreCreationResult.failedIndexes
                    + performOperationAndTrackFailures(
                            progressOutput,
                            "create indexes",
                            () -> createIndexes(
                                    indexesToCreate,
                                    rollback,
                                    progressOutput,
                                    indexingProgress,
                                    updatesToPerform.estimateTotalPerPart,
                                    schemaStoreCreationResult));

            final var failedConstraintValidations = schemaStoreCreationResult.failedConstraints
                    + performOperationAndTrackFailures(
                            progressOutput,
                            "validate constraints",
                            () -> validateConstraints(
                                    constraintsToCreateThenValidate,
                                    rollback,
                                    progressOutput,
                                    indexingProgress,
                                    schemaStoreCreationResult));

            return rollback.run(
                    new SchemaResults(
                            failedIndexCreates,
                            failedIndexDrops,
                            failedConstraintValidations,
                            failedConstraintDrops,
                            false,
                            schemaStoreCreationResult.indexIdAllocation,
                            schemaStoreCreationResult.constraintIdAllocation),
                    progressOutput,
                    cursorContext);
        } finally {
            detailedProgressReport.schemaTimer().end();
        }
    }

    @Override
    public void close() {
        indexesLifecycleManager.close();
    }

    private int performOperationAndTrackFailures(
            PrintStream progressOutput, String operation, ThrowingSupplier<Integer, Exception> action) {
        try {
            return action.get();
        } catch (Exception ex) {
            log.error("An error occurred when performing the operation: " + operation, ex);
            progressOutput.printf("WARNING: Error occurred whilst trying to %s: %s%n", operation, ex.getMessage());
            return 1;
        }
    }

    private SchemaStoreCreationResult updateSchemaStoreBeforeAddingIndexesAndConstraints(
            SchemaUpdates updatesToPerform,
            Predicate<IndexDescriptor> indexPopulationChecker,
            MutableList<IndexDescriptor> indexes,
            MutableList<ConstraintDescriptor> constraints,
            SchemaRuleIdAllocation schemaRuleIdAllocation,
            PrintStream progressOutput,
            CursorContext cursorContext) {
        final var indexFails = new MutableInt();
        Map<String, Long> indexIdAllocation = new HashMap<>();
        for (var indexCommand : updatesToPerform.indexesToCreate) {
            detailedProgressReport
                    .indexStats(indexCommand.entityType())
                    .numProcessed()
                    .increment();
            addToSchemaStore(indexCommand, schemaRuleIdAllocation, progressOutput, cursorContext)
                    .ifPresentOrElse(
                            ix -> {
                                if (indexPopulationChecker.test(ix)) {
                                    indexes.add(ix);
                                }
                                indexIdAllocation.put(ix.getName(), ix.getId());
                            },
                            indexFails::increment);
        }

        final var constraintFails = new MutableInt();
        Map<String, Long> constraintIdAllocation = new HashMap<>();
        for (var constraintCommand : updatesToPerform.constraintsToCreate) {
            detailedProgressReport
                    .constraintStats(constraintCommand.entityType())
                    .numProcessed()
                    .increment();

            // Commands are only de-duplicated by name before reaching here, so a command can still conflict with a
            // constraint that is already in the store, or with one added earlier in this run. Writing both would
            // produce a store that the consistency checker rejects.
            final var prototype = constraintCommand.toPrototype(tokenHolders);
            final var descriptor = prototype.descriptor();
            final var conflicting = findConflictingConstraint(descriptor);
            if (conflicting.isPresent()) {
                final var existing = conflicting.get();
                if (constraintCommand.ifNotExists() && descriptor.equalsIgnoreName(existing)) {
                    progressOutput.printf(
                            "The constraint '%s' already exists as '%s' so skipping CREATE commands%n",
                            constraintCommand.name(), existing.getName());
                } else {
                    progressOutput.printf(
                            "WARNING: Unable to CREATE the constraint '%s' as it conflicts with the existing constraint '%s'%n",
                            constraintCommand.name(), existing.getName());
                    constraintFails.increment();
                }
                continue;
            }

            addToSchemaStore(constraintCommand, schemaRuleIdAllocation, progressOutput, cursorContext, prototype)
                    .ifPresentOrElse(
                            constraintAndIndex -> {
                                constraints.add(constraintAndIndex.constraintDescriptor());
                                final var backingIndex = constraintAndIndex.backingIndex();
                                if (backingIndex != null) {
                                    if (indexPopulationChecker.test(backingIndex)) {
                                        indexes.add(backingIndex);
                                    }
                                    indexIdAllocation.put(backingIndex.getName(), backingIndex.getId());
                                }
                                constraintIdAllocation.put(
                                        constraintAndIndex.constraintDescriptor.getName(),
                                        constraintAndIndex.constraintDescriptor.getId());
                            },
                            constraintFails::increment);
        }

        return new SchemaStoreCreationResult(
                indexFails.intValue(), constraintFails.intValue(), indexIdAllocation, constraintIdAllocation);
    }

    private int dropConstraints(
            List<ConstraintCommand.Drop> constraintsToDrop,
            MutableLongObjectMap<String> backingIndexesToDelete,
            PrintStream progressOutput,
            ProgressListener dropProgress,
            CursorContext cursorContext) {
        if (constraintsToDrop.isEmpty()) {
            return 0;
        }

        final var descriptorCount = constraintsToDrop.size();
        progressOutput.printf("Dropping %d constraint%s%n", descriptorCount, descriptorCount == 1 ? "" : "s");

        final var schemaCache = stores.schemaCache;
        final var ts = currentTimeMillis();
        var dropOk = 0;
        for (var constraint : constraintsToDrop) {
            final var constraintName = constraint.name();
            final var constraintDescriptor = schemaCache.constraintForName(constraintName);
            if (constraintDescriptor == null) {
                badCollector.collectSchemaCommandFailure(null, errorMessage(false, constraintName));
                continue;
            }

            detailedProgressReport
                    .constraintStats(constraintDescriptor.schema().entityType())
                    .numProcessed()
                    .increment();
            try {
                if (stores.schemaStore.deleteRule(constraintDescriptor.getId(), cursorContext)) {
                    if (constraintDescriptor.isIndexBackedConstraint()) {
                        backingIndexesToDelete.put(
                                constraintDescriptor.asIndexBackedConstraint().ownedIndexId(), constraintName);
                    }

                    progressOutput.printf("Dropped the constraint %s%n", constraintDescriptor.getName());
                    dropOk++;
                    detailedProgressReport.registerConstraintStats(
                            ApplicationMode.DELETE,
                            constraintDescriptor.schema().entityType(),
                            IntSets.immutable.of(constraintDescriptor.schema().getEntityTokenIds()));
                } else {
                    badCollector.collectSchemaCommandFailure(
                            constraintDescriptor.schema().entityType(),
                            errorMessage(false, constraintDescriptor.getName()));
                }
            } catch (IOException ex) {
                badCollector.collectSchemaCommandFailure(
                        constraintDescriptor.schema().entityType(),
                        errorMessage(false, constraintDescriptor.getName(), ex.getMessage()));
            } finally {
                dropProgress.add(1);
            }
        }

        progressOutput.printf(
                "Dropped %d constraint%s (out of %d) completed in %s%n",
                dropOk, dropOk == 1 ? "" : "s", descriptorCount, Format.duration(currentTimeMillis() - ts));
        return descriptorCount - dropOk;
    }

    private int dropIndexes(
            List<IndexCommand.Drop> indexesToDrop,
            LongObjectMap<String> backingIndexesToDelete,
            PrintStream progressOutput,
            ProgressListener dropProgress,
            CursorContext cursorContext) {
        if (indexesToDrop.isEmpty() && backingIndexesToDelete.isEmpty()) {
            return 0;
        }

        final var descriptorCount = indexesToDrop.size() + backingIndexesToDelete.size();
        progressOutput.printf("Dropping %d index%s%n", descriptorCount, descriptorCount == 1 ? "" : "es");

        final var errors = new MutableInt();
        final var indexes = Lists.mutable.<IndexDescriptor>empty();
        for (var drop : indexesToDrop) {
            final var indexDescriptor = stores.schemaCache.indexForName(drop.name());
            if (indexDescriptor == null) {
                badCollector.collectSchemaCommandFailure(null, errorMessage(true, drop.name()));
                errors.increment();
            } else {
                detailedProgressReport
                        .indexStats(indexDescriptor.schema().entityType())
                        .numProcessed()
                        .increment();
                indexes.add(indexDescriptor);
            }
        }

        backingIndexesToDelete.forEachKeyValue((indexId, constraintName) -> {
            final var indexDescriptor = stores.schemaCache.getIndex(indexId);
            if (indexDescriptor == null) {
                // mark the error on the constraint
                badCollector.collectSchemaCommandFailure(null, errorMessage(false, constraintName));
                errors.increment();
            } else {
                indexes.add(indexDescriptor);
            }
        });

        if (indexes.isEmpty()) {
            return errors.intValue();
        }

        final var ts = currentTimeMillis();
        indexesLifecycleManager.drop(
                new DropListener() {
                    @Override
                    public boolean onDrop(IndexDescriptor indexDescriptor) {
                        String error = null;
                        try {
                            if (!stores.schemaStore.deleteRule(indexDescriptor.getId(), cursorContext)) {
                                error = errorMessage(true, indexDescriptor.getName());
                            }
                        } catch (IOException ex) {
                            error = errorMessage(true, indexDescriptor.getName(), ex.getMessage());
                        }

                        if (error == null) {
                            progressOutput.printf("Dropped the index %s%n", indexDescriptor.getName());
                            detailedProgressReport.registerIndexStats(
                                    ApplicationMode.DELETE,
                                    indexDescriptor.schema().entityType(),
                                    IntSets.immutable.of(
                                            indexDescriptor.schema().getEntityTokenIds()));
                        } else {
                            badCollector.collectSchemaCommandFailure(
                                    indexDescriptor.schema().entityType(), error);
                        }
                        dropProgress.add(1);
                        return error == null;
                    }

                    @Override
                    public void onDropFailed(IndexDescriptor indexDescriptor, RuntimeException ex) {
                        badCollector.collectSchemaCommandFailure(
                                indexDescriptor.schema().entityType(),
                                errorMessage(true, indexDescriptor.getName(), ex.getMessage()));
                        dropProgress.add(1);
                    }

                    @Override
                    public void onDropCompleted(int dropOk, int dropFailed) {
                        progressOutput.printf(
                                "Dropped %d index%s (out of %d) completed in %s%n",
                                dropOk,
                                dropOk == 1 ? "" : "es",
                                dropOk + dropFailed,
                                Format.duration(currentTimeMillis() - ts));
                        errors.add(dropFailed);
                    }
                },
                indexes);

        return errors.intValue();
    }

    private int createIndexes(
            List<IndexDescriptor> indexesToCreate,
            RollbackProcess rollback,
            PrintStream progressOutput,
            ProgressListener creationProgress,
            long estimateTotalPerPart,
            SchemaStoreCreationResult schemaStoreCreationResult)
            throws IOException {
        if (indexesToCreate.isEmpty()) {
            return 0;
        }

        final var errors = new MutableInt();
        final var descriptorCount = indexesToCreate.size();
        progressOutput.printf("Creating %d index%s%n", descriptorCount, descriptorCount == 1 ? "" : "es");
        Set<IndexDescriptor> failed = new HashSet<>();

        indexesLifecycleManager.create(
                new CreationListener() {

                    private long ts = currentTimeMillis();

                    @Override
                    public void onUpdate(IndexDescriptor indexDescriptor, float delta) {
                        creationProgress.add(Math.round(delta * estimateTotalPerPart));
                    }

                    @Override
                    public void onFailure(IndexDescriptor indexDescriptor, KernelException error) {
                        badCollector.collectSchemaCommandFailure(
                                indexDescriptor.schema().entityType(), error.getUserMessage(tokenHolders));
                        rollback.add(indexDescriptor);
                        errors.increment();
                        failed.add(indexDescriptor);
                        schemaStoreCreationResult.indexIdAllocation.remove(indexDescriptor.getName());
                        indexDescriptor
                                .getOwningConstraintId()
                                .ifPresent(constraintId -> schemaStoreCreationResult.constraintIdAllocation.remove(
                                        indexDescriptor.getName()));
                    }

                    @Override
                    public void onCreationCompleted(boolean withSuccess) {
                        if (withSuccess) {
                            progressOutput.printf(
                                    "Index creation completed in %s%n", Format.duration(currentTimeMillis() - ts));
                            progressOutput.println("Flushing indexes");
                        } else {
                            progressOutput.printf(
                                    "Index creation failed after %s%n", Format.duration(currentTimeMillis() - ts));
                        }

                        ts = currentTimeMillis();
                        for (var createdIndex : indexesToCreate) {
                            if (!failed.contains(createdIndex)) {
                                detailedProgressReport.registerIndexStats(
                                        ApplicationMode.CREATE,
                                        createdIndex.schema().entityType(),
                                        IntSets.immutable.of(
                                                createdIndex.schema().getEntityTokenIds()));
                            }
                        }
                    }

                    @Override
                    public void onCheckpointingCompleted() {
                        progressOutput.printf(
                                "Index checkpointing completed in %s%n", Format.duration(currentTimeMillis() - ts));
                    }
                },
                indexesToCreate);
        return errors.intValue();
    }

    @SuppressWarnings("SameReturnValue")
    private int validateConstraints(
            List<ConstraintDescriptor> constraintsToCreate,
            RollbackProcess rollback,
            PrintStream progressOutput,
            ProgressListener validationProgress,
            SchemaStoreCreationResult schemaStoreCreationResult)
            throws IOException {
        if (constraintsToCreate.isEmpty()) {
            return 0;
        }

        final var constraintCount = constraintsToCreate.size();
        progressOutput.printf("Validating %d constraint%s%n", constraintCount, constraintCount == 1 ? "" : "s");

        final var ts = currentTimeMillis();
        for (var descriptor : constraintsToCreate) {
            constraintsValidator.add(descriptor);
        }

        final var failures = constraintsValidator.validate(validationProgress);
        if (failures.isEmpty()) {
            progressOutput.printf("Constraint validation completed in %s%n", Format.duration(currentTimeMillis() - ts));
        } else {
            progressOutput.printf("Constraint validation failed after %s%n", Format.duration(currentTimeMillis() - ts));
            rollback.addAll(failures);
            for (var failedConstraint : failures) {
                schemaStoreCreationResult.constraintIdAllocation.remove(failedConstraint.getName());
                if (failedConstraint.isIndexBackedConstraint()) {
                    schemaStoreCreationResult.indexIdAllocation.remove(failedConstraint.getName());
                }
            }
        }
        for (var descriptor : constraintsToCreate) {
            if (!failures.contains(descriptor)) {
                detailedProgressReport.registerConstraintStats(
                        ApplicationMode.CREATE,
                        descriptor.schema().entityType(),
                        IntSets.immutable.of(descriptor.schema().getEntityTokenIds()));
            }
        }
        return failures.size();
    }

    @SuppressWarnings("DeconstructionCanBeUsed") // palantir is unhappy with this :-(
    public static SchemaUpdates createSchemaUpdates(
            List<SchemaCommand> updatesToPerform,
            Predicate<EntityType> lookupChecker,
            Predicate<String> indexChecker,
            Predicate<String> constraintChecker,
            long numberOfNodes,
            long numberOfRelationships,
            PrintStream progressOutput) {
        final var indexesToDrop = Lists.mutable.<IndexCommand.Drop>empty();
        final var indexesToCreate = Lists.mutable.<IndexCommand.Create>empty();
        final var constraintsToDrop = Lists.mutable.<ConstraintCommand.Drop>empty();
        final var constraintsToCreate = Lists.mutable.<ConstraintCommand.Create>empty();
        updatesToPerform.stream()
                .filter(schemaCommand -> {
                    if (schemaCommand instanceof IndexCommand.Drop drop) {
                        if (!indexChecker.test(drop.name())) {
                            if (!drop.ifExists()) {
                                progressOutput.printf(
                                        "WARNING: Unable to DROP the index '%s' as it does not exist in the store%n",
                                        drop.name());
                            }
                            return false;
                        }
                    } else if (schemaCommand instanceof ConstraintCommand.Drop drop) {
                        if (!constraintChecker.test(drop.name())) {
                            if (!drop.ifExists()) {
                                progressOutput.printf(
                                        "WARNING: Unable to DROP the constraint '%s' as it does not exist in the store%n",
                                        drop.name());
                            }
                            return false;
                        }
                    } else if (schemaCommand instanceof IndexCommand.Create indexCommand) {
                        if (indexChecker.test(indexCommand.name())) {
                            if (indexCommand.ifNotExists()) {
                                progressOutput.printf(
                                        "The index '%s' already exists so skipping CREATE commands%n",
                                        indexCommand.name());
                            } else {
                                progressOutput.printf(
                                        "WARNING: Unable to CREATE the index '%s' as it already exists in the store%n",
                                        indexCommand.name());
                            }
                            return false;
                        }

                        if (indexCommand.indexType() == IndexType.LOOKUP
                                && lookupChecker.test(indexCommand.entityType())) {
                            progressOutput.printf(
                                    "%s lookup index already exists - skipping creation of the provided index '%s'%n",
                                    indexCommand.entityType() == EntityType.NODE ? "Node" : "Relationship",
                                    indexCommand.name());
                            return false;
                        }
                    } else if (schemaCommand instanceof ConstraintCommand.Create constraintCommand) {
                        if (constraintChecker.test(constraintCommand.name())) {
                            if (constraintCommand.ifNotExists()) {
                                progressOutput.printf(
                                        "The constraint '%s' already exists so skipping CREATE commands%n",
                                        constraintCommand.name());
                            } else {
                                progressOutput.printf(
                                        "WARNING: Unable to CREATE the constraint '%s' as it already exists in the store%n",
                                        constraintCommand.name());
                            }

                            return false;
                        }
                    }

                    return true;
                })
                .forEach(schemaCommand -> {
                    switch (schemaCommand) {
                        case IndexCommand.Create indexCommand -> indexesToCreate.add(indexCommand);
                        case IndexCommand.Drop drop -> indexesToDrop.add(drop);
                        case ConstraintCommand.Create constraintCommand -> constraintsToCreate.add(constraintCommand);
                        case ConstraintCommand.Drop drop -> constraintsToDrop.add(drop);
                        case GraphType graphType -> {
                            constraintsToCreate.addAll(graphType.addedConstraints());
                            constraintsToDrop.addAll(graphType.droppedConstraints());
                        }
                    }
                });

        return SchemaUpdates.create(
                indexesToCreate,
                indexesToDrop,
                constraintsToCreate,
                constraintsToDrop,
                numberOfNodes,
                numberOfRelationships);
    }

    private Optional<IndexDescriptor> addToSchemaStore(
            IndexCommand.Create indexChange,
            SchemaRuleIdAllocation schemaRuleIdAllocation,
            PrintStream progressOutput,
            CursorContext schemaContext) {
        try {
            long indexId = schemaRuleIdAllocation
                    .indexId(indexChange.name())
                    .orElse(stores.schemaStore.idGenerator().nextId(schemaContext));
            final var index = indexesLifecycleManager.completeConfiguration(
                    indexChange.toPrototype(tokenHolders).materialise(indexId));
            stores.schemaStore.writeRule(index, kernelVersionProvider.kernelVersion(), schemaContext);
            stores.schemaCache.addSchemaRule(index);
            return Optional.of(index);
        } catch (IOException ex) {
            progressOutput.printf(
                    "WARNING: Unable to add schema rule to store for index '%s': %s%n",
                    indexChange.name(), ex.getMessage());
            return Optional.empty();
        }
    }

    private Optional<ConstraintDescriptor> findConflictingConstraint(ConstraintDescriptor constraint) {
        final var schema = constraint.schema();
        final var candidates =
                switch (schema.entityType()) {
                    case NODE -> stores.schemaCache.constraintsForLabel(schema.getLabelId());
                    case RELATIONSHIP -> stores.schemaCache.constraintsForRelationshipType(schema.getRelTypeId());
                };
        while (candidates.hasNext()) {
            final var candidate = candidates.next();
            if (constraint.equalsIgnoreName(candidate) || constraint.conflictsWith(candidate)) {
                return Optional.of(candidate);
            }
        }
        return Optional.empty();
    }

    private Optional<ConstraintAndIndex> addToSchemaStore(
            ConstraintCommand.Create constraintChange,
            SchemaRuleIdAllocation schemaRuleIdAllocation,
            PrintStream progressOutput,
            CursorContext schemaContext,
            ConstraintCommand.Create.ConstraintPrototype descriptorAndBacking) {
        final var schemaStore = stores.schemaStore;
        IdGenerator schemaStoreIdGenerator = schemaStore.idGenerator();
        final var constraint = descriptorAndBacking.descriptor();
        final var backingIndex = descriptorAndBacking.backingIndex();
        try {
            if (backingIndex == null) {
                long constraintId = schemaRuleIdAllocation
                        .constraintId(constraintChange.name())
                        .orElse(schemaStoreIdGenerator.nextId(schemaContext));
                final var constraintRule = constraint.withId(constraintId);
                schemaStore.writeRule(constraintRule, kernelVersionProvider.kernelVersion(), schemaContext);
                stores.schemaCache.addSchemaRule(constraintRule);
                return Optional.of(new ConstraintAndIndex(constraintRule, null));
            } else {
                long indexId = schemaRuleIdAllocation
                        .indexId(backingIndex.getName().orElseThrow())
                        .orElse(schemaStoreIdGenerator.nextId(schemaContext));
                long constraintId = schemaRuleIdAllocation
                        .constraintId(constraintChange.name())
                        .orElse(schemaStoreIdGenerator.nextId(schemaContext));
                final var owningIndex = backingIndex.materialise(indexId);
                final var constraintRule =
                        constraint.withOwnedIndexId(owningIndex.getId()).withId(constraintId);

                final var completedBackingIndex = indexesLifecycleManager.completeConfiguration(
                        owningIndex.withOwningConstraintId(constraintRule.getId()));
                schemaStore.writeRule(completedBackingIndex, kernelVersionProvider.kernelVersion(), schemaContext);
                schemaStore.writeRule(constraintRule, kernelVersionProvider.kernelVersion(), schemaContext);
                stores.schemaCache.addSchemaRule(completedBackingIndex);
                stores.schemaCache.addSchemaRule(constraintRule);

                return Optional.of(new ConstraintAndIndex(constraintRule, completedBackingIndex));
            }
        } catch (IOException ex) {
            progressOutput.printf(
                    "WARNING: Unable to add schema rule to store for constraint '%s': %s%n",
                    constraintChange.name(), ex.getMessage());
            return Optional.empty();
        }
    }

    static void createSchemaTokens(Client labels, Client relationships, Client properties, SchemaTokens tokens) {
        tokens.labels().forEach(labels::getOrCreateId);
        tokens.relationships().forEach(relationships::getOrCreateId);
        tokens.properties().forEach(properties::getOrCreateId);
    }

    private static ReadableStorageEngine readableStorageEngine(
            Stores stores, TokenHolders tokenHolders, CursorContextFactory contextFactory) {
        return new ReadableStorageEngine() {
            @Override
            public StoreCursors createStorageCursors(CursorContext initialContext) {
                return new BlockCachedStoreCursors(stores, initialContext);
            }

            @Override
            public StorageReader newReader() {
                return new BlockStorageReader(
                        stores, InternalErrorTracer.NO_TRACER, NO_TRACING, tokenHolders, contextFactory);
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
            public StorageEngineCharacteristics characteristics() {
                return stores.characteristics;
            }
        };
    }

    private static String errorMessage(boolean onIndex, String name) {
        return errorMessage(onIndex, name, null);
    }

    private static String errorMessage(boolean onIndex, String name, String message) {
        final var type = onIndex ? "index" : "constraint";
        if (message == null) {
            return "Unable to drop the %s '%s' from the schema store".formatted(type, name);
        } else {
            return "Unable to drop the %s '%s' from the schema store: %s".formatted(type, name, message);
        }
    }

    public record SchemaUpdates(
            List<IndexCommand.Create> indexesToCreate,
            List<IndexCommand.Drop> indexesToDrop,
            List<ConstraintCommand.Create> constraintsToCreate,
            List<ConstraintCommand.Drop> constraintsToDrop,
            long estimateTotal,
            long estimateTotalPerPart) {

        private static SchemaUpdates create(
                MutableList<IndexCommand.Create> indexesToCreate,
                MutableList<IndexCommand.Drop> indexesToDrop,
                MutableList<ConstraintCommand.Create> constraintsToCreate,
                MutableList<ConstraintCommand.Drop> constraintsToDrop,
                long numberOfNodes,
                long numberOfRelationships) {

            final var indexesToCreateByType = indexesToCreate.partition(index -> index.entityType() == EntityType.NODE);
            final var constraintsToCreateByType =
                    constraintsToCreate.partition(constraint -> constraint.entityType() == EntityType.NODE);
            final var estimates = SchemaCommandsEstimates.create(
                    indexesToCreateByType.getSelected().size(),
                    indexesToCreateByType.getRejected().size(),
                    constraintsToCreateByType.getSelected().size(),
                    constraintsToCreateByType.getSelected().size(),
                    indexesToDrop.size() + constraintsToDrop.size(),
                    numberOfNodes,
                    numberOfRelationships);
            return new SchemaUpdates(
                    indexesToCreate,
                    indexesToDrop,
                    constraintsToCreate,
                    constraintsToDrop,
                    estimates.estimateTotal,
                    estimates.estimateTotalPerPart);
        }

        public boolean hasChanges() {
            return !(indexesToCreate.isEmpty()
                    && constraintsToCreate.isEmpty()
                    && indexesToDrop.isEmpty()
                    && constraintsToDrop.isEmpty());
        }

        public SchemaTokens schemaTokens() {
            return SchemaTokens.collect(indexesToCreate, constraintsToCreate);
        }
    }

    public record SchemaResults(
            long failedIndexCreates,
            long failedIndexDrops,
            long failedConstraintCreates,
            long failedConstraintDrops,
            boolean hasFatalError,
            Map<String, Long> indexIdAllocation,
            Map<String, Long> constraintIdAllocation)
            implements Serializable {
        boolean hasErrors() {
            return hasFatalError
                    || failedIndexCreates > 0
                    || failedIndexDrops > 0
                    || failedConstraintCreates > 0
                    || failedConstraintDrops > 0;
        }

        private SchemaResults makeFatal() {
            return new SchemaResults(
                    failedIndexCreates,
                    failedIndexDrops,
                    failedConstraintCreates,
                    failedConstraintDrops,
                    true,
                    indexIdAllocation,
                    constraintIdAllocation);
        }
    }

    private class RollbackProcess {

        private final MutableList<IndexDescriptor> indexes = Lists.mutable.empty();
        private final MutableSet<ConstraintDescriptor> constraints = Sets.mutable.empty();

        void add(IndexDescriptor index) {
            indexes.add(index);
        }

        void addAll(Collection<ConstraintDescriptor> failedConstraints) {
            constraints.addAll(failedConstraints);
        }

        private SchemaResults run(SchemaResults results, PrintStream progressOutput, CursorContext cursorContext) {
            if (indexes.isEmpty() && constraints.isEmpty()) {
                return results;
            }

            progressOutput.printf(
                    "WARNING: failed to create %d indexes and/or constraints - rolling these operations back%n",
                    indexes.size() + constraints.size());
            final var fatalErrors = new MutableInt();
            indexesLifecycleManager.drop(
                    new DropListener() {
                        @Override
                        public boolean onDrop(IndexDescriptor index) {
                            dropRuleAsPartOfRollback(index, fatalErrors, progressOutput, cursorContext);

                            index.getOwningConstraintId().ifPresent(constraintId -> {
                                final var constraint = stores.schemaCache.constraintForName(index.getName());
                                assert constraint.getId() == constraintId;
                                dropRuleAsPartOfRollback(constraint, fatalErrors, progressOutput, cursorContext);
                            });

                            return true;
                        }

                        @Override
                        public void onDropFailed(IndexDescriptor index, RuntimeException ex) {
                            fatalErrors.increment();
                            progressOutput.printf("\tUnable to remove the index '%s': %s%n", index.getName(), ex);
                        }

                        @Override
                        public void onDropCompleted(int dropOk, int dropFailed) {}
                    },
                    indexes);

            for (var constraint : constraints) {
                dropRuleAsPartOfRollback(constraint, fatalErrors, progressOutput, cursorContext);
            }

            return fatalErrors.intValue() == 0 ? results : results.makeFatal();
        }

        private void dropRuleAsPartOfRollback(
                SchemaRule rule, MutableInt fatalErrors, PrintStream progressOutput, CursorContext cursorContext) {
            final var ruleName = rule.getName();
            final var type = (rule instanceof IndexDescriptor) ? "index" : "constraint";
            try {
                stores.schemaStore.deleteRule(rule.getId(), cursorContext);
                stores.schemaCache.removeSchemaRule(rule);
                progressOutput.printf("\tRemoved the %s: %s%n", type, ruleName);
            } catch (IOException ex) {
                fatalErrors.increment();
                progressOutput.printf("\tUnable to remove the %s: %s%n", type, ruleName);
            }
        }
    }

    private record SchemaCommandsEstimates(long estimateTotal, long estimateTotalPerPart) {
        static SchemaCommandsEstimates create(
                long nodeIndexes,
                long relIndexes,
                long nodeConstraints,
                long relConstraints,
                long dropCommands,
                long numberOfNodes,
                long numberOfRelationships) {
            if ((nodeIndexes + relIndexes + nodeConstraints + relConstraints) == 0) {
                return new SchemaCommandsEstimates(0L, 0L);
            }

            var estimateTotal = 0L;
            if (nodeIndexes > 0L) {
                // these are progressed based via the % progress but based on number of nodes
                estimateTotal += numberOfNodes;
            }
            if (relIndexes > 0L) {
                // these are progressed based via the % progress but based on number of relationship
                estimateTotal += numberOfRelationships;
            }

            final long partCount;
            if ((nodeIndexes + relIndexes) == 0 || estimateTotal == 0L) {
                partCount = 0L;
            } else {
                partCount = estimateTotal / (nodeIndexes + relIndexes);
                if (partCount > 0L) {
                    // clamp it to be a multiple of the partCount now so as not to miss any updates
                    estimateTotal = (estimateTotal / partCount) * partCount;
                }
            }

            if (nodeConstraints > 0L) {
                // these are progressed by 1 for each node
                estimateTotal += numberOfNodes;
            }
            if (relConstraints > 0L) {
                // these are progressed by 1 for each relationship
                estimateTotal += numberOfRelationships;
            }

            // these are progressed by 1 for each drop commands
            estimateTotal += dropCommands;
            return new SchemaCommandsEstimates(estimateTotal, partCount);
        }
    }

    private record ConstraintAndIndex(ConstraintDescriptor constraintDescriptor, IndexDescriptor backingIndex) {}

    private record SchemaStoreCreationResult(
            int failedIndexes,
            int failedConstraints,
            Map<String, Long> indexIdAllocation,
            Map<String, Long> constraintIdAllocation) {}

    /**
     * Used for providing already decided schema rule IDs given the names of schema rules to create
     */
    public interface SchemaRuleIdAllocation {
        OptionalLong indexId(String name);

        OptionalLong constraintId(String name);
    }
}
