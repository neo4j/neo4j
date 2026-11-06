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

import static java.util.function.Function.identity;
import static org.neo4j.internal.blockformat.importer.BlockEstimations.importHardwareValidator;
import static org.neo4j.internal.blockformat.importer.BlockEstimations.machineSpecValidator;
import static org.neo4j.internal.blockformat.importer.BlockEstimations.outputBatchEstimates;
import static org.neo4j.internal.blockformat.importer.BlockImportLogicHelpers.resolvedSchemaCommandsForEmptyStore;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.Charset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import org.neo4j.batchimport.api.AdditionalInitialIds;
import org.neo4j.batchimport.api.BatchImporter;
import org.neo4j.batchimport.api.Configuration;
import org.neo4j.batchimport.api.IndexImporterFactory;
import org.neo4j.batchimport.api.Monitor;
import org.neo4j.batchimport.api.ResumableStateAccessor;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.Input;
import org.neo4j.configuration.Config;
import org.neo4j.importer.SchemaCommandSource;
import org.neo4j.internal.batchimport.input.csv.CsvHeaderExtractor;
import org.neo4j.internal.batchimport.input.csv.CsvInput;
import org.neo4j.internal.blockformat.BlockDatabaseLayout;
import org.neo4j.internal.blockformat.BlockStoreVersions;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.schema.SchemaCommand;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.DatabaseCreationOptions;
import org.neo4j.kernel.api.index.IndexProvidersAccess;
import org.neo4j.logging.internal.LogService;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.storageengine.api.LogFilesInitializer;
import org.neo4j.storageengine.api.LogMetadataProviderImpl;
import org.neo4j.wal.EmptyLogTailMetadata;

public class BlockBatchImporter implements BatchImporter {
    private final BlockDatabaseLayout databaseLayout;
    private final FileSystemAbstraction fileSystem;
    private final JobScheduler jobScheduler;
    private final Config dbConfig;
    private final PageCacheTracer pageCacheTracer;
    private final CursorContextFactory contextFactory;
    private final Configuration importConfiguration;
    private final LogService logService;
    private final LogFilesInitializer logFilesInitializer;
    private final IndexImporterFactory indexImporterFactory;
    private final PrintStream progressOutput;
    private final boolean verboseProgressOutput;
    private final Collector badCollector;
    private final MemoryTracker memoryTracker;
    private final AdditionalInitialIds additionalInitialIds;
    private final BlockStoreVersions supportedVersions;
    private final Monitor monitor;
    private final Supplier<IndexProvidersAccess> indexProvidersAccess;
    private final DatabaseCreationOptions databaseCreationOptions;
    private final HardwareValidation hardwareValidation;

    public BlockBatchImporter(
            BlockDatabaseLayout databaseLayout,
            FileSystemAbstraction fileSystem,
            JobScheduler jobScheduler,
            Config dbConfig,
            PageCacheTracer pageCacheTracer,
            CursorContextFactory contextFactory,
            Configuration importConfiguration,
            LogService logService,
            LogFilesInitializer logFilesInitializer,
            IndexImporterFactory indexImporterFactory,
            PrintStream progressOutput,
            boolean verboseProgressOutput,
            Collector badCollector,
            MemoryTracker memoryTracker,
            AdditionalInitialIds additionalInitialIds,
            BlockStoreVersions supportedVersions,
            Monitor monitor,
            Supplier<IndexProvidersAccess> indexProvidersAccess,
            DatabaseCreationOptions databaseCreationOptions,
            HardwareValidation hardwareValidation) {
        this.databaseLayout = databaseLayout;
        this.fileSystem = fileSystem;
        this.jobScheduler = jobScheduler;
        this.dbConfig = dbConfig;
        this.pageCacheTracer = pageCacheTracer;
        this.contextFactory = contextFactory;
        this.importConfiguration = importConfiguration;
        this.logService = logService;
        this.logFilesInitializer = logFilesInitializer;
        this.indexImporterFactory = indexImporterFactory;
        this.progressOutput = progressOutput;
        this.verboseProgressOutput = verboseProgressOutput;
        this.badCollector = badCollector;
        this.memoryTracker = memoryTracker;
        this.additionalInitialIds = additionalInitialIds;
        this.supportedVersions = supportedVersions;
        this.monitor = monitor;
        this.indexProvidersAccess = indexProvidersAccess;
        this.databaseCreationOptions = databaseCreationOptions;
        this.hardwareValidation = hardwareValidation;
    }

    @Override
    public void doDryRun(Input input, PrintStream output) throws IOException {
        var estimates = input.validateAndEstimate(
                new BlockPropertySizeCalculator(), importConfiguration.maxNumberOfWorkerThreads());
        finishDryRun(input.schemaCommandSource(), estimates, output);
    }

    @Override
    public void doDryRunUsingResumableImportEngine(
            Input input,
            Charset encoding,
            Map<Set<String>, List<FileGroup>> nodeFileGroupsByAdditionalLabels,
            Map<String, List<FileGroup>> relationshipFileGroupsByDefaultType,
            PrintStream output)
            throws IOException {
        if (!(input instanceof CsvInput csvInput)) {
            throw new IllegalArgumentException("Expected input to be of type CsvInput");
        }
        doDryRunUsingResumableImportEngine(
                csvInput.headerExtractor(),
                input.schemaCommandSource(),
                encoding,
                nodeFileGroupsByAdditionalLabels,
                relationshipFileGroupsByDefaultType,
                output);
    }

    public void doDryRunUsingResumableImportEngine(
            CsvHeaderExtractor headerExtractor,
            SchemaCommandSource schemaCommandSource,
            Charset encoding,
            Map<Set<String>, List<FileGroup>> nodeFileGroupsByAdditionalLabels,
            Map<String, List<FileGroup>> relationshipFileGroupsByDefaultType,
            PrintStream output)
            throws IOException {
        Estimates estimates = new ValidateAndEstimateStep(
                        fileSystem,
                        importConfiguration,
                        encoding,
                        nodeFileGroupsByAdditionalLabels,
                        relationshipFileGroupsByDefaultType,
                        headerExtractor)
                .validateAndEstimate()
                .estimates();
        finishDryRun(schemaCommandSource, estimates, output);
    }

    private void finishDryRun(SchemaCommandSource schemaCommandSource, Estimates estimates, PrintStream output) {
        List<SchemaCommand> schemaCommands = resolvedSchemaCommandsForEmptyStore(schemaCommandSource);
        outputBatchEstimates(schemaCommands, estimates, output);
        machineSpecValidator(hardwareValidation, output)
                .map(BlockEstimations::importHardwareValidator)
                .ifPresent(validator -> validator.validateFor(schemaCommands, estimates));
    }

    @Override
    public void doImport(Input input) throws IOException {
        try (var indexProvidersAccess = this.indexProvidersAccess.get();
                var importLogic = new BlockBatchImporterLogic(
                        databaseLayout,
                        fileSystem,
                        jobScheduler,
                        dbConfig,
                        pageCacheTracer,
                        contextFactory,
                        importConfiguration,
                        logService,
                        logFilesInitializer,
                        indexImporterFactory,
                        progressOutput,
                        verboseProgressOutput,
                        badCollector,
                        memoryTracker,
                        additionalInitialIds,
                        supportedVersions,
                        monitor,
                        new LogMetadataProviderImpl(new EmptyLogTailMetadata(dbConfig)),
                        indexProvidersAccess,
                        identity(),
                        databaseCreationOptions)) {
            importLogic.initialize(
                    input,
                    machineSpecValidator(hardwareValidation, progressOutput)
                            .map(validator -> CustomizationHooks.newBuilder()
                                    .hardwareValidator(importHardwareValidator(validator))
                                    .build())
                            .orElse(CustomizationHooks.INITIAL));
            importLogic.runAllImportSteps();
        }
    }

    @Override
    public void doResumableImport(
            Input input,
            Charset encoding,
            Map<Set<String>, List<FileGroup>> nodeFileGroupsByAdditionalLabels,
            Map<String, List<FileGroup>> relationshipFileGroupsByDefaultType,
            ResumableStateAccessor resumableStateAccessor)
            throws IOException {
        if (!(input instanceof CsvInput csvInput)) {
            throw new IllegalArgumentException("Expected input to be of type CsvInput");
        }
        try (var indexProvidersAccess = this.indexProvidersAccess.get()) {
            var importLogic = new ResumableBlockImporterLogic(
                    databaseLayout,
                    fileSystem,
                    jobScheduler,
                    dbConfig,
                    pageCacheTracer,
                    contextFactory,
                    importConfiguration,
                    indexImporterFactory,
                    logService,
                    progressOutput,
                    ProgressMonitorFactory.textual(progressOutput, true, 10, 5, 20),
                    verboseProgressOutput,
                    badCollector,
                    memoryTracker,
                    supportedVersions,
                    monitor,
                    resumableStateAccessor,
                    logFilesInitializer,
                    new LogMetadataProviderImpl(new EmptyLogTailMetadata(dbConfig)),
                    databaseCreationOptions,
                    encoding,
                    nodeFileGroupsByAdditionalLabels,
                    relationshipFileGroupsByDefaultType,
                    indexProvidersAccess,
                    input,
                    BlockImportLogicHelpers.resolvedSchemaCommandsForEmptyStore(csvInput.schemaCommandSource()),
                    csvInput.headerExtractor());
            importLogic.run();
        }
    }
}
