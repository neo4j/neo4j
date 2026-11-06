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
import java.io.PrintStream;
import java.util.List;
import org.neo4j.batchimport.api.Configuration;
import org.neo4j.batchimport.api.DetailedProgressReportBase;
import org.neo4j.batchimport.api.IndexImporterFactory;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.configuration.Config;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.metadata.GBPTreeTokenStore;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.schema.SchemaCommand;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.logging.internal.LogService;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.storageengine.api.LogMetadataProvider;

/**
 * Second step of the resumable import logic. Reads the relationship input and writes the RelationshipsToImportLater structure.
 */
class SchemaRecordWritingStep {

    private final FileSystemAbstraction fileSystem;
    private final DatabaseLayout databaseLayout;
    private final Estimates estimates;
    private final Stores stores;
    private final PageCache pageCache;
    private final JobScheduler jobScheduler;
    private final Config dbConfig;
    private final Configuration importConfiguration;
    private final IndexImporterFactory indexImporterFactory;
    private final LogMetadataProvider logMetadataProvider;
    private final Collector badCollector;
    private final LogService logService;
    private final ProgressMonitorFactory progressFactory;
    private final PrintStream progressOutput;
    private final DetailedProgressReportBase detailedProgressReport;
    private final MemoryTracker memoryTracker;
    private final PageCacheTracer pageCacheTracer;
    private final CursorContextFactory contextFactory;

    SchemaRecordWritingStep(
            FileSystemAbstraction fileSystem,
            DatabaseLayout databaseLayout,
            Estimates estimates,
            Stores stores,
            PageCache pageCache,
            JobScheduler jobScheduler,
            Config dbConfig,
            Configuration importConfiguration,
            IndexImporterFactory indexImporterFactory,
            LogMetadataProvider logMetadataProvider,
            Collector badCollector,
            LogService logService,
            ProgressMonitorFactory progressFactory,
            PrintStream progressOutput,
            DetailedProgressReportBase detailedProgressReport,
            MemoryTracker memoryTracker,
            PageCacheTracer pageCacheTracer,
            CursorContextFactory contextFactory) {
        this.fileSystem = fileSystem;
        this.databaseLayout = databaseLayout;
        this.estimates = estimates;
        this.stores = stores;
        this.pageCache = pageCache;
        this.jobScheduler = jobScheduler;
        this.dbConfig = dbConfig;
        this.importConfiguration = importConfiguration;
        this.indexImporterFactory = indexImporterFactory;
        this.logService = logService;
        this.badCollector = badCollector;
        this.logMetadataProvider = logMetadataProvider;
        this.progressFactory = progressFactory;
        this.progressOutput = progressOutput;
        this.detailedProgressReport = detailedProgressReport;
        this.memoryTracker = memoryTracker;
        this.pageCacheTracer = pageCacheTracer;
        this.contextFactory = contextFactory;
    }

    public void writeSchemaRecords(List<SchemaCommand> schemaCommands) throws IOException {
        if (schemaCommands.isEmpty()) {
            return;
        }

        var schemaUpdates = BlockImportLogicHelpers.createSchemaUpdatesAndTokens(
                schemaCommands,
                stores.schemaCache,
                tokens(stores.labelTokenStore),
                tokens(stores.relationshipTypeTokenStore),
                tokens(stores.propertyKeyTokenStore),
                estimates,
                progressOutput);

        BlockImportLogicHelpers.executeSchemaCommands(
                stores,
                schemaUpdates,
                importConfiguration.indexConfig(),
                tokenHolders -> new ImporterSchemaManager(
                        dbConfig,
                        fileSystem,
                        databaseLayout,
                        stores,
                        tokenHolders,
                        contextFactory,
                        indexImporterFactory,
                        context -> new PartitionedConstraintValidator(
                                stores,
                                context.tokenHolders(),
                                context.contextFactory(),
                                context.memoryTracker(),
                                importConfiguration.maxNumberOfWorkerThreads(),
                                context.badCollector()),
                        pageCache,
                        logMetadataProvider,
                        jobScheduler,
                        pageCacheTracer,
                        logService,
                        badCollector,
                        total -> progressFactory.singlePart("Building schema", total),
                        memoryTracker,
                        detailedProgressReport),
                ImporterSchemaManager.ALLOCATE_NEW,
                progressOutput,
                false,
                contextFactory);
    }

    private BlockBatchImporterLogic.BatchingTokens tokens(GBPTreeTokenStore tokenStore) {
        return new BlockBatchImporterLogic.BatchingTokens(
                tokenStore, logMetadataProvider.kernelVersion(), contextFactory);
    }
}
