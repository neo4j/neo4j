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

import static java.lang.Math.toIntExact;
import static java.lang.System.currentTimeMillis;
import static org.neo4j.internal.blockformat.importer.BlockBatchImporterLogic.instantiatePageCache;
import static org.neo4j.internal.blockformat.importer.BlockImportLogicHelpers.calculateIdMapperOffHeapMemory;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.Charset;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;
import java.util.function.Predicate;
import java.util.function.ToLongBiFunction;
import org.neo4j.batchimport.api.Configuration;
import org.neo4j.batchimport.api.Configuration.Overridden;
import org.neo4j.batchimport.api.DetailedProgressReportBase;
import org.neo4j.batchimport.api.IndexImporterFactory;
import org.neo4j.batchimport.api.Monitor;
import org.neo4j.batchimport.api.ResumableStateAccessor;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.batchimport.api.input.Input;
import org.neo4j.batchimport.api.input.ReadableGroups;
import org.neo4j.common.EntityType;
import org.neo4j.configuration.Config;
import org.neo4j.internal.batchimport.ImportLabelConstraintEnforcer;
import org.neo4j.internal.batchimport.OtherAffectedSchemaMonitors.NodeLabelChecker;
import org.neo4j.internal.batchimport.SchemaMonitors;
import org.neo4j.internal.batchimport.cache.idmapping.IdMapper;
import org.neo4j.internal.batchimport.cache.idmapping.string.EncodingIdMapper;
import org.neo4j.internal.batchimport.input.csv.CsvHeaderExtractor;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.blockformat.BlockCommandReaderFactory;
import org.neo4j.internal.blockformat.BlockDatabaseLayout;
import org.neo4j.internal.blockformat.BlockStoreVersions;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.importer.BlockImportLogicHelpers.ImportStoresContext;
import org.neo4j.internal.blockformat.importer.NodeIdMappingStep.IdMappingResult;
import org.neo4j.internal.helpers.Format;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.schema.IndexDescriptor;
import org.neo4j.internal.schema.SchemaCache;
import org.neo4j.internal.schema.SchemaCommand;
import org.neo4j.io.ByteUnit;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.DatabaseCreationOptions;
import org.neo4j.kernel.api.index.IndexProvidersAccess;
import org.neo4j.logging.InternalLog;
import org.neo4j.logging.internal.LogService;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.scheduler.Group;
import org.neo4j.scheduler.JobHandle;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.storageengine.api.LogFilesInitializer;
import org.neo4j.storageengine.api.LogMetadataProvider;
import org.neo4j.token.TokenHolders;
import org.neo4j.util.Preconditions;
import org.neo4j.util.VisibleForTesting;

/**
 * <pre>
 *                      .+.                                   -+.
 *                 .#..###.                                 ..##.
 *              -####+.-+.+-                                .-##.
 *         ....+--###+++.-+.                                .+##.
 *       .+#++.-++-.+---##+..                               .+-+.
 *       .+---+++---+-.+++##+                          ......+-+......---...........
 *       .-#+#-.-###-..+#+#+.              .......-+####++++++-.........++...---+++######.
 *         ..-#++#+-####-+#-+.        ....+##++---+#++########+++++++++###+++++#######+.+-.
 *         ...#+#++..###-++-..      .++-#-++##+++-#+....   .+.       .-+..      ..###+...
 *           .-+++..###++.++..      .-+##..     .-+.       ..       .+-.       .-++#+.
 *               ..-###+-+#+.        .+#..     .-+..               .--.       .--#+++.
 *               .-###++-#.         .+#..      .+..                -+.       ...#+.+-.
 *              .-#+#+-+#-.         .#-.      .#.                ..-.        ..#+..+..
 *             .-#++#-+#-+.        .#+..      -.                 .-.        ..++. .+..
 *            ..++-++.+#..         -#.      ..-.                          ...-#.. .-..
 *            .+-.--+-++.         .++.      ...                           .-.#-.  .-..
 *           .##-++##....        ..#-.                         ..        ..--#..  .+-.
 *          .+#+-#.##.           .-#.                ..        ..        .+.+-.   .-+.
 *         .-##.+-.+#.           .+#.    ...         ..       .-.        .#-#..   .-+.
 *         .##+.+. -#.           .++..   .-...  ..   ..       .+.        .#-#..   ..+.
 *        .+##.++. .#+.          .+#..  . .-.+. .-.  ..       .+-        -+--..   ..+.
 *        .##+.#++. -#-.         .-#.-..-..-.--..-.  .+..      .-        -#++.     .-.
 *       .+##--#.+-..+#..        ..#.+. .+.-..+...+  .-.       .+. -.    .#++..     .+.  ....
 *       .++#.++..+-..-#-         .++.-..+..+.--..+-. .#..     .+. .-.   .#++..     .#..-++#+..
 *       .#+#.##...+-..-#+.        -#.+...+.--.#-..#-..-+..    .++..+.   .++#.      .+-.+#-+#.
 *       -#-#.#-+. .-+. .+#.       .#+-+..-++#####++++++###++--..#...-.  .-+#-.     .--+#+.#-.
 *       +#-+.#..+- ..+...-#+.      .#-#++#-.....       .++-+--++##-.+-   .##+.      .++#+++-
 *      .+#-+.#. .-+. .-+. .-#+..   .-##+.              .+--+.   ..-+##-. .-##.      .+##+-+.
 *       +#-+.##.  .+-. .-+...-##-.  .-+.              ..#.++.      ...+#+..+#-.     .-##+.
 *       -#+#.#+++.  .+-. .-+-. .-#+-..+-.             ..#.++.          ..+#+##..    .+###-.
 *       .+##.++..+-....++....++....-##+#..            ..#.#-.            ..-+++.   .#+####.
 *       .-##--#.  .#-.  .-+-. ..++-. ..+##+-.         .-+.#.                 .--..++++####.
 *       .-##+.##+. ..++.  ..++-....-++-....-+##++-..  .++.#.                  .-+#-++-+###-
 *        .+##.++.++.  .-++.  ..-++.  ..-++-.....-++###++++#..              ..+#++#++++##+#-
 *        ..##+.#...-+-. ..-++......-++-.....-+#++-......-++#####++++++--++###++########-+#.
 *         .-##-+#.  ..-+-.  ..-++..  ...+#++..  ....-+#+++--............----...-++#+-.+++#.
 *           +##.#-++.. ..-++......-++-.. .....-+#++-..............---------.......-++-.+#-.
 *           .-#+.#-..++-.  ..-++-.   ...++++-..   .....--+++#+++++++++++++++#++-...-+++#-.
 *            .-##-#+.....++-......-#++.........-+#++++--...................--++++-.-+##...
 *      +++++######+###+-..-+++#++..  ...+##++++###++-.........----....---.....-+#######+##+++++++..
 * -+###+-.....+###########+-+###############+-.....-+################################+++++...--..-+++-
 * -----------------------------------------------------------------------------------------------------
 *  _______  _       _________ ______   ______   _        _______  ______   _       _________ _______
 * (  ____ \| \    /\\__   __/(  __  \ (  ___ \ ( \      (  ___  )(  __  \ ( (    /|\__   __/(  ____ )
 * | (    \/|  \  / /   ) (   | (  \  )| (   ) )| (      | (   ) || (  \  )|  \  ( |   ) (   | (    )|
 * | (_____ |  (_/ /    | |   | |   ) || (__/ / | |      | (___) || |   ) ||   \ | |   | |   | (____)|
 * (_____  )|   _ (     | |   | |   | ||  __ (  | |      |  ___  || |   | || (\ \) |   | |   |     __)
 *       ) ||  ( \ \    | |   | |   ) || (  \ \ | |      | (   ) || |   ) || | \   |   | |   | (\ (
 * /\____) ||  /  \ \___) (___| (__/  )| )___) )| (____/\| )   ( || (__/  )| )  \  |___) (___| ) \ \__
 * \_______)|_/    \/\_______/(______/ |/ \___/ (_______/|/     \|(______/ |/    )_)\_______/|/   \__/
 * </pre>
 * <p>
 * The massively scaling block format import engine (soon resumable!)
 */
class ResumableBlockImporterLogic {

    private final BlockDatabaseLayout databaseLayout;
    private final FileSystemAbstraction fileSystem;
    private final ImportFilesDataManager filesDataManager;
    private final JobScheduler jobScheduler;
    private final Config dbConfig;
    private final PageCacheTracer pageCacheTracer;
    private final CursorContextFactory contextFactory;
    private final Configuration importConfiguration;
    private final IndexImporterFactory indexImporterFactory;
    private final LogService logService;
    private final PrintStream progressOutput;
    private final boolean verboseProgressOutput;
    private final Collector badCollector;
    private final MemoryTracker memoryTracker;
    private final BlockStoreVersions supportedVersions;
    private final Monitor monitor;
    private final ResumableStateAccessor resumableStateAccessor;
    private final LogFilesInitializer logFilesInitializer;
    private final LogMetadataProvider logMetadataProvider;
    private final DatabaseCreationOptions databaseCreationOptions;
    private final Charset encoding;
    private final Map<Set<String>, List<FileGroup>> nodeFileGroupsByAdditionalLabels;
    private final Map<String, List<FileGroup>> relationshipFileGroupsByDefaultType;
    private final Input input;
    private final List<SchemaCommand> schemaCommands;
    private final CsvHeaderExtractor headerExtractor;
    private final InternalLog log;
    private final ReadableGroups groups;
    private final ProgressMonitorFactory progressFactory;
    private final Path instrumentationDir;
    private final IndexProvidersAccess indexProvidersAccess;

    private JobHandle<?> detailedProgressReportJob = JobHandle.EMPTY;

    private Map<Path, Header> headersByPath;

    ResumableBlockImporterLogic(
            BlockDatabaseLayout databaseLayout,
            FileSystemAbstraction fileSystem,
            JobScheduler jobScheduler,
            Config dbConfig,
            PageCacheTracer pageCacheTracer,
            CursorContextFactory contextFactory,
            Configuration importConfiguration,
            IndexImporterFactory indexImporterFactory,
            LogService logService,
            PrintStream progressOutput,
            ProgressMonitorFactory progressFactory,
            boolean verboseProgressOutput,
            Collector badCollector,
            MemoryTracker memoryTracker,
            BlockStoreVersions supportedVersions,
            Monitor monitor,
            ResumableStateAccessor resumableStateAccessor,
            LogFilesInitializer logFilesInitializer,
            LogMetadataProvider logMetadataProvider,
            DatabaseCreationOptions databaseCreationOptions,
            Charset encoding,
            Map<Set<String>, List<FileGroup>> nodeFileGroupsByAdditionalLabels,
            Map<String, List<FileGroup>> relationshipFileGroupsByDefaultType,
            IndexProvidersAccess indexProvidersAccess,
            Input input,
            List<SchemaCommand> schemaCommands,
            CsvHeaderExtractor headerExtractor)
            throws IOException {
        this.databaseLayout = databaseLayout;
        this.fileSystem = fileSystem;
        this.filesDataManager = ImportFilesDataManager.create(fileSystem, importConfiguration, databaseLayout, true);
        this.jobScheduler = jobScheduler;
        this.dbConfig = dbConfig;
        this.pageCacheTracer = pageCacheTracer;
        this.contextFactory = contextFactory;
        this.importConfiguration = importConfiguration;
        this.indexImporterFactory = indexImporterFactory;
        this.logService = logService;
        this.progressOutput = progressOutput;
        this.progressFactory = progressFactory;
        this.verboseProgressOutput = verboseProgressOutput;
        this.badCollector = badCollector;
        this.memoryTracker = memoryTracker;
        this.supportedVersions = supportedVersions;
        this.monitor = monitor;
        this.resumableStateAccessor = resumableStateAccessor;
        this.logFilesInitializer = logFilesInitializer;
        this.logMetadataProvider = logMetadataProvider;
        this.databaseCreationOptions = databaseCreationOptions;
        this.encoding = encoding;
        this.nodeFileGroupsByAdditionalLabels = nodeFileGroupsByAdditionalLabels;
        this.relationshipFileGroupsByDefaultType = relationshipFileGroupsByDefaultType;
        this.indexProvidersAccess = indexProvidersAccess;
        this.input = input;
        this.schemaCommands = schemaCommands;
        this.headerExtractor = headerExtractor;
        this.instrumentationDir = BlockImportLogicHelpers.instrumentationDir(importConfiguration, dbConfig);
        this.log = logService.getUserLog(this.getClass());
        this.groups = headerExtractor.groups();

        BlockImportLogicHelpers.assertDatabaseIsNonExistent(fileSystem, databaseLayout);
    }

    void run() throws IOException {
        run(this::calculateNumberOfNodesPerRange);
    }

    @VisibleForTesting
    void run(long numNodesPerRange) throws IOException {
        run((estimates, commands) -> numNodesPerRange);
    }

    private void run(ToLongBiFunction<Estimates, List<SchemaCommand>> rangeCountFromEstimates) throws IOException {
        boolean importOk = false;
        long importStart = currentTimeMillis();

        try {
            Estimates estimates = validateAndEstimate();
            printGlobalImportStats(estimates);
            monitor.started();

            ExternalProgressMonitor externalProgress = new ExternalProgressMonitor(
                    progressTicksBeforeRelationshipsIR(estimates) + progressTicksAfterRelationshipsIR(estimates),
                    monitor);

            try (var profileRecorder = importConfiguration.captureProfile()
                    ? BlockImportProfileRecorder.create(
                            fileSystem, importConfiguration, log, instrumentationDir, jobScheduler)
                    : BlockImportProfileRecorder.NOOP) {
                profileRecorder.runProfile();

                DetailedProgressReportBase detailedProgressReport = detailedProgressReporting(estimates);

                // Estimates only size a range (nodes per range); the number of ranges, and thus the node high id, is
                // settled once id mapping has read every node file.
                int rangeSize = toIntExact(Math.max(1, rangeCountFromEstimates.applyAsLong(estimates, schemaCommands)));

                try (var idMapping = doIdMapping(estimates, rangeSize, externalProgress, detailedProgressReport)) {
                    run(estimates, schemaCommands, rangeSize, idMapping, detailedProgressReport, externalProgress);
                    importOk = true;
                } finally {
                    detailedProgressReportJob.cancel();
                    monitor.detailedProgressReport(detailedProgressReport.resumableSnapshot());
                }
            }
        } finally {
            onComplete(importStart, importOk);
        }
    }

    private void run(
            Estimates estimates,
            List<SchemaCommand> schemaCommands,
            int rangeSize,
            IdMappingResult idMapping,
            DetailedProgressReportBase detailedProgressReport,
            ExternalProgressMonitor externalProgress)
            throws IOException {
        long idMapperOffHeapUsage = idMapperOffHeapUsage(idMapping);
        var offHeapImportSettings = Objects.requireNonNull(OffHeapImportSettings.offHeapImportSettings(
                idMapping.highId(),
                estimates.numberOfRelationships(),
                estimates.sizeOfRelationshipProperties(),
                importConfiguration.maxOffHeapMemory() - idMapperOffHeapUsage,
                importConfiguration.maxNumberOfWorkerThreads(),
                rangeSize));

        var nodeIdRange = offHeapImportSettings.nodeIdRangeForHighId(idMapping.highId());
        if (verboseProgressOutput) {
            progressOutput.println("Calculated the import off-heap settings as follows:");
            progressOutput.printf(
                    "\tNode ID ranges: %d range%s of %d nodes%n",
                    nodeIdRange.numRanges(), nodeIdRange.numRanges() == 1 ? "" : "s", nodeIdRange.numNodesPerRange());
            progressOutput.printf("\tWorkers: %d%n", offHeapImportSettings.workers());
            progressOutput.printf(
                    "\tNon ID mapper: reserved %s (page cache=%s, IR tracking=%s per range)%n",
                    ByteUnit.bytesToString(offHeapImportSettings.totalOffHeap()),
                    ByteUnit.bytesToString(offHeapImportSettings.pageCacheMemory()),
                    ByteUnit.bytesToString(offHeapImportSettings.irTrackingPerRange()));
            progressOutput.printf("\tID Mapper: reserved %s%n", ByteUnit.bytesToString(idMapperOffHeapUsage));
            progressOutput.printf(
                    "\tTotal off-heap: reserved %s%n",
                    ByteUnit.bytesToString(offHeapImportSettings.totalOffHeap() + idMapperOffHeapUsage));
        }

        var limitedMemoryTracker = limitOffHeapMemory(memoryTracker, offHeapImportSettings.totalOffHeap());

        try (var pageCache = instantiatePageCache(
                        offHeapImportSettings.pageCacheMemory(),
                        memoryTracker,
                        pageCacheTracer,
                        dbConfig,
                        fileSystem,
                        jobScheduler);
                var importStoresContext = BlockImportLogicHelpers.openStores(
                        fileSystem,
                        databaseLayout,
                        pageCache,
                        supportedVersions,
                        logMetadataProvider,
                        contextFactory,
                        pageCacheTracer,
                        dbConfig,
                        databaseCreationOptions,
                        jobScheduler);
                var relationshipsIR = writeRelationshipsTempData(
                        importStoresContext.stores(),
                        estimates,
                        externalProgress,
                        detailedProgressReport,
                        idMapping.idMapper(),
                        offHeapImportSettings,
                        nodeIdRange,
                        limitedMemoryTracker)) {
            mergeNodeAndRelationshipData(
                    importStoresContext,
                    idMapping.idMapper(),
                    relationshipsIR,
                    estimates,
                    schemaCommands,
                    offHeapImportSettings,
                    nodeIdRange,
                    externalProgress,
                    detailedProgressReport,
                    limitedMemoryTracker);
        }
    }

    private long calculateNumberOfNodesPerRange(Estimates estimates, List<SchemaCommand> commands) {
        long numNodesPerRange;
        // A previously calculated number of nodes per range in a --resume run always takes precedence
        long lastNodesPerRange = resumableStateAccessor.lastNodesPerRange();
        if (lastNodesPerRange != -1) {
            return lastNodesPerRange;
        }

        long nodes = estimates.numberOfNodes();
        if (nodes <= 0) {
            return 1;
        }

        int forcedRanges = importConfiguration.forcedNumberOfNodeIdRanges();
        if (forcedRanges != -1) {
            progressOutput.println("Forcing the import to be split up into " + forcedRanges + " node id ranges");
            numNodesPerRange = NodeIdRange.fromNumRangesUnchecked(
                            estimates.numberOfNodes(), importConfiguration.forcedNumberOfNodeIdRanges())
                    .numNodesPerRange();
        } else if (OffHeapImportSettings.isSingleRangePossible(estimates)) {
            numNodesPerRange = nodes;
        } else {
            var idMappingOffHeap = EncodingIdMapper.estimateMemory(estimates.numberOfNodes(), groups.size());
            var nodeIdRange = OffHeapImportSettings.offHeapImportSettingsPrediction(
                            estimates,
                            importConfiguration.maxOffHeapMemory() - idMappingOffHeap,
                            importConfiguration.maxNumberOfWorkerThreads())
                    .nodeIdRangeForHighId(nodes);
            if (verboseProgressOutput) {
                progressOutput.printf(
                        "Estimating that the import should be split up into %d node id ranges, where each range contains %d nodes%n%n",
                        nodeIdRange.numRanges(), nodeIdRange.numNodesPerRange());
            }

            numNodesPerRange = nodeIdRange.numNodesPerRange();
        }

        resumableStateAccessor.persistNodesPerRange(numNodesPerRange);
        return numNodesPerRange;
    }

    private void mergeNodeAndRelationshipData(
            ImportStoresContext importStoresContext,
            IdMapper idMapper,
            RelationshipsIR relationshipsIR,
            Estimates estimates,
            List<SchemaCommand> commands,
            OffHeapImportSettings offHeapImportSettings,
            NodeIdRange nodeIdRange,
            ExternalProgressMonitor externalProgress,
            DetailedProgressReportBase detailedProgressReport,
            MemoryTracker limitedMemoryTracker)
            throws IOException {
        writeSchemaRecords(importStoresContext, estimates, commands, detailedProgressReport);

        try (var indexingContext = indexingContext(importStoresContext);
                var nodeSchemaMonitors =
                        schemaMonitors(EntityType.NODE, indexingContext, importStoresContext.stores());
                var relationshipSchemaMonitors =
                        schemaMonitors(EntityType.RELATIONSHIP, indexingContext, importStoresContext.stores());
                var relationshipEndpointLabelSchemaMonitors =
                        relationshipEndpointLabelSchemaMonitors(indexingContext, importStoresContext.stores());
                var ignored = new Timing(detailedProgressReport.storeApplyingTimer())) {
            StoreWritingStep storeWritingStep = new StoreWritingStep(
                    filesDataManager,
                    estimates,
                    nodeIdRange,
                    relationshipsIR,
                    encoding,
                    headersByPath,
                    headerExtractor.config(),
                    idType(),
                    nodeFileGroupsByAdditionalLabels,
                    importStoresContext,
                    indexImporterFactory,
                    nodeSchemaMonitors,
                    relationshipSchemaMonitors,
                    relationshipEndpointLabelSchemaMonitors,
                    logMetadataProvider,
                    offHeapImportSettings,
                    delimitIds(),
                    badCollector,
                    idMapper,
                    progressFactory,
                    detailedProgressReport,
                    log,
                    limitedMemoryTracker,
                    contextFactory);
            storeWritingStep.applyToStore(externalProgress.next());
        }

        logFilesInitializer.initializeLogFiles(
                databaseLayout,
                importStoresContext.stores().metaDataStore,
                logMetadataProvider,
                fileSystem,
                "Resumable importer checkpoint",
                dbConfig);

        long flushStart = System.currentTimeMillis();
        progressOutput.println("Flushing stores");
        importStoresContext.stores().catchUpCountsStores(logMetadataProvider);
        try (var flushEvent = pageCacheTracer.beginDatabaseFlush();
                var cursorContext = contextFactory.create("FlushingStores")) {
            importStoresContext.stores().checkpoint(flushEvent, EMPTY_ASYNC_BLOCK_ACCESSOR, cursorContext);
        }
        progressOutput.printf("Flush completed in %s%n", Format.duration(System.currentTimeMillis() - flushStart));
    }

    private DetailedProgressReportBase detailedProgressReporting(Estimates estimates) {
        var detailedProgressReportInterval = monitor.detailedProgressReportIntervalMillis();
        var detailedProgressReport = new DetailedProgressReportBase(
                estimates.numberOfNodes(), estimates.numberOfRelationships(), detailedProgressReportInterval > 0);

        monitor.detailedProgressReport(detailedProgressReport.resumableSnapshot());
        if (detailedProgressReportInterval > 0) {
            detailedProgressReportJob = jobScheduler.scheduleRecurring(
                    Group.DATA_COLLECTOR,
                    () -> monitor.detailedProgressReport(detailedProgressReport.resumableSnapshot()),
                    detailedProgressReportInterval,
                    detailedProgressReportInterval,
                    TimeUnit.MILLISECONDS);
        }

        return detailedProgressReport;
    }

    private void printGlobalImportStats(Estimates estimates) {
        progressOutput.println("Import starting");
        progressOutput.printf("  Number of worker threads: %d%n", importConfiguration.maxNumberOfWorkerThreads());
        progressOutput.printf(
                "  Estimated number of nodes: %s%n", Format.numberToStringWithGroups(estimates.numberOfNodes(), '.'));
        progressOutput.printf(
                "  Estimated number of relationships: %s%n",
                Format.numberToStringWithGroups(estimates.numberOfRelationships(), '.'));
        progressOutput.println();
    }

    Estimates validateAndEstimate() throws IOException {
        var result = new ValidateAndEstimateStep(
                        fileSystem,
                        importConfiguration,
                        encoding,
                        nodeFileGroupsByAdditionalLabels,
                        relationshipFileGroupsByDefaultType,
                        headerExtractor)
                .validateAndEstimate();
        headersByPath = result.headersByPath();
        return result.estimates();
    }

    private NodeIdMappingStep.IdMappingResult doIdMapping(
            Estimates estimates,
            long rangeSize,
            ExternalProgressMonitor externalProgress,
            DetailedProgressReportBase detailedProgressReport)
            throws IOException {
        try (var idMappingStep = new NodeIdMappingStep(
                filesDataManager,
                jobScheduler,
                dbConfig,
                pageCacheTracer,
                importConfiguration,
                logService,
                memoryTracker,
                headerExtractor.config(),
                encoding,
                nodeFileGroupsByAdditionalLabels,
                headersByPath,
                delimitIds(),
                idType(),
                estimates,
                groups,
                badCollector,
                progressFactory,
                rangeSize,
                resumableStateAccessor,
                detailedProgressReport)) {
            return idMappingStep.doIdMapping(externalProgress.next());
        }
    }

    private void writeSchemaRecords(
            ImportStoresContext importStoresContext,
            Estimates estimates,
            List<SchemaCommand> commands,
            DetailedProgressReportBase detailedProgressReport)
            throws IOException {
        var schemaRecordWritingStep = new SchemaRecordWritingStep(
                fileSystem,
                databaseLayout,
                estimates,
                importStoresContext.stores(),
                importStoresContext.pageCache(),
                jobScheduler,
                dbConfig,
                importConfiguration,
                indexImporterFactory,
                logMetadataProvider,
                badCollector,
                logService,
                progressFactory,
                progressOutput,
                detailedProgressReport,
                memoryTracker,
                pageCacheTracer,
                contextFactory);
        schemaRecordWritingStep.writeSchemaRecords(commands);
    }

    private BlockBatchImporterLogic.IndexingContext indexingContext(ImportStoresContext importStoresContext)
            throws IOException {
        TokenHolders tokenHolders;
        try (CursorContext cursorContext = contextFactory.create("loadTokensForSchemaMonitors")) {
            tokenHolders = importStoresContext.stores().loadTokens(cursorContext);
        }
        return new BlockBatchImporterLogic.IndexingContext(
                databaseLayout,
                fileSystem,
                importStoresContext.pageCache(),
                dbConfig,
                pageCacheTracer,
                contextFactory,
                tokenHolders,
                importStoresContext.stores().indexingBehaviour,
                importStoresContext.stores().schemaCache,
                indexProvidersAccess);
    }

    private SchemaMonitors schemaMonitors(
            EntityType entityType, BlockBatchImporterLogic.IndexingContext indexingContext, Stores stores) {
        Predicate<IndexDescriptor> excludedIndexes = importConfiguration.indexConfig()::isExcludedFromPopulating;
        if (!BlockImportLogicHelpers.needsSchemaMonitoring(stores.schemaCache, entityType, excludedIndexes)) {
            return SchemaMonitors.NO_SCHEMA;
        }

        // No node-label checker for either entity type. Node-label existence constraints are decided from the node's
        // own labels, and relationship endpoint-label constraints are deliberately NOT enforced by this monitor: they
        // are checked range-aware in SchemaEntryWritingStep (see relationshipEndpointLabelSchemaMonitors). Enforcing
        // them here would make the store-backed label lookup read an endpoint node that a later range has not written
        // yet and crash. Disabling the checker leaves this monitor doing only property type/existence checks.
        IntFunction<NodeLabelChecker> nodeLabelCheckerFactory = NodeLabelChecker.DISABLED_NODE_CHECKER_FACTORY;

        return BlockImportLogicHelpers.instantiateOtherAffectedSchemaMonitors(
                fileSystem,
                indexingContext,
                entityType,
                jobScheduler,
                importConfiguration,
                dbConfig,
                excludedIndexes,
                BlockImportLogicHelpers.calculateIndexPopulationConfiguration(
                        stores.schemaCache,
                        entityType,
                        importConfiguration,
                        importConfiguration.maxNumberOfWorkerThreads(),
                        dbConfig,
                        progressOutput,
                        verboseProgressOutput),
                nodeLabelCheckerFactory);
    }

    /**
     * Enforces relationship endpoint-label constraints, kept separate from {@link #schemaMonitors} so that
     * {@link StoreWritingStep} can drive it range-aware: an endpoint whose node lives in a later range is not
     * yet written, so its check is deferred to the range that owns it. The store-backed checker reads endpoint node
     * labels straight from the store, so it must only be invoked for endpoints that are already written.
     */
    private SchemaMonitors relationshipEndpointLabelSchemaMonitors(
            BlockBatchImporterLogic.IndexingContext indexingContext, Stores stores) {
        if (!hasRelationshipEndpointLabelConstraint(stores.schemaCache)) {
            return SchemaMonitors.NO_SCHEMA;
        }
        IntFunction<NodeLabelChecker> nodeLabelCheckerFactory =
                workerId -> BlockBatchImporterLogic.StoreBackedNodeLabelChecker.of(
                        stores, memoryTracker, contextFactory.create("endpoint-label-checker-" + workerId));
        return ImportLabelConstraintEnforcer.of(
                stores.schemaCache, indexingContext.tokenHolders, nodeLabelCheckerFactory);
    }

    private static boolean hasRelationshipEndpointLabelConstraint(SchemaCache schemaCache) {
        for (var constraint : schemaCache.constraints()) {
            if (constraint.isRelationshipEndpointLabelConstraint()) {
                return true;
            }
        }
        return false;
    }

    private RelationshipsIR writeRelationshipsTempData(
            Stores stores,
            Estimates estimates,
            ExternalProgressMonitor externalProgress,
            DetailedProgressReportBase detailedProgressReport,
            IdMapper idMapper,
            OffHeapImportSettings offHeapImportSettings,
            NodeIdRange nodeIdRange,
            MemoryTracker limitedMemoryTracker)
            throws IOException {
        var relationshipsIR = new RelationshipsIR(
                filesDataManager,
                BlockCommandReaderFactory.INSTANCE
                        .get(logMetadataProvider.kernelVersion())
                        .versionCustomizations(),
                nodeIdRange,
                importConfiguration.intermediaryBufferSize(),
                offHeapImportSettings.irBufferSize(),
                limitedMemoryTracker);
        try (ProgressListener progressListener = progressFactory.singlePart(
                "Dividing relationships into ranges based on their node IDs",
                estimates.numberOfRelationships(),
                externalProgress.next())) {
            var writingStep = new RelationshipsIRWritingStep(
                    stores,
                    input,
                    idMapper,
                    new Overridden(importConfiguration) {
                        @Override
                        public int maxNumberOfWorkerThreads() {
                            return offHeapImportSettings.workers();
                        }
                    },
                    badCollector,
                    logMetadataProvider,
                    contextFactory,
                    resumableStateAccessor,
                    detailedProgressReport);
            writingStep.writeIR(relationshipsIR, progressListener);
        }
        return relationshipsIR;
    }

    private void onComplete(long importStart, boolean success) throws IOException {
        String duration = Format.duration(currentTimeMillis() - importStart);
        log.info("Import %s, took %s.", success ? "completed successfully" : "failed", duration);
        progressOutput.printf("IMPORT %s in %s.%n", success ? "DONE" : "FAILED", duration);
        // Only delete the temporary area if the whole import has succeeded.
        // A failed import may still need it to resume.
        if (success) {
            filesDataManager.deleteTemporaryArea();
        }
        monitor.completed(success);
    }

    private static long idMapperOffHeapUsage(IdMappingResult idMapping) {
        return calculateIdMapperOffHeapMemory(idMapping.idMapper(), idMapping.highId());
    }

    private static long progressTicksBeforeRelationshipsIR(Estimates estimates) {
        // one pass over the nodes for ID mapping
        long nodeTicks = estimates.numberOfNodes();
        // one pass over all the relationships reading the single range OR writing the IRs for each range
        long relationshipTicks = estimates.numberOfRelationships();
        return nodeTicks + relationshipTicks;
    }

    static long progressTicksAfterRelationshipsIR(Estimates estimates) {
        // one pass over nodes to create the X1
        long nodeTicks = estimates.numberOfNodes();
        // two passes over the IR to sort the relationships (initial and final)
        // another one pass over all relationships writing store commands for (source)-[type]->(target)
        // another pass over *most* relationships writing store commands for (target)<-[type]->(source) - cf. loops
        long relationshipTicks = estimates.numberOfRelationships() * 4;
        return nodeTicks + relationshipTicks;
    }

    private record Timing(DetailedProgressReportBase.Timer timer) implements AutoCloseable {

        private Timing(DetailedProgressReportBase.Timer timer) {
            this.timer = timer;
            timer.start();
        }

        @Override
        public void close() {
            timer.end();
        }
    }

    private static MemoryTracker limitOffHeapMemory(MemoryTracker memoryTracker, long maxOffHeapMemory) {
        return new MemoryTracker() {
            private volatile long allocatedOffHeapMemory;

            @Override
            public long usedNativeMemory() {
                return allocatedOffHeapMemory;
            }

            @Override
            public long estimatedHeapMemory() {
                return memoryTracker.estimatedHeapMemory();
            }

            @Override
            public synchronized void allocateNative(long bytes) {
                if (allocatedOffHeapMemory + bytes > maxOffHeapMemory) {
                    throw new OutOfMemoryError(
                            String.format("Memory limit %s reached", ByteUnit.bytesToString(maxOffHeapMemory)));
                }
                memoryTracker.allocateNative(bytes);
                allocatedOffHeapMemory += bytes;
            }

            @Override
            public synchronized void releaseNative(long bytes) {
                memoryTracker.releaseNative(bytes);
                allocatedOffHeapMemory -= bytes;
            }

            @Override
            public void allocateHeap(long bytes) {
                memoryTracker.allocateHeap(bytes);
            }

            @Override
            public void releaseHeap(long bytes) {
                memoryTracker.releaseHeap(bytes);
            }

            @Override
            public long heapHighWaterMark() {
                return memoryTracker.heapHighWaterMark();
            }

            @Override
            public void reset() {
                memoryTracker.reset();
            }

            @Override
            public MemoryTracker getScopedMemoryTracker() {
                return memoryTracker.getScopedMemoryTracker();
            }
        };
    }

    IdType idType() {
        Preconditions.checkState(
                headerExtractor.hasBeenValidated(), "must call validateAndEstimate before calling idType");
        return headerExtractor.idType();
    }

    boolean delimitIds() {
        Preconditions.checkState(
                headerExtractor.hasBeenValidated(), "must call validateAndEstimate before calling delimitIds");
        return headerExtractor.delimitIds();
    }
}
