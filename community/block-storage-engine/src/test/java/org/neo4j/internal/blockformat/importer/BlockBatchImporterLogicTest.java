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
import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.batchimport.api.Configuration.DEFAULT;
import static org.neo4j.batchimport.api.Monitor.NO_MONITOR;
import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.internal.batchimport.input.DataGeneratorInput.bareboneNodeHeader;
import static org.neo4j.internal.batchimport.input.DataGeneratorInput.bareboneRelationshipHeader;
import static org.neo4j.internal.batchimport.input.DataGeneratorInput.data;
import static org.neo4j.internal.blockformat.importer.CustomizationHooks.INITIAL;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;
import static org.neo4j.io.pagecache.tracing.PageCacheTracer.NULL;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.batchimport.api.Configuration;
import org.neo4j.batchimport.api.DetailedProgressReport;
import org.neo4j.batchimport.api.IndexImporterFactory;
import org.neo4j.batchimport.api.Monitor;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.batchimport.api.input.Input;
import org.neo4j.configuration.Config;
import org.neo4j.csv.reader.Extractors;
import org.neo4j.importer.SchemaCommandSource;
import org.neo4j.importer.SchemaCommandSource.ResolvedSchemaCommands;
import org.neo4j.internal.batchimport.DefaultAdditionalIds;
import org.neo4j.internal.batchimport.SchemaMonitors;
import org.neo4j.internal.batchimport.input.DataGeneratorInput;
import org.neo4j.internal.batchimport.input.Groups;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.batchimport.input.csv.Type;
import org.neo4j.internal.blockformat.BlockDatabaseLayout;
import org.neo4j.internal.blockformat.BlockStorageEngineFactory;
import org.neo4j.internal.blockformat.BlockStoreVersions;
import org.neo4j.internal.schema.SchemaCommand;
import org.neo4j.io.ByteUnit;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.kernel.DatabaseCreationOptions;
import org.neo4j.kernel.impl.index.schema.DefaultIndexProvidersAccess;
import org.neo4j.logging.AssertableLogProvider;
import org.neo4j.logging.InternalLogProvider;
import org.neo4j.logging.LogAssertions;
import org.neo4j.logging.NullLogProvider;
import org.neo4j.logging.internal.NullLogService;
import org.neo4j.logging.internal.SimpleLogService;
import org.neo4j.memory.MemoryTracker;
import org.neo4j.memory.ThreadSafePeakMemoryTracker;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.scheduler.JobSchedulerExtension;
import org.neo4j.storageengine.api.LogFilesInitializer;
import org.neo4j.storageengine.api.LogMetadataProviderImpl;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.values.storable.RandomValues;
import org.neo4j.wal.EmptyLogTailMetadata;

@ExtendWith(JobSchedulerExtension.class)
@TestDirectoryExtension
class BlockBatchImporterLogicTest {

    @Inject
    private TestDirectory directory;

    @Inject
    private FileSystemAbstraction fs;

    @Inject
    private JobScheduler jobScheduler;

    private BlockDatabaseLayout layout;
    private ByteArrayOutputStream out;
    private Groups groups;

    @BeforeEach
    void before() {
        layout = BlockDatabaseLayout.of(Neo4jLayout.of(directory.homePath()), DEFAULT_DATABASE_NAME);
        out = new ByteArrayOutputStream();
        groups = new Groups();
    }

    @Test
    void shouldEnforceIdMapperToAdhereToOffHeapMemoryLimit() throws IOException {
        // given
        var maxOffHeapMemory = ByteUnit.mebiBytes(8);
        var importConfiguration = new Configuration.Overridden(DEFAULT) {
            @Override
            public long maxOffHeapMemory() {
                return maxOffHeapMemory;
            }
        };
        var memoryTracker = new ThreadSafePeakMemoryTracker() {
            @Override
            public MemoryTracker getScopedMemoryTracker() {
                return this;
            }
        };
        var logProvider = new AssertableLogProvider();

        // when
        try (var logic = importLogic(
                        layout, Config.defaults(), importConfiguration, logProvider, memoryTracker, NO_MONITOR);
                var input = input(data(500_000, 0), IdType.INTEGER)) {
            logic.initialize(input, INITIAL);
            logic.importNodes(SchemaMonitors.NO_SCHEMA);
        }

        // then
        // there's actually some overhead in the page cache other than purely maxCachedPages * pageSize,
        // and which may show up in the memory tracker... so guard for that.
        assertThat(memoryTracker.peakMemoryUsage()).isLessThanOrEqualTo(maxOffHeapMemory + ByteUnit.mebiBytes(2));
        LogAssertions.assertThat(logProvider).containsMessages("Running low on memory");
    }

    @Test
    void shouldUseConfiguredTempDirectory() throws IOException {
        // given
        var baseTempDirectory = directory.directory("test-temp");
        var configuration = new Configuration.Overridden(DEFAULT) {
            @Override
            public Path tempDirectory(Path databaseDirectory) {
                return baseTempDirectory;
            }
        };
        try (var logic = importLogic(
                        layout, Config.defaults(), configuration, NullLogProvider.getInstance(), INSTANCE, NO_MONITOR);
                var input = input(data(10, 10), IdType.STRING)) {
            assertThat(directory.getFileSystem().listFiles(baseTempDirectory).length)
                    .isZero();
            logic.initialize(input, INITIAL);
            logic.importNodes();
            assertThat(directory.getFileSystem().listFiles(baseTempDirectory).length)
                    .isPositive();
        }
    }

    @Test
    void shouldProduceDetailedProgressReportingIfToldTo() throws IOException {
        // given
        var report = new AtomicReference<DetailedProgressReport>();
        var monitor = new Monitor() {
            @Override
            public long detailedProgressReportIntervalMillis() {
                return 10;
            }

            @Override
            public void detailedProgressReport(DetailedProgressReport detailedProgressReport) {
                report.set(detailedProgressReport);
            }
        };
        try (var logic = importLogic(
                        layout,
                        Config.defaults(),
                        Configuration.DEFAULT,
                        NullLogProvider.getInstance(),
                        INSTANCE,
                        monitor);
                var input = input(DataGeneratorInput.data(10, 10), IdType.STRING)) {
            logic.initialize(input, INITIAL);
            assertThat(report.get().estimatedTotalNumberOfNodes()).isEqualTo(10);
            assertThat(report.get().estimatedTotalNumberOfRelationships()).isEqualTo(10);
            logic.importNodes();
            assertThat(report.get().nodeStats().processed()).isEqualTo(10);
            assertThat(report.get().nodeStats().created()).isEqualTo(10);
            assertThat(report.get().nodeStats().updated()).isEqualTo(0);
            assertThat(report.get().relationshipStats().processed()).isEqualTo(0);
            logic.prepareRelationshipImport();
            logic.importRelationships();
            assertThat(report.get().relationshipStats().processed()).isEqualTo(10);
            assertThat(report.get().relationshipStats().created()).isEqualTo(10);
            assertThat(report.get().relationshipStats().updated()).isEqualTo(0);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldIncludeIndexCompletionProgressForCreatedIndexes(boolean addIndex) throws IOException {
        // given
        try (var logic =
                importLogic(layout, Config.defaults(), DEFAULT, NullLogProvider.getInstance(), INSTANCE, NO_MONITOR)) {
            List<SchemaCommand> schemaCommands = addIndex
                    ? List.of(new SchemaCommand.IndexCommand.Create.NodeRange("mine", "Label1", List.of("p"), false))
                    : Collections.emptyList();
            var group = groups.getOrCreate("group");
            var extractors = new Extractors();
            var nodeHeader = bareboneNodeHeader(
                    null,
                    IdType.INTEGER,
                    group,
                    extractors,
                    new Header.Entry("p", Type.PROPERTY, group, extractors.string()));
            var relationshipHeader = bareboneRelationshipHeader(IdType.INTEGER, group, extractors);
            logic.initialize(
                    input(
                            data(10, 10),
                            IdType.INTEGER,
                            nodeHeader,
                            relationshipHeader,
                            schemaCommands.toArray(new SchemaCommand[0])),
                    INITIAL);

            // when
            logic.runAllImportSteps();

            // then
            boolean progressMentionsIndexCompletion = out.toString().contains("Complete indexes");
            assertThat(progressMentionsIndexCompletion).isEqualTo(addIndex);
        }
    }

    private BlockBatchImporterLogic importLogic(
            BlockDatabaseLayout layout,
            Config dbConfig,
            Configuration importConfiguration,
            InternalLogProvider logProvider,
            MemoryTracker memoryTracker,
            Monitor monitor) {
        var indexing = new DefaultIndexProvidersAccess(
                new BlockStorageEngineFactory(),
                fs,
                dbConfig,
                jobScheduler,
                NullLogService.getInstance(),
                NULL,
                NULL_CONTEXT_FACTORY);
        return new BlockBatchImporterLogic(
                layout,
                fs,
                jobScheduler,
                dbConfig,
                NULL,
                NULL_CONTEXT_FACTORY,
                importConfiguration,
                new SimpleLogService(logProvider),
                LogFilesInitializer.NULL,
                IndexImporterFactory.EMPTY,
                new PrintStream(out),
                false,
                Collector.EMPTY,
                memoryTracker,
                DefaultAdditionalIds.EMPTY,
                BlockStoreVersions.INSTANCE,
                monitor,
                new LogMetadataProviderImpl(new EmptyLogTailMetadata(dbConfig)),
                indexing,
                identity(),
                DatabaseCreationOptions.EMPTY_CREATION_OPTIONS);
    }

    private Input input(
            DataGeneratorInput.DataDistribution dataDistribution, IdType idType, SchemaCommand... schemaCommands) {
        var group = groups.getOrCreate("group");
        var extractors = new Extractors();
        return input(
                dataDistribution,
                idType,
                bareboneNodeHeader(idType, group, extractors),
                bareboneRelationshipHeader(idType, group, extractors),
                schemaCommands);
    }

    private Input input(
            DataGeneratorInput.DataDistribution dataDistribution,
            IdType idType,
            Header nodeHeader,
            Header relationshipHeader,
            SchemaCommand... schemaCommands) {
        Input input = new DataGeneratorInput(
                dataDistribution,
                idType,
                0,
                RandomValues.DEFAULT_CONFIGURATION,
                nodeHeader,
                relationshipHeader,
                groups,
                ResolvedSchemaCommands.of());
        if (schemaCommands.length > 0) {
            input = new Input.Delegate(input) {
                @Override
                public SchemaCommandSource schemaCommandSource() {
                    return ResolvedSchemaCommands.of(schemaCommands);
                }
            };
        }
        return input;
    }
}
