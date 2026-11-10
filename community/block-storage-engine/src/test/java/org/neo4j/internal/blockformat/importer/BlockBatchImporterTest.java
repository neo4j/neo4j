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
import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.neo4j.csv.reader.Configuration.COMMAS;
import static org.neo4j.internal.batchimport.input.InputEntityDecorators.NO_DECORATOR;
import static org.neo4j.internal.batchimport.input.csv.CsvInput.NO_MONITOR;
import static org.neo4j.internal.batchimport.input.csv.DataFactories.data;
import static org.neo4j.internal.batchimport.input.csv.DataFactories.datas;
import static org.neo4j.internal.batchimport.input.csv.DataFactories.defaultFormatNodeFileHeader;
import static org.neo4j.internal.batchimport.input.csv.DataFactories.defaultFormatRelationshipFileHeader;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.BlockDatabaseFile.SHARED_X1_STORE;
import static org.neo4j.internal.blockformat.Stores.blockStores;
import static org.neo4j.internal.counts.GBPTreeCountsStore.relationshipKey;
import static org.neo4j.io.ByteUnit.kibiBytes;
import static org.neo4j.io.ByteUnit.mebiBytes;
import static org.neo4j.io.fs.ReadableChannel.BASE_TERM;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.token.api.TokenConstants.ANY_LABEL;
import static org.neo4j.token.api.TokenConstants.ANY_RELATIONSHIP_TYPE;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.commons.lang3.mutable.MutableLong;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.batchimport.api.AdditionalInitialIds;
import org.neo4j.batchimport.api.BatchImporter;
import org.neo4j.batchimport.api.BatchImporter.HardwareValidation;
import org.neo4j.batchimport.api.Configuration;
import org.neo4j.batchimport.api.DetailedProgressReport;
import org.neo4j.batchimport.api.IndexImporterFactory;
import org.neo4j.batchimport.api.InputIterable;
import org.neo4j.batchimport.api.InputIterator;
import org.neo4j.batchimport.api.Monitor;
import org.neo4j.batchimport.api.ReadBehaviour;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.Estimates;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.FileGroup.NumberedFile;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.batchimport.api.input.Input;
import org.neo4j.batchimport.api.input.InputChunk;
import org.neo4j.batchimport.api.input.InputEntityVisitor;
import org.neo4j.batchimport.api.input.PropertySizeCalculator;
import org.neo4j.batchimport.api.input.ReadableGroups;
import org.neo4j.batchimport.api.input.ResumableStateData;
import org.neo4j.batchimport.api.input.ResumableStateData.ResumableStateDataBuilder;
import org.neo4j.collection.Dependencies;
import org.neo4j.common.EntityType;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.consistency.checking.ConsistencyCheckIncompleteException;
import org.neo4j.consistency.checking.ConsistencyCheckMonitor;
import org.neo4j.consistency.checking.ConsistencyFlags;
import org.neo4j.consistency.report.ConsistencySummaryStatistics;
import org.neo4j.counts.CountsUpdater;
import org.neo4j.internal.batchimport.DefaultAdditionalIds;
import org.neo4j.internal.batchimport.input.BadCollector;
import org.neo4j.internal.batchimport.input.Groups;
import org.neo4j.internal.batchimport.input.InputEntity;
import org.neo4j.internal.batchimport.input.InputException;
import org.neo4j.internal.batchimport.input.csv.CsvInput;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockDatabaseLayout;
import org.neo4j.internal.blockformat.BlockStorageEngineFactory;
import org.neo4j.internal.blockformat.BlockStoreVersions;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.counts.BlockDegreeUpdater;
import org.neo4j.internal.counts.CountsKey;
import org.neo4j.internal.counts.GBPTreeCountsStore;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.fs.FileSystemUtils;
import org.neo4j.io.layout.DatabaseLayout;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.io.pagecache.ExternallyManagedPageCache;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.impl.muninn.MuninnPageCache;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.DatabaseCreationOptions;
import org.neo4j.kernel.KernelVersionProvider;
import org.neo4j.kernel.impl.api.index.IndexProviderMap;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.logging.AssertableLogProvider;
import org.neo4j.logging.NullLog;
import org.neo4j.logging.internal.NullLogService;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.storageengine.api.LogFilesInitializer;
import org.neo4j.storageengine.api.LogMetadataProvider;
import org.neo4j.storageengine.api.LogMetadataProviderImpl;
import org.neo4j.storageengine.api.MetadataProvider;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.scheduler.ThreadPoolJobScheduler;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.token.CreatingTokenHolder;
import org.neo4j.token.ReadOnlyTokenCreator;
import org.neo4j.token.api.TokenConstants;
import org.neo4j.token.api.TokenHolder;
import org.neo4j.values.storable.Value;
import org.neo4j.wal.LogFile;
import org.neo4j.wal.LogFormatVersionProvider;
import org.neo4j.wal.LogTailMetadata;
import org.neo4j.wal.WALService;
import org.neo4j.wal.entry.LogHeader;
import org.neo4j.wal.files.LogFilesBuilder;
import org.neo4j.wal.files.TransactionLogFilesHelper;
import org.neo4j.wal.files.TransactionLogInitializer;

@TestDirectoryExtension
public class BlockBatchImporterTest {
    private static final Group GROUP = new Group(0, "group");

    @Inject
    TestDirectory directory;

    @Inject
    FileSystemAbstraction fs;

    private LifeSupport life;
    private JobScheduler jobScheduler;

    @BeforeEach
    void startJobScheduler() {
        life = new LifeSupport();
        jobScheduler = life.add(new ThreadPoolJobScheduler());
        life.start();
    }

    @AfterEach
    void stopJobScheduler() {
        life.shutdown();
    }

    @ParameterizedTest
    @EnumSource(HardwareValidation.class)
    void dryRun(HardwareValidation hardwareValidation) throws IOException {
        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.inputId(1L).expectNativeId(0))
                        .node(n -> n.inputId(2L).expectNativeId(1)))
                .build();
        var input = new TestInput(nodes, new Chunks().build(), IdType.INTEGER);

        try (var importerBuilder = new ImporterBuilder().build(hardwareValidation);
                var out = new ByteArrayOutputStream();
                var printer = new PrintStream(out)) {
            importerBuilder.doDryRun(input, printer);
            printer.flush();

            var output = out.toString(StandardCharsets.UTF_8);
            if (hardwareValidation == HardwareValidation.INFORMATION) {
                assertThat(output).contains("Estimated server sizing", "Disk");
            } else {
                assertThat(output).doesNotContain("Estimated server sizing", "Disk");
            }
        }
    }

    @ParameterizedTest
    @EnumSource(HardwareValidation.class)
    void newParserDryRun(HardwareValidation hardwareValidation) throws IOException {
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
                :ID,:LABEL,name
                1,Person,Alice
                2,Person,Bob""", StandardCharsets.UTF_8);
        Path relFile = directory.file("rels.csv");
        Files.writeString(relFile, """
                :START_ID,:END_ID,:TYPE,since:int
                1,2,KNOWS,2020""", StandardCharsets.UTF_8);

        String newOutput;
        try (var newInput = newCsvInput(nodeFile, relFile)) {
            try (var importer = new ImporterBuilder().build(hardwareValidation);
                    var out = new ByteArrayOutputStream();
                    var printer = new PrintStream(out)) {
                importer.doDryRunUsingResumableImportEngine(
                        newInput.headerExtractor(),
                        newInput.schemaCommandSource(),
                        StandardCharsets.UTF_8,
                        Map.of(Set.of(), List.of(new FileGroup(new NumberedFile(0, nodeFile)))),
                        Map.of("KNOWS", List.of(new FileGroup(new NumberedFile(0, relFile)))),
                        printer);
                printer.flush();
                newOutput = out.toString(StandardCharsets.UTF_8);
            }
        }

        assertThat(newOutput).contains("Nodes: 2");
        assertThat(newOutput).contains("Labels: 2");
        assertThat(newOutput).contains("Relationships: 1");

        String oldOutput;
        try (var oldInput = newCsvInput(nodeFile, relFile);
                var importer = new ImporterBuilder().build(hardwareValidation);
                var out = new ByteArrayOutputStream();
                var printer = new PrintStream(out)) {
            importer.doDryRun(oldInput, printer);
            printer.flush();
            oldOutput = out.toString(StandardCharsets.UTF_8);
        }
        if (hardwareValidation == HardwareValidation.INFORMATION) {
            assertThat(serverSizingSection(newOutput))
                    .as("server sizing output must match the old dry run it will replace")
                    .isEqualTo(serverSizingSection(oldOutput));
        } else {
            assertThat(newOutput)
                    .as("dry run must not print server sizing without hardware validation information")
                    .doesNotContain("Estimated server sizing");
        }

        assertThat(Files.notExists(getLayout().databaseDirectory()))
                .as("a dry run must not create the database directory")
                .isTrue();
    }

    @Test
    void newParserDryRunWithFaultyRows() throws IOException {
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
                :ID,:LABEL,name,age:int
                1,Person,Alice,30
                2,Person,Bob,notAnInt
                3,Person,Carol,25
                4,Person,Dave,40""", StandardCharsets.UTF_8);
        Path relFile = directory.file("rels.csv");
        Files.writeString(relFile, """
                :START_ID,:END_ID,:TYPE,since:int
                1,3,KNOWS,2020
                1,2,KNOWS,notAnInt""", StandardCharsets.UTF_8);

        String printed;
        try (var input = newCsvInput(nodeFile, relFile);
                var importer = new ImporterBuilder().build(HardwareValidation.NONE);
                var out = new ByteArrayOutputStream();
                var printer = new PrintStream(out)) {
            importer.doDryRunUsingResumableImportEngine(
                    input.headerExtractor(),
                    input.schemaCommandSource(),
                    StandardCharsets.UTF_8,
                    Map.of(Set.of(), List.of(new FileGroup(new NumberedFile(0, nodeFile)))),
                    Map.of("KNOWS", List.of(new FileGroup(new NumberedFile(0, relFile)))),
                    printer);
            printer.flush();
            printed = out.toString(StandardCharsets.UTF_8);
        }

        assertThat(printed)
                .as("rows with unparseable values are excluded from the estimates")
                .contains("Nodes: 3")
                .contains("Relationships: 1")
                .contains("Total property count: 6")
                .contains("Total properties size: 50B");
        assertThat(Files.notExists(getLayout().databaseDirectory()))
                .as("a dry run must not create the database directory")
                .isTrue();
    }

    @Test
    void newParserDryRunStress() throws IOException {
        Path nodeFile = directory.file("nodes.csv");
        Path relFile = directory.file("rels.csv");
        long targetSize = mebiBytes(1000);
        generateNodeFile(nodeFile, targetSize);
        generateRelFile(relFile, targetSize);

        String newOutput;
        try (var newInput = newCsvInput(nodeFile, relFile)) {
            try (var importer = new ImporterBuilder().build(HardwareValidation.INFORMATION);
                    var out = new ByteArrayOutputStream();
                    var printer = new PrintStream(out)) {
                importer.doDryRunUsingResumableImportEngine(
                        newInput.headerExtractor(),
                        newInput.schemaCommandSource(),
                        StandardCharsets.UTF_8,
                        Map.of(Set.of(), List.of(new FileGroup(new NumberedFile(0, nodeFile)))),
                        Map.of("KNOWS", List.of(new FileGroup(new NumberedFile(0, relFile)))),
                        printer);
                printer.flush();
                newOutput = out.toString(StandardCharsets.UTF_8);
            }
        }

        String oldOutput;
        try (var oldInput = newCsvInput(nodeFile, relFile);
                var importer = new ImporterBuilder().build(HardwareValidation.INFORMATION);
                var out = new ByteArrayOutputStream();
                var printer = new PrintStream(out)) {
            importer.doDryRun(oldInput, printer);
            printer.flush();
            oldOutput = out.toString(StandardCharsets.UTF_8);
        }

        String actual = serverSizingSection(newOutput);
        String expected = serverSizingSection(oldOutput);
        assertThat(actual)
                .as("server sizing for 1GB inputs must match the old dry run it will replace")
                .isEqualTo(expected);
        assertThat(Files.notExists(getLayout().databaseDirectory()))
                .as("a dry run must not create the database directory")
                .isTrue();
    }

    private static void generateNodeFile(Path file, long targetSize) throws IOException {
        try (var writer = Files.newBufferedWriter(file, StandardCharsets.UTF_8)) {
            long written = writeAndMeasure(writer, ":ID,:LABEL,name\n");
            for (long i = 0; written < targetSize; i++) {
                written += writeAndMeasure(writer, i + ",Person,name" + i + "\n");
            }
        }
    }

    private static void generateRelFile(Path file, long targetSize) throws IOException {
        try (var writer = Files.newBufferedWriter(file, StandardCharsets.UTF_8)) {
            long written = writeAndMeasure(writer, ":START_ID,:END_ID,:TYPE,since:int\n");
            for (long i = 0; written < targetSize; i++) {
                written += writeAndMeasure(writer, i + "," + (i + 1) + ",KNOWS,2020\n");
            }
        }
    }

    private static int writeAndMeasure(java.io.Writer writer, String s) throws IOException {
        writer.write(s);
        return s.length();
    }

    private static CsvInput newCsvInput(Path nodeFile, Path relFile) {
        return new CsvInput(
                datas(data(NO_DECORATOR, StandardCharsets.UTF_8, nodeFile)),
                defaultFormatNodeFileHeader(),
                datas(data(NO_DECORATOR, StandardCharsets.UTF_8, relFile)),
                defaultFormatRelationshipFileHeader(),
                IdType.INTEGER,
                COMMAS,
                false,
                NO_MONITOR,
                INSTANCE);
    }

    private static String serverSizingSection(String output) {
        int i = output.indexOf("Estimated server sizing");
        return i < 0 ? "" : output.substring(i);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldCreateTxLogsAfterSuccessfulImport(boolean forcedMultipleRanges) throws IOException {
        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.inputId("a").expectNativeId(0))
                        .node(n -> n.inputId("b").expectNativeId(1)))
                .build();
        var rels = new Chunks()
                .chunk(c -> c.rel(r -> r.start("a").end("b").type("t"))
                        .rel(r -> r.start("b").end("a").type("t")))
                .build();
        var input = new TestInput(nodes, rels, IdType.STRING);

        var createdTxLog = new MutableBoolean(false);
        var logFilesInitializer = new LogFilesInitializer() {
            @Override
            public void initializeLogFiles(
                    DatabaseLayout databaseLayout,
                    MetadataProvider store,
                    LogMetadataProvider logMetadataProvider,
                    FileSystemAbstraction fileSystem,
                    String checkpointReason,
                    Config config) {
                createdTxLog.setTrue();
            }

            @Override
            public void clearHistoryAndInitializeLogFiles(
                    DatabaseLayout databaseLayout,
                    MetadataProvider store,
                    LogMetadataProvider logMetadataProvider,
                    FileSystemAbstraction fileSystem,
                    String checkpointReason) {
                throw new UnsupportedOperationException("Wasn't expecting a call to this method");
            }
        };
        new ImporterBuilder()
                .with(logFilesInitializer)
                .withForcingMultipleRanges(forcedMultipleRanges)
                .build()
                .doImport(input);
        assertThat(createdTxLog.getValue()).isTrue();
    }

    @Test
    void shouldNotFailIfThereIsEmptyX1() throws IOException {
        var layout = getLayout();
        fs.mkdirs(layout.databaseDirectory());
        var x1Path = layout.databaseDirectory().resolve(SHARED_X1_STORE.getName());
        fs.open(x1Path, Set.of(StandardOpenOption.CREATE, StandardOpenOption.WRITE));

        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.inputId(1L).expectNativeId(0)))
                .build();
        var input = new TestInput(nodes, new Chunks().build(), IdType.INTEGER);

        // Should NOT fail
        try (var importer = new ImporterBuilder().build()) {
            importer.doImport(input);
        }
    }

    @Test
    void shouldFailIfThereIsX1WithData() throws IOException {
        var layout = getLayout();
        fs.mkdirs(layout.databaseDirectory());
        var x1Path = layout.databaseDirectory().resolve(SHARED_X1_STORE.getName());
        FileSystemUtils.writeString(fs, x1Path, "boom", INSTANCE);

        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.inputId(1L).expectNativeId(0)))
                .build();
        var input = new TestInput(nodes, new Chunks().build(), IdType.INTEGER);

        // Should fail
        assertThatThrownBy(() -> getImporter().doImport(input)).isInstanceOf(DirectoryNotEmptyException.class);
    }

    @Test
    void shouldFailIfThereAreTxLogs() throws IOException {
        var layout = getLayout();
        var txPath = layout.getTransactionLogsDirectory();
        fs.mkdirs(txPath);
        var txHelper = TransactionLogFilesHelper.forTransactions(txPath);
        var txFilePath = txHelper.getFileForVersion(1);
        try (var ch = fs.write(txFilePath)) {
            ch.write(BlockByteBuffer.allocate(10).raw());
        }
        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.inputId(1L).expectNativeId(0)))
                .build();
        var input = new TestInput(nodes, new Chunks().build(), IdType.INTEGER);

        // Should fail
        assertThatThrownBy(() -> getImporter().doImport(input)).isInstanceOf(DirectoryNotEmptyException.class);
    }

    @Test
    void nodesWithIntegerMapping() throws IOException {
        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.inputId(1L).expectNativeId(0))
                        .node(n -> n.inputId(2L).expectNativeId(1)))
                .build();
        var input = new TestInput(nodes, new Chunks().build(), IdType.INTEGER);

        getImporter().doImport(input);

        input.verify();
    }

    // TODO: Test duplicate with XD and big property

    @ParameterizedTest
    @MethodSource("dataCounts")
    void nodesWithIntegerMappingDuplicate(int dataCount) throws IOException {
        // Put labels on the duplicate node to ensure that counts are handled properly.
        var nodes = new Chunks()
                .chunk(c -> c.node(n ->
                                n.inputId(1L).expectNativeId(0).label("On all").label("Only on 1"))
                        .node(n ->
                                n.inputId(2L).expectNativeId(1).label("On all").label("Only on 2"))
                        .node(n -> n.inputId(1L)
                                .expectNativeId(2)
                                .labels(labels(dataCount))
                                .label("On all")
                                .properties(mapOfProperties(dataCount))
                                .duplicate()))
                .build();
        var input = new TestInput(nodes, new Chunks().build(), IdType.INTEGER);

        var report = new AtomicReference<DetailedProgressReport>();
        var monitor = new Monitor() {
            @Override
            public void detailedProgressReport(DetailedProgressReport detailedProgressReport) {
                report.set(detailedProgressReport);
            }
        };

        var badCollector = new TestCollector();
        new ImporterBuilder().with(badCollector).with(monitor).build().doImport(input);

        assertThat(badCollector.duplicatedNodes).hasSize(1);
        // Should have kept the first node added
        assertThat(badCollector.duplicatedNodes.getFirst()).isEqualTo(new TestCollector.Duplicate(1L, 2L, GROUP));
        input.verify(false);
        // Report should factor duplicates out of "created" nodes
        assertThat(report.get().nodeStats().processed()).isEqualTo(3);
        assertThat(report.get().nodeStats().created()).isEqualTo(2);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void nodeWithDuplicateHavingHugeData(boolean forcedMultipleRanges) throws IOException {
        // given
        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.properties(mapOfProperties(1_000))
                                .labels(labels(2_000))
                                .inputId(1L)
                                .expectNativeId(0))
                        .node(n -> n.properties(mapOfProperties(1_000))
                                .labels(labels(2_000))
                                .inputId(1L)
                                .expectNativeId(1)
                                .duplicate()))
                .build();
        var input = new TestInput(nodes, new Chunks().build(), IdType.INTEGER);

        // when
        var badCollector = new TestCollector();
        new ImporterBuilder()
                .with(badCollector)
                .withForcingMultipleRanges(forcedMultipleRanges)
                .build()
                .doImport(input);

        // then
        assertThat(badCollector.duplicatedNodes).hasSize(1);
        assertThat(badCollector.duplicatedNodes.getFirst()).isEqualTo(new TestCollector.Duplicate(1L, 1L, GROUP));
        input.verify(false);
    }

    @Test
    void nodesWithActualMapping() throws IOException {
        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.preserveId(1)).node(n -> n.preserveId(2)))
                .build();
        var input = new TestInput(nodes, new Chunks().build(), IdType.ACTUAL);

        getImporter().doImport(input);

        input.verify();
    }

    @Test
    void nodesWithStringMapping() throws IOException {
        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.inputId("zero").expectNativeId(0))
                        .node(n -> n.inputId("one").expectNativeId(1)))
                .build();
        var input = new TestInput(nodes, new Chunks().build(), IdType.STRING);

        getImporter().doImport(input);

        input.verify();
    }

    @Test
    void nodesWithStringMappingAndExplicitIds() throws IOException {
        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.inputId("zero").nativeId(0, true))
                        .node(n -> n.inputId("one").nativeId(5, true)))
                .build();
        var input = new TestInput(nodes, new Chunks().build(), IdType.STRING);

        getImporter().doImport(input);

        input.verify();
    }

    @Test
    void nodesWithLongMappingAndExplicitIds() throws IOException {
        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.inputId(0).nativeId(0, true))
                        .node(n -> n.inputId(1).nativeId(5, true)))
                .build();
        var input = new TestInput(nodes, new Chunks().build(), IdType.INTEGER);

        getImporter().doImport(input);

        input.verify();
    }

    @ParameterizedTest
    @MethodSource("dataCounts")
    void nodesWithStringMappingDuplicate(int dataCount) throws IOException {
        // Put labels on the duplicate node to ensure that counts are handled properly.
        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.inputId("duplicate")
                                .expectNativeId(0)
                                .label("on all")
                                .label("only on keep"))
                        .node(n -> n.inputId("some")
                                .expectNativeId(1)
                                .label("on all")
                                .label("only on some"))
                        .node(n -> n.inputId("duplicate")
                                .expectNativeId(2)
                                .labels(labels(dataCount))
                                .properties(mapOfProperties(dataCount))
                                .duplicate()))
                .build();
        var input = new TestInput(nodes, new Chunks().build(), IdType.STRING);

        var badCollector = new TestCollector();
        new ImporterBuilder().with(badCollector).build().doImport(input);

        assertThat(badCollector.duplicatedNodes).hasSize(1);
        // Should have kept the first node added
        assertThat(badCollector.duplicatedNodes.getFirst())
                .isEqualTo(new TestCollector.Duplicate("duplicate", 2L, GROUP));
        input.verify(false);
    }

    @Test
    void nodesWithLabels() throws IOException {
        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.preserveId(0).label("zero"))
                        .node(n -> n.preserveId(1).label("one").label("two"))
                        .node(n -> n.preserveId(2).label("one").label("zero"))) // Reuse labels
                .build();
        var input = new TestInput(nodes, new Chunks().build(), IdType.ACTUAL);

        getImporter().doImport(input);

        input.verify();
    }

    @Test
    void nodesWithProperties() throws IOException {
        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.preserveId(0).property("key1", "zero"))
                        .node(n -> n.preserveId(1).property("key1", 1).property("key2", 2)))
                .build();
        var input = new TestInput(nodes, new Chunks().build(), IdType.ACTUAL);

        getImporter().doImport(input);

        input.verify();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void importTxLogsHasExpectedTerm(boolean envelopes) throws IOException {
        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.preserveId(0).property("key1", "zero"))
                        .node(n -> n.preserveId(1).property("key1", 1).property("key2", 2)))
                .build();
        var input = new TestInput(nodes, new Chunks().build(), IdType.ACTUAL);

        var dbConfig = Config.defaults(Map.of(
                GraphDatabaseSettings.logical_log_rotation_threshold,
                kibiBytes(256),
                GraphDatabaseInternalSettings.allow_new_log_format_on_upgrade_or_create,
                envelopes));
        try (var importer = new ImporterBuilder().withDbConfig(dbConfig).build()) {
            importer.doImport(input);
            WALService walService = LogFilesBuilder.readableBuilder(
                            getLayout(),
                            fs,
                            KernelVersionProvider.THROWING_PROVIDER,
                            LogFormatVersionProvider.THROWING_PROVIDER)
                    .build();
            LogFile txLogs = walService.getLogFile();
            LogHeader header = txLogs.extractHeader(txLogs.getCurrentLogVersion());
            assertThat(header.getLastTerm()).isEqualTo(BASE_TERM);
            LogTailMetadata tail = walService.getTailMetadata();
            assertThat(tail.getCurrentTerm()).isEqualTo(BASE_TERM);
        }
    }

    @Test
    void nodeWithBigProperty() throws IOException {
        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.preserveId(0).property("key1", bigString())))
                .build();
        var input = new TestInput(nodes, new Chunks().build(), IdType.ACTUAL);

        getImporter().doImport(input);

        input.verify();
    }

    @ParameterizedTest
    @MethodSource("dataCounts")
    void nodeWithManyLabels(int numLabels) throws IOException {
        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.preserveId(0).labels(labels(numLabels))))
                .build();
        var input = new TestInput(nodes, new Chunks().build(), IdType.ACTUAL);

        getImporter().doImport(input);

        input.verify();
    }

    @ParameterizedTest
    @MethodSource("dataCounts")
    void nodeWithManyProperties(int numProperties) throws IOException {
        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.preserveId(0).properties(mapOfProperties(numProperties))))
                .build();
        var input = new TestInput(nodes, new Chunks().build(), IdType.ACTUAL);

        getImporter().doImport(input);

        input.verify();
    }

    @Test
    void nodeBigPropertyIds() throws IOException {
        // Import two nodes with both nodes having a big property that is 3/4 of a page,
        // since big property store requires that each record in a property fits in a
        // page there should be a gap in big property store between the property for node 1
        // and node 2.
        //
        // This verifies that free ids are handled by the importer to some extent.
        //
        // Assume that big property value store uses page size as defined by page cache.
        final int pageSize = PageCache.PAGE_SIZE;
        var big = new byte[(pageSize / 4) * 3];
        var nodes = new Chunks()
                .chunk(c -> {
                    c.node(n -> n.preserveId(0).property("big1", big));
                    c.node(n -> n.preserveId(1).property("big1", big));
                })
                .build();
        var input = new TestInput(nodes, new Chunks().build(), IdType.ACTUAL);
        getImporter().doImport(input);

        try (var pageCache = instantiatePageCache();
                var stores = buildAndStartStores(pageCache)) {
            var bigValueStoreIdGenerator = stores.bigPropertyValueStore.idGenerator();
            var highId = bigValueStoreIdGenerator.getHighId();
            try (var freeIds = bigValueStoreIdGenerator.notUsedIdsIterator()) {
                assertThat(freeIds.hasNext()).isTrue();
                assertThat(freeIds.next()).isLessThan(highId - 1);
            }
        }
    }

    @Test
    void nodeXdIds() throws IOException {
        // Same principle as big property id test but a bit more complex.
        // Try to force holes in the id allocator by importing nodes that
        // start of almost one page in size and then decreasing.
        //
        // This verifies that those holes are reported to the id handler.
        final int pageSize = PageCache.PAGE_SIZE;
        final int sizeOfProperty = 8; // Assumes low property ids and values
        final int stepSize = (pageSize / 4) / sizeOfProperty;
        var nodes = new Chunks()
                .chunk(c -> {
                    c.node(n -> n.preserveId(4).properties(mapOfProperties(4 * stepSize)));
                    c.node(n -> n.preserveId(3).properties(mapOfProperties(3 * stepSize)));
                    c.node(n -> n.preserveId(2).properties(mapOfProperties(2 * stepSize)));
                    c.node(n -> n.preserveId(1).properties(mapOfProperties(1 * stepSize)));
                })
                .build();
        var input = new TestInput(nodes, new Chunks().build(), IdType.ACTUAL);
        getImporter().doImport(input);

        try (var pageCache = instantiatePageCache();
                var stores = buildAndStartStores(pageCache)) {
            var xdStore = stores.dynamicNodeStore;
            // The
            try (var freeIds = xdStore.idGenerator().freeIdsIterator()) {
                assertThat(freeIds.hasNext()).isFalse();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void relationshipsWithActualMapping(boolean forcedMultipleRanges) throws IOException {
        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.preserveId(1)).node(n -> n.preserveId(2)))
                .build();
        var rels = new Chunks()
                .chunk(c -> c.rel(r -> r.start(1L).end(2L).type("t"))
                        .rel(r -> r.start(2L).end(1L).type("t")))
                .build();
        var input = new TestInput(nodes, rels, IdType.ACTUAL);
        new ImporterBuilder()
                .withForcingMultipleRanges(forcedMultipleRanges)
                .build()
                .doImport(input);

        input.verify();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void relationshipsWithIntegerMapping(boolean forcedMultipleRanges) throws IOException {
        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.inputId(4L).expectNativeId(0))
                        .node(n -> n.inputId(5L).expectNativeId(1)))
                .build();
        var rels = new Chunks()
                .chunk(c -> c.rel(r -> r.start(4L).end(5L).type("t"))
                        .rel(r -> r.start(5L).end(4L).type("t")))
                .build();
        var input = new TestInput(nodes, rels, IdType.INTEGER);
        new ImporterBuilder()
                .withForcingMultipleRanges(forcedMultipleRanges)
                .build()
                .doImport(input);

        input.verify();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void relationshipsWithStringMapping(boolean forcedMultipleRanges) throws IOException {
        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.inputId("a").expectNativeId(0))
                        .node(n -> n.inputId("b").expectNativeId(1)))
                .build();
        var rels = new Chunks()
                .chunk(c -> c.rel(r -> r.start("a").end("b").type("t"))
                        .rel(r -> r.start("b").end("a").type("t")))
                .build();
        var input = new TestInput(nodes, rels, IdType.STRING);
        new ImporterBuilder()
                .withForcingMultipleRanges(forcedMultipleRanges)
                .build()
                .doImport(input);

        input.verify();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void relationshipsWithLoops(boolean forcedMultipleRanges) throws IOException {
        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.inputId("a").expectNativeId(0))
                        .node(n -> n.inputId("b").expectNativeId(1)))
                .build();
        var rels = new Chunks()
                .chunk(c -> c.rel(r -> r.start("a").end("b").type("a to b"))
                        .rel(r -> r.start("a").end("a").type("a to a"))
                        .rel(r -> r.start("b").end("a").type("b to a"))
                        .rel(r -> r.start("b").end("b").type("b to b")))
                .build();
        var input = new TestInput(nodes, rels, IdType.STRING);
        new ImporterBuilder()
                .withForcingMultipleRanges(forcedMultipleRanges)
                .build()
                .doImport(input);

        input.verify();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void relationshipsWithProperties(boolean forcedMultipleRanges) throws IOException {
        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.preserveId(1)).node(n -> n.preserveId(2)))
                .build();
        var rels = new Chunks()
                .chunk(c -> c.rel(r -> r.start(1L).end(2L).type("t").property("a", "b")))
                .build();
        var input = new TestInput(nodes, rels, IdType.ACTUAL);
        new ImporterBuilder()
                .withForcingMultipleRanges(forcedMultipleRanges)
                .build()
                .doImport(input);

        input.verify();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void relationshipWithBigProperty(boolean forcedMultipleRanges) throws IOException {
        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.preserveId(1)).node(n -> n.preserveId(2)))
                .build();
        var rels = new Chunks()
                .chunk(c -> c.rel(r -> r.start(1L).end(2L).type("t").property("big", bigString())))
                .build();
        var input = new TestInput(nodes, rels, IdType.ACTUAL);
        new ImporterBuilder()
                .withForcingMultipleRanges(forcedMultipleRanges)
                .build()
                .doImport(input);

        input.verify();
    }

    @ParameterizedTest
    @MethodSource("dataCounts")
    void relationshipWithManyProperties(int numProperties) throws IOException {
        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.preserveId(1)).node(n -> n.preserveId(2)))
                .build();
        var rels = new Chunks()
                .chunk(c -> c.rel(r -> r.start(1L).end(2L).type("t").properties(mapOfProperties(numProperties))))
                .build();
        var input = new TestInput(nodes, rels, IdType.ACTUAL);
        getImporter().doImport(input);

        input.verify();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void denseRelationship(boolean forcedMultipleRanges) throws IOException {
        final int numNodes = 500;
        var nodes = new Chunks()
                .chunk(c -> {
                    var mi = new MutableLong();
                    for (var i = 0; i < numNodes; i++) {
                        mi.setValue(i);
                        c.node(n -> n.preserveId(mi.longValue()));
                    }
                })
                .build();
        var rels = new Chunks()
                .chunk(c -> {
                    var mi = new MutableLong();
                    for (var i = 0; i < numNodes; i++) {
                        mi.setValue(i);
                        // Connect in both directions to detect errors
                        c.rel(r -> r.start(mi.longValue()).end(0L).type("x"));
                        c.rel(r -> r.start(0L).end(mi.longValue()).type("y"));
                    }
                })
                .build();
        var input = new TestInput(nodes, rels, IdType.ACTUAL);
        new ImporterBuilder()
                .withForcingMultipleRanges(forcedMultipleRanges)
                .build()
                .doImport(input);

        input.verify();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void denseRelationshipManyThreads(boolean forcedMultipleRanges) throws IOException {
        final int chunkSize = 100;
        final int numberOfChunks = 10;
        final int numNodes = numberOfChunks * chunkSize;
        var nodes = new Chunks()
                .chunk(c -> {
                    var mi = new MutableLong();
                    for (var i = 0; i < numNodes; i++) {
                        mi.setValue(i);
                        c.node(n -> n.preserveId(mi.longValue()));
                    }
                })
                .build();
        // Need to split into chunks to make it available to multiple threads
        var rels = new Chunks();
        for (var c = 0; c < numberOfChunks; c++) {
            var ci = new MutableInt(c);
            rels.chunk(chunk -> {
                var mi = new MutableLong();
                for (var i = 0; i < chunkSize; i++) {
                    mi.setValue(i + (ci.getValue() * chunkSize));
                    // Connect in both directions to detect errors
                    chunk.rel(r -> r.start(mi.longValue()).end(0L).type("x"));
                    chunk.rel(r -> r.start(0L).end(mi.longValue()).type("y"));
                }
            });
        }
        var input = new TestInput(nodes, rels.build(), IdType.ACTUAL);
        new ImporterBuilder()
                .withNumberOfWorkers(numberOfChunks)
                .withForcingMultipleRanges(forcedMultipleRanges)
                .build()
                .doImport(input);

        input.verify();
    }

    @ParameterizedTest
    @MethodSource("dataCounts")
    void relationshipsWithNodesWithManyLabels(int numLabels) throws IOException {
        var nodes = new Chunks()
                .chunk(c -> c.node(n -> n.inputId(4L).expectNativeId(0).labels(labels(numLabels)))
                        .node(n -> n.inputId(5L)
                                .expectNativeId(1)
                                .label("b")
                                .label("c")
                                .label("d")))
                .build();
        var rels = new Chunks()
                .chunk(c -> c.rel(r -> r.start(4L).end(5L).type("t"))
                        .rel(r -> r.start(5L).end(4L).type("t")))
                .build();
        var input = new TestInput(nodes, rels, IdType.INTEGER);
        getImporter().doImport(input);

        input.verify();
    }

    @Test
    void shouldUseProvidedPageCache() throws IOException {
        // given
        BatchImporter importer;
        CsvInput input;
        try (var providedPageCache = instantiatePageCache()) {
            var config = new Configuration.Overridden(Configuration.DEFAULT) {
                @Override
                public ExternallyManagedPageCache providedPageCache() {
                    return new ExternallyManagedPageCache(providedPageCache);
                }
            };

            // when
            importer = new ImporterBuilder().with(config).build();
            Path nodeFile = directory.file("nodes.csv");
            Files.writeString(nodeFile, format(":ID%n1"), StandardCharsets.UTF_8);
            input =
                    new CsvInput(
                            datas(data(NO_DECORATOR, StandardCharsets.UTF_8, nodeFile)),
                            defaultFormatNodeFileHeader(),
                            datas(),
                            defaultFormatRelationshipFileHeader(),
                            IdType.INTEGER,
                            COMMAS,
                            false,
                            NO_MONITOR,
                            INSTANCE) {
                        @Override
                        public InputIterable nodes(Collector badCollector) {
                            // Then check that the store is allocated in the provided page cache
                            try {
                                assertThat(providedPageCache
                                                .listExistingMappings()
                                                .size())
                                        .isGreaterThan(0);
                            } catch (IOException e) {
                                throw new UncheckedIOException(e);
                            }
                            return super.nodes(badCollector);
                        }
                    };
            importer.doImport(input);
        }
    }

    @Test
    void shouldCollectRelationshipWithIdViolatingItsDeclaredIdTypeWhenSkippingBadRelationships() throws IOException {
        // given a node group declared with id-type:long and a relationship file whose START_ID on one row
        // is a non-numeric token that violates that id-type
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
                :ID(Person){id-type:long},name
                1,Alice
                2,Bob""", StandardCharsets.UTF_8);
        Path relFile = directory.file("rels.csv");
        Files.writeString(relFile, """
                :START_ID(Person),:END_ID(Person),:TYPE
                1,2,KNOWS
                notALong,2,KNOWS
                2,1,KNOWS""", StandardCharsets.UTF_8);
        var input = new CsvInput(
                datas(data(NO_DECORATOR, StandardCharsets.UTF_8, nodeFile)),
                defaultFormatNodeFileHeader(),
                datas(data(NO_DECORATOR, StandardCharsets.UTF_8, relFile)),
                defaultFormatRelationshipFileHeader(),
                IdType.STRING,
                COMMAS,
                false,
                NO_MONITOR,
                INSTANCE);

        // when importing with --skip-bad-relationships (BAD_RELATIONSHIPS collect flag)
        Collector collector = BadCollector.create(
                new ByteArrayOutputStream(),
                BadCollector.UNLIMITED_TOLERANCE,
                BadCollector.collectFlag(true, false, false, false));
        // then the import completes (does NOT throw NumberFormatException/InputException) and the bad row is collected
        new ImporterBuilder().with(collector).build().doImport(input);
        assertThat(collector.badEntries()).isEqualTo(1);
    }

    @Test
    void shouldFailImportingRelationshipWithIdViolatingItsDeclaredIdTypeWhenNotSkippingBadRelationships()
            throws IOException {
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
                :ID(Person){id-type:long},name
                1,Alice
                2,Bob""", StandardCharsets.UTF_8);
        Path relFile = directory.file("rels.csv");
        Files.writeString(relFile, """
                :START_ID(Person),:END_ID(Person),:TYPE
                1,2,KNOWS
                notALong,2,KNOWS
                2,1,KNOWS""", StandardCharsets.UTF_8);
        var input = new CsvInput(
                datas(data(NO_DECORATOR, StandardCharsets.UTF_8, nodeFile)),
                defaultFormatNodeFileHeader(),
                datas(data(NO_DECORATOR, StandardCharsets.UTF_8, relFile)),
                defaultFormatRelationshipFileHeader(),
                IdType.STRING,
                COMMAS,
                false,
                NO_MONITOR,
                INSTANCE);

        // without the BAD_RELATIONSHIPS collect flag the invalid id is not tolerated and aborts the import
        Collector collector = BadCollector.create(
                new ByteArrayOutputStream(),
                BadCollector.UNLIMITED_TOLERANCE,
                BadCollector.collectFlag(false, true, false, false));
        // the blockformat importer runs relationship import on worker threads, so the failure surfaces wrapped;
        // assert on the root cause and message
        assertThatThrownBy(() -> new ImporterBuilder().with(collector).build().doImport(input))
                .hasRootCauseInstanceOf(InputException.class)
                .hasMessageContaining("notALong")
                .hasMessageContaining("ID value is invalid");
    }

    @Test
    void shouldCollectNodeWithIdViolatingItsDeclaredIdTypeWhenSkippingDuplicateNodes() throws IOException {
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
                :ID(Person){id-type:long},name
                1,Alice
                notALong,Bob
                2,Carol""", StandardCharsets.UTF_8);
        var input =
                new CsvInput(
                        datas(data(NO_DECORATOR, StandardCharsets.UTF_8, nodeFile)),
                        defaultFormatNodeFileHeader(),
                        datas(),
                        defaultFormatRelationshipFileHeader(),
                        IdType.STRING,
                        COMMAS,
                        false,
                        NO_MONITOR,
                        INSTANCE) {
                    @Override
                    protected boolean shouldSampleData() {
                        return false;
                    }
                };

        // when importing with --skip-duplicate-nodes (BAD_NODES collect flag)
        Collector collector = BadCollector.create(
                new ByteArrayOutputStream(),
                BadCollector.UNLIMITED_TOLERANCE,
                BadCollector.collectFlag(false, true, false, false));
        // then the import completes (does NOT throw NumberFormatException/InputException) and the bad row is collected
        new ImporterBuilder().with(collector).build().doImport(input);
        assertThat(collector.badEntries()).isEqualTo(1);
    }

    @Test
    void shouldFailImportingNodeWithIdViolatingItsDeclaredIdTypeWhenNotSkippingDuplicateNodes() throws IOException {
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
                :ID(Person){id-type:long},name
                1,Alice
                notALong,Bob
                2,Carol""", StandardCharsets.UTF_8);
        var input =
                new CsvInput(
                        datas(data(NO_DECORATOR, StandardCharsets.UTF_8, nodeFile)),
                        defaultFormatNodeFileHeader(),
                        datas(),
                        defaultFormatRelationshipFileHeader(),
                        IdType.STRING,
                        COMMAS,
                        false,
                        NO_MONITOR,
                        INSTANCE) {
                    @Override
                    protected boolean shouldSampleData() {
                        return false;
                    }
                };

        // without the BAD_NODES collect flag the invalid id is not tolerated and aborts the import
        Collector collector = BadCollector.create(
                new ByteArrayOutputStream(),
                BadCollector.UNLIMITED_TOLERANCE,
                BadCollector.collectFlag(true, false, false, false));
        // assert on the root cause: the clean invalid-id error
        assertThatThrownBy(() -> new ImporterBuilder().with(collector).build().doImport(input))
                .rootCause()
                .isInstanceOf(InputException.class)
                .hasMessageContaining("notALong")
                .hasMessageContaining("ID value is invalid");
    }

    @Test
    void shouldFailImportingNodeWithNegativeIdWithClearMessage() throws IOException {
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
                :ID(Person){id-type:long},name
                -1014,Alice
                1,Bob""", StandardCharsets.UTF_8);
        var input =
                new CsvInput(
                        datas(data(NO_DECORATOR, StandardCharsets.UTF_8, nodeFile)),
                        defaultFormatNodeFileHeader(),
                        datas(),
                        defaultFormatRelationshipFileHeader(),
                        IdType.STRING,
                        COMMAS,
                        false,
                        NO_MONITOR,
                        INSTANCE) {
                    @Override
                    protected boolean shouldSampleData() {
                        return false;
                    }
                };

        assertThatThrownBy(() -> new ImporterBuilder().build().doImport(input))
                .rootCause()
                .isInstanceOf(InputException.class)
                .hasMessage("Invalid input id: -1014. Input ids must be 0 <= id <= 9223372036854775807");
    }

    @Test
    void shouldInitializeCountsStoresWithProvidedInitialTxId() throws IOException {
        // given
        long txId = 10_000_000_000L;
        var additionalInitialIds = mock(AdditionalInitialIds.class);
        when(additionalInitialIds.lastCommittedTransactionId()).thenReturn(txId);
        var importer = new ImporterBuilder().with(additionalInitialIds).build();

        // when
        importer.doImport(new TestInput(new Chunks().build(), new Chunks().build(), IdType.STRING));

        // then
        try (var pageCache = instantiatePageCache();
                var stores = buildAndStartStores(pageCache)) {
            assertThat(stores.countsStore.updater(txId, true, NULL_CONTEXT)).isSameAs(CountsUpdater.NO_OP_UPDATER);
            assertThat(stores.relationshipDegreesStore.updater(txId, true, NULL_CONTEXT))
                    .isSameAs(BlockDegreeUpdater.NO_OP_UPDATER);
            try (var countsUpdater = stores.countsStore.updater(txId + 10, true, NULL_CONTEXT)) {
                assertThat(countsUpdater).isNotSameAs(CountsUpdater.NO_OP_UPDATER);
            }
            try (var countsUpdater = stores.relationshipDegreesStore.updater(txId + 10, true, NULL_CONTEXT)) {
                assertThat(countsUpdater).isNotSameAs(BlockDegreeUpdater.NO_OP_UPDATER);
            }
        }
    }

    private BlockDatabaseLayout getLayout() {
        return BlockDatabaseLayout.of(Neo4jLayout.of(directory.homePath()), "db");
    }

    private class ImporterBuilder {
        private final Dependencies overrides = new Dependencies();
        private int numberOfWorkers;
        private boolean forcedMultipleRanges;
        private Config dbConfig;

        ImporterBuilder with(Object override) {
            overrides.satisfyDependency(override);
            return this;
        }

        ImporterBuilder withDbConfig(Config nonDefaultDbConfig) {
            dbConfig = nonDefaultDbConfig;
            return this;
        }

        ImporterBuilder withNumberOfWorkers(int numberOfWorkers) {
            this.numberOfWorkers = numberOfWorkers;
            return this;
        }

        ImporterBuilder withForcingMultipleRanges(boolean forcedMultipleRanges) {
            this.forcedMultipleRanges = forcedMultipleRanges;
            return this;
        }

        private <T> T getOrDefault(Class<T> cls, Supplier<T> defaultValue) {
            return overrides.containsDependency(cls) ? overrides.resolveDependency(cls) : defaultValue.get();
        }

        BlockBatchImporter build() {
            return build(HardwareValidation.NONE);
        }

        BlockBatchImporter build(HardwareValidation hardwareValidation) {
            var config = getOrDefault(Configuration.class, () -> Configuration.DEFAULT);
            config = new Configuration.Overridden(config) {
                @Override
                public int maxNumberOfWorkerThreads() {
                    return numberOfWorkers + 1;
                }

                @Override
                public int forcedNumberOfNodeIdRanges() {
                    return forcedMultipleRanges ? 3 : super.forcedNumberOfNodeIdRanges();
                }

                @Override
                public int intermediaryBufferSize() {
                    return (int) kibiBytes(100);
                }
            };

            Config dbConf = (dbConfig == null)
                    ? Config.defaults(GraphDatabaseSettings.logical_log_rotation_threshold, kibiBytes(256))
                    : dbConfig;

            return new BlockBatchImporter(
                    getLayout(),
                    fs,
                    jobScheduler,
                    dbConf,
                    PageCacheTracer.NULL,
                    NULL_CONTEXT_FACTORY,
                    config,
                    NullLogService.getInstance(),
                    getOrDefault(LogFilesInitializer.class, TransactionLogInitializer::getLogFilesInitializer),
                    IndexImporterFactory.EMPTY,
                    new PrintStream(OutputStream.nullOutputStream()),
                    false,
                    getOrDefault(Collector.class, () -> Collector.STRICT),
                    INSTANCE,
                    getOrDefault(AdditionalInitialIds.class, () -> DefaultAdditionalIds.EMPTY),
                    BlockStoreVersions.INSTANCE,
                    getOrDefault(Monitor.class, () -> Monitor.NO_MONITOR),
                    () -> null,
                    DatabaseCreationOptions.EMPTY_CREATION_OPTIONS,
                    hardwareValidation);
        }
    }

    private BatchImporter getImporter() {
        return new ImporterBuilder().build(HardwareValidation.NONE);
    }

    private Stores buildAndStartStores(PageCache pageCache) throws IOException {
        var layout = getLayout();
        var stores = blockStores(
                        fs,
                        layout,
                        pageCache,
                        BlockStoreVersions.INSTANCE,
                        new LogMetadataProviderImpl(readLogTail(layout)))
                .readOnly()
                .build();
        stores.start();
        return stores;
    }

    private LogTailMetadata readLogTail(BlockDatabaseLayout layout) throws IOException {
        return LogFilesBuilder.readableBuilder(
                        layout, fs, KernelVersionProvider.THROWING_PROVIDER, LogFormatVersionProvider.THROWING_PROVIDER)
                .build()
                .getTailMetadata();
    }

    private PageCache instantiatePageCache() {
        return new MuninnPageCache(fs, jobScheduler, MuninnPageCache.forPages(1_000));
    }

    class TestInput implements Input {
        private final TestIterator nodes;
        private final TestIterator rels;
        private final IdType idType;
        private final Groups groups;

        TestInput(TestIterator nodes, TestIterator rels, IdType idType) {
            this.nodes = nodes;
            this.rels = rels;
            this.idType = idType;
            this.groups = new Groups();
            groups.getOrCreate(null);
        }

        @Override
        public InputIterable nodes(Collector badCollector) {
            return () -> nodes;
        }

        @Override
        public InputIterable relationships(Collector badCollector) {
            return () -> rels;
        }

        @Override
        public IdType idType() {
            return idType;
        }

        @Override
        public ReadableGroups groups() {
            return groups;
        }

        @Override
        public Estimates validateAndEstimate(PropertySizeCalculator valueSizeCalculator, int numberOfThreads) {
            return Estimates.knownEstimates(1, 1, 1, 1, 1, 1, 1);
        }

        @Override
        public boolean containsVectorData() {
            return false; // test input does not use vectors
        }

        private static void increaseCount(Map<CountsKey, Long> counts, CountsKey key) {
            counts.merge(key, 1L, Long::sum);
        }

        void verify() throws IOException {
            verify(true);
        }

        void verify(boolean assertNodeHighId) throws IOException {
            // Verify by using Block batch input to read all nodes and relationships
            // in a similar fashion to what we fed the importer with.

            try (var pageCache = instantiatePageCache();
                    var stores = buildAndStartStores(pageCache);
                    var actualOutput = new BlockBatchInput(
                            stores,
                            ReadBehaviour.INCLUSIVE_STRICT,
                            false,
                            INSTANCE,
                            NULL_CONTEXT_FACTORY,
                            0,
                            false,
                            false)) {
                var labels = new CreatingTokenHolder(ReadOnlyTokenCreator.READ_ONLY, TokenHolder.TYPE_LABEL);
                labels.setInitialTokens(stores.labelTokenStore.loadTokens(CursorContext.NULL_CONTEXT));
                var types = new CreatingTokenHolder(ReadOnlyTokenCreator.READ_ONLY, TokenHolder.TYPE_RELATIONSHIP_TYPE);
                types.setInitialTokens(stores.relationshipTypeTokenStore.loadTokens(CursorContext.NULL_CONTEXT));
                var expectedCounts = new HashMap<CountsKey, Long>();

                // Build map of expected nodes and counts per label
                Map<Long, Node> expectedNodes = new HashMap<>();
                Map<Object, Long> nodeMapping = new HashMap<>();
                for (var chunk : nodes.chunks) {
                    for (var entity : chunk.ents) {
                        var node = (Node) entity;
                        // Nodes marked as duplicate should not exist
                        if (node.duplicate) {
                            continue;
                        }
                        expectedNodes.put(node.nativeId, node);
                        // Update expected label counts
                        increaseCount(expectedCounts, GBPTreeCountsStore.nodeKey(ANY_LABEL));
                        for (var label : node.labels) {
                            var labelId = labels.getIdByName(label);
                            assertThat(labelId).isNotEqualTo(TokenConstants.NO_TOKEN);
                            var countKey = GBPTreeCountsStore.nodeKey(labelId);
                            increaseCount(expectedCounts, countKey);
                        }
                    }
                }
                // Verify nodes
                long highestNodeId = -1;
                var nodeIdsInUse = new BitSet();
                try (var actualNodes = actualOutput.nodes(Collector.STRICT).iterator();
                        var actualChunk = actualNodes.newChunk()) {
                    while (actualNodes.next(actualChunk)) {
                        var actualNode = new InputEntity();
                        while (actualChunk.next(actualNode)) {
                            var id = (long) actualNode.id();
                            nodeIdsInUse.set(toIntExact(id));
                            highestNodeId = id;
                            // If this fails it means that a node existed in the database that wasn't
                            // expected to be there.
                            assertThat(expectedNodes).containsKey(id);
                            var expectedNode = expectedNodes.get(id);
                            expectedNode.verify(actualNode);
                            nodeMapping.put(expectedNode.inputId, expectedNode.nativeId);
                            actualNode = new InputEntity();
                        }
                    }
                }
                if (assertNodeHighId) {
                    // Since importer grabs batches (num records per page) of node IDs (for performance)
                    // we have to look at highest node ID in use
                    var unusedIds = LongSets.mutable.empty();
                    try (var unusedIdsInIdGenerator =
                            stores.x1Store.idGenerator().notUsedIdsIterator()) {
                        while (unusedIdsInIdGenerator.hasNext()) {
                            unusedIds.add(unusedIdsInIdGenerator.next());
                        }
                    }
                    long effectiveHighId = stores.x1Store.getHighId();
                    while (unusedIds.contains(effectiveHighId - 1)) {
                        effectiveHighId--;
                    }

                    assertThat(effectiveHighId).isEqualTo(highestNodeId + 1);
                }
                for (var node : expectedNodes.values()) {
                    assertThat(node.verified).isTrue();
                }

                verifyFreeNodeIds(nodeIdsInUse, highestNodeId, stores);

                // Build map of expected relationships and counts for combinations of start/end labels and type
                Map<Integer, Rel> expectedRels = new HashMap<>();
                for (var chunk : rels.chunks) {
                    for (var r : chunk.ents) {
                        var rel = (Rel) r;
                        var key = rel.map(nodeMapping);
                        var startNodeId = nodeMapping.get(rel.startId);
                        var endNodeId = nodeMapping.get(rel.endId);
                        // var key = Rel.key( startNodeId, endNodeId, rel.type );
                        assert expectedRels.getOrDefault(key, null) == null;
                        expectedRels.put(key, rel);
                        // Update expected counts
                        var startNode = expectedNodes.get(startNodeId);
                        var endNode = expectedNodes.get(endNodeId);
                        var typeId = types.getIdByName(rel.type);
                        // ANY, ANY, ANY
                        increaseCount(expectedCounts, relationshipKey(ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL));
                        // ANY, type, ANY
                        increaseCount(expectedCounts, relationshipKey(ANY_LABEL, typeId, ANY_LABEL));
                        for (var startLabel : startNode.labels) {
                            var startLabelId = labels.getIdByName(startLabel);
                            // N, ANY, ANY
                            increaseCount(
                                    expectedCounts, relationshipKey(startLabelId, ANY_RELATIONSHIP_TYPE, ANY_LABEL));
                            // N, type, ANY
                            increaseCount(expectedCounts, relationshipKey(startLabelId, typeId, ANY_LABEL));
                        }
                        for (var endLabel : endNode.labels) {
                            var endLabelId = labels.getIdByName(endLabel);
                            // N, type, O
                            // var countKey = relationshipKey( startLabelId, endLabelId, typeId );
                            // increaseCount( expectedCounts, countKey );
                            // ANY, ANY, O
                            increaseCount(
                                    expectedCounts, relationshipKey(ANY_LABEL, ANY_RELATIONSHIP_TYPE, endLabelId));
                            // ANY, type, O
                            increaseCount(expectedCounts, relationshipKey(ANY_LABEL, typeId, endLabelId));
                        }
                    }
                }
                // Verify relationships
                try (var actualRels =
                                actualOutput.relationships(Collector.STRICT).iterator();
                        var actualChunk = actualRels.newChunk()) {
                    while (actualRels.next(actualChunk)) {
                        var actualRel = new InputEntity();
                        while (actualChunk.next(actualRel)) {
                            var key =
                                    Rel.key((long) actualRel.startId(), (long) actualRel.endId(), actualRel.stringType);
                            var expectedRel = expectedRels.get(key);
                            assertThat(expectedRel).isNotNull();
                            expectedRel.verify(actualRel);
                            expectedRels.remove(key);
                            actualRel = new InputEntity();
                        }
                    }
                }
                assertThat(expectedRels).isEmpty();

                // Verify counts
                var countsStore = (GBPTreeCountsStore) stores.countsStore;
                countsStore.visitAllCounts(
                        (key, count) -> {
                            var expectedCount = expectedCounts.getOrDefault(key, 0L);
                            assertThat(count).as(key.toString()).isEqualTo(expectedCount);
                            // Remove from expectations
                            expectedCounts.remove(key);
                        },
                        CursorContext.NULL_CONTEXT);
                assertThat(expectedCounts).isEmpty();
            }

            try (var pageCache = instantiatePageCache()) {
                var summary = new ConsistencySummaryStatistics();
                var log = new AssertableLogProvider();
                var layout = getLayout();
                new BlockStorageEngineFactory()
                        .consistencyCheck(
                                fs,
                                layout,
                                Config.defaults(),
                                pageCache,
                                IndexProviderMap.EMPTY,
                                log.getLog("checker"),
                                NullLog.getInstance(),
                                summary,
                                1,
                                mebiBytes(100),
                                OutputStream.nullOutputStream(),
                                false,
                                ConsistencyFlags.ALL,
                                NULL_CONTEXT_FACTORY,
                                PageCacheTracer.NULL,
                                readLogTail(layout),
                                INSTANCE,
                                ConsistencyCheckMonitor.NO_MONITOR);
                assertThat(summary.getTotalInconsistencyCount())
                        .as("Inconsistencies:%s", inconsistencies(log))
                        .isEqualTo(0);
            } catch (ConsistencyCheckIncompleteException e) {
                throw new IOException(e);
            }
        }

        private String inconsistencies(AssertableLogProvider log) {
            var out = new ByteArrayOutputStream();
            try (var output = new PrintStream(out)) {
                log.print(output);
            }
            return out.toString();
        }

        private void verifyFreeNodeIds(BitSet nodeIdsInUse, long highestNodeId, Stores stores) throws IOException {
            try (var idGeneratorFreeIds = stores.x1Store.idGenerator().notUsedIdsIterator()) {
                int expectedFreeId = -1;
                do {
                    expectedFreeId = nodeIdsInUse.nextClearBit(expectedFreeId + 1);
                    if (expectedFreeId <= highestNodeId) {
                        assertThat(idGeneratorFreeIds.hasNext()).isTrue();
                        assertThat(idGeneratorFreeIds.next()).isEqualTo(expectedFreeId);
                    }
                } while (expectedFreeId <= highestNodeId);
            }
        }
    }

    abstract static class TestEntity {
        Map<String, Object> properties = new HashMap<>();

        abstract void toInputEntity(InputEntityVisitor inputEntity);

        void addProperty(String key, Object value) {
            assert !properties.containsKey(key);
            properties.put(key, value);
        }

        void addProperties(Map<String, Object> properties) {
            for (var key : properties.keySet()) {
                this.properties.put(key, properties.get(key));
            }
        }

        static Map<String, Object> actualProperties(InputEntity actual) {
            Map<String, Object> result = new HashMap<>();
            actual.propertiesAsMap().forEach((key, value) -> result.put(key, ((Value) value).asObject()));
            return result;
        }
    }

    static class Node extends TestEntity {
        Object inputId;
        long nativeId = NULL;
        private boolean useAsExplicitId;
        ArrayList<String> labels = new ArrayList<>();
        boolean duplicate;
        boolean verified;

        @Override
        void toInputEntity(InputEntityVisitor inputEntity) {
            if (useAsExplicitId) {
                inputEntity.id(inputId, GROUP, ctx -> nativeId);
            } else {
                inputEntity.id(inputId, GROUP);
            }
            if (!labels.isEmpty()) {
                inputEntity.labels(labels.toArray(new String[0]));
            }
            for (var key : properties.keySet()) {
                inputEntity.property(key, properties.get(key), false);
            }
        }

        public void verify(InputEntity actualNode) {
            // Assert id
            assertThat(nativeId).isEqualTo(actualNode.id());
            // Assert labels
            var expectedLabels = labels.toArray(new String[0]);
            Arrays.sort(expectedLabels);
            var actualLabels = actualNode.labels();
            Arrays.sort(actualLabels);
            assertThat(expectedLabels).isEqualTo(actualLabels);
            // Assert properties
            assertThat(properties).isEqualTo(actualProperties(actualNode));
            verified = true;
        }

        Node inputId(Object id) {
            inputId = id;
            return this;
        }

        Node expectNativeId(long id) {
            return nativeId(id, false);
        }

        Node nativeId(long id, boolean useAsExplicitId) {
            nativeId = id;
            this.useAsExplicitId = useAsExplicitId;
            return this;
        }

        Node duplicate() {
            duplicate = true;
            return this;
        }

        Node preserveId(long id) {
            return inputId(id).nativeId(id, true);
        }

        Node label(String l) {
            labels.add(l);
            return this;
        }

        Node labels(List<String> labels) {
            this.labels.addAll(labels);
            return this;
        }

        Node property(String key, Object value) {
            addProperty(key, value);
            return this;
        }

        Node properties(Map<String, Object> properties) {
            addProperties(properties);
            return this;
        }

        @Override
        public String toString() {
            return format("Node(Id %s->%d Labels %s)", inputId, nativeId, labels);
        }
    }

    static class Rel extends TestEntity {
        Object startId;
        long nativeStartId;
        Object endId;
        long nativeEndId;
        String type;

        @Override
        void toInputEntity(InputEntityVisitor inputEntity) {
            inputEntity.startId(startId, GROUP);
            inputEntity.endId(endId, GROUP);
            inputEntity.type(type);
            for (var key : properties.keySet()) {
                inputEntity.property(key, properties.get(key), false);
            }
        }

        Rel start(Object id) {
            startId = id;
            return this;
        }

        Rel end(Object id) {
            endId = id;
            return this;
        }

        Rel type(String type) {
            this.type = type;
            return this;
        }

        Rel property(String key, Object value) {
            addProperty(key, value);
            return this;
        }

        Rel properties(Map<String, Object> properties) {
            addProperties(properties);
            return this;
        }

        public void verify(InputEntity actualRel) {
            assertThat(actualRel.startId()).isEqualTo(nativeStartId);
            assertThat(actualRel.endId()).isEqualTo(nativeEndId);
            assertThat(actualRel.stringType).isEqualTo(type);
            assertThat(properties).isEqualTo(actualProperties(actualRel));
        }

        int map(Map<Object, Long> nodeMapping) {
            nativeStartId = nodeMapping.get(startId);
            nativeEndId = nodeMapping.get(endId);
            return key(nativeStartId, nativeEndId, type);
        }

        static int key(Long startId, Long endId, String type) {
            return (startId.hashCode() << 16) + endId.hashCode() + type.hashCode();
        }

        @Override
        public String toString() {
            return format("Rel(%s->%d to %s->%d type %s)", startId, nativeStartId, endId, nativeEndId, type);
        }
    }

    static class DataChunk {
        ArrayList<TestEntity> ents = new ArrayList<>();
        int next;

        boolean next(InputEntityVisitor entity) throws IOException {
            if (next >= ents.size()) {
                return false;
            }
            ents.get(next).toInputEntity(entity);
            entity.endOfEntity();
            next++;
            return true;
        }

        DataChunk node(Consumer<Node> c) {
            var node = new Node();
            c.accept(node);
            ents.add(node);
            return this;
        }

        DataChunk rel(Consumer<Rel> r) {
            var rel = new Rel();
            r.accept(rel);
            ents.add(rel);
            return this;
        }
    }

    static class TestIterator implements InputIterator {
        final ArrayList<DataChunk> chunks;
        int next;

        TestIterator(ArrayList<DataChunk> chunks) {
            this.chunks = chunks;
        }

        @Override
        public InputChunk newChunk() {
            return new TestChunk();
        }

        @Override
        public synchronized boolean next(InputChunk chunk) throws IOException {
            if (next >= chunks.size()) {
                return false;
            }
            ((TestChunk) chunk).set(chunks.get(next));
            next++;
            return true;
        }

        @Override
        public void close() throws IOException {}
    }

    static class Chunks {
        ArrayList<DataChunk> chunks = new ArrayList<>();

        Chunks chunk(Consumer<DataChunk> c) {
            var chunk = new DataChunk();
            c.accept(chunk);
            chunks.add(chunk);
            return this;
        }

        TestIterator build() {
            return new TestIterator(chunks);
        }
    }

    static class TestChunk implements InputChunk {
        DataChunk chunk;

        void set(DataChunk data) {
            chunk = data;
        }

        @Override
        public boolean next(InputEntityVisitor entity) throws IOException {
            return chunk.next(entity);
        }

        @Override
        public void close() throws IOException {}
    }

    private String bigString() {
        var n = 1024;
        var sb = new StringBuilder(4 * 2 * n);
        while (n-- > 0) {
            sb.append("abcd");
        }
        return sb.toString();
    }

    private List<String> labels(int num) {
        var labels = new ArrayList<String>(num);
        while (num-- > 0) {
            labels.add(format("%d", num));
        }
        return labels;
    }

    private Map<String, Object> mapOfProperties(int num) {
        var map = HashMap.<String, Object>newHashMap(num);
        while (num-- > 0) {
            map.put(format("%d", num), num);
        }
        return map;
    }

    private static Stream<Arguments> dataCounts() {
        return IntStream.of(0, 2, 5, 100, 1_000, 10_000).mapToObj(Arguments::arguments);
    }

    private static class TestCollector implements Collector {
        private record Duplicate(Object id, long actualId, Group group) {}

        private final List<Duplicate> duplicatedNodes = new ArrayList<>();

        @Override
        public void collectBadRelationship(
                Object startId,
                Group startIdGroup,
                Object type,
                Object endId,
                Group endIdGroup,
                Object specificValue,
                String source,
                long lineNumber) {
            throw new UnsupportedOperationException();
        }

        @Override
        public synchronized void collectDuplicateNode(
                Object id, long actualId, Group group, String source, long lineNumber) {
            duplicatedNodes.add(new Duplicate(id, actualId, group));
        }

        @Override
        public boolean isCollectingBadRelationships() {
            return false;
        }

        @Override
        public void collectExtraColumns(String source, long row, String value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void collectEntityViolatingConstraint(
                Object id,
                long actualId,
                Map<String, Object> properties,
                String constraintDescription,
                EntityType entityType,
                String sourceDescription,
                long lineNumber) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void collectRelationshipViolatingConstraint(
                Map<String, Object> properties,
                String constraintDescription,
                Object startId,
                Group startIdGroup,
                String type,
                Object endId,
                Group endIdGroup,
                String sourceDescription,
                long lineNumber) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void collectDataAfterQuote(String source, long row, String value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void collectIllegalQuote(String source, long row, String value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void collectInvalidID(String source, long row, String value, EntityType entityType) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void collectBadProperty(String source, long row, String column, String value, String additionalInfo) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void collectSchemaCommandFailure(EntityType entityType, String failureMessage) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void collectOtherNodeViolation(String problem) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void collectOtherRelationshipViolation(String problem) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void collectMissingRelationshipType(String source, long lineNumber) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long badEntries() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() { // Nothing to close
        }

        @Override
        public void checkpoint(ResumableStateDataBuilder resumableStateDataBuilder) {}

        @Override
        public void resumeFromCheckpoint(ResumableStateData resumableStateData) {}

        @Override
        public void resumeFromStart() {}
    }
}
