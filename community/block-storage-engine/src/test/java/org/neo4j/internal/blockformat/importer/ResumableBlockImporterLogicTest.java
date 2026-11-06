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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.neo4j.batchimport.api.Configuration.DEFAULT;
import static org.neo4j.batchimport.api.Monitor.NO_MONITOR;
import static org.neo4j.batchimport.api.input.Collector.EMPTY;
import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.csv.reader.Configuration.Builder.DEFAULT_BUFFER_SIZE_IF_RESUMABLE;
import static org.neo4j.internal.batchimport.input.csv.DataFactories.defaultFormatNodeFileHeader;
import static org.neo4j.internal.batchimport.input.csv.DataFactories.defaultFormatRelationshipFileHeader;
import static org.neo4j.internal.blockformat.CursorAccessPatternTracer.NO_TRACING;
import static org.neo4j.internal.blockformat.InternalErrorTracer.NO_TRACER;
import static org.neo4j.internal.blockformat.importer.CsvInputTestDataSupplier.data;
import static org.neo4j.internal.blockformat.importer.CsvInputTestDataSupplier.nodeInput;
import static org.neo4j.internal.blockformat.importer.CsvInputTestDataSupplier.relFileGroup;
import static org.neo4j.internal.blockformat.importer.CsvInputTestDataSupplier.singleFileGroup;
import static org.neo4j.internal.blockformat.importer.CsvInputTestDataSupplier.writeLargeNodeFile;
import static org.neo4j.io.ByteUnit.kibiBytes;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;
import static org.neo4j.kernel.DatabaseCreationOptions.EMPTY_CREATION_OPTIONS;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.token.api.TokenConstants.ANY_LABEL;
import static org.neo4j.token.api.TokenConstants.ANY_RELATIONSHIP_TYPE;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.neo4j.batchimport.api.Monitor;
import org.neo4j.batchimport.api.ResumableStateAccessor;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.FileGroup.NumberedFile;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.batchimport.api.input.ResumableStateData;
import org.neo4j.common.EntityType;
import org.neo4j.configuration.Config;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.importer.SchemaCommandSource.ResolvedSchemaCommands;
import org.neo4j.internal.batchimport.input.Groups;
import org.neo4j.internal.batchimport.input.InputEntityDecorators;
import org.neo4j.internal.batchimport.input.csv.CsvInput;
import org.neo4j.internal.batchimport.input.csv.DataFactories;
import org.neo4j.internal.batchimport.input.csv.DataFactory;
import org.neo4j.internal.blockformat.BlockCachedStoreCursors;
import org.neo4j.internal.blockformat.BlockCursorFactory;
import org.neo4j.internal.blockformat.BlockDatabaseLayout;
import org.neo4j.internal.blockformat.BlockNodeCursor;
import org.neo4j.internal.blockformat.BlockPropertyCursor;
import org.neo4j.internal.blockformat.BlockStorageEngineFactory;
import org.neo4j.internal.blockformat.BlockStoreVersions;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.importer.AbstractCsvReaderTestBase.CollectingBadCollector;
import org.neo4j.internal.helpers.collection.Iterables;
import org.neo4j.internal.helpers.progress.Indicator;
import org.neo4j.internal.helpers.progress.ProgressMonitorFactory;
import org.neo4j.internal.schema.EndpointType;
import org.neo4j.internal.schema.IndexType;
import org.neo4j.internal.schema.SchemaCommand;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.NodeExistence;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.NodePropertyType;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.NodeUniqueness;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.RelationshipEndpointLabel;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.RelationshipExistence;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.RelationshipPropertyType;
import org.neo4j.internal.schema.SchemaCommand.ConstraintCommand.Create.RelationshipUniqueness;
import org.neo4j.internal.schema.SchemaCommand.IndexCommand.Create.NodeRange;
import org.neo4j.internal.schema.SchemaCommand.IndexCommand.Create.RelationshipRange;
import org.neo4j.internal.schema.constraints.DefaultValue;
import org.neo4j.internal.schema.constraints.PropertyTypeSet;
import org.neo4j.internal.schema.constraints.SchemaValueType;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.kernel.impl.index.schema.DefaultIndexProvidersAccess;
import org.neo4j.kernel.impl.index.schema.IndexImporterFactoryImpl;
import org.neo4j.logging.internal.NullLogService;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.scheduler.JobSchedulerExtension;
import org.neo4j.storageengine.api.LogFilesInitializer;
import org.neo4j.storageengine.api.LogMetadataProviderImpl;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.StorageEntityScanCursor;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.pagecache.PageCacheSupportExtension;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.token.TokenHolders;
import org.neo4j.util.Preconditions;
import org.neo4j.values.storable.NumberValue;
import org.neo4j.values.storable.TextValue;
import org.neo4j.values.storable.Values;
import org.neo4j.wal.EmptyLogTailMetadata;

@ExtendWith({JobSchedulerExtension.class, PageCacheSupportExtension.class})
@TestDirectoryExtension
class ResumableBlockImporterLogicTest {

    private static final Charset ENCODING = StandardCharsets.UTF_8;

    @Inject
    private TestDirectory directory;

    @Inject
    private FileSystemAbstraction fs;

    @Inject
    private PageCache pageCache;

    @Inject
    private JobScheduler jobScheduler;

    private final Config dbConfig = Config.defaults();
    private final LogMetadataProviderImpl logMetadataProvider =
            new LogMetadataProviderImpl(new EmptyLogTailMetadata(dbConfig));
    private BlockDatabaseLayout layout;

    @BeforeEach
    void setUp() {
        layout = BlockDatabaseLayout.of(Neo4jLayout.of(directory.homePath()), DEFAULT_DATABASE_NAME);
    }

    @Test
    void shouldWriteSchemaRecordsAndTokens() throws IOException {
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
            :ID,:LABEL,prop1,prop2,prop3,prop4
            1,Thing1,a1,b1,,
            2,Thing2,a2,b2,c2,d2
            3,Thing3,a3,b3,c3,d3
            """);
        Path relFile = directory.file("relationships.csv");
        Files.writeString(relFile, """
            :START_ID,:END_ID,:TYPE,prop5:String
            1,2,TYPE_1,"foo"
            2,3,TYPE_2,"bar"
            3,2,TYPE_3,"baz"
            """);

        String index1 = "Index1";
        String index2 = "Index2";
        String index3 = "Index3";
        List<SchemaCommand> schemaCommands = List.of(
                new NodeRange(index1, "Thing1", List.of("prop1"), true),
                new RelationshipRange(index2, "TYPE_2", List.of("prop5"), true),
                new NodeRange(index3, "Thing3", List.of("prop3", "prop4"), true));

        try (CsvInput csvInput = new CsvInput(
                data(nodeFile),
                defaultFormatNodeFileHeader(),
                data(relFile),
                defaultFormatRelationshipFileHeader(),
                ResolvedSchemaCommands.of(schemaCommands),
                IdType.INTEGER,
                Configuration.COMMAS.toBuilder()
                        .withBufferSize(DEFAULT_BUFFER_SIZE_IF_RESUMABLE)
                        .build(),
                true,
                CsvInput.NO_MONITOR,
                new Groups(),
                INSTANCE)) {
            runResumableImport(singleFileGroup(nodeFile), csvInput, null);
        }

        // and then the tokens get persisted to the stores. Reopen stores to assert checkpoint has been made.
        try (Stores stores = openStartedStores()) {
            stores.reloadSchemaCacheUnchecked();

            var tokenHolders = stores.loadTokens(CursorContext.NULL_CONTEXT);
            int thing1 = tokenHolders.labelForName("Thing1");
            int thing2 = tokenHolders.labelForName("Thing2");
            int thing3 = tokenHolders.labelForName("Thing3");
            assertThat(thing1).isBetween(0, 2);
            assertThat(thing2).isBetween(0, 2);
            assertThat(thing3).isBetween(0, 2);
            assertThat(thing1).isNotEqualTo(thing2).isNotEqualTo(thing3);
            assertThat(tokenHolders.relationshipForName("TYPE_1")).isBetween(0, 2);
            assertThat(tokenHolders.relationshipForName("TYPE_2")).isBetween(0, 2);
            assertThat(tokenHolders.relationshipForName("TYPE_3")).isBetween(0, 2);

            int prop1 = tokenHolders.propertyForName("prop1");
            int prop3 = tokenHolders.propertyForName("prop3");
            int prop4 = tokenHolders.propertyForName("prop4");
            int prop5 = tokenHolders.propertyForName("prop5");

            assertThat(stores.schemaCache.indexForName(index1)).isNotNull().satisfies(index -> {
                assertThat(index.getIndexType()).isEqualTo(IndexType.RANGE);
                var schema = index.schema();
                assertThat(schema.entityType()).isEqualTo(EntityType.NODE);
                assertThat(schema.getPropertyId()).isEqualTo(prop1);
            });
            assertThat(stores.schemaCache.indexForName(index2)).isNotNull().satisfies(index -> {
                assertThat(index.getIndexType()).isEqualTo(IndexType.RANGE);
                var schema = index.schema();
                assertThat(schema.entityType()).isEqualTo(EntityType.RELATIONSHIP);
                assertThat(schema.getPropertyId()).isEqualTo(prop5);
            });
            assertThat(stores.schemaCache.indexForName(index3)).isNotNull().satisfies(index -> {
                assertThat(index.getIndexType()).isEqualTo(IndexType.RANGE);
                var schema = index.schema();
                assertThat(schema.entityType()).isEqualTo(EntityType.NODE);
                assertThat(schema.getPropertyIds()).isEqualTo(new int[] {prop3, prop4});
            });
        }
    }

    @Test
    void shouldDeleteTemporaryAreaAndReportSuccessWhenImportSucceeds() throws IOException {
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
            :ID,:LABEL,name
            1,Person,Alice
            """);

        RecordingMonitor monitor = new RecordingMonitor();
        try (CsvInput csvInput = nodeInput(data(nodeFile))) {
            runResumableImport(singleFileGroup(nodeFile), csvInput, NodeIdRange.fromNumRanges(1, 1), monitor);
        }

        assertThat(fs.fileExists(layout.databaseDirectory().resolve("temp")))
                .as("the temporary area is cleaned up once the whole import has succeeded")
                .isFalse();
        assertThat(monitor.completedResults).containsExactly(true);
    }

    @Test
    void shouldKeepTemporaryAreaAndReportFailureWhenImportFails() throws IOException {
        // Never written: the missing file makes validateAndEstimate fail once the importer is already constructed.
        Path missingNodeFile = directory.file("missing-nodes.csv");

        RecordingMonitor monitor = new RecordingMonitor();
        try (CsvInput csvInput = nodeInput(data(missingNodeFile))) {
            assertThatThrownBy(() -> runResumableImport(Map.of(), csvInput, null, monitor))
                    .isInstanceOf(IOException.class);
        }

        assertThat(fs.fileExists(layout.databaseDirectory().resolve("temp")))
                .as("the temporary area (needed to resume) must survive a failed import")
                .isTrue();
        assertThat(monitor.completedResults).containsExactly(false);
    }

    @Test
    void shouldWriteNodesAcrossMultipleRanges() throws IOException {
        int nodeCount = 12;
        StringBuilder csvContent = new StringBuilder(":ID,:LABEL,name\n");
        for (int i = 0; i < nodeCount; i++) {
            csvContent.append(String.format("%d,Range%d,node%d%n", i, i / 4, i));
        }
        Path nodeFile = Files.writeString(directory.file("nodes.csv"), csvContent.toString());

        try (CsvInput csvInput = nodeInput(data(nodeFile))) {
            runResumableImport(singleFileGroup(nodeFile), csvInput, NodeIdRange.fromNumRanges(nodeCount, 3));
        }

        try (Stores stores = openStartedStores()) {
            var tokenHolders = stores.loadTokens(NULL_CONTEXT);
            int labelRange0 = tokenHolders.labelForName("Range0");
            int labelRange1 = tokenHolders.labelForName("Range1");
            int labelRange2 = tokenHolders.labelForName("Range2");
            int propName = tokenHolders.propertyForName("name");

            BlockCursorFactory cursorFactory = new BlockCursorFactory(stores, NO_TRACER, NO_TRACING);
            try (BlockCachedStoreCursors storeCursors = new BlockCachedStoreCursors(stores, NULL_CONTEXT);
                    BlockNodeCursor nodeCursor =
                            cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                    BlockPropertyCursor propertyCursor =
                            cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
                for (int nodeId = 0; nodeId < nodeCount; nodeId++) {
                    nodeCursor.single(nodeId);
                    assertThat(nodeCursor.next())
                            .as("Node " + nodeId + " should exist")
                            .isTrue();

                    int expectedLabel = nodeId < 4 ? labelRange0 : nodeId < 8 ? labelRange1 : labelRange2;
                    assertThat(nodeCursor.labels()).as("node %d label", nodeId).containsExactly(expectedLabel);

                    nodeCursor.properties(propertyCursor, PropertySelection.ALL_PROPERTIES);
                    assertThat(propertyCursor.next())
                            .as("Node " + nodeId + " should have a property")
                            .isTrue();
                    assertThat(propertyCursor.propertyKey())
                            .as("node %d property key", nodeId)
                            .isEqualTo(propName);
                    assertThat(propertyCursor.propertyValue().asObject())
                            .as("node %d property value", nodeId)
                            .isEqualTo("node" + nodeId);
                }
            }

            assertThat(stores.countsStore.nodeCount(ANY_LABEL, NULL_CONTEXT)).isEqualTo(nodeCount);
            assertThat(stores.countsStore.nodeCount(labelRange0, NULL_CONTEXT)).isEqualTo(4);
            assertThat(stores.countsStore.nodeCount(labelRange1, NULL_CONTEXT)).isEqualTo(4);
            assertThat(stores.countsStore.nodeCount(labelRange2, NULL_CONTEXT)).isEqualTo(4);
        }
    }

    /**
     * Exercises the multi-file, multi-range, parallel-worker path of the resumable importer at a scale where
     * skew bugs and per-FileGroup id-counter resets actually surface (12 nodes / 3 ranges is too small to do that).
     */
    @Test
    void shouldWriteManyNodesAcrossMultipleFilesAndRanges() throws IOException {
        int filesCount = 4;
        int nodesPerFile = 2_500;
        int nodeCount = filesCount * nodesPerFile;
        int numRanges = 8;
        int labelVariants = 4;

        List<FileGroup> fileGroups = new ArrayList<>(filesCount);
        for (int f = 0; f < filesCount; f++) {
            StringBuilder csv = new StringBuilder(":ID,:LABEL,seq:int\n");
            int startId = f * nodesPerFile;
            for (int i = 0; i < nodesPerFile; i++) {
                int id = startId + i;
                csv.append(id)
                        .append(",Label")
                        .append(id % labelVariants)
                        .append(',')
                        .append(id)
                        .append('\n');
            }
            Path nodeFile = Files.writeString(directory.file("nodes-" + f + ".csv"), csv.toString());
            fileGroups.add(new FileGroup(new NumberedFile(f, nodeFile)));
        }
        Map<Set<String>, List<FileGroup>> nodeFileGroups = Map.of(Set.of(), fileGroups);

        Iterable<DataFactory> allFiles = Iterables.iterable(fileGroups.stream()
                .flatMap(fg -> Stream.of(fg.files()))
                .map(nf -> DataFactories.data(InputEntityDecorators.NO_DECORATOR, ENCODING, nf.path()))
                .toArray(DataFactory[]::new));

        try (CsvInput csvInput = nodeInput(allFiles)) {
            runResumableImport(nodeFileGroups, csvInput, NodeIdRange.fromNumRanges(nodeCount, numRanges));
        }

        try (Stores stores = openStartedStores()) {
            var tokenHolders = stores.loadTokens(NULL_CONTEXT);
            int[] labelIds = new int[labelVariants];
            for (int v = 0; v < labelVariants; v++) {
                labelIds[v] = tokenHolders.labelForName("Label" + v);
                assertThat(labelIds[v]).as("Label%d should be registered", v).isNotNegative();
            }
            int propSeq = tokenHolders.propertyForName("seq");

            BlockCursorFactory cursorFactory = new BlockCursorFactory(stores, NO_TRACER, NO_TRACING);
            try (BlockCachedStoreCursors storeCursors = new BlockCachedStoreCursors(stores, NULL_CONTEXT);
                    BlockNodeCursor nodeCursor =
                            cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                    BlockPropertyCursor propertyCursor =
                            cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
                for (int nodeId = 0; nodeId < nodeCount; nodeId++) {
                    nodeCursor.single(nodeId);
                    assertThat(nodeCursor.next())
                            .as("Node " + nodeId + " should exist")
                            .isTrue();
                    assertThat(nodeCursor.labels())
                            .as("node %d label", nodeId)
                            .containsExactly(labelIds[nodeId % labelVariants]);

                    nodeCursor.properties(propertyCursor, PropertySelection.ALL_PROPERTIES);
                    assertThat(propertyCursor.next())
                            .as("Node " + nodeId + " should have seq property")
                            .isTrue();
                    assertThat(propertyCursor.propertyKey()).isEqualTo(propSeq);
                    assertThat(propertyCursor.propertyValue().asObject())
                            .as("node %d seq value", nodeId)
                            .isEqualTo(nodeId);
                }
            }

            assertThat(stores.countsStore.nodeCount(ANY_LABEL, NULL_CONTEXT)).isEqualTo(nodeCount);
            int perLabel = nodeCount / labelVariants;
            for (int v = 0; v < labelVariants; v++) {
                assertThat(stores.countsStore.nodeCount(labelIds[v], NULL_CONTEXT))
                        .as("Label%d count", v)
                        .isEqualTo(perLabel);
            }
        }
    }

    /**
     * Full-pipeline torture test: a single import mixing every node failure mode — malformed {@code :ID} (rejected in
     * id mapping), malformed property (row aborted while applying) and duplicate id (second occurrence skipped) — with
     * the bad rows carrying labels. Only fully-valid first-occurrence rows are written and per-label counts exclude the
     * dropped rows. The per-failure-mode mechanics are pinned by {@link StoreWritingStepTest} and
     * {@link NodeIdMappingStepTest}; this asserts the whole importer composes them correctly.
     */
    @Test
    void shouldHandleAllNodeFailureModesEndToEnd() throws IOException {
        String csv = """
            :ID,:LABEL,name,favorite_number:int
            100,Person,Alice,1
            NotANumber,Person,Zoe,2
            200,Person,Bob,two
            300,Person,Charlie,3
            300,Person,Chuck,4
            400,Robot,Dave,5
            Banana,Robot,Yan,6
            400,Robot,Dan,7
            500,Robot,Eve,eight
            600,Robot,Frank,9
            """;
        // Rows with a parseable id each get a slot, duplicates included; malformed-id rows (Zoe, Yan) get none.
        int nodeHighId = 8;
        Path nodeFile = Files.writeString(directory.file("nodes.csv"), csv);
        try (CsvInput csvInput = nodeInput(data(nodeFile))) {
            runResumableImport(singleFileGroup(nodeFile), csvInput, NodeIdRange.fromNumRanges(nodeHighId, 3));
        }

        try (Stores stores = openStartedStores()) {
            var tokenHolders = stores.loadTokens(NULL_CONTEXT);
            assertThat(readNodeNames(stores, nodeHighId))
                    .as("only valid, first-occurrence rows survive")
                    .containsExactlyInAnyOrder("Alice", "Charlie", "Dave", "Frank");
            assertThat(stores.countsStore.nodeCount(ANY_LABEL, NULL_CONTEXT)).isEqualTo(4);
            assertThat(stores.countsStore.nodeCount(tokenHolders.labelForName("Person"), NULL_CONTEXT))
                    .as("dropped Person rows (Zoe, Bob, Chuck) not counted")
                    .isEqualTo(2);
            assertThat(stores.countsStore.nodeCount(tokenHolders.labelForName("Robot"), NULL_CONTEXT))
                    .as("dropped Robot rows (Yan, Dan, Eve) not counted")
                    .isEqualTo(2);
        }
    }

    @Test
    void shouldImportNodesWithMissingLabels() throws IOException {
        // An empty :LABEL cell yields a null label value rather than an empty array; such rows must import
        // label-less instead of failing the whole import.
        String csv = """
            :ID,:LABEL,name,favorite_number:int
            100,,Alice,1
            200,Person,Bob,2
            300,,Charlie,3
            """;
        int nodeHighId = 8;
        Path nodeFile = Files.writeString(directory.file("nodes.csv"), csv);
        try (CsvInput csvInput = nodeInput(data(nodeFile))) {
            runResumableImport(singleFileGroup(nodeFile), csvInput, NodeIdRange.fromNumRanges(nodeHighId, 2));
        }

        try (Stores stores = openStartedStores()) {
            var tokenHolders = stores.loadTokens(NULL_CONTEXT);
            assertThat(readNodeNames(stores, nodeHighId))
                    .as("every row imported regardless of label presence")
                    .containsExactlyInAnyOrder("Alice", "Bob", "Charlie");
            assertThat(stores.countsStore.nodeCount(ANY_LABEL, NULL_CONTEXT)).isEqualTo(3);
            assertThat(stores.countsStore.nodeCount(tokenHolders.labelForName("Person"), NULL_CONTEXT))
                    .as("only the single labeled row counts toward the label")
                    .isEqualTo(1);

            Map<String, int[]> labelsByName = readNodeLabelsByName(stores, nodeHighId);
            assertThat(labelsByName.get("Alice"))
                    .as("empty-cell row carries no labels")
                    .isEmpty();
            assertThat(labelsByName.get("Charlie"))
                    .as("empty-cell row carries no labels")
                    .isEmpty();
            assertThat(labelsByName.get("Bob"))
                    .as("labelled row carries exactly its label")
                    .containsExactly(tokenHolders.labelForName("Person"));
        }
    }

    @Test
    void shouldApplyFileGroupLabelsToNodesWithMissingCellLabels() throws IOException {
        // A file group can carry additional labels applied to every one of its rows. A row with an empty :LABEL cell
        // must still receive those additional labels rather than failing.
        String csv = """
            :ID,:LABEL,name
            100,,Alice
            200,Person,Bob
            """;
        int nodeHighId = 8;
        Path nodeFile = Files.writeString(directory.file("nodes.csv"), csv);
        Map<Set<String>, List<FileGroup>> fileGroups =
                Map.of(Set.of("Extra"), List.of(new FileGroup(new NumberedFile(0, nodeFile))));
        try (CsvInput csvInput = nodeInput(data(nodeFile))) {
            runResumableImport(fileGroups, csvInput, NodeIdRange.fromNumRanges(nodeHighId, 2));
        }

        try (Stores stores = openStartedStores()) {
            var tokenHolders = stores.loadTokens(NULL_CONTEXT);
            int extra = tokenHolders.labelForName("Extra");
            int person = tokenHolders.labelForName("Person");
            Map<String, int[]> labelsByName = readNodeLabelsByName(stores, nodeHighId);
            assertThat(labelsByName.get("Alice"))
                    .as("empty-cell row still gets the file-group label")
                    .containsExactly(extra);
            assertThat(labelsByName.get("Bob"))
                    .as("labelled row gets both its own and the file-group label")
                    .containsExactlyInAnyOrder(person, extra);
        }
    }

    @Test
    void shouldReportProgressReaching100ForNodeOnlyImport() throws IOException {
        int nodeCount = 12;
        StringBuilder csvContent = new StringBuilder(":ID,:LABEL,name\n");
        for (int i = 0; i < nodeCount; i++) {
            csvContent.append(String.format("%d,Range%d,node%d%n", i, i / 4, i));
        }
        Path nodeFile = Files.writeString(directory.file("nodes.csv"), csvContent.toString());

        RecordingMonitor monitor = new RecordingMonitor();
        try (CsvInput csvInput = nodeInput(data(nodeFile))) {
            runResumableImport(singleFileGroup(nodeFile), csvInput, NodeIdRange.fromNumRanges(nodeCount, 3), monitor);
        }

        assertReachesFullProgress(monitor);
    }

    @Test
    void shouldReportProgressReaching100ForNodesAndRelationships() throws IOException {
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
            :ID,:LABEL
            1,Person
            2,Person
            3,Person
            """);
        Path relFile = directory.file("relationships.csv");
        Files.writeString(relFile, """
            :START_ID,:END_ID,:TYPE,prop:String
            1,2,KNOWS,"foo"
            2,3,LIKES,"bar"
            3,2,LOVES,"baz"
            """);

        RecordingMonitor monitor = new RecordingMonitor();
        try (CsvInput csvInput = new CsvInput(
                data(nodeFile),
                defaultFormatNodeFileHeader(),
                data(relFile),
                defaultFormatRelationshipFileHeader(),
                IdType.INTEGER,
                Configuration.COMMAS,
                false,
                CsvInput.NO_MONITOR,
                new Groups(),
                INSTANCE)) {
            runResumableImport(
                    singleFileGroup(nodeFile), relFileGroup(relFile), DEFAULT, csvInput, null, monitor, EMPTY);
        }

        assertReachesFullProgress(monitor);
    }

    @Test
    void shouldReportProgressReaching100ForImportWithIndexes() throws IOException {
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
            :ID,:LABEL,name
            1,Person,Alice
            2,Person,Bob
            3,Person,Charlie
            """);
        Path relFile = directory.file("relationships.csv");
        Files.writeString(relFile, """
            :START_ID,:END_ID,:TYPE,prop:String
            1,2,KNOWS,"foo"
            2,3,LIKES,"bar"
            3,2,LOVES,"baz"
            """);
        List<SchemaCommand> schemaCommands = List.of(new NodeRange("PersonName", "Person", List.of("name"), true));

        RecordingMonitor monitor = new RecordingMonitor();
        try (CsvInput csvInput = new CsvInput(
                data(nodeFile),
                defaultFormatNodeFileHeader(),
                data(relFile),
                defaultFormatRelationshipFileHeader(),
                ResolvedSchemaCommands.of(schemaCommands),
                IdType.INTEGER,
                Configuration.COMMAS,
                true,
                CsvInput.NO_MONITOR,
                new Groups(),
                INSTANCE)) {
            runResumableImport(
                    singleFileGroup(nodeFile), relFileGroup(relFile), DEFAULT, csvInput, null, monitor, EMPTY);
        }

        assertReachesFullProgress(monitor);
    }

    @Test
    void shouldReportSchemaCompletionUnderSingleNonInterleavedProgressBar() throws IOException {
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
            :ID,:LABEL,email
            1,Person,alice
            2,Person,bob
            3,Person,carol
            4,Person,dave
            """);
        Path relFile = directory.file("relationships.csv");
        Files.writeString(relFile, """
            :START_ID,:END_ID,:TYPE,code
            1,2,KNOWS,c1
            2,3,KNOWS,c2
            3,4,KNOWS,c3
            """);
        // Index-backed constraints on both entity types make both node and relationship index completion run.
        List<SchemaCommand> schemaCommands = List.of(
                new NodeUniqueness("EmailUnique", "Person", List.of("email"), false),
                new RelationshipUniqueness("CodeUnique", "KNOWS", List.of("code"), false));

        RecordingProgressMonitorFactory progressFactory = new RecordingProgressMonitorFactory();
        try (CsvInput csvInput = new CsvInput(
                data(nodeFile),
                defaultFormatNodeFileHeader(),
                data(relFile),
                defaultFormatRelationshipFileHeader(),
                ResolvedSchemaCommands.of(schemaCommands),
                IdType.INTEGER,
                Configuration.COMMAS.toBuilder()
                        .withBufferSize(DEFAULT_BUFFER_SIZE_IF_RESUMABLE)
                        .build(),
                true,
                CsvInput.NO_MONITOR,
                new Groups(),
                INSTANCE)) {
            runResumableImport(
                    singleFileGroup(nodeFile),
                    DEFAULT,
                    csvInput,
                    NodeIdRange.fromNumRanges(4, 2),
                    NO_MONITOR,
                    EMPTY,
                    progressFactory,
                    ResumableStateAccessor.NOOP);
        }

        assertThat(progressFactory.startsOf("Complete indexes"))
                .as("node and relationship index completion share a single 'Complete indexes' progress bar")
                .isEqualTo(1);

        // Each phase's progress bar runs to 100% before the next phase's bar starts, so their dotted progress blocks
        // never interleave in the output.
        progressFactory.assertPhasesCompleteBeforeNextStarts(
                "Node ID mapping",
                "Prepare ID mapper",
                "Dividing relationships into ranges based on their node IDs",
                "Building schema",
                "Writing the node and relationship stores",
                "Complete indexes");
    }

    // Not an IT: no collect flag tolerates a quote problem, so through the real import command the id-mapping pass
    // fails the import before the store-writing pass ever re-reads the row.
    @Test
    void shouldReportIllegalQuotesInBothIdAndPropertyColumns() throws IOException {
        String csv = """
            :ID,:LABEL,name
            spider-man,Person,Peter
            Pe""ter,Person,Gwen
            silk,Person,Cin""dy
            spider-woman,Person,Jessica
            """;
        // The illegal quote in the id column (line 3) leaves that row without a slot; the one in a property column
        // (line 4) does not, since its id parses.
        int nodeHighId = 3;
        Path nodeFile = Files.writeString(directory.file("nodes.csv"), csv);

        CollectingBadCollector collector = new CollectingBadCollector();
        try (CsvInput csvInput = nodeInput(data(nodeFile), IdType.STRING)) {
            // A single range makes the store-writing pass re-read every row the id-mapping pass read, bad ones
            // included, so a problem reported by both passes shows up twice.
            runResumableImport(
                    singleFileGroup(nodeFile),
                    DEFAULT,
                    csvInput,
                    NodeIdRange.fromNumRanges(nodeHighId, 1),
                    NO_MONITOR,
                    collector);
        }

        assertThat(collector.illegalQuotes)
                .containsExactlyInAnyOrder(
                        new CollectingBadCollector.IllegalQuote(3, "Pe\"\"ter"),
                        new CollectingBadCollector.IllegalQuote(4, "Cin\"\"dy"));

        try (Stores stores = openStartedStores()) {
            assertThat(readNodeNames(stores, nodeHighId)).containsExactlyInAnyOrder("Peter", "Jessica");
        }
    }

    // As above, this cannot be exercised through the real import command; see
    // shouldReportIllegalQuotesInBothIdAndPropertyColumns.
    @Test
    void shouldReportDataAfterQuoteInBothIdAndPropertyColumns() throws IOException {
        String csv = """
            :ID,:LABEL,name
            spider-man,Person,Peter
            "Pete"r,Person,Gwen
            silk,Person,"Cin"dy
            spider-woman,Person,Jessica
            """;
        int nodeHighId = 3;
        Path nodeFile = Files.writeString(directory.file("nodes.csv"), csv);

        CollectingBadCollector collector = new CollectingBadCollector();
        try (CsvInput csvInput = nodeInput(data(nodeFile), IdType.STRING)) {
            runResumableImport(
                    singleFileGroup(nodeFile),
                    DEFAULT,
                    csvInput,
                    NodeIdRange.fromNumRanges(nodeHighId, 1),
                    NO_MONITOR,
                    collector);
        }

        assertThat(collector.dataAfterQuotes)
                .containsExactlyInAnyOrder(
                        new CollectingBadCollector.DataAfterQuote(3, "\"Pete\"r"),
                        new CollectingBadCollector.DataAfterQuote(4, "\"Cin\"dy"));

        try (Stores stores = openStartedStores()) {
            assertThat(readNodeNames(stores, nodeHighId)).containsExactlyInAnyOrder("Peter", "Jessica");
        }
    }

    @Test
    void shouldBadCollectUnclosedBracketArrayPropertyAndContinueImport() throws IOException {
        Path nodeFile = Files.writeString(directory.file("nodes.csv"), """
                :ID,:LABEL,ids:long[]
                1,Person,[1;2
                2,Person,3;4
                """);
        int nodeHighId = 2;

        CollectingBadCollector collector = new CollectingBadCollector();
        try (CsvInput csvInput = nodeInput(data(nodeFile), IdType.INTEGER)) {
            runResumableImport(
                    singleFileGroup(nodeFile),
                    DEFAULT,
                    csvInput,
                    NodeIdRange.fromNumRanges(nodeHighId, 1),
                    NO_MONITOR,
                    collector);
        }

        assertThat(collector.badProperties).singleElement().satisfies(badProperty -> {
            assertThat(badProperty.row()).isEqualTo(2);
            assertThat(badProperty.column()).isEqualTo("ids");
            assertThat(badProperty.value()).isEqualTo("[1;2");
            assertThat(badProperty.additionalInfo()).contains("no terminal ']'");
        });
        assertThat(collector.invalidIds).isEmpty();

        try (Stores stores = openStartedStores()) {
            assertThat(stores.countsStore.nodeCount(ANY_LABEL, NULL_CONTEXT))
                    .as("only the row with the well-formed array is kept")
                    .isEqualTo(1);
        }
    }

    @Test
    void shouldReportNodeViolatingPropertyTypeConstraintToCollector() throws IOException {
        // Only the Thing1 node is subject to the INTEGER constraint.
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
            :ID,:LABEL,prop1
            0,Thing2,kept
            1,Thing1,notanumber
            2,Thing2,kept
            """);
        List<SchemaCommand> schemaCommands = List.of(new NodePropertyType(
                "Prop1IsInt", "Thing1", "prop1", PropertyTypeSet.of(SchemaValueType.INTEGER), null, false, false));

        ConstraintViolationCollector collector = new ConstraintViolationCollector();
        try (CsvInput csvInput = schemaNodeInput(data(nodeFile), schemaCommands)) {
            runResumableImport(
                    singleFileGroup(nodeFile),
                    DEFAULT,
                    csvInput,
                    NodeIdRange.fromNumRanges(3, 1),
                    NO_MONITOR,
                    collector);
        }

        assertThat(collector.relationshipViolations()).isEmpty();
        assertThat(collector.entityViolations()).singleElement().satisfies(violation -> {
            assertThat(violation.id())
                    .as("external input id of the violating Thing1 node")
                    .isEqualTo(1L);
            assertThat(violation.actualId())
                    .as("internal id of the violating Thing1 node")
                    .isEqualTo(1L);
            assertThat(violation.properties()).containsExactly(entry("prop1", "notanumber"));
            assertThat(violation.constraintDescription()).contains("property type constraint");
            assertThat(violation.entityType()).isEqualTo(EntityType.NODE);
            assertThat(violation.source())
                    .as("source file the violating node came from")
                    .isEqualTo(nodeFile.toString());
            assertThat(violation.lineNumber())
                    .as("CSV line of the violating node")
                    .isEqualTo(3L);
        });

        try (Stores stores = openStartedStores()) {
            assertThat(stores.countsStore.nodeCount(ANY_LABEL, NULL_CONTEXT))
                    .as("the violating node is deleted, the two Thing2 nodes are kept")
                    .isEqualTo(2);
            assertThat(nodeExists(stores, 1))
                    .as("violating Thing1 node deleted")
                    .isFalse();
            assertThat(nodeExists(stores, 0)).as("Thing2 node kept").isTrue();
            assertThat(nodeExists(stores, 2)).as("Thing2 node kept").isTrue();
        }
    }

    @Test
    void shouldReportNodeViolatingUniquenessConstraintToCollector() throws IOException {
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
            :ID,:LABEL,prop1
            1,Thing1,dup
            2,Thing1,dup
            3,Thing1,unique
            """);
        List<SchemaCommand> schemaCommands =
                List.of(new NodeUniqueness("Prop1IsUnique", "Thing1", List.of("prop1"), false));

        ConstraintViolationCollector collector = new ConstraintViolationCollector();
        try (CsvInput csvInput = schemaNodeInput(data(nodeFile), schemaCommands)) {
            runResumableImport(
                    singleFileGroup(nodeFile),
                    DEFAULT,
                    csvInput,
                    NodeIdRange.fromNumRanges(3, 1),
                    NO_MONITOR,
                    collector);
        }

        assertThat(collector.relationshipViolations()).isEmpty();
        assertThat(collector.entityViolations()).singleElement().satisfies(violation -> {
            assertThat(violation.actualId())
                    .as("internal id of one of the two duplicate nodes")
                    .isEqualTo(1L);
            assertThat(violation.properties()).containsExactly(entry("prop1", "dup"));
            assertThat(violation.constraintDescription()).contains("Prop1IsUnique");
            assertThat(violation.entityType()).isEqualTo(EntityType.NODE);
        });

        try (Stores stores = openStartedStores()) {
            assertThat(stores.countsStore.nodeCount(ANY_LABEL, NULL_CONTEXT))
                    .as("one duplicate is deleted; the other duplicate and the unique node remain")
                    .isEqualTo(2);
        }
    }

    @Test
    void shouldReportRelationshipViolatingPropertyTypeConstraintToCollector() throws IOException {
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
            :ID,:LABEL,name
            1,Person,Alice
            2,Person,Bob
            """);
        Path relFile = directory.file("relationships.csv");
        Files.writeString(relFile, """
            :START_ID,:END_ID,:TYPE,since
            1,2,KNOWS,notanumber
            """);
        List<SchemaCommand> schemaCommands = List.of(new RelationshipPropertyType(
                "SinceIsInt", "KNOWS", "since", PropertyTypeSet.of(SchemaValueType.INTEGER), null, false, false));

        ConstraintViolationCollector collector = new ConstraintViolationCollector();
        try (CsvInput csvInput = new CsvInput(
                data(nodeFile),
                defaultFormatNodeFileHeader(),
                data(relFile),
                defaultFormatRelationshipFileHeader(),
                ResolvedSchemaCommands.of(schemaCommands),
                IdType.INTEGER,
                Configuration.COMMAS.toBuilder()
                        .withBufferSize(DEFAULT_BUFFER_SIZE_IF_RESUMABLE)
                        .build(),
                true,
                CsvInput.NO_MONITOR,
                new Groups(),
                INSTANCE)) {
            runResumableImport(
                    singleFileGroup(nodeFile),
                    DEFAULT,
                    csvInput,
                    NodeIdRange.fromNumRanges(2, 1),
                    NO_MONITOR,
                    collector);
        }

        assertThat(collector.entityViolations()).isEmpty();
        assertThat(collector.relationshipViolations()).singleElement().satisfies(violation -> {
            assertThat(violation.properties()).containsExactly(entry("since", "notanumber"));
            assertThat(violation.constraintDescription()).contains("property type constraint");
            assertThat(violation.type()).as("resolved relationship type name").isEqualTo("KNOWS");
            assertThat(violation.startId()).as("internal id of the start node").isEqualTo(0L);
            assertThat(violation.endId()).as("internal id of the end node").isEqualTo(1L);
            // Source file and line number are not carried by the relationship IR (the check runs after the IR
            // round-trip), so they are reported as null/0.
            assertThat(violation.source()).isNull();
            assertThat(violation.lineNumber()).isEqualTo(-1L);
        });

        try (Stores stores = openStartedStores()) {
            assertThat(stores.countsStore.nodeCount(ANY_LABEL, NULL_CONTEXT))
                    .as("both endpoint nodes are kept")
                    .isEqualTo(2);
            assertThat(stores.countsStore.relationshipCount(ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL, NULL_CONTEXT))
                    .as("the violating relationship is never written")
                    .isZero();
        }
    }

    @Test
    void shouldReportRelationshipViolatingUniquenessConstraintToCollector() throws IOException {
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
            :ID,:LABEL,name
            1,Person,Alice
            2,Person,Bob
            3,Person,Carol
            """);
        Path relFile = directory.file("relationships.csv");
        Files.writeString(relFile, """
            :START_ID,:END_ID,:TYPE,code
            1,2,KNOWS,dup
            2,3,KNOWS,dup
            1,3,KNOWS,unique
            """);
        List<SchemaCommand> schemaCommands =
                List.of(new RelationshipUniqueness("CodeIsUnique", "KNOWS", List.of("code"), false));

        ConstraintViolationCollector collector = new ConstraintViolationCollector();
        try (CsvInput csvInput = new CsvInput(
                data(nodeFile),
                defaultFormatNodeFileHeader(),
                data(relFile),
                defaultFormatRelationshipFileHeader(),
                ResolvedSchemaCommands.of(schemaCommands),
                IdType.INTEGER,
                Configuration.COMMAS.toBuilder()
                        .withBufferSize(DEFAULT_BUFFER_SIZE_IF_RESUMABLE)
                        .build(),
                true,
                CsvInput.NO_MONITOR,
                new Groups(),
                INSTANCE)) {
            runResumableImport(
                    singleFileGroup(nodeFile),
                    DEFAULT,
                    csvInput,
                    NodeIdRange.fromNumRanges(3, 1),
                    NO_MONITOR,
                    collector);
        }

        // uniqueness flows through collectEntityViolatingConstraint
        assertThat(collector.relationshipViolations()).isEmpty();
        assertThat(collector.entityViolations()).singleElement().satisfies(violation -> {
            assertThat(violation.entityType()).isEqualTo(EntityType.RELATIONSHIP);
            assertThat(violation.properties()).containsExactly(entry("code", "dup"));
            assertThat(violation.constraintDescription()).contains("CodeIsUnique");
        });

        try (Stores stores = openStartedStores()) {
            assertThat(stores.countsStore.relationshipCount(ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL, NULL_CONTEXT))
                    .as("one duplicate is deleted; the other duplicate and the unique relationship remain")
                    .isEqualTo(2);
        }
    }

    @Test
    void shouldDeleteRelationshipsAttachedToNodeViolatingConstraint() throws IOException {
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
            :ID,:LABEL,prop1
            1,Thing1,notanumber
            2,Thing2,3
            """);
        Path relFile = directory.file("relationships.csv");
        Files.writeString(relFile, """
            :START_ID,:END_ID,:TYPE
            1,2,KNOWS
            """);
        List<SchemaCommand> schemaCommands = List.of(new NodePropertyType(
                "Prop1IsInt", "Thing1", "prop1", PropertyTypeSet.of(SchemaValueType.INTEGER), null, false, false));

        ConstraintViolationCollector collector = new ConstraintViolationCollector();
        try (CsvInput csvInput = new CsvInput(
                data(nodeFile),
                defaultFormatNodeFileHeader(),
                data(relFile),
                defaultFormatRelationshipFileHeader(),
                ResolvedSchemaCommands.of(schemaCommands),
                IdType.INTEGER,
                Configuration.COMMAS.toBuilder()
                        .withBufferSize(DEFAULT_BUFFER_SIZE_IF_RESUMABLE)
                        .build(),
                true,
                CsvInput.NO_MONITOR,
                new Groups(),
                INSTANCE)) {
            runResumableImport(
                    singleFileGroup(nodeFile),
                    DEFAULT,
                    csvInput,
                    NodeIdRange.fromNumRanges(2, 1),
                    NO_MONITOR,
                    collector);
        }

        assertThat(collector.entityViolations())
                .as("the violating node is reported")
                .singleElement()
                .satisfies(violation -> assertThat(violation.entityType()).isEqualTo(EntityType.NODE));

        assertThat(collector.badRelationships())
                .as("the attached relationship is reported as a bad relationship, not silently dropped")
                .singleElement()
                .satisfies(bad -> {
                    assertThat(bad.type()).isEqualTo("KNOWS");
                    assertThat(bad.specificValue())
                            .as("reported against the violating node it was attached to")
                            .isEqualTo(0L);
                });

        try (Stores stores = openStartedStores()) {
            assertThat(stores.countsStore.nodeCount(ANY_LABEL, NULL_CONTEXT))
                    .as("the violating node is deleted, the valid node is kept")
                    .isEqualTo(1);
            assertThat(stores.countsStore.relationshipCount(ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL, NULL_CONTEXT))
                    .as("the relationship attached to the deleted node is deleted along with it")
                    .isZero();
        }
    }

    @Test
    void shouldDeleteCrossRangeRelationshipAttachedToNodeViolatingConstraint() throws IOException {
        // The violating node (internal id 0) and the relationship's other endpoint (internal id 3) live in different
        // ranges.
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
            :ID,:LABEL,prop1
            1,Thing1,notanumber
            2,Thing2,2
            3,Thing2,3
            4,Thing2,4
            """);
        Path relFile = directory.file("relationships.csv");
        Files.writeString(relFile, """
            :START_ID,:END_ID,:TYPE
            1,4,KNOWS
            """);
        List<SchemaCommand> schemaCommands = List.of(new NodePropertyType(
                "Prop1IsInt", "Thing1", "prop1", PropertyTypeSet.of(SchemaValueType.INTEGER), null, false, false));

        ConstraintViolationCollector collector = new ConstraintViolationCollector();
        try (CsvInput csvInput = new CsvInput(
                data(nodeFile),
                defaultFormatNodeFileHeader(),
                data(relFile),
                defaultFormatRelationshipFileHeader(),
                ResolvedSchemaCommands.of(schemaCommands),
                IdType.INTEGER,
                Configuration.COMMAS.toBuilder()
                        .withBufferSize(DEFAULT_BUFFER_SIZE_IF_RESUMABLE)
                        .build(),
                true,
                CsvInput.NO_MONITOR,
                new Groups(),
                INSTANCE)) {
            runResumableImport(
                    singleFileGroup(nodeFile),
                    DEFAULT,
                    csvInput,
                    NodeIdRange.fromNumRanges(4, 2),
                    NO_MONITOR,
                    collector);
        }

        assertThat(collector.entityViolations())
                .as("only the violating node is reported")
                .singleElement()
                .satisfies(violation -> assertThat(violation.entityType()).isEqualTo(EntityType.NODE));

        assertThat(collector.badRelationships())
                .as("the attached cross-range relationship is reported as a bad relationship")
                .singleElement()
                .satisfies(bad -> {
                    assertThat(bad.type()).isEqualTo("KNOWS");
                    assertThat(bad.startId()).isEqualTo(0L);
                    assertThat(bad.endId()).isEqualTo(3L);
                });

        try (Stores stores = openStartedStores()) {
            assertThat(stores.countsStore.nodeCount(ANY_LABEL, NULL_CONTEXT))
                    .as("the violating node is deleted, the three valid nodes are kept")
                    .isEqualTo(3);
            assertThat(stores.countsStore.relationshipCount(ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL, NULL_CONTEXT))
                    .as("the cross-range relationship attached to the deleted node is deleted along with it")
                    .isZero();
        }
    }

    @Test
    void shouldDeleteRelationshipWhenBothEndpointsViolateConstraint() throws IOException {
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
            :ID,:LABEL,prop1
            1,Thing1,notanumber
            2,Thing1,alsonotanumber
            """);
        Path relFile = directory.file("relationships.csv");
        Files.writeString(relFile, """
            :START_ID,:END_ID,:TYPE
            1,2,KNOWS
            """);
        List<SchemaCommand> schemaCommands = List.of(new NodePropertyType(
                "Prop1IsInt", "Thing1", "prop1", PropertyTypeSet.of(SchemaValueType.INTEGER), null, false, false));

        ConstraintViolationCollector collector = new ConstraintViolationCollector();
        try (CsvInput csvInput = new CsvInput(
                data(nodeFile),
                defaultFormatNodeFileHeader(),
                data(relFile),
                defaultFormatRelationshipFileHeader(),
                ResolvedSchemaCommands.of(schemaCommands),
                IdType.INTEGER,
                Configuration.COMMAS.toBuilder()
                        .withBufferSize(DEFAULT_BUFFER_SIZE_IF_RESUMABLE)
                        .build(),
                true,
                CsvInput.NO_MONITOR,
                new Groups(),
                INSTANCE)) {
            runResumableImport(
                    singleFileGroup(nodeFile),
                    DEFAULT,
                    csvInput,
                    NodeIdRange.fromNumRanges(2, 1),
                    NO_MONITOR,
                    collector);
        }

        assertThat(collector.entityViolations())
                .as("both violating nodes are reported")
                .hasSize(2)
                .allSatisfy(violation -> assertThat(violation.entityType()).isEqualTo(EntityType.NODE));

        assertThat(collector.badRelationships())
                .as("the relationship is reported once even though both endpoints violate")
                .singleElement()
                .satisfies(bad -> assertThat(bad.type()).isEqualTo("KNOWS"));

        try (Stores stores = openStartedStores()) {
            assertThat(stores.countsStore.nodeCount(ANY_LABEL, NULL_CONTEXT))
                    .as("both violating nodes are deleted")
                    .isZero();
            assertThat(stores.countsStore.relationshipCount(ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL, NULL_CONTEXT))
                    .as("the relationship between the two deleted nodes is deleted")
                    .isZero();
        }
    }

    @Test
    void shouldDeleteSelfLoopAttachedToNodeViolatingConstraint() throws IOException {
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
            :ID,:LABEL,prop1
            1,Thing1,notanumber
            2,Thing2,2
            """);
        Path relFile = directory.file("relationships.csv");
        Files.writeString(relFile, """
            :START_ID,:END_ID,:TYPE
            1,1,KNOWS
            """);
        List<SchemaCommand> schemaCommands = List.of(new NodePropertyType(
                "Prop1IsInt", "Thing1", "prop1", PropertyTypeSet.of(SchemaValueType.INTEGER), null, false, false));

        ConstraintViolationCollector collector = new ConstraintViolationCollector();
        try (CsvInput csvInput = new CsvInput(
                data(nodeFile),
                defaultFormatNodeFileHeader(),
                data(relFile),
                defaultFormatRelationshipFileHeader(),
                ResolvedSchemaCommands.of(schemaCommands),
                IdType.INTEGER,
                Configuration.COMMAS.toBuilder()
                        .withBufferSize(DEFAULT_BUFFER_SIZE_IF_RESUMABLE)
                        .build(),
                true,
                CsvInput.NO_MONITOR,
                new Groups(),
                INSTANCE)) {
            runResumableImport(
                    singleFileGroup(nodeFile),
                    DEFAULT,
                    csvInput,
                    NodeIdRange.fromNumRanges(2, 1),
                    NO_MONITOR,
                    collector);
        }

        assertThat(collector.entityViolations())
                .as("only the violating node is reported")
                .singleElement()
                .satisfies(violation -> assertThat(violation.entityType()).isEqualTo(EntityType.NODE));

        assertThat(collector.badRelationships())
                .as("the attached self-loop is reported once as a bad relationship")
                .singleElement()
                .satisfies(bad -> {
                    assertThat(bad.type()).isEqualTo("KNOWS");
                    assertThat(bad.startId()).isEqualTo(0L);
                    assertThat(bad.endId()).isEqualTo(0L);
                });

        try (Stores stores = openStartedStores()) {
            assertThat(stores.countsStore.nodeCount(ANY_LABEL, NULL_CONTEXT))
                    .as("the violating node is deleted, the valid node is kept")
                    .isEqualTo(1);
            assertThat(stores.countsStore.relationshipCount(ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL, NULL_CONTEXT))
                    .as("the self-loop on the deleted node is deleted along with it")
                    .isZero();
        }
    }

    @Test
    void shouldDeleteRelationshipThatIsBothUniquenessViolatorAndAttachedToViolatingNode() throws IOException {
        // Both relationships carry the same `code` (so one loses the uniqueness check) and both are attached to the
        // violating node.
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
            :ID,:LABEL,prop1
            1,Thing1,notanumber
            2,Thing2,2
            """);
        Path relFile = directory.file("relationships.csv");
        Files.writeString(relFile, """
            :START_ID,:END_ID,:TYPE,code
            1,2,KNOWS,dup
            2,1,KNOWS,dup
            """);
        List<SchemaCommand> schemaCommands = List.of(
                new NodePropertyType(
                        "Prop1IsInt",
                        "Thing1",
                        "prop1",
                        PropertyTypeSet.of(SchemaValueType.INTEGER),
                        null,
                        false,
                        false),
                new RelationshipUniqueness("CodeIsUnique", "KNOWS", List.of("code"), false));

        ConstraintViolationCollector collector = new ConstraintViolationCollector();
        try (CsvInput csvInput = new CsvInput(
                data(nodeFile),
                defaultFormatNodeFileHeader(),
                data(relFile),
                defaultFormatRelationshipFileHeader(),
                ResolvedSchemaCommands.of(schemaCommands),
                IdType.INTEGER,
                Configuration.COMMAS.toBuilder()
                        .withBufferSize(DEFAULT_BUFFER_SIZE_IF_RESUMABLE)
                        .build(),
                true,
                CsvInput.NO_MONITOR,
                new Groups(),
                INSTANCE)) {
            runResumableImport(
                    singleFileGroup(nodeFile),
                    DEFAULT,
                    csvInput,
                    NodeIdRange.fromNumRanges(2, 1),
                    NO_MONITOR,
                    collector);
        }

        assertThat(collector.entityViolations())
                .as("the violating node is reported")
                .anySatisfy(violation -> assertThat(violation.entityType()).isEqualTo(EntityType.NODE));

        assertThat(collector.badRelationships())
                .as("the attached relationship that is not the uniqueness loser is reported as a bad relationship")
                .hasSize(2)
                .allSatisfy(bad -> assertThat(bad.type()).isEqualTo("KNOWS"));

        try (Stores stores = openStartedStores()) {
            assertThat(stores.countsStore.nodeCount(ANY_LABEL, NULL_CONTEXT))
                    .as("the violating node is deleted, the valid node is kept")
                    .isEqualTo(1);
            assertThat(stores.countsStore.relationshipCount(ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL, NULL_CONTEXT))
                    .as("both relationships attached to the deleted node are gone (uniqueness loser deleted once)")
                    .isZero();
        }
    }

    @Test
    void shouldCheckEndpointLabelConstraintForCrossRangeRelationships() throws IOException {
        // Both endpoints satisfy the constraint, but they live in different ranges. A single worker forces the
        // first range's relationship pass to run before the second range's nodes are written.
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
            :ID,:LABEL,name
            1,Person,Alice
            2,Person,Bob
            3,Person,Carol
            4,Person,Dave
            """);
        Path relFile = directory.file("relationships.csv");
        Files.writeString(relFile, """
            :START_ID,:END_ID,:TYPE
            1,4,KNOWS
            """);
        List<SchemaCommand> schemaCommands =
                List.of(new RelationshipEndpointLabel("KnowsEndsAtPerson", "KNOWS", "Person", EndpointType.END, false));
        var singleWorker = new org.neo4j.batchimport.api.Configuration.Overridden(DEFAULT) {
            @Override
            public int maxNumberOfWorkerThreads() {
                return 1;
            }
        };

        ConstraintViolationCollector collector = new ConstraintViolationCollector();
        try (CsvInput csvInput = new CsvInput(
                data(nodeFile),
                defaultFormatNodeFileHeader(),
                data(relFile),
                defaultFormatRelationshipFileHeader(),
                ResolvedSchemaCommands.of(schemaCommands),
                IdType.INTEGER,
                Configuration.COMMAS.toBuilder()
                        .withBufferSize(DEFAULT_BUFFER_SIZE_IF_RESUMABLE)
                        .build(),
                true,
                CsvInput.NO_MONITOR,
                new Groups(),
                INSTANCE)) {
            runResumableImport(
                    singleFileGroup(nodeFile),
                    singleWorker,
                    csvInput,
                    NodeIdRange.fromNumRanges(4, 2),
                    NO_MONITOR,
                    collector);
        }

        assertThat(collector.entityViolations()).isEmpty();
        assertThat(collector.relationshipViolations())
                .as("the relationship satisfies the endpoint label constraint")
                .isEmpty();

        try (Stores stores = openStartedStores()) {
            assertThat(stores.countsStore.nodeCount(ANY_LABEL, NULL_CONTEXT)).isEqualTo(4);
            assertThat(stores.countsStore.relationshipCount(ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL, NULL_CONTEXT))
                    .as("the constraint-satisfying relationship is imported")
                    .isOne();
        }
    }

    @Test
    void
            shouldDeleteAndReportCrossRangeRelationshipViolatingEndpointshouldDeleteRelationshipThatIsBothUniquenessViolatorAndAttachedToViolatingNodeLabelConstraint()
                    throws IOException {
        // The END endpoint (node 4, internal id 3) lives in a later range than the relationship and does NOT carry the
        // required label, so the violation can only be detected once that node is written - on the range's final pass.
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
            :ID,:LABEL,name
            1,Person,Alice
            2,Person,Bob
            3,Person,Carol
            4,Robot,Dave
            """);
        Path relFile = directory.file("relationships.csv");
        Files.writeString(relFile, """
            :START_ID,:END_ID,:TYPE
            1,4,KNOWS
            """);
        List<SchemaCommand> schemaCommands =
                List.of(new RelationshipEndpointLabel("KnowsEndsAtPerson", "KNOWS", "Person", EndpointType.END, false));
        var singleWorker = new org.neo4j.batchimport.api.Configuration.Overridden(DEFAULT) {
            @Override
            public int maxNumberOfWorkerThreads() {
                return 1;
            }
        };

        ConstraintViolationCollector collector = new ConstraintViolationCollector();
        try (CsvInput csvInput = new CsvInput(
                data(nodeFile),
                defaultFormatNodeFileHeader(),
                data(relFile),
                defaultFormatRelationshipFileHeader(),
                ResolvedSchemaCommands.of(schemaCommands),
                IdType.INTEGER,
                Configuration.COMMAS.toBuilder()
                        .withBufferSize(DEFAULT_BUFFER_SIZE_IF_RESUMABLE)
                        .build(),
                true,
                CsvInput.NO_MONITOR,
                new Groups(),
                INSTANCE)) {
            runResumableImport(
                    singleFileGroup(nodeFile),
                    singleWorker,
                    csvInput,
                    NodeIdRange.fromNumRanges(4, 2),
                    NO_MONITOR,
                    collector);
        }

        assertThat(collector.entityViolations())
                .as("no node violates a constraint")
                .isEmpty();
        assertThat(collector.relationshipViolations())
                .as("the cross-range relationship violating the endpoint label constraint is reported")
                .singleElement()
                .satisfies(violation -> {
                    assertThat(violation.type()).isEqualTo("KNOWS");
                    assertThat(violation.startId()).isEqualTo(0L);
                    assertThat(violation.endId()).isEqualTo(3L);
                });

        try (Stores stores = openStartedStores()) {
            assertThat(stores.countsStore.nodeCount(ANY_LABEL, NULL_CONTEXT))
                    .as("all nodes are kept; only the violating relationship is removed")
                    .isEqualTo(4);
            assertThat(stores.countsStore.relationshipCount(ANY_LABEL, ANY_RELATIONSHIP_TYPE, ANY_LABEL, NULL_CONTEXT))
                    .as("the endpoint-label violating relationship is deleted")
                    .isZero();
        }
    }

    @Test
    void shouldGenerateDefaultValuesFromTypeConstraints() throws IOException {
        // given
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
         id:ID,:LABEL,prop
         0,Thing,present
         1,Thing,
         """);
        Path relationshipFile = directory.file("relationships.csv");
        Files.writeString(relationshipFile, """
             :START_ID,:END_ID,:TYPE,id:long,prop
             0,1,KNOWS,2,present
             1,0,KNOWS,3,
             """);
        var nodePropertyTypeConstraint = new NodePropertyType(
                "PropIsStringNode",
                "Thing",
                "prop",
                PropertyTypeSet.of(SchemaValueType.STRING),
                new DefaultValue.Constant(Values.stringValue("default")),
                true,
                false);
        var relationshipPropertyTypeConstraint = new RelationshipPropertyType(
                "PropIsStringRel",
                "KNOWS",
                "prop",
                PropertyTypeSet.of(SchemaValueType.STRING),
                new DefaultValue.Constant(Values.stringValue("default")),
                true,
                false);
        // when
        try (CsvInput csvInput = new CsvInput(
                data(nodeFile),
                defaultFormatNodeFileHeader(),
                data(relationshipFile),
                defaultFormatRelationshipFileHeader(),
                ResolvedSchemaCommands.of(List.of(nodePropertyTypeConstraint, relationshipPropertyTypeConstraint)),
                IdType.INTEGER,
                Configuration.COMMAS.toBuilder()
                        .withBufferSize(DEFAULT_BUFFER_SIZE_IF_RESUMABLE)
                        .build(),
                true,
                CsvInput.NO_MONITOR,
                new Groups(),
                INSTANCE)) {
            runResumableImport(
                    singleFileGroup(nodeFile),
                    DEFAULT,
                    csvInput,
                    NodeIdRange.fromNumRanges(2, 1),
                    NO_MONITOR,
                    Collector.STRICT);
        }
        // then
        try (Stores stores = openStartedStores()) {
            stores.reloadSchemaCacheUnchecked();
            TokenHolders tokens = stores.loadTokens(NULL_CONTEXT);
            int propKeyId = tokens.propertyForName("prop");
            int idPropKeyId = tokens.propertyForName("id");
            BlockCursorFactory cursorFactory = new BlockCursorFactory(stores, NO_TRACER, NO_TRACING);
            try (var cursors = new BlockCachedStoreCursors(stores, NULL_CONTEXT);
                    var nodeCursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, cursors, INSTANCE);
                    var relationshipCursor =
                            cursorFactory.allocateRelationshipScanCursor(NULL_CONTEXT, cursors, INSTANCE);
                    var propertyCursor = cursorFactory.allocatePropertyCursor(NULL_CONTEXT, cursors, INSTANCE)) {
                Map<Long, String> nodeState =
                        collectIdAndPropertyValue(nodeCursor, propertyCursor, idPropKeyId, propKeyId);
                Map<Long, String> relationshipState =
                        collectIdAndPropertyValue(relationshipCursor, propertyCursor, idPropKeyId, propKeyId);
                assertThat(nodeState).isEqualTo(Map.of(0L, "present", 1L, "default"));
                assertThat(relationshipState).isEqualTo(Map.of(2L, "present", 3L, "default"));
            }
        }
    }

    @Test
    void shouldDetectConflictingDefaultValuesFromTypeConstraints() throws IOException {
        // given
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
         id:ID,:LABEL
         0,Thing;OtherThing
         """);
        Path relationshipFile = directory.file("relationships.csv");
        Files.writeString(relationshipFile, """
             :START_ID,:END_ID,:TYPE
             """);
        var nodePropertyTypeConstraint = new NodePropertyType(
                "PropIsStringNode",
                "Thing",
                "prop",
                PropertyTypeSet.of(SchemaValueType.STRING),
                new DefaultValue.Constant(Values.stringValue("default")),
                true,
                false);
        var nodePropertyTypeConstraint2 = new NodePropertyType(
                "PropIsStringNode2",
                "OtherThing",
                "prop",
                PropertyTypeSet.of(SchemaValueType.STRING),
                new DefaultValue.Constant(Values.stringValue("default2")),
                true,
                false);
        // when
        Collector collector = mock(Collector.class);
        try (CsvInput csvInput = new CsvInput(
                data(nodeFile),
                defaultFormatNodeFileHeader(),
                data(relationshipFile),
                defaultFormatRelationshipFileHeader(),
                ResolvedSchemaCommands.of(List.of(nodePropertyTypeConstraint, nodePropertyTypeConstraint2)),
                IdType.INTEGER,
                Configuration.COMMAS.toBuilder()
                        .withBufferSize(DEFAULT_BUFFER_SIZE_IF_RESUMABLE)
                        .build(),
                true,
                CsvInput.NO_MONITOR,
                new Groups(),
                INSTANCE)) {
            runResumableImport(
                    singleFileGroup(nodeFile),
                    DEFAULT,
                    csvInput,
                    NodeIdRange.fromNumRanges(2, 1),
                    NO_MONITOR,
                    collector);
        }

        // then
        verify(collector)
                .collectEntityViolatingConstraint(
                        eq(0L), anyLong(), any(), any(), eq(EntityType.NODE), any(), anyLong());
    }

    @Test
    void shouldSatisfyPropertyExistenceConstraintsWithDefaultValues() throws IOException {
        // given
        // node 2 gets its default from Thing, which satisfies the existence constraint on Other
        // node 3 has no label with a default for prop, so it still violates the existence constraint on Other
        Path nodeFile = directory.file("nodes.csv");
        Files.writeString(nodeFile, """
         id:ID,:LABEL,prop
         0,Thing,present
         1,Thing,
         2,Thing;Other,
         3,Other,
         """);
        Path relationshipFile = directory.file("relationships.csv");
        Files.writeString(relationshipFile, """
             :START_ID,:END_ID,:TYPE,id:long,prop
             0,1,KNOWS,4,present
             1,0,KNOWS,5,
             """);
        List<SchemaCommand> schemaCommands = List.of(
                new NodeExistence("ThingPropExists", "Thing", "prop", true, false),
                new NodeExistence("OtherPropExists", "Other", "prop", true, false),
                new NodePropertyType(
                        "PropIsStringNode",
                        "Thing",
                        "prop",
                        PropertyTypeSet.of(SchemaValueType.STRING),
                        new DefaultValue.Constant(Values.stringValue("default")),
                        true,
                        false),
                new RelationshipExistence("KnowsPropExists", "KNOWS", "prop", true, false),
                new RelationshipPropertyType(
                        "PropIsStringRel",
                        "KNOWS",
                        "prop",
                        PropertyTypeSet.of(SchemaValueType.STRING),
                        new DefaultValue.Constant(Values.stringValue("default")),
                        true,
                        false));

        // when
        ConstraintViolationCollector collector = new ConstraintViolationCollector();
        try (CsvInput csvInput = new CsvInput(
                data(nodeFile),
                defaultFormatNodeFileHeader(),
                data(relationshipFile),
                defaultFormatRelationshipFileHeader(),
                ResolvedSchemaCommands.of(schemaCommands),
                IdType.INTEGER,
                Configuration.COMMAS.toBuilder()
                        .withBufferSize(DEFAULT_BUFFER_SIZE_IF_RESUMABLE)
                        .build(),
                true,
                CsvInput.NO_MONITOR,
                new Groups(),
                INSTANCE)) {
            runResumableImport(
                    singleFileGroup(nodeFile),
                    DEFAULT,
                    csvInput,
                    NodeIdRange.fromNumRanges(4, 1),
                    NO_MONITOR,
                    collector);
        }

        // then
        assertThat(collector.relationshipViolations()).isEmpty();
        assertThat(collector.entityViolations()).singleElement().satisfies(violation -> {
            assertThat(violation.id()).isEqualTo(3L);
            assertThat(violation.constraintDescription()).contains("property existence constraint");
            assertThat(violation.entityType()).isEqualTo(EntityType.NODE);
        });
        try (Stores stores = openStartedStores()) {
            stores.reloadSchemaCacheUnchecked();
            TokenHolders tokens = stores.loadTokens(NULL_CONTEXT);
            int propKeyId = tokens.propertyForName("prop");
            int idPropKeyId = tokens.propertyForName("id");
            BlockCursorFactory cursorFactory = new BlockCursorFactory(stores, NO_TRACER, NO_TRACING);
            try (var cursors = new BlockCachedStoreCursors(stores, NULL_CONTEXT);
                    var nodeCursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, cursors, INSTANCE);
                    var relationshipCursor =
                            cursorFactory.allocateRelationshipScanCursor(NULL_CONTEXT, cursors, INSTANCE);
                    var propertyCursor = cursorFactory.allocatePropertyCursor(NULL_CONTEXT, cursors, INSTANCE)) {
                Map<Long, String> nodeState =
                        collectIdAndPropertyValue(nodeCursor, propertyCursor, idPropKeyId, propKeyId);
                Map<Long, String> relationshipState =
                        collectIdAndPropertyValue(relationshipCursor, propertyCursor, idPropKeyId, propKeyId);
                assertThat(nodeState).isEqualTo(Map.of(0L, "present", 1L, "default", 2L, "default"));
                assertThat(relationshipState).isEqualTo(Map.of(4L, "present", 5L, "default"));
            }
        }
    }

    private static Map<Long, String> collectIdAndPropertyValue(
            StorageEntityScanCursor<?> entityCursor,
            BlockPropertyCursor propertyCursor,
            int idPropKeyId,
            int propKeyId) {
        Map<Long, String> result = new HashMap<>();
        entityCursor.scan();
        while (entityCursor.next()) {
            entityCursor.properties(propertyCursor, PropertySelection.ALL_PROPERTIES);
            Long idValue = null;
            String propValue = null;
            while (propertyCursor.next()) {
                if (propertyCursor.propertyKey() == idPropKeyId) {
                    idValue = ((NumberValue) propertyCursor.propertyValue()).longValue();
                } else if (propertyCursor.propertyKey() == propKeyId) {
                    propValue = ((TextValue) propertyCursor.propertyValue()).stringValue();
                }
            }
            Preconditions.checkState(idValue != null, "id property not found");
            Preconditions.checkState(propValue != null, "prop property not found");
            result.put(idValue, propValue);
        }
        return result;
    }

    /**
     * A {@link Collector} that records the constraint-violation callbacks so tests can assert on their exact arguments.
     * The importer reports violations from its worker threads ({@code StoreWritingStep-N}), so the backing lists are
     * {@link CopyOnWriteArrayList}.
     */
    private static final class ConstraintViolationCollector extends Collector.Adapter {
        record EntityViolation(
                Object id,
                long actualId,
                Map<String, Object> properties,
                String constraintDescription,
                EntityType entityType,
                String source,
                long lineNumber) {}

        record RelationshipViolation(
                Map<String, Object> properties,
                String constraintDescription,
                Object startId,
                Group startIdGroup,
                String type,
                Object endId,
                Group endIdGroup,
                String source,
                long lineNumber) {}

        record BadRelationship(Object startId, Object type, Object endId, Object specificValue) {}

        private final List<EntityViolation> entityViolations = new CopyOnWriteArrayList<>();
        private final List<RelationshipViolation> relationshipViolations = new CopyOnWriteArrayList<>();
        private final List<BadRelationship> badRelationships = new CopyOnWriteArrayList<>();

        @Override
        public void collectEntityViolatingConstraint(
                Object id,
                long actualId,
                Map<String, Object> properties,
                String constraintDescription,
                EntityType entityType,
                String source,
                long lineNumber) {
            entityViolations.add(new EntityViolation(
                    id, actualId, Map.copyOf(properties), constraintDescription, entityType, source, lineNumber));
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
                String source,
                long lineNumber) {
            relationshipViolations.add(new RelationshipViolation(
                    Map.copyOf(properties),
                    constraintDescription,
                    startId,
                    startIdGroup,
                    type,
                    endId,
                    endIdGroup,
                    source,
                    lineNumber));
        }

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
            badRelationships.add(new BadRelationship(startId, type, endId, specificValue));
        }

        List<EntityViolation> entityViolations() {
            return entityViolations;
        }

        List<RelationshipViolation> relationshipViolations() {
            return relationshipViolations;
        }

        List<BadRelationship> badRelationships() {
            return badRelationships;
        }
    }

    /** Records every {@link Monitor#percentageCompleted(int)} call so progress reporting can be asserted on. */
    @Test
    void shouldNotifyMonitorOfRamBudgetNodesPerRangeOnce() throws IOException {
        int nodeCount = 12;
        StringBuilder csvContent = new StringBuilder(":ID,:LABEL,name\n");
        for (int i = 0; i < nodeCount; i++) {
            csvContent.append(String.format("%d,Range%d,node%d%n", i, i / 4, i));
        }
        Path nodeFile = Files.writeString(directory.file("nodes.csv"), csvContent.toString());

        RecordingResumableStateAccessor resumableStateWrite = new RecordingResumableStateAccessor();
        try (CsvInput csvInput = nodeInput(data(nodeFile))) {
            // null nodeIdRange exercises the real calculateNumberOfNodesPerRange path instead of the
            // @VisibleForTesting fixed-range overload.
            runResumableImport(singleFileGroup(nodeFile), DEFAULT, csvInput, null, resumableStateWrite);
        }

        assertThat(resumableStateWrite.nodesPerRange)
                .as("persistNodesPerRange called exactly once")
                .hasSize(1);
        assertThat(resumableStateWrite.nodesPerRange.getFirst()).isPositive();
    }

    @Test
    void shouldNotifyMonitorOfForcedNodesPerRange() throws IOException {
        int forcedRanges = 3;
        var largeNodeFile = writeLargeNodeFile(directory.file("large-nodes.csv"));
        Path nodeFile = largeNodeFile.file();

        org.neo4j.batchimport.api.Configuration forcedRangesConfig =
                new org.neo4j.batchimport.api.Configuration.Overridden(DEFAULT) {
                    @Override
                    public int forcedNumberOfNodeIdRanges() {
                        return forcedRanges;
                    }
                };

        RecordingResumableStateAccessor stateWriter = new RecordingResumableStateAccessor();
        // The file is past the ~1 MiB sampling budget, so the node estimate comes from extrapolated sampling;
        // the notified nodes-per-range must match ranges derived from that estimate, not from the raw row count.
        try (CsvInput csvInput = nodeInput(data(nodeFile))) {
            long estimatedNodes = importerLogic(singleFileGroup(nodeFile), forcedRangesConfig, csvInput)
                    .validateAndEstimate()
                    .numberOfNodes();
            runResumableImport(singleFileGroup(nodeFile), forcedRangesConfig, csvInput, null, stateWriter);

            long expectedNodesPerRange =
                    NodeIdRange.fromNumRanges(estimatedNodes, forcedRanges).numNodesPerRange();
            assertThat(stateWriter.nodesPerRange).containsExactly(expectedNodesPerRange);
        }
    }

    /**
     * Records every {@link Monitor#percentageCompleted(int)} call so progress reporting can be asserted on.
     */
    private static final class RecordingMonitor implements Monitor {
        private final List<Integer> percentages = new ArrayList<>();
        private final List<Boolean> completedResults = new ArrayList<>();

        @Override
        public synchronized void percentageCompleted(int percentage) {
            percentages.add(percentage);
        }

        @Override
        public synchronized void completed(boolean success) {
            completedResults.add(success);
        }
    }

    /**
     * Records every {@link ResumableStateAccessor#persistNodesPerRange(long)} call so range sizing can be asserted on.
     */
    private static final class RecordingResumableStateAccessor implements ResumableStateAccessor {
        private final List<Long> nodesPerRange = new ArrayList<>();

        @Override
        public synchronized void persistNodesPerRange(long nodesPerRange) {
            this.nodesPerRange.add(nodesPerRange);
        }

        @Override
        public long lastNodesPerRange() {
            //  Don't dictate a persisted value, so the importer always calculates it from the node count and forced
            //  range count.
            return NO_PREVIOUS_NODES_PER_RANGE;
        }

        @Override
        public void writeCheckpoint(ResumableStateData resumableStateData) {}

        @Override
        public DataInputStream lastCheckpoint() {
            return null;
        }

        @Override
        public Duration resumableImportCheckpointInterval() {
            return Duration.ofSeconds(0);
        }
    }

    private static void assertReachesFullProgress(RecordingMonitor monitor) {
        assertThat(monitor.percentages).as("at least one progress update").isNotEmpty();
        assertThat(monitor.percentages)
                .as("progress is monotonically non-decreasing")
                .isSorted();
        assertThat(monitor.percentages).allSatisfy(p -> assertThat(p).isBetween(0, 100));
        assertThat(monitor.percentages).as("progress reaches 100%").last().isEqualTo(100);
    }

    /**
     * Records, in order, the phase-start and progress events of every top-level progress bar, so the sequencing of the
     * textual progress bars (which bars exist and whether one completes before the next starts) can be asserted on.
     */
    private static final class RecordingProgressMonitorFactory extends ProgressMonitorFactory {
        private static final int RESOLUTION = 1_000;

        private record Event(String phase, int percentage) {}

        private final List<Event> events = new CopyOnWriteArrayList<>();

        @Override
        protected Indicator newIndicator(String process, IndicatorListener listener) {
            return new Indicator(RESOLUTION) {
                @Override
                public void startProcess(long totalCount) {
                    events.add(new Event(process, 0));
                }

                @Override
                protected void progress(int from, int to) {
                    events.add(new Event(process, to * 100 / RESOLUTION));
                }
            };
        }

        long startsOf(String phase) {
            return events.stream()
                    .filter(event -> event.phase().equals(phase) && event.percentage() == 0)
                    .count();
        }

        void assertPhasesCompleteBeforeNextStarts(String... phases) {
            for (int i = 0; i + 1 < phases.length; i++) {
                String earlier = phases[i];
                String later = phases[i + 1];
                int lastEarlier = -1;
                int firstLaterStart = -1;
                for (int j = 0; j < events.size(); j++) {
                    Event event = events.get(j);
                    if (event.phase().equals(earlier)) {
                        lastEarlier = j;
                    }
                    if (firstLaterStart < 0 && event.phase().equals(later) && event.percentage() == 0) {
                        firstLaterStart = j;
                    }
                }
                assertThat(lastEarlier)
                        .as("phase '%s' should be reported", earlier)
                        .isGreaterThanOrEqualTo(0);
                assertThat(firstLaterStart)
                        .as("phase '%s' should be reported", later)
                        .isGreaterThanOrEqualTo(0);
                assertThat(events.get(lastEarlier).percentage())
                        .as("phase '%s' should reach 100%% before '%s' starts", earlier, later)
                        .isEqualTo(100);
                assertThat(lastEarlier)
                        .as(
                                "phase '%s' should fully complete before '%s' starts (no interleaved progress)",
                                earlier, later)
                        .isLessThan(firstLaterStart);
            }
        }
    }

    /** Collects the {@code name} property of every node in {@code [0, nodeHighId)} present in the store. */
    private List<String> readNodeNames(Stores stores, int nodeHighId) {
        var tokenHolders = stores.loadTokens(NULL_CONTEXT);
        int nameKey = tokenHolders.propertyForName("name");
        List<String> names = new ArrayList<>();
        BlockCursorFactory cursorFactory = new BlockCursorFactory(stores, NO_TRACER, NO_TRACING);
        try (BlockCachedStoreCursors storeCursors = new BlockCachedStoreCursors(stores, NULL_CONTEXT);
                BlockNodeCursor nodeCursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                BlockPropertyCursor propertyCursor =
                        cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            for (int nodeId = 0; nodeId < nodeHighId; nodeId++) {
                nodeCursor.single(nodeId);
                if (!nodeCursor.next()) {
                    continue;
                }
                nodeCursor.properties(propertyCursor, PropertySelection.ALL_PROPERTIES);
                while (propertyCursor.next()) {
                    if (propertyCursor.propertyKey() == nameKey) {
                        names.add((String) propertyCursor.propertyValue().asObject());
                    }
                }
            }
        }
        return names;
    }

    /** Maps the {@code name} property of every node in {@code [0, nodeHighId)} present in the store to its label ids. */
    private Map<String, int[]> readNodeLabelsByName(Stores stores, int nodeHighId) {
        var tokenHolders = stores.loadTokens(NULL_CONTEXT);
        int nameKey = tokenHolders.propertyForName("name");
        Map<String, int[]> labelsByName = new HashMap<>();
        BlockCursorFactory cursorFactory = new BlockCursorFactory(stores, NO_TRACER, NO_TRACING);
        try (BlockCachedStoreCursors storeCursors = new BlockCachedStoreCursors(stores, NULL_CONTEXT);
                BlockNodeCursor nodeCursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE);
                BlockPropertyCursor propertyCursor =
                        cursorFactory.allocatePropertyCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            for (int nodeId = 0; nodeId < nodeHighId; nodeId++) {
                nodeCursor.single(nodeId);
                if (!nodeCursor.next()) {
                    continue;
                }
                int[] labels = nodeCursor.labels();
                nodeCursor.properties(propertyCursor, PropertySelection.ALL_PROPERTIES);
                while (propertyCursor.next()) {
                    if (propertyCursor.propertyKey() == nameKey) {
                        labelsByName.put((String) propertyCursor.propertyValue().asObject(), labels);
                    }
                }
            }
        }
        return labelsByName;
    }

    /**
     * Integer-id node {@link CsvInput} that skips data sampling and reports fixed estimates.
     */
    private CsvInput sampleDisabledNodeInput(Iterable<DataFactory> nodeData, int knownNodeCount) {
        return sampleDisabledNodeInput(nodeData, IdType.INTEGER, knownNodeCount);
    }

    private CsvInput sampleDisabledNodeInput(Iterable<DataFactory> nodeData, IdType idType, int knownNodeCount) {
        return SamplingDisabledCsvInputs.create(nodeData, Iterables.iterable(), idType, knownNodeCount);
    }

    private void runResumableImport(
            Map<Set<String>, List<FileGroup>> nodeFileGroups, CsvInput csvInput, NodeIdRange nodeIdRange)
            throws IOException {
        runResumableImport(nodeFileGroups, csvInput, nodeIdRange, NO_MONITOR);
    }

    private void runResumableImport(
            Map<Set<String>, List<FileGroup>> nodeFileGroups,
            CsvInput csvInput,
            NodeIdRange nodeIdRange,
            Monitor monitor)
            throws IOException {
        runResumableImport(nodeFileGroups, DEFAULT, csvInput, nodeIdRange, monitor, EMPTY);
    }

    private void runResumableImport(
            Map<Set<String>, List<FileGroup>> nodeFileGroups,
            org.neo4j.batchimport.api.Configuration importConfiguration,
            CsvInput csvInput,
            NodeIdRange nodeIdRange,
            ResumableStateAccessor resumableStateAccessor)
            throws IOException {
        runResumableImport(
                nodeFileGroups,
                importConfiguration,
                csvInput,
                nodeIdRange,
                NO_MONITOR,
                Collector.EMPTY,
                resumableStateAccessor);
    }

    private void runResumableImport(
            Map<Set<String>, List<FileGroup>> nodeFileGroups,
            org.neo4j.batchimport.api.Configuration importConfiguration,
            CsvInput csvInput,
            NodeIdRange nodeIdRange,
            Monitor monitor,
            Collector collector)
            throws IOException {
        runResumableImport(
                nodeFileGroups,
                importConfiguration,
                csvInput,
                nodeIdRange,
                monitor,
                collector,
                ResumableStateAccessor.NOOP);
    }

    private void runResumableImport(
            Map<Set<String>, List<FileGroup>> nodeFileGroups,
            org.neo4j.batchimport.api.Configuration importConfiguration,
            CsvInput csvInput,
            NodeIdRange nodeIdRange,
            Monitor monitor,
            Collector collector,
            ResumableStateAccessor resumableStateAccessor)
            throws IOException {
        runResumableImport(
                nodeFileGroups,
                importConfiguration,
                csvInput,
                nodeIdRange,
                monitor,
                collector,
                ProgressMonitorFactory.textual(new PrintStream(OutputStream.nullOutputStream()), true, 10, 5, 20),
                resumableStateAccessor);
    }

    private void runResumableImport(
            Map<Set<String>, List<FileGroup>> nodeFileGroups,
            Map<String, List<FileGroup>> relationshipFileGroups,
            org.neo4j.batchimport.api.Configuration importConfiguration,
            CsvInput csvInput,
            NodeIdRange nodeIdRange,
            Monitor monitor,
            Collector collector)
            throws IOException {
        ResumableBlockImporterLogic importerLogic = importerLogic(
                nodeFileGroups,
                relationshipFileGroups,
                importConfiguration,
                csvInput,
                monitor,
                collector,
                ProgressMonitorFactory.textual(new PrintStream(OutputStream.nullOutputStream()), true, 10, 5, 20),
                ResumableStateAccessor.NOOP);
        runImport(importerLogic, nodeIdRange);
    }

    private void runResumableImport(
            Map<Set<String>, List<FileGroup>> nodeFileGroups,
            org.neo4j.batchimport.api.Configuration importConfiguration,
            CsvInput csvInput,
            NodeIdRange nodeIdRange,
            Monitor monitor,
            Collector collector,
            ProgressMonitorFactory progressFactory,
            ResumableStateAccessor resumableStateAccessor)
            throws IOException {
        ResumableBlockImporterLogic importerLogic = importerLogic(
                nodeFileGroups,
                Map.of(),
                importConfiguration,
                csvInput,
                monitor,
                collector,
                progressFactory,
                resumableStateAccessor);
        runImport(importerLogic, nodeIdRange);
    }

    // null range => let the importer derive ranges from estimates; otherwise use the injected range.
    private static void runImport(ResumableBlockImporterLogic importerLogic, NodeIdRange nodeIdRange)
            throws IOException {
        if (nodeIdRange == null) {
            importerLogic.run();
        } else {
            importerLogic.run(nodeIdRange.numNodesPerRange());
        }
    }

    private ResumableBlockImporterLogic importerLogic(
            Map<Set<String>, List<FileGroup>> nodeFileGroups,
            org.neo4j.batchimport.api.Configuration importConfiguration,
            CsvInput csvInput)
            throws IOException {
        return importerLogic(nodeFileGroups, Map.of(), importConfiguration, csvInput);
    }

    private ResumableBlockImporterLogic importerLogic(
            Map<Set<String>, List<FileGroup>> nodeFileGroups,
            Map<String, List<FileGroup>> relationshipFileGroups,
            org.neo4j.batchimport.api.Configuration importConfiguration,
            CsvInput csvInput)
            throws IOException {
        return importerLogic(
                nodeFileGroups,
                relationshipFileGroups,
                importConfiguration,
                csvInput,
                NO_MONITOR,
                EMPTY,
                ProgressMonitorFactory.textual(new PrintStream(OutputStream.nullOutputStream()), true, 10, 5, 20),
                ResumableStateAccessor.NOOP);
    }

    private ResumableBlockImporterLogic importerLogic(
            Map<Set<String>, List<FileGroup>> nodeFileGroups,
            Map<String, List<FileGroup>> relationshipFileGroups,
            org.neo4j.batchimport.api.Configuration importConfiguration,
            CsvInput csvInput,
            Monitor monitor,
            Collector collector,
            ProgressMonitorFactory progressFactory,
            ResumableStateAccessor resumableStateAccessor)
            throws IOException {
        return new ResumableBlockImporterLogic(
                layout,
                fs,
                jobScheduler,
                dbConfig,
                PageCacheTracer.NULL,
                NULL_CONTEXT_FACTORY,
                new org.neo4j.batchimport.api.Configuration.Overridden(importConfiguration) {
                    @Override
                    public int intermediaryBufferSize() {
                        return (int) kibiBytes(100);
                    }
                },
                new IndexImporterFactoryImpl(),
                NullLogService.getInstance(),
                new PrintStream(OutputStream.nullOutputStream()),
                progressFactory,
                false,
                collector,
                INSTANCE,
                BlockStoreVersions.INSTANCE,
                monitor,
                resumableStateAccessor,
                LogFilesInitializer.NULL,
                logMetadataProvider,
                EMPTY_CREATION_OPTIONS,
                ENCODING,
                nodeFileGroups,
                relationshipFileGroups,
                new DefaultIndexProvidersAccess(
                        new BlockStorageEngineFactory(),
                        fs,
                        dbConfig,
                        jobScheduler,
                        NullLogService.getInstance(),
                        PageCacheTracer.NULL,
                        NULL_CONTEXT_FACTORY),
                csvInput,
                BlockImportLogicHelpers.resolvedSchemaCommandsForEmptyStore(csvInput.schemaCommandSource()),
                csvInput.headerExtractor());
    }

    private Stores openStartedStores() throws IOException {
        Stores stores = Stores.blockStores(fs, layout, pageCache, BlockStoreVersions.INSTANCE, logMetadataProvider)
                .build();
        stores.start();
        return stores;
    }

    /** Integer-id node {@link CsvInput} carrying resolved schema commands (constraints/indexes) for valid data. */
    private CsvInput schemaNodeInput(Iterable<DataFactory> nodeData, List<SchemaCommand> schemaCommands) {
        return new CsvInput(
                nodeData,
                defaultFormatNodeFileHeader(),
                Iterables.iterable(),
                defaultFormatRelationshipFileHeader(),
                ResolvedSchemaCommands.of(schemaCommands),
                IdType.INTEGER,
                Configuration.COMMAS.toBuilder()
                        .withBufferSize(DEFAULT_BUFFER_SIZE_IF_RESUMABLE)
                        .build(),
                true,
                CsvInput.NO_MONITOR,
                new Groups(),
                INSTANCE);
    }

    private boolean nodeExists(Stores stores, long nodeId) {
        BlockCursorFactory cursorFactory = new BlockCursorFactory(stores, NO_TRACER, NO_TRACING);
        try (BlockCachedStoreCursors storeCursors = new BlockCachedStoreCursors(stores, NULL_CONTEXT);
                BlockNodeCursor nodeCursor = cursorFactory.allocateNodeCursor(NULL_CONTEXT, storeCursors, INSTANCE)) {
            nodeCursor.single(nodeId);
            return nodeCursor.next();
        }
    }
}
