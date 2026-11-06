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
import static org.assertj.core.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.neo4j.batchimport.api.Configuration.DEFAULT;
import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.csv.reader.Configuration.COMMAS;
import static org.neo4j.internal.batchimport.input.InputEntityDecorators.NO_DECORATOR;
import static org.neo4j.io.ByteUnit.kibiBytes;
import static org.neo4j.io.ByteUnit.mebiBytes;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;
import static org.neo4j.kernel.DatabaseCreationOptions.EMPTY_CREATION_OPTIONS;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import org.eclipse.collections.api.factory.Sets;
import org.eclipse.collections.api.factory.primitive.IntObjectMaps;
import org.eclipse.collections.api.factory.primitive.ObjectIntMaps;
import org.eclipse.collections.api.map.primitive.MutableObjectIntMap;
import org.eclipse.collections.api.map.primitive.ObjectIntMap;
import org.eclipse.collections.api.set.MutableSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.batchimport.api.Configuration.Overridden;
import org.neo4j.batchimport.api.DetailedProgressReportBase;
import org.neo4j.batchimport.api.ResumableStateAccessor;
import org.neo4j.batchimport.api.input.ApplicationMode;
import org.neo4j.batchimport.api.input.Collector;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.batchimport.api.input.RelationshipsIRPhase;
import org.neo4j.batchimport.api.input.ResumableStateData.ResumableStateDataBuilder;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.pagecache.ConfigurableIOBufferFactory;
import org.neo4j.internal.batchimport.cache.idmapping.IdMapper;
import org.neo4j.internal.batchimport.cache.idmapping.IdMapper.Getter;
import org.neo4j.internal.batchimport.cache.idmapping.IdMappers;
import org.neo4j.internal.batchimport.cache.idmapping.cuckoo.KeyCollisionException;
import org.neo4j.internal.batchimport.input.Groups;
import org.neo4j.internal.batchimport.input.csv.CsvInput;
import org.neo4j.internal.batchimport.input.csv.DataFactories;
import org.neo4j.internal.batchimport.input.csv.DataFactory;
import org.neo4j.internal.blockformat.BlockCommandReaderFactory;
import org.neo4j.internal.blockformat.BlockConstants;
import org.neo4j.internal.blockformat.BlockDatabaseLayout;
import org.neo4j.internal.blockformat.BlockStoreVersions;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.importer.EntitiesToImportLater.InputProperty;
import org.neo4j.internal.blockformat.importer.ImportFilesDataManager.RangedFileType;
import org.neo4j.internal.blockformat.importer.PropertiesEncoder.EncodedProperties;
import org.neo4j.internal.blockformat.importer.RelationshipsIR.RelationshipsHandler;
import org.neo4j.internal.helpers.collection.Iterables;
import org.neo4j.internal.helpers.progress.ProgressListener;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.impl.muninn.MuninnPageCache;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.storageengine.api.LogMetadataProviderImpl;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.scheduler.ThreadPoolJobScheduler;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.token.api.TokenConstants;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;
import org.neo4j.wal.EmptyLogTailMetadata;

@TestDirectoryExtension
@RandomSupportExtension
class RelationshipsIRTest {

    @Inject
    private TestDirectory directory;

    @Inject
    private FileSystemAbstraction fs;

    @Inject
    private RandomSupport random;

    private ImportFilesDataManager filesDataManager;

    private Config dbConfig;

    private LogMetadataProviderImpl logMetadataProvider;

    private BlockDatabaseLayout layout;

    @BeforeEach
    void setup() {
        filesDataManager = ImportFilesDataManager.create(fs, directory.homePath());
        dbConfig = Config.defaults();
        logMetadataProvider = new LogMetadataProviderImpl(new EmptyLogTailMetadata(dbConfig));
        layout = BlockDatabaseLayout.of(Neo4jLayout.of(directory.homePath()), DEFAULT_DATABASE_NAME);
    }

    @Test
    void singlePropertySingleWorker() throws IOException {
        var relFile = Files.writeString(directory.file("relationships.csv"), """
            :START_ID,:END_ID,:TYPE,prop:String
            1,0,KNOWS,foo
            1,2,LIKES,bar
            2,3,LOVES,baz
            """);

        var nodeIdRange = NodeIdRange.fromNumRanges(4, 1);
        try (var relationships = generateIRs(data(relFile), nodeIdRange, 1)) {
            assertRelationships(
                    relationships,
                    new Relationship(1, 0, 0, property(0, "foo")),
                    new Relationship(1, 1, 2, property(0, "bar")),
                    new Relationship(2, 2, 3, property(0, "baz")));
        }

        assertEmptyTokenStores();
    }

    @Test
    void propertiesAcrossRangeBoundariesSingleWorker() throws IOException {
        int relCount = 10000;
        var relFile = directory.file("relationships.csv");
        var expectedRelationships = Sets.mutable.<Relationship>empty();
        try (var output = new PrintStream(fs.openAsOutputStream(relFile, true))) {
            output.println(":START_ID,:END_ID,:TYPE,prop:boolean");
            for (int i = 0; i < relCount; i++) {
                long endId = i + 1;
                var property = random.nextBoolean();
                output.printf("%d,%d,KNOWS,%s%n", i, endId, property);

                expectedRelationships.add(new Relationship(i, 0, endId, property(0, property)));
            }
        }

        var nodeIdRange = NodeIdRange.fromNumRanges(relCount + 1, 1);
        try (var relationships = generateIRs(data(relFile), nodeIdRange, 1)) {
            assertRelationships(relationships, expectedRelationships);
        }

        assertEmptyTokenStores();
    }

    @Test
    void multiplePropertiesSingleWorker() throws IOException {
        var relFile = Files.writeString(directory.file("relationships.csv"), """
            :START_ID,:END_ID,:TYPE,prop1,prop2,prop3
            1,0,KNOWS,foo,bar,
            1,2,LIKES,,bar,baz
            2,3,LOVES,foo,,baz
            """);

        var nodeIdRange = NodeIdRange.fromNumRanges(4, 1);
        try (var relationships = generateIRs(data(relFile), nodeIdRange, 1)) {
            assertRelationships(
                    relationships,
                    new Relationship(1, 0, 0, property(0, "foo"), property(1, "bar")),
                    new Relationship(1, 1, 2, property(1, "bar"), property(2, "baz")),
                    new Relationship(2, 2, 3, property(0, "foo"), property(2, "baz")));
        }

        assertEmptyTokenStores();
    }

    @Test
    void mixOfPropertySizes() throws IOException {
        int fourK = (int) kibiBytes(4);
        var largeValues = List.of(
                random.nextAlphaNumericTextValue(fourK, fourK),
                random.nextAlphaNumericTextValue(fourK, fourK),
                random.nextAlphaNumericTextValue(fourK, fourK),
                random.nextAlphaNumericTextValue(fourK, fourK),
                random.nextAlphaNumericTextValue(fourK, fourK));

        int relCount = 42;
        var relFile = directory.file("relationships.csv");
        var expectedRelationships = Sets.mutable.<Relationship>empty();
        try (var output = new PrintStream(fs.openAsOutputStream(relFile, true))) {
            output.println(":START_ID,:END_ID,:TYPE,prop1,prop2,prop3,prop4,prop5");
            for (int i = 0; i < relCount; i++) {
                var props = new PropertyKeyValue[largeValues.size()];
                for (int keyId = 0; keyId < props.length; keyId++) {
                    if (random.nextBoolean()) {
                        props[keyId] = property(keyId, random.nextAlphaNumericTextValue(13, 69));
                    } else {
                        props[keyId] = property(keyId, random.among(largeValues));
                    }
                }

                output.printf("%d,%d,KNOWS", i, i + 1);
                for (var prop : props) {
                    output.print(',');
                    output.print(prop.value().asObject().toString());
                }

                output.println();
                expectedRelationships.add(new Relationship(i, 0, i + 1, props));
            }
        }

        var nodeIdRange = NodeIdRange.fromNumRanges(relCount + 1, 1);
        try (var relationships = generateIRs(data(relFile), nodeIdRange, fourK * 4, 1)) {
            assertRelationships(relationships, expectedRelationships);
        }

        assertEmptyTokenStores();
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 4})
    void onlyLargeEntries(int ranges) throws IOException {
        int fourK = (int) kibiBytes(4);
        var values = List.of(
                random.nextAlphaNumericTextValue(fourK, fourK),
                random.nextAlphaNumericTextValue(fourK, fourK),
                random.nextAlphaNumericTextValue(fourK, fourK),
                random.nextAlphaNumericTextValue(fourK, fourK),
                random.nextAlphaNumericTextValue(fourK, fourK));

        int nodesPerRange = 4;
        int relCount = (ranges * nodesPerRange) - 1;
        var relFile = directory.file("relationships.csv");
        var expectedRelationships = IntObjectMaps.mutable.<MutableSet<Relationship>>empty();
        try (var output = new PrintStream(fs.openAsOutputStream(relFile, true))) {
            output.println(":START_ID,:END_ID,:TYPE,prop1,prop2,prop3,prop4,prop5");
            for (int i = 0; i < relCount; i++) {
                var props = new PropertyKeyValue[values.size()];
                for (int keyId = 0; keyId < props.length; keyId++) {
                    props[keyId] = property(keyId, random.among(values));
                }

                output.printf("%d,%d,KNOWS", i, i + 1);
                for (var prop : props) {
                    output.print(',');
                    output.print(prop.value().asObject().toString());
                }

                output.println();

                int range = Math.toIntExact(i / nodesPerRange);
                expectedRelationships
                        .getIfAbsentPut(range, Sets.mutable::empty)
                        .add(new Relationship(i, 0, i + 1, props));
            }
        }

        var nodeIdRange = NodeIdRange.fromNumRanges(relCount + 1, ranges);
        try (var relationships = generateIRs(data(relFile), nodeIdRange, fourK * 4, 1)) {
            if (ranges == 1) {
                assertRelationships(relationships, expectedRelationships.get(0));
            } else {
                for (var i = 0; i < relationships.numberOfRanges(); i++) {
                    assertRelationships(relationships, i, expectedRelationships.get(i));
                }
            }
        }

        assertEmptyTokenStores();
    }

    @Test
    void multipleRangesSingleWorker() throws IOException {
        int highNodeId = 1000;
        int relCount = 10000;
        var nodeIdRange = NodeIdRange.fromNumRanges(highNodeId, 4);

        var relFile = directory.file("relationships.csv");
        var expectedRelationships = IntObjectMaps.mutable.<MutableSet<Relationship>>empty();
        try (var output = new PrintStream(fs.openAsOutputStream(relFile, true))) {
            output.println(":START_ID,:END_ID,:TYPE,prop:long");
            for (int i = 0; i < relCount; i++) {
                long startId = random.nextLong(highNodeId);
                long endId = random.nextLong(highNodeId);
                var property = random.nextLong();
                output.printf("%d,%d,KNOWS,%d%n", startId, endId, property);

                int range = Math.toIntExact(Math.min(startId, endId) / nodeIdRange.numNodesPerRange());
                expectedRelationships
                        .getIfAbsentPut(range, Sets.mutable::empty)
                        .add(new Relationship(startId, 0, endId, property(0, property)));
            }
        }

        try (var relationships = generateIRs(data(relFile), nodeIdRange, 1)) {
            for (var i = 0; i < nodeIdRange.numRanges(); i++) {
                assertRelationships(relationships, i, expectedRelationships.get(i));
            }
        }

        assertTokenStoresAfterIR(ObjectIntMaps.mutable.with("KNOWS", 0), ObjectIntMaps.mutable.with("prop", 0));
    }

    @Test
    void multipleRangesMultipleWorkers() throws IOException {
        int highNodeId = 1000;
        int relCount = 10000;
        var nodeIdRange = NodeIdRange.fromNumRanges(highNodeId, 4);

        var relFile = directory.file("relationships.csv");
        var expectedRelationships = IntObjectMaps.mutable.<MutableSet<Relationship>>empty();
        try (var output = new PrintStream(fs.openAsOutputStream(relFile, true))) {
            output.println(":START_ID,:END_ID,:TYPE,prop:long");
            for (int i = 0; i < relCount; i++) {
                long startId = random.nextLong(highNodeId);
                long endId = random.nextLong(highNodeId);
                var property = random.nextLong();
                output.printf("%d,%d,KNOWS,%d%n", startId, endId, property);

                int range = Math.toIntExact(Math.min(startId, endId) / nodeIdRange.numNodesPerRange());
                expectedRelationships
                        .getIfAbsentPut(range, Sets.mutable::empty)
                        .add(new Relationship(startId, 0, endId, property(0, property)));
            }
        }

        try (var relationships = generateIRs(data(relFile), nodeIdRange, nodeIdRange.numRanges())) {
            for (var i = 0; i < nodeIdRange.numRanges(); i++) {
                assertRelationships(relationships, i, expectedRelationships.get(i));
            }
        }

        assertTokenStoresAfterIR(ObjectIntMaps.mutable.with("KNOWS", 0), ObjectIntMaps.mutable.with("prop", 0));
    }

    @Test
    void multipleRangesMultipleWorkersMultipleSources() throws IOException {
        var relFiles = new Path[10];
        int relsPerFile = 1000;
        int relTypes = 3;
        int highNodeId = 1000;
        var nodeIdRange = NodeIdRange.fromNumRanges(highNodeId, 4);

        var expectedRelationships = IntObjectMaps.mutable.<MutableSet<Relationship>>empty();
        for (int i = 0; i < relFiles.length; i++) {
            var relFile = directory.file("relationships" + i + ".csv");
            try (var output = new PrintStream(fs.openAsOutputStream(relFile, true))) {
                output.println(":START_ID,:END_ID,:TYPE,prop1:long,prop2:boolean");
                for (int j = 0; j < relsPerFile; j++) {
                    long startId = random.nextLong(highNodeId);
                    int relType = j % relTypes;
                    long endId = random.nextLong(highNodeId);
                    long property1 = random.nextLong();
                    boolean property2 = random.nextBoolean();
                    output.printf("%d,%d,KNOWS%d,%d,%s%n", startId, endId, relType, property1, property2);

                    int range = Math.toIntExact(Math.min(startId, endId) / nodeIdRange.numNodesPerRange());
                    expectedRelationships
                            .getIfAbsentPut(range, Sets.mutable::empty)
                            .add(new Relationship(
                                    startId, relType, endId, property(0, property1), property(1, property2)));
                }
            }

            relFiles[i] = relFile;
        }

        try (var relationships = generateIRs(multiData(relFiles), nodeIdRange, nodeIdRange.numRanges())) {
            for (var i = 0; i < nodeIdRange.numRanges(); i++) {
                assertRelationships(relationships, i, expectedRelationships.get(i));
            }
        }

        assertTokenStoresAfterIR(
                ObjectIntMaps.mutable
                        .with("KNOWS0", 0)
                        .withKeyValue("KNOWS1", 1)
                        .withKeyValue("KNOWS2", 2),
                ObjectIntMaps.mutable.with("prop1", 0).withKeyValue("prop2", 1));
    }

    @Test
    void truncatedInitialPassIrReadsToEofAndThrows() throws IOException {
        // given
        int relCount = 100;
        var relFile = directory.file("relationships.csv");
        try (var out = new PrintStream(fs.openAsOutputStream(relFile, true))) {
            out.println(":START_ID,:END_ID,:TYPE,prop:long");
            for (int i = 0; i < relCount; i++) {
                // ids and property values are kept in the same variable-length encoding bracket so that
                // every record encodes to the same number of bytes (0 long value being the special case here)
                out.printf("%d,%d,KNOWS,%d%n", i, i + 1, i + 1);
            }
        }
        var nodeIdRange = NodeIdRange.fromNumRanges(relCount + 1, 1);
        try (var ir = generateIRs(data(relFile), nodeIdRange, 1)) {
            var initialPath = filesDataManager.relationshipsIRForRange(RangedFileType.RELATIONSHIPS_INITIAL, 0);
            assertThat(fs.fileExists(initialPath)).isTrue();

            // when
            long fullSize = fs.getFileSize(initialPath);
            assertThat(fullSize % relCount)
                    .as("fixture must encode %d equally sized records, got %d bytes", relCount, fullSize)
                    .isZero();
            long recordSize = fullSize / relCount;
            assertThat(recordSize).isGreaterThan(1);
            fs.truncate(initialPath, (fullSize / 2) + random.nextLong(1, recordSize));

            // then
            var skipHandler = mock(RelationshipsHandler.class);
            assertThatThrownBy(() -> ir.read(0, skipHandler))
                    .as("truncated initial-pass IR must throw, not silently read to EOF and drop the tail")
                    .isInstanceOf(java.io.IOException.class)
                    .hasMessageMatching(".*(?:incomplete|missing|expected).*");
        }
    }

    @Test
    void initialOversizedRecordDoesNotHangTheReaderLoop() throws Exception {
        var relFile = directory.file("relationships.csv");
        try (var out = new PrintStream(fs.openAsOutputStream(relFile, true))) {
            out.println(":START_ID,:END_ID,:TYPE,prop:String");
            // ~2 MiB string => encoded payload ~2 MiB, well over the 1 MiB reader buffer the harness configures.
            out.printf("0,1,KNOWS,%s%n", "a".repeat((int) (2 * mebiBytes(1))));
        }

        try (var ir = generateIRs(data(relFile), NodeIdRange.fromNumRanges(2, 1), 1)) {
            var skipHandler = mock(RelationshipsHandler.class);

            ir.read(0, skipHandler);
            verify(skipHandler, times(1)).onRelationship(anyLong(), anyInt(), anyLong(), anyList());
        }
    }

    @Test
    void innerOversizedRecordDoesNotHangTheReaderLoop() throws Exception {
        var relFile = directory.file("relationships.csv");
        try (var out = new PrintStream(fs.openAsOutputStream(relFile, true))) {
            out.println(":START_ID,:END_ID,:TYPE,prop:String");
            out.printf("0,1,KNOWS,%s%n", "a".repeat(42));
            // ~2 MiB string => encoded payload ~2 MiB, well over the 1 MiB reader buffer the harness configures.
            out.printf("1,2,KNOWS,%s%n", "b".repeat((int) (2 * mebiBytes(1))));
            out.printf("2,3,KNOWS,%s%n", "a".repeat(69));
        }

        try (var ir = generateIRs(data(relFile), NodeIdRange.fromNumRanges(4, 1), 1)) {
            var skipHandler = mock(RelationshipsHandler.class);

            ir.read(0, skipHandler);
            verify(skipHandler, times(3)).onRelationship(anyLong(), anyInt(), anyLong(), anyList());
        }
    }

    @Test
    void closeShouldNotDeleteTheBackingFiles() throws IOException {
        var relFile = Files.writeString(directory.file("relationships.csv"), """
            :START_ID,:END_ID,:TYPE,prop:String
            1,0,KNOWS,foo
            1,2,LIKES,bar
            """);

        var nodeIdRange = NodeIdRange.fromNumRanges(4, 1);
        var relationships = generateIRs(data(relFile), nodeIdRange, 1);
        relationships.close();

        assertThat(filesDataManager.relationshipsIRForRange(
                        ImportFilesDataManager.RangedFileType.RELATIONSHIPS_INITIAL, 0))
                .as("close() must not delete the backing IR files: a failed import may still need them to resume")
                .exists();
        assertThat(filesDataManager.relationshipsIRForRange(
                        ImportFilesDataManager.RangedFileType.RELATIONSHIPS_FINAL, 0))
                .exists();
    }

    @Test
    void resumingFromACheckpointDiscardsWritesMadeAfterIt() throws IOException {
        var nodeIdRange = NodeIdRange.fromNumRanges(4, 1);
        try (var relationshipsIR = newRelationshipsIR(nodeIdRange)) {
            writeRelationship(relationshipsIR, 1, 0, 0, "foo");
            writeRelationship(relationshipsIR, 1, 2, 1, "bar");
            relationshipsIR.onAllInitialPhasesComplete();

            var resumableStateDataBuilder = new ResumableStateDataBuilder();
            relationshipsIR.checkpoint(resumableStateDataBuilder);
            var resumableStateData = resumableStateDataBuilder.build();

            // simulate the process continuing past the checkpoint and crashing before it can checkpoint again
            writeRelationship(relationshipsIR, 2, 3, 2, "baz");

            relationshipsIR.resumeFromCheckpoint(resumableStateData);

            assertRelationships(
                    relationshipsIR,
                    new Relationship(1, 0, 0, property(0, "foo")),
                    new Relationship(1, 1, 2, property(0, "bar")));
        }
    }

    private void writeRelationship(
            RelationshipsIR relationshipsIR, long startNode, long endNode, int type, String value) throws IOException {
        try (var writer = relationshipsIR.newWriter()) {
            writer.writeInitial(
                    ApplicationMode.CREATE,
                    startNode,
                    endNode,
                    type,
                    BlockConstants.NULL,
                    List.of(new InputProperty(0, Values.stringValue(value), false)));
        }
    }

    private RelationshipsIR newRelationshipsIR(NodeIdRange nodeIdRange) throws IOException {
        var logMetadataProvider = new LogMetadataProviderImpl(new EmptyLogTailMetadata(Config.defaults()));
        var versionCustomizations = BlockCommandReaderFactory.INSTANCE
                .get(logMetadataProvider.kernelVersion())
                .versionCustomizations();
        return new RelationshipsIR(
                filesDataManager, versionCustomizations, nodeIdRange, (int) mebiBytes(1), (int) mebiBytes(1), INSTANCE);
    }

    private void assertRelationships(RelationshipsIR relationshipsIR, Relationship... relationships)
            throws IOException {
        assertRelationships(relationshipsIR, Sets.mutable.of(relationships));
    }

    private void assertRelationships(RelationshipsIR relationshipsIR, MutableSet<Relationship> relationships)
            throws IOException {
        assertRelationships(relationshipsIR, 0, handlerForSingleRangeGeneration(relationships));
    }

    private void assertRelationships(
            RelationshipsIR relationshipsIR, int rangeIx, MutableSet<Relationship> relationships) throws IOException {
        assertRelationships(relationshipsIR, rangeIx, handlerForMultiRangeGeneration(relationships));
    }

    private void assertRelationships(RelationshipsIR relationshipsIR, int rangeIx, IrHandler handler)
            throws IOException {
        relationshipsIR.read(rangeIx, handler);
        assertThat(handler.allRelationshipsFound())
                .as("should have the correct number of relationships in range: " + rangeIx)
                .isTrue();
    }

    private Iterable<DataFactory> data(Path relFile) {
        return Iterables.iterable(DataFactories.data(NO_DECORATOR, StandardCharsets.UTF_8, relFile));
    }

    private Iterable<DataFactory> multiData(Path... relFiles) {
        var factories = new DataFactory[relFiles.length];
        for (var i = 0; i < factories.length; i++) {
            factories[i] = DataFactories.data(NO_DECORATOR, StandardCharsets.UTF_8, relFiles[i]);
        }
        return Iterables.iterable(factories);
    }

    private RelationshipsIR generateIRs(Iterable<DataFactory> data, NodeIdRange nodeIdRange, int numberOfWorkers)
            throws IOException {
        return generateIRs(data, nodeIdRange, (int) mebiBytes(1), numberOfWorkers);
    }

    private RelationshipsIR generateIRs(
            Iterable<DataFactory> data, NodeIdRange nodeIdRange, int writerBufferSize, int numberOfWorkers)
            throws IOException {
        var versionCustomizations = BlockCommandReaderFactory.INSTANCE
                .get(logMetadataProvider.kernelVersion())
                .versionCustomizations();

        var groups = new Groups();
        var relationshipsIR = new RelationshipsIR(
                filesDataManager, versionCustomizations, nodeIdRange, (int) mebiBytes(1), writerBufferSize, INSTANCE);

        var pcConfig = MuninnPageCache.forMemory(mebiBytes(100))
                .pageCacheTracer(PageCacheTracer.NULL)
                .memoryTracker(INSTANCE)
                .bufferFactory(new ConfigurableIOBufferFactory(dbConfig, INSTANCE))
                .closeAllocatorOnShutdown(true)
                .faultLockStriping(1 << 11);

        try (var jobScheduler = new ThreadPoolJobScheduler();
                var pageCache = new MuninnPageCache(directory.getFileSystem(), jobScheduler, pcConfig);
                var opened = BlockImportLogicHelpers.openStores(
                        fs,
                        layout,
                        pageCache,
                        BlockStoreVersions.INSTANCE,
                        logMetadataProvider,
                        NULL_CONTEXT_FACTORY,
                        PageCacheTracer.NULL,
                        dbConfig,
                        EMPTY_CREATION_OPTIONS,
                        jobScheduler);
                var csvInput = new CsvInput(
                        Iterables.iterable(),
                        DataFactories.defaultFormatNodeFileHeader(),
                        data,
                        DataFactories.defaultFormatRelationshipFileHeader(),
                        IdType.INTEGER,
                        COMMAS,
                        true,
                        CsvInput.NO_MONITOR,
                        groups,
                        INSTANCE);
                var idMapper = idMapper(groups, nodeIdRange.numRanges() * nodeIdRange.numNodesPerRange())) {
            csvInput.validateAndEstimate(new BlockPropertySizeCalculator(), 1);

            var step =
                    new RelationshipsIRWritingStep(
                            opened.stores(),
                            csvInput,
                            idMapper,
                            new Overridden(DEFAULT) {
                                @Override
                                public int maxNumberOfWorkerThreads() {
                                    return numberOfWorkers;
                                }

                                @Override
                                public int intermediaryBufferSize() {
                                    return writerBufferSize;
                                }
                            },
                            Collector.EMPTY,
                            logMetadataProvider,
                            NULL_CONTEXT_FACTORY,
                            ResumableStateAccessor.NOOP,
                            new DetailedProgressReportBase(0, 0, false)) {
                        @Override
                        protected Getter idGetter() {
                            // as we're using an ActualIdMapper for ease of testing
                            return idMapper.newGetter(0);
                        }
                    };
            step.writeIR(relationshipsIR, ProgressListener.NONE);
        }

        return relationshipsIR;
    }

    private IdMapper idMapper(Groups groups, long highId) throws IOException {
        var globalGroup = groups.getOrCreate(null);
        var idMapper = IdMappers.actual();
        try (var setter = idMapper.newSetter(0)) {
            for (int id = 0; id < highId; id++) {
                setter.put(id, id, globalGroup);
            }
        } catch (KeyCollisionException e) {
            throw new IOException("Duplicate key", e);
        }
        return idMapper;
    }

    private PageCache pageCache(JobScheduler jobScheduler) {
        var pcConfig = MuninnPageCache.forMemory(mebiBytes(100))
                .pageCacheTracer(PageCacheTracer.NULL)
                .memoryTracker(INSTANCE)
                .bufferFactory(new ConfigurableIOBufferFactory(dbConfig, INSTANCE))
                .closeAllocatorOnShutdown(true)
                .faultLockStriping(1 << 11);
        return new MuninnPageCache(directory.getFileSystem(), jobScheduler, pcConfig);
    }

    private void assertEmptyTokenStores() throws IOException {
        assertTokenStoresAfterIR(ObjectIntMaps.immutable.empty(), ObjectIntMaps.immutable.empty());
    }

    private void assertTokenStoresAfterIR(ObjectIntMap<String> relTokens, ObjectIntMap<String> propertyTokens)
            throws IOException {
        // Reopen stores to verify relationship type and property key tokens were checkpointed.
        try (var jobScheduler = new ThreadPoolJobScheduler();
                var pageCache = pageCache(jobScheduler);
                var stores = Stores.blockStores(fs, layout, pageCache, BlockStoreVersions.INSTANCE, logMetadataProvider)
                        .build()) {
            stores.start();
            var tokenHolders = stores.loadTokens(CursorContext.NULL_CONTEXT);
            relTokens.forEachKeyValue((name, tokenId) ->
                    assertThat(tokenHolders.relationshipForName(name)).isEqualTo(tokenId));
            propertyTokens.forEachKeyValue((name, tokenId) ->
                    assertThat(tokenHolders.propertyForName(name)).isEqualTo(tokenId));
        }
    }

    static PropertyKeyValue property(int key, String value) {
        return property(key, Values.stringValue(value));
    }

    @SuppressWarnings("SameParameterValue")
    private static PropertyKeyValue property(int key, long value) {
        return property(key, Values.longValue(value));
    }

    private static PropertyKeyValue property(int key, boolean value) {
        return property(key, Values.booleanValue(value));
    }

    private static PropertyKeyValue property(int key, Value value) {
        return new PropertyKeyValue(key, value);
    }

    static IrHandler handlerForSingleRangeGeneration(MutableSet<Relationship> relationships) {
        return new IrHandler(relationships) {

            private final MutableObjectIntMap<String> relTokens = ObjectIntMaps.mutable.empty();
            private final MutableObjectIntMap<String> propertyTokens = ObjectIntMaps.mutable.empty();

            @Override
            public int resolveRelationshipType(String type) {
                return relTokens.getIfAbsentPut(type, relTokens::size);
            }

            @Override
            public int resolveProperty(String type) {
                return propertyTokens.getIfAbsentPut(type, propertyTokens::size);
            }
        };
    }

    static IrHandler handlerForMultiRangeGeneration(MutableSet<Relationship> relationships) {
        return new IrHandler(relationships) {
            @Override
            public int resolveRelationshipType(String type) {
                fail("Should not be required to resolve tokens");
                return TokenConstants.NO_TOKEN;
            }

            @Override
            public int resolveProperty(String type) {
                fail("Should not be required to resolve tokens");
                return TokenConstants.NO_TOKEN;
            }
        };
    }

    private record Relationship(long start, int type, long end, Set<StorageProperty> properties) {
        Relationship(long start, int type, long end, StorageProperty... properties) {
            this(start, type, end, Set.of(properties));
        }
    }

    abstract static class IrHandler implements RelationshipsHandler {

        private final MutableSet<Relationship> relationships;

        private IrHandler(MutableSet<Relationship> relationships) {
            this.relationships = relationships;
        }

        boolean allRelationshipsFound() {
            return relationships.isEmpty();
        }

        @Override
        public void onStart(RelationshipsIRPhase phase, boolean hasRelationships) {}

        @Override
        public void onRelationship(long id, long start, int type, long end, EncodedProperties properties) {
            fail("Only collecting initial pass relationships");
        }

        @Override
        public void onRelationship(long start, int type, long end, List<StorageProperty> properties) {
            var relationship = new Relationship(start, type, end, properties.toArray(StorageProperty[]::new));
            assertThat(relationships.remove(relationship))
                    .as("should find the relationship: " + relationship)
                    .isTrue();
        }

        @Override
        public void onEnd(RelationshipsIRPhase phase) {}
    }
}
