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
import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.io.ByteUnit.kibiBytes;
import static org.neo4j.io.ByteUnit.mebiBytes;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.io.pagecache.context.CursorContextFactory.NULL_CONTEXT_FACTORY;
import static org.neo4j.kernel.DatabaseCreationOptions.EMPTY_CREATION_OPTIONS;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.commons.lang3.mutable.MutableLong;
import org.eclipse.collections.api.factory.Lists;
import org.eclipse.collections.api.factory.Maps;
import org.eclipse.collections.api.factory.Sets;
import org.eclipse.collections.api.factory.primitive.IntLists;
import org.eclipse.collections.api.factory.primitive.LongObjectMaps;
import org.eclipse.collections.api.list.MutableList;
import org.eclipse.collections.api.set.MutableSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.batchimport.api.input.ApplicationMode;
import org.neo4j.batchimport.api.input.RelationshipsIRPhase;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.pagecache.ConfigurableIOBufferFactory;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockCommandReaderFactory;
import org.neo4j.internal.blockformat.BlockConstants;
import org.neo4j.internal.blockformat.BlockDatabaseLayout;
import org.neo4j.internal.blockformat.BlockStoreVersions;
import org.neo4j.internal.blockformat.MutableProperties;
import org.neo4j.internal.blockformat.MutableRelationships.Relationship;
import org.neo4j.internal.blockformat.importer.BlockImportLogicHelpers.ImportStoresContext;
import org.neo4j.internal.blockformat.importer.EntitiesToImportLater.InputProperty;
import org.neo4j.internal.blockformat.importer.ImportFilesDataManager.RangedFileType;
import org.neo4j.internal.blockformat.importer.NodeIdRange.Range;
import org.neo4j.internal.blockformat.importer.PropertiesEncoder.EncodedProperties;
import org.neo4j.internal.blockformat.importer.RangeImportContext.ApplyingPassContext;
import org.neo4j.internal.blockformat.importer.RelationshipsIRWriter.RelationshipsIRAndPropertiesWriterFactory;
import org.neo4j.internal.helpers.collection.Iterables;
import org.neo4j.internal.helpers.collection.Iterators;
import org.neo4j.io.IOUtils;
import org.neo4j.io.fs.DelegatingStoreChannel;
import org.neo4j.io.fs.StoreChannel;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.io.pagecache.impl.muninn.MuninnPageCache;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.memory.LocalMemoryTracker;
import org.neo4j.storageengine.api.IndexEntryUpdate;
import org.neo4j.storageengine.api.IndexUpdatesListener;
import org.neo4j.storageengine.api.LogMetadataProviderImpl;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.RelationshipDirection;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.test.extension.testdirectory.TestDirectoryExtension;
import org.neo4j.test.scheduler.ThreadPoolJobScheduler;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.wal.EmptyLogTailMetadata;

@TestDirectoryExtension
@RandomSupportExtension
class RelationshipsIRGroupedByNodeTest {

    private static final int PROPS_BUFFER_SIZE = (int) kibiBytes(128);
    private static final int MAX_PROPERTIES_BUFFERS = 3;

    @Inject
    private TestDirectory directory;

    @Inject
    private RandomSupport random;

    private ImportFilesDataManager filesDataManager;

    private ThreadPoolJobScheduler jobScheduler;

    private MuninnPageCache pageCache;

    private ImportStoresContext importStoresContext;

    private ApplyingPassContext writeContext;

    private RelationshipsIRGrouping irGrouping;

    @BeforeEach
    void setup() throws IOException {
        var config = Config.defaults();
        var logMetadataProvider = new LogMetadataProviderImpl(new EmptyLogTailMetadata(config));
        var kernelVersion = logMetadataProvider.kernelVersion();

        filesDataManager = ImportFilesDataManager.create(directory.getFileSystem(), directory.homePath());

        jobScheduler = new ThreadPoolJobScheduler();

        pageCache = new MuninnPageCache(
                directory.getFileSystem(),
                jobScheduler,
                MuninnPageCache.forMemory(mebiBytes(100))
                        .pageCacheTracer(PageCacheTracer.NULL)
                        .memoryTracker(INSTANCE)
                        .bufferFactory(new ConfigurableIOBufferFactory(config, INSTANCE))
                        .closeAllocatorOnShutdown(true)
                        .faultLockStriping(1 << 11));

        importStoresContext = BlockImportLogicHelpers.openStores(
                directory.getFileSystem(),
                BlockDatabaseLayout.of(Neo4jLayout.of(directory.homePath()), DEFAULT_DATABASE_NAME),
                pageCache,
                BlockStoreVersions.INSTANCE,
                logMetadataProvider,
                NULL_CONTEXT_FACTORY,
                PageCacheTracer.NULL,
                config,
                EMPTY_CREATION_OPTIONS,
                jobScheduler);

        writeContext = RangeImportContext.applyingPassContext(
                importStoresContext.stores(),
                BlockCommandReaderFactory.INSTANCE.get(kernelVersion),
                importStoresContext.stores().layoutVersion().latestSupportedVersion(kernelVersion),
                new CommandApplierFactory(importStoresContext.stores(), kernelVersion),
                importStoresContext.idUpdatesWorkSync(),
                NO_OP_INDEX_UPDATES_LISTENER,
                NULL_CONTEXT,
                INSTANCE,
                false);
    }

    @AfterEach
    void teardown() throws IOException {
        IOUtils.closeAll(irGrouping, writeContext, importStoresContext, pageCache, jobScheduler);
    }

    @Test
    void shouldHandleNoRelationships() throws IOException {
        var nodeHighId = 13;
        var irWriterFactory = new IrAndProperties(NodeIdRange.singleRange(nodeHighId));
        //noinspection EmptyTryBlock
        try (var ignored = irWriterFactory.newWriter()) {
            // don't add anything
        }

        try (var groupedIRs = irWriterFactory.applyIrData(PROPS_BUFFER_SIZE, MAX_PROPERTIES_BUFFERS, 0)) {
            assertThat(groupedIRs.groupers).hasSize(1).singleElement().satisfies(grouper -> {
                for (int nodeId = 0; nodeId < nodeHighId; nodeId++) {
                    assertThat(grouper.relationships(nodeId, sizing -> {})).isExhausted();
                }
            });
        }
    }

    @Test
    void shouldHandleRelationshipsAllInSameRange() throws IOException {
        long nodeHighId = 5;

        long relId = 0;
        var importRelationships = Lists.mutable.of(
                new ImportRelationship(relId++, 4, 1, 4),
                new ImportRelationship(relId++, 0, 0, 1),
                new ImportRelationship(relId++, 4, 1, 3),
                new ImportRelationship(relId++, 0, 0, 3),
                new ImportRelationship(relId++, 0, 0, 2),
                new ImportRelationship(relId++, 0, 0, 4),
                new ImportRelationship(relId++, 4, 1, 1),
                new ImportRelationship(relId++, 4, 1, 2),
                new ImportRelationship(relId, 4, 1, 0));

        var allExpected = Maps.mutable.<Long, MutableSet<ImportRelationship>>empty();

        var irWriterFactory = new IrAndProperties(NodeIdRange.singleRange(nodeHighId));
        try (var writer = irWriterFactory.newWriter()) {
            for (var relationship : importRelationships) {
                relationship.apply(writer);

                allExpected
                        .getIfAbsentPut(relationship.startNode, Sets.mutable::empty)
                        .add(relationship);
                if (relationship.startNode != relationship.endNode) {
                    allExpected
                            .getIfAbsentPut(relationship.endNode, Sets.mutable::empty)
                            .add(relationship);
                }
            }
        }

        try (var groupedIRs =
                irWriterFactory.applyIrData(PROPS_BUFFER_SIZE, MAX_PROPERTIES_BUFFERS, importRelationships.size())) {
            assertThat(groupedIRs.size()).isOne();
            var grouper = groupedIRs.grouper(0);
            for (long id = 0; id < nodeHighId; id++) {
                long nodeId = id;
                var actual = Iterators.asSet(
                        Iterators.map(DirectedRelationship::create, grouper.relationships(nodeId, sizing -> {})));
                var expected = allExpected.get(nodeId).stream()
                        .map(rel -> rel.toDirected(nodeId))
                        .collect(Collectors.toSet());

                assertThat(actual).isEqualTo(expected);
            }
        }
    }

    @Test
    void shouldHandleRelationshipsInDifferentRanges() throws IOException {
        int ranges = 4;
        long nodeHighId = (5 * ranges) + 1;
        var nodeIdRange = NodeIdRange.fromNumRanges(nodeHighId, ranges);

        int relCount = 69;
        int types = 42;

        var allExpected = Maps.mutable.<Long, MutableSet<ImportRelationship>>empty();
        var irWriterFactory = new IrAndProperties(nodeIdRange);
        try (var writer = irWriterFactory.newWriter()) {
            for (int relId = 0; relId < relCount; relId++) {
                var relationship = new ImportRelationship(
                        relId, random.nextLong(nodeHighId), random.nextInt(types), random.nextLong(nodeHighId));
                relationship.apply(writer);

                allExpected
                        .getIfAbsentPut(relationship.startNode, Sets.mutable::empty)
                        .add(relationship);
                if (relationship.startNode != relationship.endNode) {
                    allExpected
                            .getIfAbsentPut(relationship.endNode, Sets.mutable::empty)
                            .add(relationship);
                }
            }
        }

        try (var groupedIRs =
                irWriterFactory.applyIrData(PROPS_BUFFER_SIZE, MAX_PROPERTIES_BUFFERS, relCount / ranges)) {
            assertThat(groupedIRs.groupers).hasSize(ranges);

            for (int rangeIx = 0; rangeIx < ranges; rangeIx++) {
                var range = nodeIdRange.range(rangeIx);
                var grouper = groupedIRs.grouper(rangeIx);

                for (long id = range.fromInclusive(); id < range.toExclusive(); id++) {
                    long nodeId = id;
                    var actual = Iterators.asSet(
                            Iterators.map(DirectedRelationship::create, grouper.relationships(nodeId, sizing -> {})));
                    var expected = allExpected.getIfAbsentValue(nodeId, Sets.mutable.empty()).stream()
                            .map(rel -> rel.toDirected(nodeId))
                            .collect(Collectors.toSet());

                    assertThat(actual).isEqualTo(expected);
                }
            }
        }
    }

    @Test
    void shouldHandleRelationshipWithProperties() throws IOException {
        long nodeHighId = 5;

        var relationship = new ImportRelationship(
                0,
                0,
                0,
                1,
                new InputProperty(1, random.nextAlphaNumericTextValue(), false),
                new InputProperty(2, random.randomValues().nextBooleanValue(), false),
                new InputProperty(3, random.randomValues().nextLongValue(), false),
                new InputProperty(4, random.randomValues().nextDateValue(), false));
        var irWriterFactory = new IrAndProperties(NodeIdRange.singleRange(nodeHighId));
        try (var writer = irWriterFactory.newWriter()) {
            relationship.apply(writer);
        }

        try (var groupedIRs = irWriterFactory.applyIrData(PROPS_BUFFER_SIZE, MAX_PROPERTIES_BUFFERS, 1)) {
            assertThat(groupedIRs.size()).isOne();
            var grouper = groupedIRs.grouper(0);

            var mergedPropertiesSize = new MutableLong();
            var relationships = grouper.relationships(0, mergedPropertiesSize::setValue);
            assertThat(relationships.hasNext()).isTrue();
            var r0 = relationships.next();
            assertThat(relationships).isExhausted();

            relationships =
                    grouper.relationships(1, sizing -> assertThat(sizing).isEqualTo(mergedPropertiesSize.longValue()));
            assertThat(relationships.hasNext()).isTrue();
            var r1 = relationships.next();
            assertThat(relationships).isExhausted();

            assertThat(r0.propertiesOffloaded()).isFalse();
            assertThat(r1.propertiesOffloaded()).isFalse();

            assertThat(r0.mergedProperties()).isNotNull().isEqualTo(r1.mergedProperties());
        }
    }

    @Test
    void shouldHandleRelationshipWithHugeProperty() throws IOException {
        long nodeHighId = 5;

        var properties = IntStream.range(0, 666)
                .mapToObj(i -> new InputProperty(i, random.nextAlphaNumericTextValue(666, 666), false))
                .toArray(InputProperty[]::new);

        var relationship = new ImportRelationship(0, 0, 0, 1, properties);

        var irWriterFactory = new IrAndProperties(NodeIdRange.singleRange(nodeHighId));
        try (var writer = irWriterFactory.newWriter()) {
            relationship.apply(writer);
        }

        try (var groupedIRs = irWriterFactory.applyIrData(PROPS_BUFFER_SIZE, MAX_PROPERTIES_BUFFERS, 1)) {
            assertThat(groupedIRs.size()).isOne();
            var grouper = groupedIRs.grouper(0);

            var relationships = grouper.relationships(0, sizing -> {});
            assertThat(relationships.hasNext()).isTrue();
            var r0 = relationships.next();
            assertThat(relationships).isExhausted();
            assertThat(r0.propertiesOffloaded()).isTrue();
            assertThat(r0.mergedProperties().capacity()).isZero();

            relationships = grouper.relationships(1, sizing -> {});
            assertThat(relationships.hasNext()).isTrue();
            var r1 = relationships.next();
            assertThat(relationships).isExhausted();
            assertThat(r1.propertiesOffloaded()).isTrue();
            assertThat(r1.mergedProperties().capacity()).isZero();
        }
    }

    @Test
    void shouldHandlePropertiesLargerThanBuffers() throws IOException {
        long nodeHighId = 5;

        var properties = IntStream.range(0, 69)
                .mapToObj(i -> new InputProperty(i, random.nextAlphaNumericTextValue(666, 666), false))
                .toArray(InputProperty[]::new);

        var relationship = new ImportRelationship(0, 0, 0, 1, properties);

        var irWriterFactory = new IrAndProperties(NodeIdRange.singleRange(nodeHighId));
        try (var writer = irWriterFactory.newWriter()) {
            relationship.apply(writer);
        }

        int propertiesBufferSize = 256;
        try (var groupedIRs = irWriterFactory.applyIrData(propertiesBufferSize, 1, 1)) {
            assertThat(groupedIRs.size()).isOne();
            var grouper = groupedIRs.grouper(0);

            var relationships = grouper.relationships(0, sizing -> {});
            assertThat(relationships.hasNext()).isTrue();
            var r0 = relationships.next();
            assertThat(relationships).isExhausted();
            assertThat(r0.propertiesOffloaded()).isFalse();
            assertThat(r0.mergedProperties().capacity()).isGreaterThan(propertiesBufferSize);

            relationships = grouper.relationships(1, sizing -> {});
            assertThat(relationships.hasNext()).isTrue();
            var r1 = relationships.next();
            assertThat(relationships).isExhausted();
            assertThat(r1.propertiesOffloaded()).isFalse();
            assertThat(r1.mergedProperties().capacity()).isGreaterThan(propertiesBufferSize);
        }
    }

    @Test
    void shouldReadBackPropertiesBufferedBeforeLargeProperties() throws IOException {
        long nodeHighId = 4;
        int propertiesBufferSize = 256;

        int[] bufferedKeys = IntStream.range(0, 4).toArray();
        int[] largeKeys = IntStream.range(100, 169).toArray();

        InputProperty[] properties1 = IntStream.of(bufferedKeys)
                .mapToObj(key1 -> new InputProperty(key1, random.nextAlphaNumericTextValue(666, 666), false))
                .toArray(InputProperty[]::new);
        InputProperty[] properties2 = IntStream.of(largeKeys)
                .mapToObj(key -> new InputProperty(key, random.nextAlphaNumericTextValue(666, 666), false))
                .toArray(InputProperty[]::new);

        var irWriterFactory = new IrAndProperties(NodeIdRange.singleRange(nodeHighId));
        try (var writer = irWriterFactory.newWriter()) {
            new ImportRelationship(0, 0, 0, 1, properties1).apply(writer);
            new ImportRelationship(1, 2, 0, 3, properties2).apply(writer);
        }

        try (var groupedIRs = irWriterFactory.applyIrData(propertiesBufferSize, 1, 2)) {
            var grouper = groupedIRs.grouper(0);
            var buffered = grouper.relationships(0, sizing -> {}).next();
            var large = grouper.relationships(2, sizing -> {}).next();

            assertThat(large.mergedProperties().capacity())
                    .as("the second relationship must not fit in the properties buffer")
                    .isGreaterThan(propertiesBufferSize);

            var keys1 = IntLists.mutable.empty();
            var propertiesIterator1 =
                    MutableProperties.iterateProperties(BlockByteBuffer.wrap(buffered.mergedProperties()));
            while (propertiesIterator1.next()) {
                keys1.add(propertiesIterator1.key());
            }
            int[] propertyKeys1 = keys1.toSortedArray();
            var keys2 = IntLists.mutable.empty();
            var propertiesIterator2 =
                    MutableProperties.iterateProperties(BlockByteBuffer.wrap(large.mergedProperties()));
            while (propertiesIterator2.next()) {
                keys2.add(propertiesIterator2.key());
            }
            int[] propertyKeys2 = keys2.toSortedArray();
            assertThat(propertyKeys1).containsExactly(bufferedKeys);
            assertThat(propertyKeys2).containsExactly(largeKeys);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {64, 72, 80, 88, 96, 104, 112, 120, 128, 160, 192, 256})
    void shouldReadBackPropertiesSpilledOverMultipleBuffers(int propertiesBufferSize) throws IOException {
        int[] propertiesPerRelationship = {2, 10, 10, 10, 8};
        long nodeHighId = 2L * propertiesPerRelationship.length;

        var expectedKeys = LongObjectMaps.mutable.<int[]>empty();
        var irWriterFactory = new IrAndProperties(NodeIdRange.singleRange(nodeHighId));
        try (var writer = irWriterFactory.newWriter()) {
            for (int i = 0; i < propertiesPerRelationship.length; i++) {
                int[] keys = IntStream.range(i * 10, (i * 10) + propertiesPerRelationship[i])
                        .toArray();
                long startNode = 2L * i;
                new ImportRelationship(
                                i,
                                startNode,
                                0,
                                startNode + 1,
                                IntStream.of(keys)
                                        .mapToObj(key -> new InputProperty(
                                                key, random.nextAlphaNumericTextValue(666, 666), false))
                                        .toArray(InputProperty[]::new))
                        .apply(writer);
                expectedKeys.put(startNode, keys);
            }
        }

        // High enough that every properties buffer is held in memory, i.e. exercising {@code ArrayBackedReader}
        // rather than the LFU-cached reader.
        int allBuffersInMemory = 1024;
        try (var groupedIRs = irWriterFactory.applyIrData(
                propertiesBufferSize, allBuffersInMemory, propertiesPerRelationship.length)) {
            var grouper = groupedIRs.grouper(0);
            for (var expected : expectedKeys.keyValuesView()) {
                var relationship =
                        grouper.relationships(expected.getOne(), sizing -> {}).next();
                var keys = IntLists.mutable.empty();
                var properties =
                        MutableProperties.iterateProperties(BlockByteBuffer.wrap(relationship.mergedProperties()));
                while (properties.next()) {
                    keys.add(properties.key());
                }
                assertThat(keys.toSortedArray())
                        .as("properties of the relationship owned by node %d", expected.getOne())
                        .containsExactly(expected.getTwo());
            }
        }
    }

    @Test
    void shouldNotLosePropertiesWhenTheChannelAcceptsFewerBytesThanRequested() throws IOException {
        int propertiesBufferSize = 512;
        int relationships = 8;
        int propertiesPerRelationship = 4;
        long nodeHighId = 2L * relationships;

        var expectedKeys = LongObjectMaps.mutable.<int[]>empty();
        var irWriterFactory = new IrAndProperties(NodeIdRange.singleRange(nodeHighId));
        try (var writer = irWriterFactory.newWriter()) {
            for (int i = 0; i < relationships; i++) {
                int[] keys = IntStream.range(i * propertiesPerRelationship, (i + 1) * propertiesPerRelationship)
                        .toArray();
                long startNode = 2L * i;
                new ImportRelationship(
                                i,
                                startNode,
                                0,
                                startNode + 1,
                                IntStream.of(keys)
                                        .mapToObj(key ->
                                                new InputProperty(key, random.nextAlphaNumericTextValue(20, 20), false))
                                        .toArray(InputProperty[]::new))
                        .apply(writer);
                expectedKeys.put(startNode, keys);
            }
        }

        // Every relationship is small enough to be buffered, so the properties reach the channel in flushes that are
        // larger than what a single write is allowed to take.
        irWriterFactory.maxBytesPerWrite = 128;

        int allBuffersInMemory = 1024;
        try (var groupedIRs = irWriterFactory.applyIrData(propertiesBufferSize, allBuffersInMemory, relationships)) {
            var grouper = groupedIRs.grouper(0);
            for (var expected : expectedKeys.keyValuesView()) {
                var relationship =
                        grouper.relationships(expected.getOne(), sizing -> {}).next();
                var keys = IntLists.mutable.empty();
                var properties =
                        MutableProperties.iterateProperties(BlockByteBuffer.wrap(relationship.mergedProperties()));
                while (properties.next()) {
                    keys.add(properties.key());
                }
                assertThat(keys.toSortedArray())
                        .as("properties of the relationship owned by node %d", expected.getOne())
                        .containsExactly(expected.getTwo());
            }
        }
    }

    @Test
    void memoryRequirementsPerRangeShouldCoverTheIrRecordsAllocatedForThatRange() throws IOException {
        int relationships = 1024;
        long nodeHighId = 2L * relationships;

        var irWriterFactory = new IrAndProperties(NodeIdRange.singleRange(nodeHighId));
        try (var writer = irWriterFactory.newWriter()) {
            for (int i = 0; i < relationships; i++) {
                new ImportRelationship(i, 2L * i, 0, (2L * i) + 1).apply(writer);
            }
        }

        var irMemory = new LocalMemoryTracker();
        var grouping = new SlotCountingGrouping(RelationshipsIRGrouping.arrayBackedGrouping(relationships, irMemory));
        try (var groupedIRs = irWriterFactory.applyIrData(PROPS_BUFFER_SIZE, MAX_PROPERTIES_BUFFERS, grouping)) {
            var grouper = groupedIRs.grouper(0);
            for (long nodeId = 0; nodeId < nodeHighId; nodeId++) {
                assertThat(grouper.relationships(nodeId, sizing -> {}))
                        .as("node %d must reach the relationship it takes part in", nodeId)
                        .hasNext();
            }

            assertThat(grouping.slotsUsed)
                    .as("a relationship is reachable from either of its two nodes, so it occupies one IR slot per node")
                    .isEqualTo(2L * relationships);

            long budgetForIrRecords =
                    RelationshipsIRGroupedByNode.memoryRequirementsPerRange(nodeHighId, relationships);
            assertThat(irMemory.usedNativeMemory() + nodeHighId * Long.BYTES)
                    .as("the IR record part of the budget must cover the IR records that get allocated")
                    .isLessThanOrEqualTo(budgetForIrRecords);
        }
    }

    private static class SlotCountingGrouping implements RelationshipsIRGrouping {

        private final RelationshipsIRGrouping delegate;

        private long slotsUsed;

        private SlotCountingGrouping(RelationshipsIRGrouping delegate) {
            this.delegate = delegate;
        }

        @Override
        public Writer writer() throws IOException {
            var writer = delegate.writer();
            return new Writer() {
                @Override
                public long set(
                        long previousIrSlot,
                        long idInIr,
                        long startNodeId,
                        long endNodeId,
                        long typeAndPropertiesSize,
                        long propertiesPtr)
                        throws IOException {
                    slotsUsed++;
                    return writer.set(
                            previousIrSlot, idInIr, startNodeId, endNodeId, typeAndPropertiesSize, propertiesPtr);
                }

                @Override
                public void close() throws IOException {
                    writer.close();
                }
            };
        }

        @Override
        public Reader reader() throws IOException {
            return delegate.reader();
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }

    private class IrAndProperties implements RelationshipsIRAndPropertiesWriterFactory {

        private final MutableList<RawIrRecord> rawRecords = Lists.mutable.empty();

        private final MutableList<EncodedIrRecord> encodedRecords = Lists.mutable.empty();

        private final NodeIdRange nodeIdRange;

        private int maxBytesPerWrite = Integer.MAX_VALUE;

        private IrAndProperties(NodeIdRange nodeIdRange) {
            this.nodeIdRange = nodeIdRange;
        }

        GroupedIRs applyIrData(int propertiesBufferSize, int maxPropertiesBuffers, int relationshipsPerRange)
                throws IOException {
            return applyIrData(
                    propertiesBufferSize,
                    maxPropertiesBuffers,
                    RelationshipsIRGrouping.arrayBackedGrouping(relationshipsPerRange, INSTANCE));
        }

        GroupedIRs applyIrData(int propertiesBufferSize, int maxPropertiesBuffers, RelationshipsIRGrouping grouping)
                throws IOException {
            irGrouping = grouping;

            var groupers = new RelationshipsIRGroupedByNode[nodeIdRange.numRanges()];
            for (int i = 0; i < groupers.length; i++) {
                groupers[i] = new RelationshipsIRGroupedByNode(
                        this,
                        irGrouping,
                        i,
                        propertiesBufferSize,
                        maxPropertiesBuffers,
                        writeContext.serializationContext(),
                        writeContext.idUpdates(),
                        EmptyMemoryTracker.INSTANCE);
            }

            long nextRelationshipId = 0;
            for (var rawRecord : rawRecords) {
                groupers[rawRecord.range].addRelationship(
                        nextRelationshipId++,
                        rawRecord.startNode,
                        rawRecord.type,
                        rawRecord.endNode,
                        rawRecord.properties);
            }

            for (var grouper : groupers) {
                grouper.allRelationshipsAdded(RelationshipsIRPhase.INITIAL_PASS);
            }

            for (var encodedRecord : encodedRecords) {
                groupers[encodedRecord.range].addRelationship(
                        encodedRecord.relationshipId,
                        encodedRecord.startNode,
                        encodedRecord.type,
                        encodedRecord.endNode,
                        encodedRecord.properties);
            }

            for (var grouper : groupers) {
                grouper.allRelationshipsAdded(RelationshipsIRPhase.FINAL_PASS);
            }

            return new GroupedIRs(groupers);
        }

        @Override
        public RelationshipsIRWriter newWriter() {
            return new RelationshipsIRWriter() {
                @Override
                public int writeInitial(
                        ApplicationMode mode,
                        long startNode,
                        long endNode,
                        int type,
                        long relationshipId,
                        Iterable<InputProperty> rawProperties) {
                    int range = range(Math.min(startNode, endNode));
                    rawRecords.add(new RawIrRecord(
                            range,
                            startNode,
                            type,
                            endNode,
                            Iterables.asList(Iterables.map(rawProperties, this::property))));
                    return range;
                }

                @Override
                public int writeFinal(
                        ApplicationMode mode,
                        long startNode,
                        long endNode,
                        int type,
                        long relationshipId,
                        ByteBuffer properties,
                        boolean propertiesOffloaded) {
                    int range = range(Math.max(startNode, endNode));
                    encodedRecords.add(new EncodedIrRecord(
                            range, relationshipId, startNode, type, endNode, encoded(properties, propertiesOffloaded)));
                    return range;
                }

                @Override
                public void close() {}

                private int range(long ownerId) {
                    return Math.toIntExact(ownerId / nodeIdRange.numNodesPerRange());
                }

                private EncodedProperties encoded(ByteBuffer properties, boolean propertiesOffloaded) {
                    if (properties == null) {
                        return null;
                    }

                    // though not really .... just wrapped for ease of testing
                    return new EncodedProperties(BlockByteBuffer.wrap(properties), propertiesOffloaded);
                }

                private PropertyKeyValue property(InputProperty property) {
                    return new PropertyKeyValue(property.propertyKeyId(), property.value());
                }
            };
        }

        @Override
        public int numberOfRanges() {
            return nodeIdRange.numRanges();
        }

        @Override
        public Range range(int rangeIx) {
            return nodeIdRange.range(rangeIx);
        }

        @Override
        public StoreChannel openPropertiesChannel(int rangeIx) throws IOException {
            var path = filesDataManager.relationshipsIRForRange(RangedFileType.RELATIONSHIPS_PROPERTIES, rangeIx);
            var channel = directory
                    .getFileSystem()
                    .open(path, Set.of(StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE));
            return new ShortWritingStoreChannel(channel, maxBytesPerWrite);
        }
    }

    /**
     * Behaves like an operating system that accepts only part of a write at a time: {@link StoreChannel#write} takes
     * at most {@code maxBytesPerWrite} bytes and reports how many it took, while {@link StoreChannel#writeAll} keeps
     * handing over the buffer until all of it has been accepted. Both sit on the same underlying channel, so the only
     * difference between them is the loop.
     */
    private static class ShortWritingStoreChannel extends DelegatingStoreChannel<StoreChannel> {

        private final int maxBytesPerWrite;

        private ShortWritingStoreChannel(StoreChannel delegate, int maxBytesPerWrite) {
            super(delegate);
            this.maxBytesPerWrite = maxBytesPerWrite;
        }

        @Override
        public int write(ByteBuffer src) throws IOException {
            int limit = src.limit();
            src.limit(Math.min(src.position() + maxBytesPerWrite, limit));
            try {
                return super.write(src);
            } finally {
                src.limit(limit);
            }
        }

        @Override
        public void writeAll(ByteBuffer src) throws IOException {
            while (src.hasRemaining()) {
                write(src);
            }
        }
    }

    private record DirectedRelationship(long id, long owner, int type, long other, RelationshipDirection direction) {
        private static DirectedRelationship create(Relationship relationship) {
            return new DirectedRelationship(
                    relationship.id(),
                    relationship.nodeId(),
                    relationship.type(),
                    relationship.otherNodeId(),
                    relationship.direction());
        }
    }

    private record ImportRelationship(long id, long startNode, int type, long endNode, InputProperty... properties) {
        void apply(RelationshipsIRWriter writer) throws IOException {
            writer.writeInitial(
                    ApplicationMode.CREATE, startNode, endNode, type, BlockConstants.NULL, List.of(properties));
        }

        DirectedRelationship toDirected(long owner) {
            if (startNode == endNode) {
                assert startNode == owner;
                return new DirectedRelationship(id, startNode, type, endNode, RelationshipDirection.LOOP);
            }

            if (owner == startNode) {
                return new DirectedRelationship(id, owner, type, endNode, RelationshipDirection.OUTGOING);
            }

            return new DirectedRelationship(id, owner, type, startNode, RelationshipDirection.INCOMING);
        }
    }

    private record GroupedIRs(RelationshipsIRGroupedByNode... groupers) implements AutoCloseable {

        int size() {
            return groupers.length;
        }

        RelationshipsIRGroupedByNode grouper(int range) {
            return groupers[range];
        }

        @Override
        public void close() throws IOException {
            IOUtils.closeAll(groupers);
        }
    }

    private record RawIrRecord(int range, long startNode, int type, long endNode, List<StorageProperty> properties) {}

    private record EncodedIrRecord(
            int range, long relationshipId, long startNode, int type, long endNode, EncodedProperties properties) {}

    private static final IndexUpdatesListener NO_OP_INDEX_UPDATES_LISTENER = new IndexUpdatesListener() {
        @Override
        public void indexUpdate(IndexEntryUpdate update) {}

        @Override
        public void applyAsync() {}

        @Override
        public void close() {}
    };
}
