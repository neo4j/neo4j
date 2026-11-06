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

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.BlockNodeCursor.BlockCursorType.CURSOR_FACTORY;
import static org.neo4j.internal.blockformat.CursorAccessPatternTracer.NO_TRACING;
import static org.neo4j.internal.blockformat.GraphUpdates.VersionCustomizations.SUPPORT_EVERYTHING;
import static org.neo4j.internal.blockformat.StoreTestUtilities.blockStoresForLatestKernelVersion;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.eclipse.collections.api.list.primitive.ImmutableIntList;
import org.eclipse.collections.impl.factory.primitive.IntLists;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.extension.ExtendWith;
import org.neo4j.configuration.Config;
import org.neo4j.internal.blockformat.CursorAccessPatternTracer.TracingCursorAccessPatternTracer;
import org.neo4j.internal.blockformat.PropertyValueFormat.PointerValue;
import org.neo4j.internal.blockformat.id.BlockTransactionIdSequenceProvider;
import org.neo4j.internal.kernel.api.exceptions.ConstraintViolationTransactionFailureException;
import org.neo4j.io.fs.EphemeralFileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.storageengine.api.LogMetadataProvider;
import org.neo4j.storageengine.api.LogMetadataProviderImpl;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.StorageCommand;
import org.neo4j.storageengine.api.StorageEntityCursor;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.LifeExtension;
import org.neo4j.test.extension.RandomExtension;
import org.neo4j.test.extension.pagecache.EphemeralPageCacheExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;
import org.neo4j.wal.EmptyLogTailMetadata;

@EphemeralPageCacheExtension
@ExtendWith({LifeExtension.class, RandomExtension.class})
abstract class AbstractMutableTest {
    static final BlockCommand.Dispatcher NO_MONITOR = new BlockCommand.Dispatcher.Adapter();
    static final long firstOtherNodeId = 1;

    final ArrayList<StorageProperty> noProps = new ArrayList<>();
    final ImmutableIntList noDeletedProps = IntLists.immutable.empty();

    @Inject
    PageCache pageCache;

    @Inject
    LifeSupport life;

    @Inject
    TestDirectory directory;

    @Inject
    EphemeralFileSystemAbstraction fs;

    @Inject
    RandomSupport random;

    TracingCursorAccessPatternTracer accessPatternTracer = new TracingCursorAccessPatternTracer();
    long nodeId;
    Stores stores;
    ConstraintViolationTransactionFailureException constraintViolationException;
    CommitSerializationBuffers commitSerializationBuffers;
    BlockCachedStoreCursors storeCursors;
    PropertyValueFormat propertyValueFormat;
    CursorContext cursorContext;
    long otherNodeId;
    BlockFormatVersion version;
    BlockNodeCursor nodeCursor;
    BlockPropertyCursor propertyCursor;
    BlockRelationshipTraversalCursor relationshipCursor;
    LogMetadataProvider logMetadataProvider;
    BlockTransactionIdSequenceProvider idSequenceProvider;

    @BeforeEach
    void beforeEach() throws IOException {
        nodeId = 0;
        otherNodeId = firstOtherNodeId;
        final var logTailMetadata = new EmptyLogTailMetadata(Config.defaults());
        logMetadataProvider = new LogMetadataProviderImpl(logTailMetadata);
        stores = blockStoresForLatestKernelVersion(
                        fs, BlockDatabaseLayout.ofFlat(directory.directory("db")), pageCache, logMetadataProvider)
                .with(accessPatternTracer)
                .build();
        life.add(stores);
        life.start();
        idSequenceProvider = new BlockTransactionIdSequenceProvider(stores.idGeneratorSupplier);
        constraintViolationException = null;
        cursorContext = CursorContext.NULL_CONTEXT;
        commitSerializationBuffers = new CommitSerializationBuffers(stores);
        storeCursors = new BlockCachedStoreCursors(stores, cursorContext);
        propertyValueFormat = new PropertyValueFormat(NULL, null, SUPPORT_EVERYTHING);
        version = stores.layoutVersion().latestSupportedVersion(logMetadataProvider.kernelVersion());
        nodeCursor = new BlockNodeCursor(stores, NO_TRACING, cursorContext, storeCursors, INSTANCE, CURSOR_FACTORY);
        propertyCursor = new BlockPropertyCursor(
                stores,
                NO_TRACING,
                cursorContext,
                storeCursors,
                INSTANCE,
                stores.layoutVersion().cursorSelector());
        relationshipCursor =
                new BlockRelationshipTraversalCursor(stores, NO_TRACING, cursorContext, storeCursors, INSTANCE);
    }

    @AfterEach
    void afterEach() {
        nodeCursor.close();
        propertyCursor.close();
        relationshipCursor.close();
        life.shutdown();
        storeCursors.close();
    }

    long otherNodeId() {
        return otherNodeId++;
    }

    ArrayList<StorageProperty> listOfSingleBigProperty() {
        var props = new ArrayList<StorageProperty>();
        props.add(0, new PropertyKeyValue(1, Values.of(new int[1000])));
        return props;
    }

    ArrayList<StorageProperty> listOfSingleProperty(int key, Object value) {
        var props = new ArrayList<StorageProperty>();
        props.add(new PropertyKeyValue(key, Values.of(value)));
        return props;
    }

    ArrayList<StorageProperty> listOfSingleSmallProperty() {
        var props = new ArrayList<StorageProperty>();
        props.add(new PropertyKeyValue(1, Values.of(3)));
        return props;
    }

    ArrayList<StorageProperty> listOfPropertiesForXd() {
        // Create as many properties as there are bytes in x1, this should
        // cause xd to be used (in theory it might cause a too big xd).
        return listOfProperties(
                Math.max(stores.recordSizes.x1NodeRecordUnitSize, stores.recordSizes.x1RelationshipsRecordUnitSize));
    }

    ArrayList<StorageProperty> listOfPropertiesForHuge() {
        return listOfProperties(stores.dynamicNodeStore.recordUnitsPerPage * stores.dynamicNodeStore.recordUnitSize);
    }

    ArrayList<StorageProperty> listOfPropertiesForXdOfSizeOne() {
        // Create as many properties as to flow into an XD record of size 1
        return listOfProperties(20);
    }

    ArrayList<StorageProperty> listOfProperties(int count) {
        return listOfProperties(count, 1);
    }

    ArrayList<StorageProperty> listOfProperties(int count, int keySpacing) {
        var props = new ArrayList<StorageProperty>();
        for (int i = 0; i < count; i++) {
            props.add(i, new PropertyKeyValue(i * keySpacing, Values.of(i)));
        }
        return props;
    }

    void apply(List<StorageCommand> commands) {
        try (var applier =
                new MinimalTestBlockTransactionApplier(stores, NO_MONITOR, storeCursors, logMetadataProvider)) {
            for (var c : commands) {
                applier.accept(c);
            }
        }
    }

    static Value getPointerValue(BigPropertyValueRecord record) {
        return Values.of(record.id());
    }

    ArrayList<StorageProperty> readProperties(BlockByteBuffer buffer) {
        var props = new ArrayList<StorageProperty>();
        MutableProperties.visitProperties(
                buffer,
                (key, buf) -> props.add(new PropertyKeyValue(
                        key,
                        PropertyValueFormat.read(
                                buf,
                                stores.bigPropertyValueStore,
                                stores.vectorStores,
                                storeCursors,
                                new TrackedReusableBlockByteBuffer(INSTANCE)))));
        return props;
    }

    void assertProperties(byte[] propertiesArray, List<StorageProperty> expectedProperties) {
        assertProperties(BlockByteBuffer.wrap(propertiesArray), expectedProperties);
    }

    void assertProperties(BlockByteBuffer propertiesBuffer, List<StorageProperty> expectedProperties) {
        var keys = new ArrayList<Integer>();
        var values = new ArrayList<Value>();
        if (propertiesBuffer != null) {
            MutableProperties.visitProperties(propertiesBuffer, (key, buf) -> {
                keys.add(key);
                values.add(
                        PropertyValueFormat.read(buf, null, null, null, new TrackedReusableBlockByteBuffer(INSTANCE)));
            });
        }
        int i = 0;
        assertThat(expectedProperties).hasSize(keys.size());
        for (var expected : expectedProperties) {
            assertThat(expected.propertyKeyId()).isEqualTo(keys.get(i));
            var actualValue = values.get(i);
            if (actualValue instanceof final PointerValue actualPointer) {
                // Compare long pointer directly to simplify test setup, this means
                // that the tests need to put a long in the expected list instead.
                assertThat(actualPointer.pointer()).isEqualTo(expected.value().asObject());
            } else {
                assertThat(expected.value()).isEqualTo(actualValue);
            }
            i++;
        }
    }

    List<StorageProperty> readProperties(StorageEntityCursor entityCursor) {
        var properties = new ArrayList<StorageProperty>();
        entityCursor.properties(propertyCursor, PropertySelection.ALL_PROPERTIES);
        while (propertyCursor.next()) {
            properties.add(new PropertyKeyValue(propertyCursor.propertyKey(), propertyCursor.propertyValue()));
        }
        return properties;
    }
}
