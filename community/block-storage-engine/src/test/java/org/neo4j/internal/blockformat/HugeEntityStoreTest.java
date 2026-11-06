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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.index.internal.gbptree.RecoveryCleanupWorkCollector.immediate;
import static org.neo4j.internal.blockformat.GraphUpdates.VersionCustomizations.SUPPORT_EVERYTHING;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.storageengine.api.PropertySelection.ALL_PROPERTIES;
import static org.neo4j.values.storable.Values.intValue;
import static org.neo4j.values.storable.Values.stringValue;

import java.io.IOException;
import java.util.Arrays;
import java.util.stream.IntStream;
import org.eclipse.collections.api.factory.primitive.IntLists;
import org.eclipse.collections.api.factory.primitive.IntObjectMaps;
import org.eclipse.collections.api.factory.primitive.IntSets;
import org.eclipse.collections.api.factory.primitive.LongObjectMaps;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.eclipse.collections.api.map.primitive.IntObjectMap;
import org.eclipse.collections.api.map.primitive.MutableIntObjectMap;
import org.eclipse.collections.api.map.primitive.MutableLongObjectMap;
import org.eclipse.collections.api.set.primitive.MutableIntSet;
import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.neo4j.common.EmptyDependencyResolver;
import org.neo4j.common.EntityType;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.index.internal.gbptree.DataTreeNotFoundException;
import org.neo4j.internal.blockformat.huge.HugeEntityStore;
import org.neo4j.internal.blockformat.huge.HugeStoreUpdater;
import org.neo4j.internal.blockformat.huge.MultiRootHugeEntityStore;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.io.pagecache.context.CursorContextFactory;
import org.neo4j.io.pagecache.tracing.DatabaseFlushEvent;
import org.neo4j.io.pagecache.tracing.PageCacheTracer;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.util.IdUpdateListener;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.LifeExtension;
import org.neo4j.test.extension.RandomExtension;
import org.neo4j.test.extension.pagecache.EphemeralPageCacheExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.values.storable.RandomValues;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

@EphemeralPageCacheExtension
@ExtendWith({RandomExtension.class, LifeExtension.class})
class HugeEntityStoreTest {
    protected static final BlockLayoutVersion LAYOUT_VERSION = BlockLayoutVersion_V1.INSTANCE;
    protected static final BlockFormatVersion FORMAT_VERSION = BlockFormatVersion.V1;

    @Inject
    protected PageCache pageCache;

    @Inject
    protected TestDirectory directory;

    @Inject
    protected FileSystemAbstraction filesystem;

    @Inject
    protected RandomSupport random;

    protected Config config;
    protected BlockDatabaseLayout layout;
    protected HugeEntityStore store;
    protected BigPropertyValueStore bigPropertyValueStore;
    protected VectorStoreHolder vectorStores;

    @BeforeEach
    void start() throws IOException {
        random.withConfiguration(RandomValues.newConfigurationBuilder()
                        .includeVectorTypes(false)
                        .build() /* Vectors use dedicated store. */)
                .reset();
        config = Config.defaults(GraphDatabaseSettings.neo4j_home, directory.homePath());
        layout = BlockDatabaseLayout.of(config);
        filesystem.mkdirs(layout.databaseDirectory());
        bigPropertyValueStore = StoreTestUtilities.startBigPropertyValuesStore(filesystem, config, layout, pageCache);
        vectorStores = StoreTestUtilities.startVectorStores(filesystem, config, layout, pageCache);
        store = startStore();
    }

    @AfterEach
    void stop() throws IOException {
        store.close();
        bigPropertyValueStore.close();
        vectorStores.close();
    }

    @ParameterizedTest
    @EnumSource(EntityType.class)
    void shouldWriteAndReadPropertiesForDifferentNodes(EntityType entityType) throws IOException {
        // given
        var entityIds = randomEntityIds();
        var propertiesPerEntity = LongObjectMaps.mutable.<MutableIntObjectMap<Value>>empty();

        // when
        try (var updater = store.updater(FORMAT_VERSION, NULL_CONTEXT)) {
            for (var entityId : entityIds) {
                store.createHugeProperties(entityId, entityType, NULL_CONTEXT);
                var properties = randomProperties();
                propertiesPerEntity.put(entityId, properties);
                setProperties(entityId, entityType, updater, properties);
            }
        }
        assertValues(entityIds, entityType, propertiesPerEntity);

        // and when
        for (var i = 0; i < 10; i++) {
            try (var updater = store.updater(FORMAT_VERSION, NULL_CONTEXT)) {
                for (var entityId : entityIds) {
                    var existingProperties = propertiesPerEntity.get(entityId);
                    var numChanges = random.nextInt(1, 10);
                    for (var c = 0; c < numChanges; c++) {
                        if (random.nextFloat() < 0.3 && !existingProperties.isEmpty()) {
                            // remove
                            var key = randomKeys(existingProperties, 1)[0];
                            updater.removeProperty(entityId, entityType, key);
                            existingProperties.remove(key);
                        } else {
                            var key = random.nextBoolean()
                                    // set new
                                    ? randomKey()
                                    // change existing
                                    : randomKey(existingProperties);
                            var value = random.nextValue();
                            updater.setProperty(entityId, entityType, key, serialize(entityId, entityType, value));
                            existingProperties.put(key, value);
                        }
                    }
                }
            }
            assertValues(entityIds, entityType, propertiesPerEntity);
        }

        // then
        restartStore();
        assertValues(entityIds, entityType, propertiesPerEntity);
    }

    @ParameterizedTest
    @EnumSource(EntityType.class)
    void shouldDeleteEntitiesFromStore(EntityType entityType) throws IOException {
        // given
        var entityIds = randomEntityIds();
        var propertiesPerEntity = LongObjectMaps.mutable.<MutableIntObjectMap<Value>>empty();
        try (var updater = store.updater(FORMAT_VERSION, NULL_CONTEXT)) {
            for (var entityId : entityIds) {
                store.createHugeProperties(entityId, entityType, NULL_CONTEXT);
                var properties = randomProperties();
                propertiesPerEntity.put(entityId, properties);
                setProperties(entityId, entityType, updater, properties);
            }
        }

        // when
        for (var entityId : entityIds) {
            var existingProperties = propertiesPerEntity.get(entityId);
            try (var updater = store.updater(FORMAT_VERSION, NULL_CONTEXT)) {
                for (var key : existingProperties.keySet().toArray()) {
                    updater.removeProperty(entityId, entityType, key);
                }
            }
            store.deleteHugeProperties(entityId, entityType, NULL_CONTEXT);
        }

        // then
        try (var storeCursors = new SpecificStoreCursors(bigPropertyValueStore);
                var reusedBigValueBuffer = new TrackedReusableBlockByteBuffer(EmptyMemoryTracker.INSTANCE)) {
            for (var entityId : entityIds) {
                assertThatThrownBy(() -> {
                            try (var updater = store.updater(FORMAT_VERSION, NULL_CONTEXT)) {
                                updater.setProperty(
                                        entityId, entityType, 0, serialize(entityId, entityType, random.nextValue()));
                            }
                        })
                        .isInstanceOf(DataTreeNotFoundException.class);
                assertThatThrownBy(() -> store.readProperties(
                                entityId,
                                entityType,
                                ALL_PROPERTIES,
                                storeCursors,
                                NULL_CONTEXT,
                                false,
                                reusedBigValueBuffer))
                        .isInstanceOf(DataTreeNotFoundException.class);
            }
        }
    }

    @Test
    void shouldReadIntMaxPropertyKey() throws IOException {
        // given
        var entityId = randomEntityId();
        var lowKey = Integer.MAX_VALUE - 10;
        var highKey = Integer.MAX_VALUE;

        // when
        store.createHugeProperties(entityId, EntityType.NODE, NULL_CONTEXT);
        var expectedValues = IntObjectMaps.mutable.<Value>empty();
        try (var updater = store.updater(FORMAT_VERSION, NULL_CONTEXT)) {
            for (long key = lowKey; key <= highKey; key++) {
                int intKey = (int) key;
                var value = intValue(intKey);
                updater.setProperty(entityId, EntityType.NODE, intKey, serialize(entityId, EntityType.NODE, value));
                expectedValues.put(intKey, value);
            }
        }

        // then
        assertValues(new long[] {entityId}, EntityType.NODE, LongObjectMaps.mutable.of(entityId, expectedValues));
    }

    @Test
    void shouldHandleWeirdSelectionsIncludingNullToken() throws IOException {
        // given
        var entityId = randomEntityId();
        var key1 = 1;
        var key2 = 2;
        var value1 = stringValue("abc");
        var value2 = stringValue("def");
        store.createHugeProperties(entityId, EntityType.NODE, NULL_CONTEXT);
        try (var updater = store.updater(FORMAT_VERSION, NULL_CONTEXT)) {
            updater.setProperty(entityId, EntityType.NODE, key1, serialize(entityId, EntityType.NODE, value1));
            updater.setProperty(entityId, EntityType.NODE, key2, serialize(entityId, EntityType.NODE, value2));
        }

        // when
        try (var storeCursors = new SpecificStoreCursors(bigPropertyValueStore);
                var reusedBigValueBuffer = new TrackedReusableBlockByteBuffer(EmptyMemoryTracker.INSTANCE)) {
            assertSelection(
                    entityId,
                    EntityType.NODE,
                    IntObjectMaps.mutable.of(key1, value1, key2, value2),
                    new int[] {-1, key1, key2},
                    storeCursors,
                    reusedBigValueBuffer);
            assertSelection(
                    entityId,
                    EntityType.NODE,
                    IntObjectMaps.mutable.of(key2, value2),
                    new int[] {-1, -1, key2},
                    storeCursors,
                    reusedBigValueBuffer);
            assertSelection(
                    entityId,
                    EntityType.NODE,
                    IntObjectMaps.mutable.empty(),
                    new int[] {-1, -1, -1},
                    storeCursors,
                    reusedBigValueBuffer);
        }
    }

    @Test
    void shouldWriteAndReadNodeLabels() throws IOException {
        // given
        var nodeIds = randomEntityIds();
        var labelsPerNode = LongObjectMaps.mutable.<MutableIntSet>empty();

        // when
        try (var updater = store.updater(FORMAT_VERSION, NULL_CONTEXT)) {
            for (var nodeId : nodeIds) {
                store.createHugeNodeLabels(nodeId, NULL_CONTEXT);
                var labels = randomLabels();
                labelsPerNode.put(nodeId, labels);
                for (int label : labels.toArray()) {
                    updater.addNodeLabel(nodeId, label);
                }
            }
        }
        assertLabels(nodeIds, labelsPerNode);

        // and when
        for (var i = 0; i < 10; i++) {
            try (var updater = store.updater(FORMAT_VERSION, NULL_CONTEXT)) {
                for (var nodeId : nodeIds) {
                    var existingLabels = labelsPerNode.get(nodeId);
                    var numChanges = random.nextInt(1, 10);
                    for (var c = 0; c < numChanges; c++) {
                        if (random.nextFloat() < 0.3 && !existingLabels.isEmpty()) {
                            // remove
                            var label = random.among(existingLabels.toArray());
                            updater.removeNodeLabel(nodeId, label);
                            existingLabels.remove(label);
                        } else {
                            int label;
                            do {
                                label = randomLabel();
                            } while (existingLabels.contains(label));
                            updater.addNodeLabel(nodeId, label);
                            existingLabels.add(label);
                        }
                    }
                }
            }
            assertLabels(nodeIds, labelsPerNode);
        }

        // then
        restartStore();
        assertLabels(nodeIds, labelsPerNode);
    }

    protected HugeEntityStore startStore() {
        return new MultiRootHugeEntityStore(
                pageCache,
                filesystem,
                layout.hugeEntityStore(),
                immediate(),
                false,
                CursorContextFactory.NULL_CONTEXT_FACTORY,
                PageCacheTracer.NULL,
                config,
                "db",
                bigPropertyValueStore,
                vectorStores,
                Stores.openOptions(config, pageCache),
                LAYOUT_VERSION,
                EmptyDependencyResolver.EMPTY_RESOLVER);
    }

    private void restartStore() throws IOException {
        store.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        store.close();
        store = startStore();
    }

    private void setProperties(
            long entityId, EntityType entityType, HugeStoreUpdater updater, IntObjectMap<Value> properties)
            throws IOException {
        for (var key : properties.keySet().toSortedArray()) {
            updater.setProperty(entityId, entityType, key, serialize(entityId, entityType, properties.get(key)));
        }
    }

    private void assertValues(
            long[] entityIds,
            EntityType entityType,
            MutableLongObjectMap<MutableIntObjectMap<Value>> propertiesPerEntity)
            throws IOException {
        try (var storeCursors = new SpecificStoreCursors(bigPropertyValueStore);
                var reusedBigValueBuffer = new TrackedReusableBlockByteBuffer(EmptyMemoryTracker.INSTANCE)) {
            for (var entityId : entityIds) {
                var properties = propertiesPerEntity.get(entityId);
                assertSelection(
                        entityId,
                        entityType,
                        properties,
                        randomKeys(properties, 1),
                        storeCursors,
                        reusedBigValueBuffer);
                assertSelection(
                        entityId,
                        entityType,
                        properties,
                        randomKeys(properties, Math.min(random.nextInt(2, 5), properties.size())),
                        storeCursors,
                        reusedBigValueBuffer);
                assertSelection(entityId, entityType, properties, null /*all*/, storeCursors, reusedBigValueBuffer);
            }
        }

        var expectedEntityIdsSet = LongSets.mutable.of(entityIds);
        var visitor = visitAllEntities();
        var actualEntityIdsSet =
                switch (entityType) {
                    case NODE -> visitor.nodesWithProperties;
                    case RELATIONSHIP -> visitor.relationshipsWithProperties;
                };
        assertThat(actualEntityIdsSet).isEqualTo(expectedEntityIdsSet);
    }

    private void assertLabels(long[] nodeIds, MutableLongObjectMap<MutableIntSet> labelsPerNode) throws IOException {
        for (var nodeId : nodeIds) {
            var readLabels = store.readNodeLabels(nodeId, NULL_CONTEXT);
            var expectedLabels = labelsPerNode.get(nodeId);
            assertThat(store.hasNodeLabels(nodeId, NULL_CONTEXT)).isEqualTo(!expectedLabels.isEmpty());
            assertThat(readLabels).isEqualTo(expectedLabels.toSortedArray());
            expectedLabels.forEach(label ->
                    assertThat(store.hasNodeLabel(nodeId, label, NULL_CONTEXT)).isTrue());
        }

        var expectedNodeIdsSet = LongSets.mutable.of(nodeIds);
        var visitor = visitAllEntities();
        var actualNodeIdsSet = visitor.nodesWithLabels;
        assertThat(actualNodeIdsSet).isEqualTo(expectedNodeIdsSet);
    }

    private Visitor visitAllEntities() throws IOException {
        var visitor = new Visitor();
        store.visitEntities(NULL_CONTEXT, visitor);
        return visitor;
    }

    private static class Visitor implements HugeEntityStore.HugeEntityVisitor {
        private final MutableLongSet nodesWithProperties = LongSets.mutable.empty();
        private final MutableLongSet relationshipsWithProperties = LongSets.mutable.empty();
        private final MutableLongSet nodesWithLabels = LongSets.mutable.empty();

        @Override
        public void nodeProperties(long nodeId) {
            nodesWithProperties.add(nodeId);
        }

        @Override
        public void relationshipProperties(long relationshipId) {
            relationshipsWithProperties.add(relationshipId);
        }

        @Override
        public void nodeLabels(long nodeId) {
            nodesWithLabels.add(nodeId);
        }
    }

    private void assertSelection(
            long entityId,
            EntityType entityType,
            IntObjectMap<Value> properties,
            int[] selectedKeys,
            SpecificStoreCursors storeCursors,
            TrackedReusableBlockByteBuffer reusedBigValueBuffer) {
        var selection = PropertySelection.selection(selectedKeys);
        var keysOnlySelection = PropertySelection.onlyKeysSelection(selectedKeys);
        assertReadValues(entityId, entityType, properties, keysOnlySelection, storeCursors, reusedBigValueBuffer);
        assertReadValues(entityId, entityType, properties, selection, storeCursors, reusedBigValueBuffer);
    }

    private void assertReadValues(
            long entityId,
            EntityType entityType,
            IntObjectMap<Value> properties,
            PropertySelection selection,
            SpecificStoreCursors storeCursors,
            TrackedReusableBlockByteBuffer reusedBigValueBuffer) {
        var readProperties = store.readProperties(
                entityId, entityType, selection, storeCursors, NULL_CONTEXT, true, reusedBigValueBuffer);
        var expectedProperties = selectionOf(properties, selection);
        assertThat(readProperties.keys()).isEqualTo(expectedProperties.keys());
        if (IntStream.of(readProperties.keys()).anyMatch(selection::includeValue)) {
            var eagerlyReadValues = Arrays.stream(readProperties.values())
                    .map(value -> PropertyValueFormat.ensureEagerlyRead(value, EmptyMemoryTracker.INSTANCE))
                    .toArray(Value[]::new);
            assertThat(eagerlyReadValues).isEqualTo(expectedProperties.values());
        } else {
            var emptyValues = Arrays.stream(expectedProperties.keys())
                    .mapToObj(k -> Values.NO_VALUE)
                    .toArray(Value[]::new);
            assertThat(readProperties.values()).isEqualTo(emptyValues);
        }
        var eagerlyReadRawValues = Arrays.stream(readProperties.rawValues())
                .map(buffer -> PropertyValueFormat.ensureEagerlyRead(
                        PropertyValueFormat.read(
                                buffer, bigPropertyValueStore, vectorStores, storeCursors, reusedBigValueBuffer),
                        EmptyMemoryTracker.INSTANCE))
                .toArray(Value[]::new);
        assertThat(eagerlyReadRawValues).isEqualTo(expectedProperties.values());

        assertThat(store.hasProperties(entityId, entityType, NULL_CONTEXT)).isTrue();
    }

    private HugeEntityStore.HugeProperties selectionOf(IntObjectMap<Value> properties, PropertySelection selection) {
        var keysList = IntLists.mutable.empty();
        properties.keySet().forEach(key -> {
            if (selection.test(key)) {
                keysList.add(key);
            }
        });
        var keys = keysList.toSortedArray();
        var values = new Value[keys.length];
        for (var i = 0; i < keys.length; i++) {
            values[i] = properties.get(keys[i]);
        }
        return new HugeEntityStore.HugeProperties(keys, values, null);
    }

    private int[] randomKeys(IntObjectMap<Value> properties, int count) {
        return random.selection(properties.keySet().toArray(), count, count, false);
    }

    private int randomKey(IntObjectMap<Value> properties) {
        return random.among(properties.keySet().toArray());
    }

    protected BlockByteBuffer serialize(long entityId, EntityType entityType, Value value) throws IOException {
        var format = new PropertyValueFormat(entityId, entityType, SUPPORT_EVERYTHING);
        var serializedValue = BlockByteBuffer.allocate((int) format.worstCaseSize(value));
        format.prepare(serializedValue);
        value.writeTo(format);
        serializedValue.flip();
        var records = bigPropertyValueStore.allocate(
                entityId, entityType, serializedValue, NULL_CONTEXT, EmptyMemoryTracker.INSTANCE);
        try (var cursor = bigPropertyValueStore.openWriteCursor(NULL_CONTEXT)) {
            bigPropertyValueStore.write(
                    cursor,
                    records,
                    StoreTestUtilities.LATEST_LAYOUT_VERSION,
                    BlockFormatVersion.V1,
                    IdUpdateListener.DIRECT,
                    NULL_CONTEXT);
        }
        return serializedValue;
    }

    protected MutableIntObjectMap<Value> randomProperties() {
        var properties = IntObjectMaps.mutable.<Value>empty();
        var count = random.nextInt(20, 200);
        for (var i = 0; i < count; i++) {
            int key;
            do {
                key = randomKey();
            } while (properties.containsKey(key));
            properties.put(key, random.nextValue());
        }
        return properties;
    }

    private MutableIntSet randomLabels() {
        int count = random.nextInt(20, 200);
        var labels = IntSets.mutable.empty();
        for (int i = 0; i < count; i++) {
            labels.add(randomLabel());
        }
        return labels;
    }

    private int randomKey() {
        return random.nextInt(0, BlockLimitations.MAX_PROPERTY_KEY_TOKEN_ID);
    }

    private int randomLabel() {
        return random.nextInt(0, BlockLimitations.MAX_LABEL_TOKEN_ID);
    }

    protected long[] randomEntityIds() {
        var set = LongSets.mutable.empty();
        var count = random.nextInt(5, 20);
        for (var i = 0; i < count; i++) {
            long entityId;
            do {
                entityId = randomEntityId();
            } while (!set.add(entityId));
        }
        return set.toArray();
    }

    private long randomEntityId() {
        return random.nextLong(BlockLimitations.MAX_NODE_ID);
    }
}
