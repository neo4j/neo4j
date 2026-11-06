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

import static org.apache.commons.lang3.ArrayUtils.EMPTY_INT_ARRAY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.neo4j.internal.blockformat.GraphUpdates.VersionCustomizations.SUPPORT_EVERYTHING;
import static org.neo4j.internal.blockformat.GraphUpdates.versionCustomizations;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;

import java.io.IOException;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.commons.lang3.mutable.MutableInt;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.eclipse.collections.api.factory.primitive.IntSets;
import org.eclipse.collections.api.list.primitive.MutableIntList;
import org.eclipse.collections.impl.factory.primitive.IntLists;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.neo4j.common.EntityType;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.exceptions.InvalidArgumentException;
import org.neo4j.gqlstatus.ErrorGqlStatusObjectAssertions;
import org.neo4j.gqlstatus.GqlStatusInfoCodes;
import org.neo4j.graphdb.Vector;
import org.neo4j.internal.blockformat.BigPropertyValueRecord.BigPropertyValueCreations;
import org.neo4j.internal.blockformat.BigPropertyValueRecord.BigPropertyValueDeletions;
import org.neo4j.internal.blockformat.MutableProperties.DecodedProperty;
import org.neo4j.internal.blockformat.MutableProperties.DeletedProperty;
import org.neo4j.internal.blockformat.MutableProperties.Property;
import org.neo4j.internal.blockformat.PropertyValueFormat.BigPropertyReadPointerValue;
import org.neo4j.internal.blockformat.PropertyValueFormat.PointerValue;
import org.neo4j.internal.blockformat.VectorPropertyValueRecord.VectorRecordId;
import org.neo4j.internal.blockformat.VectorPropertyValueRecord.VectorValueCreations;
import org.neo4j.internal.blockformat.VectorPropertyValueRecord.VectorValueDeletions;
import org.neo4j.internal.blockformat.id.BlockTransactionIdSequenceProvider;
import org.neo4j.internal.id.IdSequenceProvider;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.kernel.lifecycle.LifecycleAdapter;
import org.neo4j.storageengine.api.LogMetadataProviderImpl;
import org.neo4j.storageengine.util.IdUpdateListener;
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
class MutablePropertiesTest {
    @Inject
    private PageCache pageCache;

    @Inject
    private TestDirectory directory;

    @Inject
    private LifeSupport life;

    @Inject
    private RandomSupport random;

    private BlockByteBuffer inputBuffer;
    private BlockByteBuffer outputBuffer;
    private MutableIntList unchangedProperties;
    private MutableIntList changedProperties;
    private MutableIntList changedIdentical;

    private BigPropertyValueStore bigValueStore;
    private VectorStoreHolder vectorStores;
    private IdSequenceProvider idSequenceProvider;
    private Stores stores;
    private BlockCachedStoreCursors cursors;
    private GraphUpdates.VersionCustomizations versionCustomizations;
    private LogMetadataProviderImpl lgpi;
    private GraphUpdates.SerializationContext serializationContext;
    private TrackedReusableBlockByteBuffer reusedBuffer;
    private BlockLayoutVersion layoutVersion;
    private BlockFormatVersion formatVersion;
    // from nothing

    @BeforeEach
    void setUp() throws IOException {
        var kernelVersion = KernelVersion.GLORIOUS_FUTURE;
        var config = Config.newBuilder()
                .set(GraphDatabaseInternalSettings.latest_kernel_version, kernelVersion.version())
                .build();
        var logTailMetadata = new EmptyLogTailMetadata(config);
        lgpi = new LogMetadataProviderImpl(logTailMetadata);

        stores = Stores.blockStores(
                        directory.getFileSystem(),
                        BlockDatabaseLayout.ofFlat(directory.directory("db")),
                        pageCache,
                        BlockStoreVersions.INSTANCE,
                        lgpi)
                .with(VectorStoreHolderFactory.defaultWith(DirectVectorStoreCreator.of(() -> stores.vectorStores)))
                .build();
        life.add(stores);
        bigValueStore = stores.bigPropertyValueStore;
        vectorStores = stores.vectorStores;
        inputBuffer = BlockByteBuffer.allocate(500);
        outputBuffer = BlockByteBuffer.allocate(500);
        unchangedProperties = IntLists.mutable.empty();
        changedProperties = IntLists.mutable.empty();
        changedIdentical = IntLists.mutable.empty();
        idSequenceProvider = new BlockTransactionIdSequenceProvider(stores.idGeneratorSupplier);
        cursors = new BlockCachedStoreCursors(stores, NULL_CONTEXT);
        versionCustomizations = versionCustomizations(logTailMetadata.kernelVersion());
        life.add(LifecycleAdapter.onShutdown(cursors::close));
        reusedBuffer = new TrackedReusableBlockByteBuffer(INSTANCE);
        layoutVersion = stores.layoutVersion();
        formatVersion = stores.layoutVersion().latestSupportedVersion(kernelVersion);
        serializationContext = new GraphUpdates.SerializationContext(
                BlockCommandReaderFactory.INSTANCE.get(logTailMetadata.kernelVersion()),
                formatVersion,
                stores,
                null,
                new CommitSerializationBuffers(stores),
                null,
                null,
                cursors,
                cursors.context(),
                INSTANCE,
                idSequenceProvider,
                false,
                false,
                reusedBuffer);
    }

    private Map<Integer, Value> getPropertiesFromBuffer(BlockByteBuffer buffer) {
        var map = new HashMap<Integer, Value>();
        MutableProperties.visitProperties(
                buffer,
                (key, buf) -> map.put(
                        key,
                        PropertyValueFormat.read(buf, null, null, null, new TrackedReusableBlockByteBuffer(INSTANCE))));
        return map;
    }

    private static Value getBigValue() {
        var ints = new int[Properties.MAX_INLINED_VALUE_SIZE];
        for (int i = 0; i < ints.length; i++) {
            ints[i] = (i + 1000) % 5;
        }
        return Values.of(ints);
    }

    private static Value getVectorValue() {
        return Values.int32Vector(1, 2, 3, 4);
    }

    private void applyPropertyChanges(
            MutableProperties properties, Map<Integer, Value> addsAndUpdates, List<Integer> deletes) {
        if (addsAndUpdates != null) {
            for (var key : addsAndUpdates.keySet()) {
                properties.addOrUpdate(key, addsAndUpdates.get(key));
            }
        }
        if (deletes != null) {
            for (var key : deletes) {
                properties.remove(key);
            }
        }
    }

    // Tests adding the first property
    @Test
    void addProperty() {
        var properties = MutableProperties.empty(0, EntityType.NODE);
        var adds = Map.of(1, Values.of("hello"));
        applyPropertyChanges(properties, adds, null);
        properties.merge(
                null,
                outputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.EMPTY);
        outputBuffer.flip();

        assertThat(getPropertiesFromBuffer(outputBuffer)).isEqualTo(adds);
    }

    @Test
    void addPropertyThatFitsWithWorstCaseSizeTooBigAndBestCaseNotTooBig() {
        inputBuffer = BlockByteBuffer.allocate(1024 * 10);
        outputBuffer = BlockByteBuffer.allocate(1024 * 10);
        int key = 1;
        int maxPropertySize = 8192;
        var properties = MutableProperties.empty(0, EntityType.NODE, maxPropertySize);
        String[] strings = Stream.generate(() -> " ".repeat(128))
                .limit(maxPropertySize / 128 / 2)
                .toArray(String[]::new);
        var adds = Map.of(key, (Value) Values.stringArray(strings));
        applyPropertyChanges(properties, adds, null);

        var created = new ArrayList<BigPropertyValueRecord>();
        // from nothing
        properties.merge(
                null,
                outputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.mutations(
                        bigValueStore,
                        created::add,
                        BigPropertyValueDeletions.NO_DELETIONS,
                        vectorStores,
                        VectorValueCreations.NO_CREATIONS,
                        VectorValueDeletions.NO_DELETIONS));
        outputBuffer.flip();

        var propertyValue = getPropertiesFromBuffer(outputBuffer).get(key);
        assertThat(created).hasSize(1);
        var record = created.getFirst();
        assertThat(propertyValue)
                .asInstanceOf(InstanceOfAssertFactories.type(BigPropertyReadPointerValue.class))
                .extracting(PointerValue::pointer)
                .isEqualTo(record.id());
    }

    @Test
    void addPropertyThatDoesNotFitWithWorstCaseSizeTooBigAndBestCaseNotTooBig() {
        inputBuffer = BlockByteBuffer.allocate(1024 * 10);
        outputBuffer = BlockByteBuffer.allocate(1024 * 10);
        int key = 1;
        int maxPropertySize = 8192;
        var properties = MutableProperties.empty(0, EntityType.NODE, maxPropertySize);
        String[] strings = Stream.generate(() -> "❣".repeat(128))
                .limit(maxPropertySize / 128 / 2)
                .toArray(String[]::new);
        var adds = Map.of(key, (Value) Values.stringArray(strings));
        applyPropertyChanges(properties, adds, null);

        ErrorGqlStatusObjectAssertions.assertThatThrownBy(
                        () -> { // from nothing
                            properties.merge(
                                    null,
                                    outputBuffer,
                                    unchangedProperties,
                                    changedProperties,
                                    changedIdentical,
                                    false,
                                    serializationContext,
                                    NonInlineStorageContext.noMutations(bigValueStore, vectorStores));
                        })
                .isInstanceOf(InvalidArgumentException.class)
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22NBF);
    }

    @Test
    void addPropertyThatDoesNotFitWithWorstCaseSizeTooBigAndBestCaseTooBig() {
        inputBuffer = BlockByteBuffer.allocate(1024 * 10);
        outputBuffer = BlockByteBuffer.allocate(1024 * 10);
        int key = 1;
        int maxPropertySize = 8192;
        var properties = MutableProperties.empty(0, EntityType.NODE, maxPropertySize);
        String[] strings = Stream.generate(() -> "❣".repeat(128))
                .limit(maxPropertySize / 128)
                .toArray(String[]::new);
        var adds = Map.of(key, (Value) Values.stringArray(strings));
        applyPropertyChanges(properties, adds, null);

        ErrorGqlStatusObjectAssertions.assertThatThrownBy(
                        () -> { // from nothing
                            properties.merge(
                                    null,
                                    outputBuffer,
                                    unchangedProperties,
                                    changedProperties,
                                    changedIdentical,
                                    false,
                                    serializationContext,
                                    NonInlineStorageContext.noMutations(bigValueStore, vectorStores));
                        })
                .isInstanceOf(InvalidArgumentException.class)
                .hasGqlStatus(GqlStatusInfoCodes.STATUS_22NBF);
    }

    // Tests updating a single property
    @Test
    void updateProperty() {
        // Setup input buffer with one property
        var properties = MutableProperties.empty(0, EntityType.NODE);
        final int key = 1;
        applyPropertyChanges(properties, Map.of(key, Values.of("hello")), null);
        // from nothing
        properties.merge(
                null,
                inputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.EMPTY);
        inputBuffer.flip();

        // Update the existing property
        properties = MutableProperties.empty(0, EntityType.NODE);
        var updates = Map.of(key, Values.of("goodbye"));
        applyPropertyChanges(properties, updates, null);
        properties.merge(
                inputBuffer,
                outputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.EMPTY);
        outputBuffer.flip();

        assertThat(getPropertiesFromBuffer(outputBuffer)).isEqualTo(updates);
    }

    @Test
    void updateIdenticalProperty() {
        // Setup input buffer with one property
        var properties = MutableProperties.empty(0, EntityType.NODE);
        final int key = 1;
        Map<Integer, Value> values = Map.of(key, Values.of("hello"));
        applyPropertyChanges(properties, values, null);
        // from nothing
        properties.merge(
                null,
                inputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.EMPTY);
        inputBuffer.flip();
        unchangedProperties.clear();
        changedProperties.clear();

        // Update the existing property to the same value
        properties = MutableProperties.empty(0, EntityType.NODE);
        applyPropertyChanges(properties, values, null);
        properties.merge(
                inputBuffer,
                outputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.EMPTY);
        outputBuffer.flip();

        assertThat(unchangedProperties.contains(key)).isTrue();
        assertThat(changedIdentical.contains(key)).isTrue();
        assertThat(changedProperties.isEmpty()).isTrue();
        assertThat(getPropertiesFromBuffer(outputBuffer)).isEqualTo(values);
    }

    // Tests removing a single property
    @Test
    void removeProperty() {
        // Setup input buffer with one property
        var properties = MutableProperties.empty(0, EntityType.NODE);
        final int key = 1;
        applyPropertyChanges(properties, Map.of(key, Values.of("hello")), null);
        // from nothing
        properties.merge(
                null,
                inputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.EMPTY);
        inputBuffer.flip();

        // Update the existing property
        properties = MutableProperties.empty(0, EntityType.NODE);
        applyPropertyChanges(properties, null, List.of(key));
        properties.merge(
                inputBuffer,
                outputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.EMPTY);
        outputBuffer.flip();

        assertThat(getPropertiesFromBuffer(outputBuffer)).isEqualTo(Map.of());
    }

    // Tests small vs large key delta format flag
    @Test
    void smallAndLargeKey() {
        final int smallKey = 1;
        final int largeKey = smallKey + MutableProperties.SMALL_KEY_DELTA_THRESHOLD + 1;
        var adds = Map.of(smallKey, Values.of("small"), largeKey, Values.of("large"));
        var properties = MutableProperties.empty(0, EntityType.NODE);
        applyPropertyChanges(properties, adds, null);
        properties.merge(
                null,
                outputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.EMPTY);
        outputBuffer.flip();

        assertThat(getPropertiesFromBuffer(outputBuffer)).isEqualTo(adds);
    }

    // Tests small vs large number of properties format flag
    @Test
    void manyKeys() {
        Map<Integer, Value> adds = new HashMap<>();
        for (int key = 0; key < MutableProperties.SMALL_LENGTH_THRESHOLD + 1; key++) {
            adds.put(key, Values.of(key));
        }

        var properties = MutableProperties.empty(0, EntityType.NODE);
        applyPropertyChanges(properties, adds, null);
        properties.merge(
                null,
                outputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.EMPTY);
        outputBuffer.flip();

        assertThat(getPropertiesFromBuffer(outputBuffer)).isEqualTo(adds);
    }

    @Test
    void manySmallAndLargeKeys() {
        Map<Integer, Value> adds = new HashMap<>();
        int key = 0;
        for (; key < MutableProperties.SMALL_LENGTH_THRESHOLD + 1; key++) {
            adds.put(key, Values.of(key));
        }
        adds.put(key + MutableProperties.SMALL_KEY_DELTA_THRESHOLD + 1, Values.of("big delta"));

        var properties = MutableProperties.empty(0, EntityType.NODE);
        applyPropertyChanges(properties, adds, null);
        properties.merge(
                null,
                outputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.EMPTY);
        outputBuffer.flip();

        assertThat(getPropertiesFromBuffer(outputBuffer)).isEqualTo(adds);
    }

    @Test
    void createBigValue() {
        final int key = 1;
        var properties = MutableProperties.empty(0, EntityType.NODE);
        var adds = Map.of(key, getBigValue());
        applyPropertyChanges(properties, adds, null);
        var created = new ArrayList<BigPropertyValueRecord>();
        // from nothing
        properties.merge(
                null,
                outputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.mutations(
                        bigValueStore,
                        created::add,
                        BigPropertyValueDeletions.NO_DELETIONS,
                        vectorStores,
                        VectorValueCreations.NO_CREATIONS,
                        VectorValueDeletions.NO_DELETIONS));
        outputBuffer.flip();

        var propertyValue = getPropertiesFromBuffer(outputBuffer).get(key);
        assertThat(created).hasSize(1);
        var record = created.getFirst();
        assertThat(propertyValue)
                .asInstanceOf(InstanceOfAssertFactories.type(BigPropertyReadPointerValue.class))
                .extracting(PointerValue::pointer)
                .isEqualTo(record.id());
    }

    @Test
    void removeBigValue() {
        final int key = 1;
        var properties = MutableProperties.empty(0, EntityType.NODE);
        var adds = Map.of(key, getBigValue());
        applyPropertyChanges(properties, adds, null);
        var created = new ArrayList<BigPropertyValueRecord>();
        // from nothing
        properties.merge(
                null,
                inputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.mutations(
                        bigValueStore,
                        created::add,
                        BigPropertyValueDeletions.NO_DELETIONS,
                        vectorStores,
                        VectorValueCreations.NO_CREATIONS,
                        VectorValueDeletions.NO_DELETIONS));
        inputBuffer.flip();

        properties = MutableProperties.empty(0, EntityType.NODE);
        applyPropertyChanges(properties, null, List.of(key));
        var deleted = new ArrayList<Long>();
        properties.merge(
                inputBuffer,
                outputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.mutations(
                        bigValueStore,
                        BigPropertyValueCreations.NO_CREATIONS,
                        (id, tracker) -> deleted.add(id),
                        vectorStores,
                        VectorValueCreations.NO_CREATIONS,
                        VectorValueDeletions.NO_DELETIONS));
        outputBuffer.flip();

        assertThat(getPropertiesFromBuffer(outputBuffer)).isEqualTo(Map.of());
        assertThat(deleted).hasSize(1);
        assertThat(deleted.get(0)).isEqualTo(created.get(0).id());
    }

    @Test
    void createVectorValue() {
        final int key = 1;

        var properties = MutableProperties.empty(44, EntityType.NODE);
        var adds = Map.of(key, getVectorValue());
        applyPropertyChanges(properties, adds, null);
        var created = new ArrayList<VectorPropertyValueRecord>();
        // from nothing
        properties.merge(
                null,
                outputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.mutations(
                        bigValueStore,
                        BigPropertyValueCreations.NO_CREATIONS,
                        BigPropertyValueDeletions.NO_DELETIONS,
                        vectorStores,
                        created::add,
                        VectorValueDeletions.NO_DELETIONS));
        outputBuffer.flip();

        var propertyValue = getPropertiesFromBuffer(outputBuffer).get(key);
        assertThat(created).hasSize(1);
        var record = created.getFirst();
        assertThat(propertyValue)
                .asInstanceOf(InstanceOfAssertFactories.type(PropertyValueFormat.VectorReadPointerValue.class))
                .satisfies(pointerValue -> assertThat(pointerValue.pointer).isEqualTo(record.id()))
                .satisfies(pointerValue -> {
                    assertThat(pointerValue.idType().coordinate()).isEqualTo(Vector.CoordinateType.INTEGER32);
                    assertThat(pointerValue.idType().dimensions()).isEqualTo(4);
                });
    }

    @Test
    void removeVectorValue() {
        final int key = 1;

        var properties = MutableProperties.empty(44, EntityType.NODE);
        var adds = Map.of(key, getVectorValue());
        applyPropertyChanges(properties, adds, null);
        var created = new ArrayList<VectorPropertyValueRecord>();
        // from nothing
        properties.merge(
                null,
                inputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.mutations(
                        bigValueStore,
                        BigPropertyValueCreations.NO_CREATIONS,
                        BigPropertyValueDeletions.NO_DELETIONS,
                        vectorStores,
                        created::add,
                        VectorValueDeletions.NO_DELETIONS));
        inputBuffer.flip();

        properties = MutableProperties.empty(0, EntityType.NODE);
        applyPropertyChanges(properties, null, List.of(key));
        var deleted = new ArrayList<VectorRecordId>();
        properties.merge(
                inputBuffer,
                outputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.mutations(
                        bigValueStore,
                        BigPropertyValueCreations.NO_CREATIONS,
                        BigPropertyValueDeletions.NO_DELETIONS,
                        vectorStores,
                        VectorValueCreations.NO_CREATIONS,
                        (id, tracker) -> deleted.add(id)));
        outputBuffer.flip();

        assertThat(getPropertiesFromBuffer(outputBuffer)).isEqualTo(Map.of());
        assertThat(deleted).hasSize(1).first().isEqualTo(created.get(0).vectorRecordId());
    }

    @Test
    void updateSmallToBig() {
        final int key = 1;
        var properties = MutableProperties.empty(0, EntityType.NODE);
        var adds = Map.of(key, Values.of("small"));
        applyPropertyChanges(properties, adds, null);
        // from nothing
        properties.merge(
                null,
                inputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.EMPTY);
        inputBuffer.flip();

        properties = MutableProperties.empty(0, EntityType.NODE);
        var created = new ArrayList<BigPropertyValueRecord>();
        applyPropertyChanges(properties, Map.of(key, getBigValue()), null);
        properties.merge(
                inputBuffer,
                outputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.mutations(
                        bigValueStore,
                        created::add,
                        BigPropertyValueDeletions.NO_DELETIONS,
                        vectorStores,
                        VectorValueCreations.NO_CREATIONS,
                        VectorValueDeletions.NO_DELETIONS));
        outputBuffer.flip();

        var propertyValue = getPropertiesFromBuffer(outputBuffer).get(key);
        assertThat(created).hasSize(1);
        var record = created.getFirst();
        assertThat(propertyValue)
                .asInstanceOf(InstanceOfAssertFactories.type(BigPropertyReadPointerValue.class))
                .extracting(PointerValue::pointer)
                .isEqualTo(record.id());
    }

    @Test
    void updateBigToSmall() {
        final int key = 1;
        var properties = MutableProperties.empty(0, EntityType.NODE);
        var adds = Map.of(key, getBigValue());
        applyPropertyChanges(properties, adds, null);
        var created = new ArrayList<BigPropertyValueRecord>();
        // from nothing
        properties.merge(
                null,
                inputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.mutations(
                        bigValueStore,
                        created::add,
                        BigPropertyValueDeletions.NO_DELETIONS,
                        vectorStores,
                        VectorValueCreations.NO_CREATIONS,
                        VectorValueDeletions.NO_DELETIONS));
        inputBuffer.flip();

        properties = MutableProperties.empty(0, EntityType.NODE);
        var deleted = new ArrayList<Long>();
        var updates = Map.of(key, Values.of(2));
        applyPropertyChanges(properties, updates, null);
        properties.merge(
                inputBuffer,
                outputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.mutations(
                        bigValueStore,
                        BigPropertyValueCreations.NO_CREATIONS,
                        (id, tracker) -> deleted.add(id),
                        null,
                        VectorValueCreations.NO_CREATIONS,
                        VectorValueDeletions.NO_DELETIONS));
        outputBuffer.flip();

        assertThat(getPropertiesFromBuffer(outputBuffer)).isEqualTo(updates);
        assertThat(deleted).hasSize(1);
        assertThat(deleted.get(0)).isEqualTo(created.get(0).id());
    }

    @Test
    void handleBufferOverflowInMerge() {
        // given a bunch of properties
        var properties = MutableProperties.empty(0, EntityType.NODE);
        var initial = new HashMap<Integer, Value>();
        for (int i = 0; i < 50; i++) {
            initial.put(100 + i, random.nextAlphaNumericTextValue(5, 5));
        }
        applyPropertyChanges(properties, initial, null);
        // from nothing
        properties.merge(
                null,
                inputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.EMPTY);
        inputBuffer.flip();

        // adding a couple more so that it overflows the buffer
        var addedProperties = MutableProperties.empty(0, EntityType.NODE);
        var added = new HashMap<Integer, Value>();
        for (int i = 0; i < 20; i++) {
            added.put(i, random.nextAlphaNumericTextValue(5, 5));
        }

        // then the overflow should have been notified with the correct exception
        applyPropertyChanges(addedProperties, added, null);
        assertThatThrownBy(() -> addedProperties.merge(
                        inputBuffer,
                        outputBuffer,
                        unchangedProperties,
                        changedProperties,
                        changedIdentical,
                        false,
                        serializationContext,
                        NonInlineStorageContext.EMPTY))
                .isInstanceOf(BufferFullException.class);
    }

    @Test
    void shouldProduceHugeEntityPropertyAdditionForChangedValueWhenMovingToHuge() {
        // given an existing property
        var properties = MutableProperties.empty(0, EntityType.NODE);
        int key = 1;
        applyPropertyChanges(properties, Map.of(key, Values.of("hello")), null);
        // from nothing
        properties.merge(
                null,
                inputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.EMPTY);
        inputBuffer.flip();

        // when update the existing property, as well as add a couple more
        properties = MutableProperties.empty(0, EntityType.NODE);
        Map<Integer, Value> updates = new HashMap<>();
        updates.put(key, Values.of("goodbye"));
        for (int i = 0; i < 10; i++) {
            updates.put(key + 1 + i, Values.intValue(i));
        }
        applyPropertyChanges(properties, updates, null);
        unchangedProperties.clear();
        changedProperties.clear();
        var movedKeys = IntLists.mutable.empty();
        properties.moveToHuge(
                inputBuffer,
                NonInlineStorageContext.mutations(
                        bigValueStore,
                        BigPropertyValueCreations.NO_CREATIONS,
                        BigPropertyValueDeletions.NO_DELETIONS,
                        vectorStores,
                        VectorValueCreations.NO_CREATIONS,
                        VectorValueDeletions.NO_DELETIONS),
                (k1, before, after) -> {
                    assertThat(before).isNull();
                    movedKeys.add(k1);
                },
                unchangedProperties::add,
                changedProperties::add,
                INSTANCE,
                false,
                NULL_CONTEXT,
                idSequenceProvider,
                SUPPORT_EVERYTHING,
                cursors,
                reusedBuffer);
        outputBuffer.flip();

        // then
        int[] updatedKeys = updates.keySet().stream().mapToInt(k -> k).sorted().toArray();
        assertThat(changedProperties.toSortedArray()).isEqualTo(updatedKeys);
        assertThat(movedKeys.toSortedArray()).isEqualTo(updatedKeys);
    }

    @Test
    void shouldCreateVectorArrayValue() {
        // given
        var properties = MutableProperties.empty(0, EntityType.NODE);
        int key = 1;
        var vectorArray = random.randomValues().nextVectorArray(2, 20);
        properties.addOrUpdate(key, vectorArray);

        // when
        List<VectorPropertyValueRecord> createdVectorValues = new ArrayList<>();
        properties.merge(
                null,
                inputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.mutations(
                        bigValueStore,
                        ignore -> {},
                        BigPropertyValueDeletions.NO_DELETIONS,
                        vectorStores,
                        createdVectorValues::add,
                        VectorValueDeletions.NO_DELETIONS));

        // then
        assertThat(createdVectorValues.size()).isEqualTo(vectorArray.intSize());
    }

    @Test
    void shouldDeleteVectorsWhenDeletingVectorArray() throws IOException {
        // given
        var properties = MutableProperties.empty(0, EntityType.NODE);
        int key = 1;
        var vectorArray = random.randomValues().nextVectorArray(2, 20);
        properties.addOrUpdate(key, vectorArray);
        Set<BigPropertyValueRecord> createdBigValues = new HashSet<>();
        Set<VectorPropertyValueRecord> createdVectorValues = new HashSet<>();
        properties.merge(
                null,
                inputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.mutations(
                        bigValueStore,
                        createdBigValues::add,
                        BigPropertyValueDeletions.NO_DELETIONS,
                        vectorStores,
                        createdVectorValues::add,
                        VectorValueDeletions.NO_DELETIONS));
        assertThat(createdVectorValues.size()).isEqualTo(vectorArray.intSize());
        inputBuffer.flip();
        // the actual big value store will be used to resolve the first indirection to get the data comprising
        // the vector pointers... so store those records in the big values store
        try (var cursor = bigValueStore.openWriteCursor(NULL_CONTEXT)) {
            bigValueStore.write(
                    cursor, createdBigValues, layoutVersion, formatVersion, IdUpdateListener.DIRECT, NULL_CONTEXT);
        }

        // when
        properties = MutableProperties.empty(0, EntityType.NODE);
        properties.remove(key);
        Set<Long> deletedBigValues = new HashSet<>();
        Set<VectorRecordId> deletedVectorValues = new HashSet<>();
        properties.merge(
                inputBuffer,
                outputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.mutations(
                        bigValueStore,
                        BigPropertyValueCreations.NO_CREATIONS,
                        (id, mt) -> deletedBigValues.add(id),
                        vectorStores,
                        VectorValueCreations.NO_CREATIONS,
                        (id, mt) -> deletedVectorValues.add(id)));

        // then
        assertThat(deletedBigValues)
                .isEqualTo(createdBigValues.stream()
                        .map(BigPropertyValueRecord::id)
                        .collect(Collectors.toSet()));
        assertThat(deletedVectorValues)
                .isEqualTo(createdVectorValues.stream()
                        .map(VectorPropertyValueRecord::vectorRecordId)
                        .collect(Collectors.toSet()));
    }

    private static class Tracked {
        final int key;

        enum State {
            UNMODIFIED,
            UPDATED,
            ADDED,
            DELETED,
        }

        final State state;

        private Tracked(int key, State state) {
            this.key = key;
            this.state = state;
        }

        static Tracked unmodified(int key) {
            return new Tracked(key, State.UNMODIFIED);
        }

        static Tracked updated(int key) {
            return new Tracked(key, State.UPDATED);
        }

        static Tracked added(int key) {
            return new Tracked(key, State.ADDED);
        }

        static Tracked deleted(int key) {
            return new Tracked(key, State.DELETED);
        }
    }

    private static class MergerTestCase {
        final int[] existing;
        Property[] updates;
        final Tracked[] expected;

        MergerTestCase(int[] existing, Property[] updates, Tracked[] expected) {
            this.existing = existing;
            this.updates = updates;
            this.expected = expected;
        }
    }

    @Test
    void merger() {
        final Value val = Values.of(1);
        var cases = new MergerTestCase[] {
            // Append
            new MergerTestCase(
                    new int[] {
                        1, 0, 0,
                        2, 0, 0,
                    },
                    new Property[] {
                        new DecodedProperty(3, val), new DecodedProperty(5, val),
                    },
                    new Tracked[] {
                        Tracked.unmodified(1), Tracked.unmodified(2), Tracked.added(3), Tracked.added(5),
                    }),
            // Creates
            new MergerTestCase(
                    EMPTY_INT_ARRAY,
                    new Property[] {
                        new DecodedProperty(1, val), new DecodedProperty(2, val),
                    },
                    new Tracked[] {
                        Tracked.added(1), Tracked.added(2),
                    }),
            // Prepend
            new MergerTestCase(
                    new int[] {
                        4, 0, 0,
                        5, 0, 0,
                    },
                    new Property[] {
                        new DecodedProperty(1, val), new DecodedProperty(3, val),
                    },
                    new Tracked[] {
                        Tracked.added(1), Tracked.added(3), Tracked.unmodified(4), Tracked.unmodified(5),
                    }),
            // Deletes
            new MergerTestCase(
                    new int[] {
                        1, 0, 0,
                        2, 0, 0,
                        3, 0, 0,
                        4, 0, 0,
                        5, 0, 0,
                    },
                    new Property[] {
                        new DeletedProperty(1), new DeletedProperty(3), new DeletedProperty(5),
                    },
                    new Tracked[] {
                        Tracked.deleted(1),
                        Tracked.unmodified(2),
                        Tracked.deleted(3),
                        Tracked.unmodified(4),
                        Tracked.deleted(5),
                    }),
            // Updates
            new MergerTestCase(
                    new int[] {
                        1, 0, 0,
                        2, 0, 0,
                        3, 0, 0,
                        4, 0, 0,
                        5, 0, 0,
                    },
                    new Property[] {
                        new DecodedProperty(1, val), new DecodedProperty(3, val), new DecodedProperty(5, val),
                    },
                    new Tracked[] {
                        Tracked.updated(1),
                        Tracked.unmodified(2),
                        Tracked.updated(3),
                        Tracked.unmodified(4),
                        Tracked.updated(5),
                    }),
        };

        for (var c : cases) {
            ArrayList<Tracked> actualKeys = new ArrayList<>();

            MutableProperties.merger(c.existing, Arrays.asList(c.updates), false, new MutableProperties.MergeVisitor() {
                @Override
                public void unmodified(int key, int size, int offset, int deltaKey) {
                    actualKeys.add(Tracked.unmodified(key));
                }

                @Override
                public void updated(Property property, int beforeSize, int beforeOffset, int deltaKey) {
                    actualKeys.add(Tracked.updated(property.key()));
                }

                @Override
                public void added(Property property, int deltaKey) {
                    actualKeys.add(Tracked.added(property.key()));
                }

                @Override
                public void removed(int key, int size, int offset) {
                    actualKeys.add(Tracked.deleted(key));
                }
            });

            assertThat(actualKeys).hasSize(c.expected.length);
            for (int i = 0; i < c.expected.length; i++) {
                var expected = c.expected[i];
                var actual = actualKeys.get(i);
                assertThat(actual.key).isEqualTo(expected.key);
                assertThat(actual.state).isEqualTo(expected.state);
            }
        }
    }

    @Test
    void headerEvaluatorShouldEvalSmallKeysForLargeKeysWithSmallDeltas() {
        // given
        var state = new MutableProperties.HeaderState();
        var key = random.nextInt(MutableProperties.SMALL_KEY_DELTA_THRESHOLD + 1);
        for (var i = 0; i < 5_000; i++) {
            state.evalKey(key);
            key += random.nextInt(MutableProperties.SMALL_KEY_DELTA_THRESHOLD + 1);
        }

        // when
        state.eval();

        // then
        assertThat(state.largeKeys).isFalse();
    }

    @Test
    void writeBlockShouldReadBackAsTheSameKeysAndValues() {
        for (int gap : new int[] {1, MutableProperties.SMALL_KEY_DELTA_THRESHOLD + 1}) {
            for (int count : new int[] {1, MutableProperties.SMALL_LENGTH_THRESHOLD + 1}) {
                int[] keys = new int[count];
                byte[][] values = new byte[count][];
                for (int i = 0; i < count; i++) {
                    keys[i] = (i + 1) * gap;
                    values[i] = new byte[random.nextInt(1, Properties.MAX_INLINED_VALUE_SIZE + 1)];
                    random.nextBytes(values[i]);
                }
                BlockByteBuffer out = BlockByteBuffer.allocate(64 * 1024);

                boolean written = MutableProperties.writeBlock(
                        new MutableProperties.BlockEntries() {
                            @Override
                            public int count() {
                                return count;
                            }

                            @Override
                            public int key(int index) {
                                return keys[index];
                            }

                            @Override
                            public int valueSize(int index) {
                                return values[index].length;
                            }

                            @Override
                            public void writeValue(int index, BlockByteBuffer valueOut) {
                                valueOut.put(values[index]);
                            }
                        },
                        out);

                assertThat(written).isTrue();
                List<Integer> readKeys = new ArrayList<>();
                List<byte[]> readValues = new ArrayList<>();
                MutableProperties.visitProperties(out.flip(), (key, value) -> {
                    readKeys.add(key);
                    byte[] bytes = new byte[value.remaining()];
                    value.get(bytes);
                    readValues.add(bytes);
                });
                assertThat(readKeys).containsExactly(IntStream.of(keys).boxed().toArray(Integer[]::new));
                assertThat(readValues).containsExactly(values);
            }
        }
    }

    @Test
    void writeBlockShouldWriteNothingWithoutEntries() {
        BlockByteBuffer out = BlockByteBuffer.allocate(16);
        boolean written = MutableProperties.writeBlock(
                new MutableProperties.BlockEntries() {
                    @Override
                    public int count() {
                        return 0;
                    }

                    @Override
                    public int key(int index) {
                        throw new AssertionError();
                    }

                    @Override
                    public int valueSize(int index) {
                        throw new AssertionError();
                    }

                    @Override
                    public void writeValue(int index, BlockByteBuffer valueOut) {
                        throw new AssertionError();
                    }
                },
                out);
        assertThat(written).isFalse();
        assertThat(out.position()).isZero();
    }

    @Test
    void headerEvaluatorShouldEvalLargeKeysForLargeDeltas() {
        // given
        var state = new MutableProperties.HeaderState();
        var key = random.nextInt(1_000);
        state.evalKey(key);
        state.evalKey(key + MutableProperties.SMALL_KEY_DELTA_THRESHOLD + 1);

        // when
        state.eval();

        // then
        assertThat(state.largeKeys).isTrue();
    }

    @Test
    void shouldMergePropertyChangesLenient() {
        // given
        var possibleKeys = IntStream.range(0, 10).toArray();
        var initialKeys = random.selection(possibleKeys, 0, possibleKeys.length, false);
        var nextValue = new MutableInt();
        var initial = MutableProperties.empty(0, EntityType.NODE);
        Map<Integer, Value> expectedValues = new HashMap<>();
        for (int key : initialKeys) {
            var value = Values.intValue(nextValue.getAndIncrement());
            initial.addOrUpdate(key, value);
            expectedValues.put(key, value);
        }
        initial.merge(
                null,
                inputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.EMPTY);
        inputBuffer.flip();

        // when
        var updates = MutableProperties.empty(0, EntityType.NODE);
        var keysToRemove = random.selection(possibleKeys, 0, possibleKeys.length, false);
        var keysLeft = IntSets.mutable.of(possibleKeys);
        keysLeft.removeAll(keysToRemove);
        var keysToAdd = random.selection(keysLeft.toArray(), 0, keysLeft.size(), false);
        for (int key : keysToRemove) {
            updates.remove(key);
            expectedValues.remove(key);
        }
        for (int key : keysToAdd) {
            var value = Values.intValue(nextValue.getAndIncrement());
            updates.addOrUpdate(key, value);
            expectedValues.put(key, value);
        }
        updates.merge(
                inputBuffer,
                outputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                true,
                serializationContext,
                NonInlineStorageContext.EMPTY);
        outputBuffer.flip();

        // then
        assertThat(getPropertiesFromBuffer(outputBuffer)).isEqualTo(expectedValues);
    }

    @Test
    void shouldHaveZonedDataTimeWithIncorrectTimeZoneNameThrowCorrectException() {
        // given a ZonedDateTime w/ a bad time zone name
        String zoneId = "UTC+01:00";
        var value = ZonedDateTime.of(2025, 3, 3, 1, 1, 1, 1, ZoneId.of(zoneId));
        var properties = MutableProperties.empty(0, EntityType.NODE);
        properties.addOrUpdate(0, Values.of(value));

        // when/then
        assertThatThrownBy(() -> {
                    BlockByteBuffer before = BlockByteBuffer.allocate(0);
                    properties.moveToHuge(
                            before,
                            NonInlineStorageContext.mutations(
                                    bigValueStore,
                                    BigPropertyValueCreations.NO_CREATIONS,
                                    BigPropertyValueDeletions.NO_DELETIONS,
                                    vectorStores,
                                    VectorValueCreations.NO_CREATIONS,
                                    VectorValueDeletions.NO_DELETIONS),
                            (key, beforeValue, afterValue) -> {},
                            k -> {},
                            k1 -> {},
                            INSTANCE,
                            false,
                            NULL_CONTEXT,
                            idSequenceProvider,
                            SUPPORT_EVERYTHING,
                            cursors,
                            reusedBuffer);
                })
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(zoneId);
    }

    @Test
    void shouldDetectUnchangedEncodedValues() throws IOException {
        // given
        var initial = MutableProperties.empty(0, EntityType.NODE);
        int smallKey = 0;
        int bigKey = 1;
        initial.addOrUpdate(smallKey, Values.of(999));
        initial.addOrUpdate(bigKey, Values.of("abc".repeat(30)));
        List<BigPropertyValueRecord> createdBigValues = new ArrayList<>();
        MutableIntList unchanged = IntLists.mutable.empty();
        MutableIntList changed = IntLists.mutable.empty();
        MutableIntList changedIdentical1 = IntLists.mutable.empty();
        initial.merge(
                null,
                inputBuffer,
                unchanged,
                changed,
                changedIdentical1,
                false,
                serializationContext,
                NonInlineStorageContext.mutations(
                        bigValueStore,
                        createdBigValues::add,
                        BigPropertyValueDeletions.NO_DELETIONS,
                        vectorStores,
                        VectorValueCreations.NO_CREATIONS,
                        VectorValueDeletions.NO_DELETIONS));
        inputBuffer.flip();
        writeBigValueRecords(createdBigValues);

        // when
        var updates = MutableProperties.empty(0, EntityType.NODE);
        List<Property> existingProperties = new ArrayList<>();
        var existingPropertiesIterator = MutableProperties.iterateProperties(inputBuffer.duplicate());
        while (existingPropertiesIterator.next()) {
            existingProperties.add(existingPropertiesIterator.property());
        }
        MutableProperties.updateEntityProperties(existingProperties, updates);
        updates.merge(
                inputBuffer,
                outputBuffer,
                unchangedProperties,
                changedProperties,
                changedIdentical,
                false,
                serializationContext,
                NonInlineStorageContext.mutations(
                        bigValueStore,
                        BigPropertyValueCreations.NO_CREATIONS,
                        BigPropertyValueDeletions.NO_DELETIONS,
                        vectorStores,
                        VectorValueCreations.NO_CREATIONS,
                        VectorValueDeletions.NO_DELETIONS));

        // then
        assertThat(changedIdentical).isEqualTo(IntLists.mutable.of(smallKey, bigKey));
    }

    private void writeBigValueRecords(List<BigPropertyValueRecord> createdBigValues) throws IOException {
        try (var cursor = bigValueStore.openWriteCursor(NULL_CONTEXT)) {
            bigValueStore.write(
                    cursor,
                    createdBigValues,
                    stores.layoutVersion(),
                    stores.layoutVersion().latestSupportedVersion(lgpi.kernelVersion()),
                    IdUpdateListener.DIRECT,
                    NULL_CONTEXT);
        }
    }
}
