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
import static org.neo4j.configuration.GraphDatabaseSettings.DEFAULT_DATABASE_NAME;
import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.internal.blockformat.BlockFormatVersion.GLORIOUS_FUTURE;
import static org.neo4j.internal.blockformat.BlockFormatVersion.MASK;
import static org.neo4j.internal.blockformat.BlockStorageEngineForTest.TransactionContext;
import static org.neo4j.internal.blockformat.BlockStorageEngineForTest.toTx;
import static org.neo4j.internal.blockformat.MutableRelationships.MAX_SPARSE_RELS_PER_TYPE;
import static org.neo4j.internal.helpers.collection.Iterators.asSet;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.kernel.KernelVersionProviders.fixed;
import static org.neo4j.kernel.impl.api.FlatRelationshipModifications.creations;
import static org.neo4j.kernel.impl.api.FlatRelationshipModifications.singleUpdate;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.values.storable.Values.intValue;
import static org.neo4j.values.storable.Values.stringValue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.eclipse.collections.impl.factory.primitive.IntSets;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.common.EntityType;
import org.neo4j.graphdb.Direction;
import org.neo4j.internal.blockformat.PropertyValueFormat.BigPropertyReadPointerValue;
import org.neo4j.internal.blockformat.dense.DenseRelationshipCursor;
import org.neo4j.internal.blockformat.huge.HugeEntityStore;
import org.neo4j.internal.helpers.ArrayUtil;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.KernelVersionProvider;
import org.neo4j.kernel.impl.api.FlatRelationshipModifications;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.storageengine.api.CommandBatch;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.PropertySelection;
import org.neo4j.storageengine.api.RelationshipSelection;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.api.StorageReader;
import org.neo4j.test.LatestVersions;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.pagecache.EphemeralPageCacheExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.values.storable.TextValue;
import org.neo4j.values.storable.Value;
import org.neo4j.values.storable.Values;

@EphemeralPageCacheExtension
class LazyMigrationGraphWritesIT {
    @Inject
    private FileSystemAbstraction fs;

    @Inject
    private PageCache pageCache;

    @Inject
    private TestDirectory directory;

    private LifeSupport life;
    private BlockStorageEngine storageEngine;

    @BeforeEach
    void start() throws Exception {
        var layout = BlockDatabaseLayout.of(Neo4jLayout.of(directory.homePath()), DEFAULT_DATABASE_NAME);
        storageEngine = new BlockStorageEngineForTest.Builder(fs, layout, pageCache)
                .with(new BlockStoreVersions(VERSIONS_WITH_FUTURE))
                .build();
        life = new LifeSupport();
        life.add(storageEngine);
        life.start();
    }

    @AfterEach
    void stop() {
        life.shutdown();
    }

    @Test
    void bigValueChangesUpdatesBothNodeAndOnlyAffectedBigValue() throws Exception {
        // Node with two BigValueProperty
        long nodeId1 = 1;
        int propertyKeyId = 1;
        int propertyKeyId2 = 2;
        Stores stores = storageEngine.stores();
        BlockFormatVersion expectedStartVersion =
                stores.layoutVersion().latestSupportedVersion(LatestVersions.LATEST_KERNEL_VERSION);
        TextValue value = stringValue("abc".repeat(100));
        Set<StorageProperty> nodeProperties =
                asSet(new PropertyKeyValue(propertyKeyId, value), new PropertyKeyValue(propertyKeyId2, value));
        createAndApplyTransaction(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    target.visitNodePropertyChanges(nodeId1, nodeProperties, IntSets.immutable.empty());
                },
                LatestVersions.LATEST_KERNEL_VERSION_PROVIDER);

        // Both node and big value props starts on 'latest' format version
        try (StorageReader storageReader = storageEngine.newReader();
                BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                BlockNodeCursor nodeCursor =
                        (BlockNodeCursor) storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                BlockPropertyCursor propertyCursor = (BlockPropertyCursor)
                        storageReader.allocatePropertyCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {

            checkNodeX1Version(nodeCursor, nodeId1, stores, storageCursors, expectedStartVersion);
            checkVersionOfBigPropertyValue(
                    nodeCursor, propertyCursor, storageCursors, stores, expectedStartVersion, propertyKeyId);
            checkVersionOfBigPropertyValue(
                    nodeCursor, propertyCursor, storageCursors, stores, expectedStartVersion, propertyKeyId2);
        }

        // Change only the big value property
        Set<StorageProperty> changedNodeProperties =
                asSet(new PropertyKeyValue(propertyKeyId, stringValue("cbc".repeat(100))));
        createAndApplyTransaction(
                (target, ctx, cursors) ->
                        target.visitNodePropertyChanges(nodeId1, changedNodeProperties, IntSets.immutable.empty()),
                fixed(KernelVersion.GLORIOUS_FUTURE));

        // Both node and changed big value prop has been updated to future format version
        try (StorageReader storageReader = storageEngine.newReader();
                BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                BlockNodeCursor nodeCursor =
                        (BlockNodeCursor) storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                BlockPropertyCursor propertyCursor = (BlockPropertyCursor)
                        storageReader.allocatePropertyCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {
            BlockFormatVersion expectedChangedVersion = BlockFormatVersion.GLORIOUS_FUTURE;

            checkNodeX1Version(nodeCursor, nodeId1, stores, storageCursors, expectedChangedVersion);
            checkVersionOfBigPropertyValue(
                    nodeCursor, propertyCursor, storageCursors, stores, expectedChangedVersion, propertyKeyId);
            checkVersionOfBigPropertyValue(
                    nodeCursor, propertyCursor, storageCursors, stores, expectedStartVersion, propertyKeyId2);
        }
    }

    @Test
    void nodeChangeDoesNotAffectBigValueProperty() throws Exception {
        // Node with a BigValueProperty
        int propertyKeyId = 1;
        long nodeId1 = 1;
        Stores stores = storageEngine.stores();
        BlockFormatVersion expectedStartVersion =
                stores.layoutVersion().latestSupportedVersion(LatestVersions.LATEST_KERNEL_VERSION);
        Set<StorageProperty> nodeProperties =
                asSet(new PropertyKeyValue(propertyKeyId, stringValue("abc".repeat(100))));
        createAndApplyTransaction(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    target.visitNodePropertyChanges(nodeId1, nodeProperties, IntSets.immutable.empty());
                },
                LatestVersions.LATEST_KERNEL_VERSION_PROVIDER);

        // Both node and big value prop starts on 'latest' format version
        try (StorageReader storageReader = storageEngine.newReader();
                BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                BlockNodeCursor nodeCursor =
                        (BlockNodeCursor) storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                BlockPropertyCursor propertyCursor = (BlockPropertyCursor)
                        storageReader.allocatePropertyCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {
            checkNodeX1Version(nodeCursor, nodeId1, stores, storageCursors, expectedStartVersion);
            checkVersionOfBigPropertyValue(
                    nodeCursor, propertyCursor, storageCursors, stores, expectedStartVersion, propertyKeyId);
        }

        // Change only the node
        createAndApplyTransaction(
                (target, ctx, cursors) ->
                        target.visitNodeLabelChanges(nodeId1, IntSets.immutable.of(1), IntSets.immutable.empty()),
                fixed(KernelVersion.GLORIOUS_FUTURE));

        // Node but not big value prop has been updated to future format version
        try (StorageReader storageReader = storageEngine.newReader();
                BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                BlockNodeCursor nodeCursor =
                        (BlockNodeCursor) storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                BlockPropertyCursor propertyCursor = (BlockPropertyCursor)
                        storageReader.allocatePropertyCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {

            checkNodeX1Version(nodeCursor, nodeId1, stores, storageCursors, BlockFormatVersion.GLORIOUS_FUTURE);
            checkVersionOfBigPropertyValue(
                    nodeCursor, propertyCursor, storageCursors, stores, expectedStartVersion, propertyKeyId);
        }
    }

    ArrayList<StorageProperty> listOfPropertiesForXd() {
        // Create as many properties as there are bytes in x1, this should
        // cause xd to be used (in theory it might cause a too big xd).
        var props = new ArrayList<StorageProperty>();
        Stores.InternalRecordSizes recordSizes = storageEngine.stores().recordSizes;
        for (int i = 0;
                i < Math.max(recordSizes.x1NodeDataSizeWithoutXd, recordSizes.x1RelationshipDataSizeWithoutXd);
                i++) {
            props.add(i, new PropertyKeyValue(i, Values.of(i)));
        }
        return props;
    }

    @Test
    void changeToXdShouldUpdateNodeX1AsWell() throws Exception {
        // Node with properties in xd
        int propertyKeyId = 1;
        long nodeId1 = 1;
        createAndApplyTransaction(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    // Add a label to not get the rewrite of x1 for free from a check on labels in x1 before vs after
                    target.visitNodeLabelChanges(nodeId1, IntSets.immutable.of(1), IntSets.immutable.empty());
                    target.visitNodePropertyChanges(nodeId1, listOfPropertiesForXd(), IntSets.immutable.empty());
                },
                LatestVersions.LATEST_KERNEL_VERSION_PROVIDER);

        // x1 starts on 'latest' format version and xd exist
        Stores stores = storageEngine.stores();
        try (StorageReader storageReader = storageEngine.newReader();
                BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                BlockNodeCursor nodeCursor =
                        (BlockNodeCursor) storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {
            BlockFormatVersion expectedStartVersion =
                    stores.layoutVersion().latestSupportedVersion(LatestVersions.LATEST_KERNEL_VERSION);
            checkNodeX1VersionAndXdExistence(nodeCursor, nodeId1, stores, storageCursors, expectedStartVersion);
        }

        // Change one of the properties (they should all be in xd)
        Set<StorageProperty> changedNodeProperties = asSet(new PropertyKeyValue(propertyKeyId, stringValue("cbc")));
        createAndApplyTransaction(
                (target, ctx, cursors) ->
                        target.visitNodePropertyChanges(nodeId1, changedNodeProperties, IntSets.immutable.empty()),
                fixed(KernelVersion.GLORIOUS_FUTURE));

        // X1 needs to update as well since xds aren't versioned
        try (StorageReader storageReader = storageEngine.newReader();
                BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                BlockNodeCursor nodeCursor =
                        (BlockNodeCursor) storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {

            checkNodeX1VersionAndXdExistence(
                    nodeCursor, nodeId1, stores, storageCursors, BlockFormatVersion.GLORIOUS_FUTURE);
        }
    }

    @Test
    void changeToX1ShouldUpdateNodeXdAsWell() throws Exception {
        // Node with properties in xd
        long nodeId1 = 1;
        createAndApplyTransaction(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    target.visitNodeLabelChanges(nodeId1, IntSets.immutable.of(1), IntSets.immutable.empty());
                    target.visitNodePropertyChanges(nodeId1, listOfPropertiesForXd(), IntSets.immutable.empty());
                },
                LatestVersions.LATEST_KERNEL_VERSION_PROVIDER);

        // x1 starts on 'latest' format version and xd exist
        Stores stores = storageEngine.stores();
        try (StorageReader storageReader = storageEngine.newReader();
                BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                BlockNodeCursor nodeCursor =
                        (BlockNodeCursor) storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {
            BlockFormatVersion expectedStartVersion =
                    stores.layoutVersion().latestSupportedVersion(LatestVersions.LATEST_KERNEL_VERSION);
            checkNodeX1VersionAndXdExistence(nodeCursor, nodeId1, stores, storageCursors, expectedStartVersion);
        }

        // Add a label
        TransactionContext transactionContext = (target, ctx, cursors) ->
                target.visitNodeLabelChanges(nodeId1, IntSets.immutable.of(2), IntSets.immutable.empty());
        KernelVersionProvider kernelVersionProvider = fixed(KernelVersion.GLORIOUS_FUTURE);

        // Let's check the generated transaction directly for the xd writing since the format hasn't
        // actually changed = it's not visible in the store.
        try (var context = storageEngine.newCommandCreationContext(false, INSTANCE);
                var storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                var reader = storageEngine.newReader()) {
            BlockStorageEngineForTest.SingleTxToApply tx =
                    toTx(storageEngine, context, storageCursors, reader, transactionContext, kernelVersionProvider);
            CommandBatch storageCommands = tx.commandBatch();
            assertThat(storageCommands.commandCount()).isEqualTo(2);
            assertThat(storageCommands.kernelVersion()).isEqualTo(KernelVersion.GLORIOUS_FUTURE);
            AtomicBoolean nodeCommandFound = new AtomicBoolean();
            storageCommands.accept(element -> {
                if (element instanceof NodeCommand command) {
                    nodeCommandFound.set(true);
                    assertThat(command.xd).isNotNull();
                }
                return false;
            });
            assertThat(nodeCommandFound.get()).isTrue();
        }

        createAndApplyTransaction(transactionContext, kernelVersionProvider);

        try (StorageReader storageReader = storageEngine.newReader();
                BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                BlockNodeCursor nodeCursor =
                        (BlockNodeCursor) storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {

            checkNodeX1VersionAndXdExistence(
                    nodeCursor, nodeId1, stores, storageCursors, BlockFormatVersion.GLORIOUS_FUTURE);
        }
    }

    ArrayList<StorageProperty> listOfPropertiesForHuge() {
        var props = new ArrayList<StorageProperty>();
        for (int i = 0; i < 1_000; i++) {
            props.add(i, new PropertyKeyValue(i, Values.of("abcdefghijklmnopqrstuvxyz")));
        }
        return props;
    }

    @Test
    void changeToAHugeEntityValueDoesNotAffectOtherHugeEntities() throws Exception {
        // Huge node
        int propertyKeyId = 1;
        long nodeId1 = 1;
        createAndApplyTransaction(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    // Add a label to not get the rewrite of x1 for free from a check on labels in x1 before vs after
                    target.visitNodeLabelChanges(nodeId1, IntSets.immutable.of(1), IntSets.immutable.empty());
                    target.visitNodePropertyChanges(nodeId1, listOfPropertiesForHuge(), IntSets.immutable.empty());
                },
                LatestVersions.LATEST_KERNEL_VERSION_PROVIDER);

        // x1 and huge properties start on 'latest' format version
        Stores stores = storageEngine.stores();
        BlockFormatVersion expectedStartVersion =
                stores.layoutVersion().latestSupportedVersion(LatestVersions.LATEST_KERNEL_VERSION);
        try (StorageReader storageReader = storageEngine.newReader();
                BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                BlockNodeCursor nodeCursor =
                        (BlockNodeCursor) storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {
            checkNodeX1Version(nodeCursor, nodeId1, stores, storageCursors, expectedStartVersion);

            // Checking two of the props in huge store
            HugeEntityStore.HugeVersions hugeVersions = stores.hugeEntityStore.readVersions(
                    nodeId1, EntityType.NODE, PropertySelection.selection(1, 5), NULL_CONTEXT);
            assertThat(hugeVersions.keys()).containsExactly(1, 5);
            assertThat(hugeVersions.versions()[0]).isEqualTo(expectedStartVersion);
            assertThat(hugeVersions.versions()[1]).isEqualTo(expectedStartVersion);
        }

        // Change one of the properties
        Set<StorageProperty> changedNodeProperties = asSet(new PropertyKeyValue(propertyKeyId, stringValue("cbc")));
        createAndApplyTransaction(
                (target, ctx, cursors) ->
                        target.visitNodePropertyChanges(nodeId1, changedNodeProperties, IntSets.immutable.empty()),
                fixed(KernelVersion.GLORIOUS_FUTURE));

        // X1 needs to update as well since hugeproperties are written with the help of the NodeCommand
        try (StorageReader storageReader = storageEngine.newReader();
                BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                BlockNodeCursor nodeCursor =
                        (BlockNodeCursor) storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {

            checkNodeX1Version(nodeCursor, nodeId1, stores, storageCursors, BlockFormatVersion.GLORIOUS_FUTURE);

            // The affected property should have been written with new version but not an unaffected one
            HugeEntityStore.HugeVersions hugeVersions = stores.hugeEntityStore.readVersions(
                    nodeId1, EntityType.NODE, PropertySelection.selection(1, 5), NULL_CONTEXT);
            assertThat(hugeVersions.keys()).containsExactly(1, 5);
            assertThat(hugeVersions.versions()[0]).isEqualTo(BlockFormatVersion.GLORIOUS_FUTURE);
            assertThat(hugeVersions.versions()[1]).isEqualTo(expectedStartVersion);
        }
    }

    @Test
    void changesToADenseRelationshipOnlyAffectsThatRelationship() throws Exception {
        // Node with dense relationships
        int propertyKeyId = 1;
        long nodeId1 = 1;
        long nodeId2 = 2;
        int relationshipType = 2;
        AtomicLong firstId = new AtomicLong();
        createAndApplyTransaction(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    target.visitCreatedNode(nodeId2);
                    List<FlatRelationshipModifications.RelationshipData> relationships = new ArrayList<>();

                    // Give them all a property - otherwise no value is written and it's the value that contains the
                    // version
                    Set<StorageProperty> property =
                            Collections.singleton(new PropertyKeyValue(propertyKeyId, intValue(100)));
                    long id = ctx.reserveRelationship(nodeId1, nodeId2, relationshipType, true, true);
                    relationships.add(new FlatRelationshipModifications.RelationshipData(
                            id, relationshipType, nodeId1, nodeId2, property));
                    firstId.set(id);
                    for (int i = 1; i < MAX_SPARSE_RELS_PER_TYPE + 1; i++) {
                        relationships.add(new FlatRelationshipModifications.RelationshipData(
                                ctx.reserveRelationship(nodeId1, nodeId2, relationshipType, true, true),
                                relationshipType,
                                nodeId1,
                                nodeId2,
                                property));
                    }
                    target.visitRelationshipModifications(
                            creations(relationships.toArray(FlatRelationshipModifications.RelationshipData[]::new)));
                },
                LatestVersions.LATEST_KERNEL_VERSION_PROVIDER);

        // x1 and dense rels start on 'latest' format version
        Stores stores = storageEngine.stores();
        BlockFormatVersion expectedStartVersion =
                stores.layoutVersion().latestSupportedVersion(LatestVersions.LATEST_KERNEL_VERSION);
        try (StorageReader storageReader = storageEngine.newReader();
                BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                BlockNodeCursor nodeCursor =
                        (BlockNodeCursor) storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {
            checkNodeX1Version(nodeCursor, nodeId1, stores, storageCursors, expectedStartVersion);
            checkNodeX1Version(nodeCursor, nodeId2, stores, storageCursors, expectedStartVersion);
            checkRelX1Version(nodeId1, stores, storageCursors, expectedStartVersion);
            checkRelX1Version(nodeId2, stores, storageCursors, expectedStartVersion);

            try (DenseRelationshipCursor cursor = stores.denseStore.allocateCursor(NULL_CONTEXT, INSTANCE)) {
                stores.denseStore.getRelationships(
                        cursor, nodeId1, relationshipType, Direction.OUTGOING, NULL, false, true);
                while (cursor.next()) {
                    assertThat(cursor.valueVersion()).isEqualTo(expectedStartVersion);
                }
            }
        }

        // Change one property on one of the dense rels
        createAndApplyTransaction(
                (target, ctx, cursors) -> target.visitRelationshipModifications(singleUpdate(
                        firstId.get(),
                        relationshipType,
                        nodeId1,
                        nodeId2,
                        Collections.singleton(new PropertyKeyValue(propertyKeyId, intValue(110))),
                        IntSets.immutable.empty())),
                fixed(KernelVersion.GLORIOUS_FUTURE));

        // Neither node nor rel x1s need updating since all the changes happened in the dense store
        try (StorageReader storageReader = storageEngine.newReader();
                BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                BlockNodeCursor nodeCursor =
                        (BlockNodeCursor) storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {

            checkNodeX1Version(nodeCursor, nodeId1, stores, storageCursors, expectedStartVersion);
            checkNodeX1Version(nodeCursor, nodeId2, stores, storageCursors, expectedStartVersion);
            checkRelX1Version(nodeId1, stores, storageCursors, expectedStartVersion);
            checkRelX1Version(nodeId2, stores, storageCursors, expectedStartVersion);

            try (DenseRelationshipCursor cursor = stores.denseStore.allocateCursor(NULL_CONTEXT, INSTANCE)) {
                stores.denseStore.getRelationships(
                        cursor, nodeId1, relationshipType, Direction.OUTGOING, NULL, false, true);
                while (cursor.next()) {
                    // Only the relationship we changed was written with the new version
                    assertThat(cursor.valueVersion())
                            .isEqualTo(
                                    cursor.relationshipId() == firstId.get() ? GLORIOUS_FUTURE : expectedStartVersion);
                }

                // Check other side as well
                stores.denseStore.getRelationships(
                        cursor, nodeId2, relationshipType, Direction.OUTGOING, NULL, false, true);
                while (cursor.next()) {
                    // Only the relationship we changed was written with the new version
                    assertThat(cursor.valueVersion())
                            .isEqualTo(
                                    cursor.relationshipId() == firstId.get() ? GLORIOUS_FUTURE : expectedStartVersion);
                }
            }
        }
    }

    @Test
    void changesToRelX1DoesntUpdateNodeX1() throws Exception {
        int propertyKeyId = 1;
        long nodeId1 = 1;
        long nodeId2 = 2;
        int relationshipType = 2;
        AtomicLong relId = new AtomicLong();
        createAndApplyTransaction(
                (target, ctx, cursors) -> {
                    Set<StorageProperty> property =
                            Collections.singleton(new PropertyKeyValue(propertyKeyId, intValue(100)));
                    target.visitCreatedNode(nodeId1);
                    target.visitNodePropertyChanges(nodeId1, property, IntSets.immutable.empty());
                    target.visitCreatedNode(nodeId2);

                    List<FlatRelationshipModifications.RelationshipData> relationships = new ArrayList<>();
                    long id = ctx.reserveRelationship(nodeId1, nodeId2, relationshipType, true, true);
                    relationships.add(new FlatRelationshipModifications.RelationshipData(
                            id, relationshipType, nodeId1, nodeId2, property));
                    target.visitRelationshipModifications(
                            creations(relationships.toArray(FlatRelationshipModifications.RelationshipData[]::new)));
                    relId.set(id);
                },
                LatestVersions.LATEST_KERNEL_VERSION_PROVIDER);

        // x1s start on 'latest' format version
        Stores stores = storageEngine.stores();
        BlockFormatVersion expectedStartVersion =
                stores.layoutVersion().latestSupportedVersion(LatestVersions.LATEST_KERNEL_VERSION);
        try (StorageReader storageReader = storageEngine.newReader();
                BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                BlockNodeCursor nodeCursor =
                        (BlockNodeCursor) storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {
            checkNodeX1Version(nodeCursor, nodeId1, stores, storageCursors, expectedStartVersion);
            checkNodeX1Version(nodeCursor, nodeId2, stores, storageCursors, expectedStartVersion);
            checkRelX1Version(nodeId1, stores, storageCursors, expectedStartVersion);
            checkRelX1Version(nodeId2, stores, storageCursors, expectedStartVersion);
        }

        // Change one property on rel
        createAndApplyTransaction(
                (target, ctx, cursors) -> target.visitRelationshipModifications(singleUpdate(
                        relId.get(),
                        relationshipType,
                        nodeId1,
                        nodeId2,
                        Collections.singleton(new PropertyKeyValue(propertyKeyId, intValue(110))),
                        IntSets.immutable.empty())),
                fixed(KernelVersion.GLORIOUS_FUTURE));

        // Node x1s should not have needed an update
        try (StorageReader storageReader = storageEngine.newReader();
                BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                BlockNodeCursor nodeCursor =
                        (BlockNodeCursor) storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {

            checkNodeX1Version(nodeCursor, nodeId1, stores, storageCursors, expectedStartVersion);
            checkNodeX1Version(nodeCursor, nodeId2, stores, storageCursors, expectedStartVersion);
            checkRelX1Version(nodeId1, stores, storageCursors, GLORIOUS_FUTURE);
            checkRelX1Version(nodeId2, stores, storageCursors, GLORIOUS_FUTURE);
        }
    }

    @Test
    void changesToNodeX1DoesntUpdateRelX1() throws Exception {
        int propertyKeyId = 1;
        long nodeId1 = 1;
        long nodeId2 = 2;
        int relationshipType = 2;
        AtomicLong relId = new AtomicLong();
        createAndApplyTransaction(
                (target, ctx, cursors) -> {
                    Set<StorageProperty> property =
                            Collections.singleton(new PropertyKeyValue(propertyKeyId, intValue(100)));
                    target.visitCreatedNode(nodeId1);
                    target.visitNodePropertyChanges(nodeId1, property, IntSets.immutable.empty());
                    target.visitCreatedNode(nodeId2);
                    target.visitNodePropertyChanges(nodeId2, property, IntSets.immutable.empty());

                    List<FlatRelationshipModifications.RelationshipData> relationships = new ArrayList<>();
                    long id = ctx.reserveRelationship(nodeId1, nodeId2, relationshipType, true, true);
                    relationships.add(new FlatRelationshipModifications.RelationshipData(
                            id, relationshipType, nodeId1, nodeId2, property));
                    target.visitRelationshipModifications(
                            creations(relationships.toArray(FlatRelationshipModifications.RelationshipData[]::new)));
                    relId.set(id);
                },
                LatestVersions.LATEST_KERNEL_VERSION_PROVIDER);

        // x1s start on 'latest' format version
        Stores stores = storageEngine.stores();
        BlockFormatVersion expectedStartVersion =
                stores.layoutVersion().latestSupportedVersion(LatestVersions.LATEST_KERNEL_VERSION);
        try (StorageReader storageReader = storageEngine.newReader();
                BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                BlockNodeCursor nodeCursor =
                        (BlockNodeCursor) storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {
            checkNodeX1Version(nodeCursor, nodeId1, stores, storageCursors, expectedStartVersion);
            checkNodeX1Version(nodeCursor, nodeId2, stores, storageCursors, expectedStartVersion);
            checkRelX1Version(nodeId1, stores, storageCursors, expectedStartVersion);
            checkRelX1Version(nodeId2, stores, storageCursors, expectedStartVersion);
        }

        // Change one property on node
        createAndApplyTransaction(
                (target, ctx, cursors) -> target.visitNodePropertyChanges(
                        nodeId1,
                        Collections.singleton(new PropertyKeyValue(propertyKeyId, intValue(110))),
                        IntSets.immutable.empty()),
                fixed(KernelVersion.GLORIOUS_FUTURE));

        // Rel x1 should not have needed an update
        try (StorageReader storageReader = storageEngine.newReader();
                BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                BlockNodeCursor nodeCursor =
                        (BlockNodeCursor) storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {

            checkNodeX1Version(nodeCursor, nodeId1, stores, storageCursors, GLORIOUS_FUTURE);
            checkNodeX1Version(nodeCursor, nodeId2, stores, storageCursors, expectedStartVersion);
            checkRelX1Version(nodeId1, stores, storageCursors, expectedStartVersion);
            checkRelX1Version(nodeId2, stores, storageCursors, expectedStartVersion);
        }
    }

    @Test
    void bigValueChangesUpdatesBothRelAndOnlyAffectedBigValue() throws Exception {
        // Rel with two BigValueProperty
        long nodeId1 = 1;
        long nodeId2 = 2;
        int propertyKeyId = 1;
        int propertyKeyId2 = 2;
        int relationshipType = 2;
        AtomicLong relId = new AtomicLong();
        Stores stores = storageEngine.stores();
        BlockFormatVersion expectedStartVersion =
                stores.layoutVersion().latestSupportedVersion(LatestVersions.LATEST_KERNEL_VERSION);
        TextValue value = stringValue("abc".repeat(100));
        Set<StorageProperty> property =
                asSet(new PropertyKeyValue(propertyKeyId, value), new PropertyKeyValue(propertyKeyId2, value));
        createAndApplyTransaction(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    target.visitCreatedNode(nodeId2);
                    List<FlatRelationshipModifications.RelationshipData> relationships = new ArrayList<>();
                    long id = ctx.reserveRelationship(nodeId1, nodeId2, relationshipType, true, true);
                    relationships.add(new FlatRelationshipModifications.RelationshipData(
                            id, relationshipType, nodeId1, nodeId2, property));
                    target.visitRelationshipModifications(
                            creations(relationships.toArray(FlatRelationshipModifications.RelationshipData[]::new)));
                    relId.set(id);
                },
                LatestVersions.LATEST_KERNEL_VERSION_PROVIDER);

        // Both rel and big value props starts on 'latest' format version
        try (StorageReader storageReader = storageEngine.newReader();
                BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                BlockNodeCursor nodeCursor =
                        (BlockNodeCursor) storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                BlockRelationshipTraversalCursor relCursor = (BlockRelationshipTraversalCursor)
                        storageReader.allocateRelationshipTraversalCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                BlockPropertyCursor propertyCursor = (BlockPropertyCursor)
                        storageReader.allocatePropertyCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {

            nodeCursor.single(nodeId1);
            nodeCursor.next();
            checkRelX1Version(nodeId1, stores, storageCursors, expectedStartVersion);
            relCursor.init(nodeId1, nodeCursor.relationshipsReference(), RelationshipSelection.ALL_RELATIONSHIPS);
            relCursor.next();
            checkVersionOfBigPropertyValue(
                    relCursor, propertyCursor, storageCursors, stores, expectedStartVersion, propertyKeyId);
            checkVersionOfBigPropertyValue(
                    relCursor, propertyCursor, storageCursors, stores, expectedStartVersion, propertyKeyId2);
        }

        // Change only the big value property
        Set<StorageProperty> changedProperties =
                asSet(new PropertyKeyValue(propertyKeyId, stringValue("cbc".repeat(100))));
        createAndApplyTransaction(
                (target, ctx, cursors) -> target.visitRelationshipModifications(singleUpdate(
                        relId.get(), relationshipType, nodeId1, nodeId2, changedProperties, IntSets.immutable.empty())),
                fixed(KernelVersion.GLORIOUS_FUTURE));

        // Both rel and changed big value prop has been updated to future format version
        try (StorageReader storageReader = storageEngine.newReader();
                BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                BlockNodeCursor nodeCursor =
                        (BlockNodeCursor) storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                BlockRelationshipTraversalCursor relCursor = (BlockRelationshipTraversalCursor)
                        storageReader.allocateRelationshipTraversalCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                BlockPropertyCursor propertyCursor = (BlockPropertyCursor)
                        storageReader.allocatePropertyCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {
            BlockFormatVersion expectedChangedVersion = BlockFormatVersion.GLORIOUS_FUTURE;

            nodeCursor.single(nodeId1);
            nodeCursor.next();
            checkRelX1Version(nodeId1, stores, storageCursors, expectedChangedVersion);
            relCursor.init(nodeId1, nodeCursor.relationshipsReference(), RelationshipSelection.ALL_RELATIONSHIPS);
            relCursor.next();
            checkVersionOfBigPropertyValue(
                    relCursor, propertyCursor, storageCursors, stores, expectedChangedVersion, propertyKeyId);
            checkVersionOfBigPropertyValue(
                    relCursor, propertyCursor, storageCursors, stores, expectedStartVersion, propertyKeyId2);
        }
    }

    @Test
    void relChangeDoesNotAffectBigValueProperty() throws Exception {
        // Rel with a BigValueProperty
        long nodeId1 = 1;
        long nodeId2 = 2;
        int propertyKeyId = 1;
        int propertyKeyId2 = 2;
        int relationshipType = 2;
        AtomicLong relId = new AtomicLong();
        Stores stores = storageEngine.stores();
        BlockFormatVersion expectedStartVersion =
                stores.layoutVersion().latestSupportedVersion(LatestVersions.LATEST_KERNEL_VERSION);
        Set<StorageProperty> property = asSet(new PropertyKeyValue(propertyKeyId, stringValue("abc".repeat(100))));
        createAndApplyTransaction(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    target.visitCreatedNode(nodeId2);
                    List<FlatRelationshipModifications.RelationshipData> relationships = new ArrayList<>();
                    long id = ctx.reserveRelationship(nodeId1, nodeId2, relationshipType, true, true);
                    relationships.add(new FlatRelationshipModifications.RelationshipData(
                            id, relationshipType, nodeId1, nodeId2, property));
                    target.visitRelationshipModifications(
                            creations(relationships.toArray(FlatRelationshipModifications.RelationshipData[]::new)));
                    relId.set(id);
                },
                LatestVersions.LATEST_KERNEL_VERSION_PROVIDER);

        // Both rel and big value prop starts on 'latest' format version
        try (StorageReader storageReader = storageEngine.newReader();
                BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                BlockNodeCursor nodeCursor =
                        (BlockNodeCursor) storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                BlockRelationshipTraversalCursor relCursor = (BlockRelationshipTraversalCursor)
                        storageReader.allocateRelationshipTraversalCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                BlockPropertyCursor propertyCursor = (BlockPropertyCursor)
                        storageReader.allocatePropertyCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {

            nodeCursor.single(nodeId1);
            nodeCursor.next();
            checkRelX1Version(nodeId1, stores, storageCursors, expectedStartVersion);
            relCursor.init(nodeId1, nodeCursor.relationshipsReference(), RelationshipSelection.ALL_RELATIONSHIPS);
            relCursor.next();
            checkVersionOfBigPropertyValue(
                    relCursor, propertyCursor, storageCursors, stores, expectedStartVersion, propertyKeyId);
        }

        // Change only the rel
        createAndApplyTransaction(
                (target, ctx, cursors) -> target.visitRelationshipModifications(singleUpdate(
                        relId.get(),
                        relationshipType,
                        nodeId1,
                        nodeId2,
                        asSet(new PropertyKeyValue(propertyKeyId2, stringValue("abc"))),
                        IntSets.immutable.empty())),
                fixed(KernelVersion.GLORIOUS_FUTURE));

        // Rel but not big value prop has been updated to future format version
        try (StorageReader storageReader = storageEngine.newReader();
                BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                BlockNodeCursor nodeCursor =
                        (BlockNodeCursor) storageReader.allocateNodeCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                BlockRelationshipTraversalCursor relCursor = (BlockRelationshipTraversalCursor)
                        storageReader.allocateRelationshipTraversalCursor(NULL_CONTEXT, storageCursors, INSTANCE);
                BlockPropertyCursor propertyCursor = (BlockPropertyCursor)
                        storageReader.allocatePropertyCursor(NULL_CONTEXT, storageCursors, INSTANCE)) {

            nodeCursor.single(nodeId1);
            nodeCursor.next();
            checkRelX1Version(nodeId1, stores, storageCursors, GLORIOUS_FUTURE);
            relCursor.init(nodeId1, nodeCursor.relationshipsReference(), RelationshipSelection.ALL_RELATIONSHIPS);
            relCursor.next();
            checkVersionOfBigPropertyValue(
                    relCursor, propertyCursor, storageCursors, stores, expectedStartVersion, propertyKeyId);
        }
    }

    @Test
    void changeToAHugeEntityValueDoesNotAffectOtherHugeEntitiesInRel() throws Exception {
        // Huge rel
        long nodeId1 = 1;
        long nodeId2 = 2;
        int propertyKeyId = 1;
        int relationshipType = 2;
        AtomicLong relId = new AtomicLong();
        Stores stores = storageEngine.stores();
        BlockFormatVersion expectedStartVersion =
                stores.layoutVersion().latestSupportedVersion(LatestVersions.LATEST_KERNEL_VERSION);
        createAndApplyTransaction(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    target.visitCreatedNode(nodeId2);
                    List<FlatRelationshipModifications.RelationshipData> relationships = new ArrayList<>();
                    long id = ctx.reserveRelationship(nodeId1, nodeId2, relationshipType, true, true);
                    relationships.add(new FlatRelationshipModifications.RelationshipData(
                            id, relationshipType, nodeId1, nodeId2, listOfPropertiesForHuge()));
                    target.visitRelationshipModifications(
                            creations(relationships.toArray(FlatRelationshipModifications.RelationshipData[]::new)));
                    relId.set(id);
                },
                LatestVersions.LATEST_KERNEL_VERSION_PROVIDER);

        // x1 and huge properties start on 'latest' format version
        try (BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT)) {
            checkRelX1Version(nodeId1, stores, storageCursors, expectedStartVersion);
            checkRelX1Version(nodeId2, stores, storageCursors, expectedStartVersion);

            // Checking two of the props in huge store
            HugeEntityStore.HugeVersions hugeVersions = stores.hugeEntityStore.readVersions(
                    relId.get(), EntityType.RELATIONSHIP, PropertySelection.selection(1, 5), NULL_CONTEXT);
            assertThat(hugeVersions.keys()).containsExactly(1, 5);
            assertThat(hugeVersions.versions()[0]).isEqualTo(expectedStartVersion);
            assertThat(hugeVersions.versions()[1]).isEqualTo(expectedStartVersion);
        }

        // Change one of the properties
        Set<StorageProperty> changedProperties = asSet(new PropertyKeyValue(propertyKeyId, stringValue("cbc")));
        createAndApplyTransaction(
                (target, ctx, cursors) -> target.visitRelationshipModifications(singleUpdate(
                        relId.get(), relationshipType, nodeId1, nodeId2, changedProperties, IntSets.immutable.empty())),
                fixed(KernelVersion.GLORIOUS_FUTURE));

        // X1 needs to update as well since hugeproperties are written with the help of the RelCommand
        try (BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT)) {
            checkRelX1Version(nodeId1, stores, storageCursors, BlockFormatVersion.GLORIOUS_FUTURE);
            checkRelX1Version(nodeId2, stores, storageCursors, BlockFormatVersion.GLORIOUS_FUTURE);

            // The affected property should have been written with new version but not an unaffected one
            HugeEntityStore.HugeVersions hugeVersions = stores.hugeEntityStore.readVersions(
                    relId.get(), EntityType.RELATIONSHIP, PropertySelection.selection(1, 5), NULL_CONTEXT);
            assertThat(hugeVersions.keys()).containsExactly(1, 5);
            assertThat(hugeVersions.versions()[0]).isEqualTo(BlockFormatVersion.GLORIOUS_FUTURE);
            assertThat(hugeVersions.versions()[1]).isEqualTo(expectedStartVersion);
        }
    }

    @Test
    void changeToXdShouldUpdateRelX1AsWell() throws Exception {
        // Rel with properties in xd
        long nodeId1 = 1;
        long nodeId2 = 2;
        int propertyKeyId = 1;
        int relationshipType = 2;
        AtomicLong relId = new AtomicLong();
        Stores stores = storageEngine.stores();
        BlockFormatVersion expectedStartVersion =
                stores.layoutVersion().latestSupportedVersion(LatestVersions.LATEST_KERNEL_VERSION);
        createAndApplyTransaction(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    target.visitCreatedNode(nodeId2);
                    List<FlatRelationshipModifications.RelationshipData> relationships = new ArrayList<>();
                    long id = ctx.reserveRelationship(nodeId1, nodeId2, relationshipType, true, true);
                    relationships.add(new FlatRelationshipModifications.RelationshipData(
                            id, relationshipType, nodeId1, nodeId2, listOfPropertiesForXd()));
                    target.visitRelationshipModifications(
                            creations(relationships.toArray(FlatRelationshipModifications.RelationshipData[]::new)));
                    relId.set(id);
                },
                LatestVersions.LATEST_KERNEL_VERSION_PROVIDER);

        // x1 starts on 'latest' format version and xd exist
        try (BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT)) {
            checkRelX1VersionAndXdExistence(nodeId1, stores, storageCursors, expectedStartVersion);
            checkRelX1VersionAndXdExistence(nodeId2, stores, storageCursors, expectedStartVersion);
        }

        // Change one of the properties (they should all be in xd)
        Set<StorageProperty> changedProperties = asSet(new PropertyKeyValue(propertyKeyId, stringValue("cbc")));
        createAndApplyTransaction(
                (target, ctx, cursors) -> target.visitRelationshipModifications(singleUpdate(
                        relId.get(), relationshipType, nodeId1, nodeId2, changedProperties, IntSets.immutable.empty())),
                fixed(KernelVersion.GLORIOUS_FUTURE));

        // X1 needs to update as well since xds aren't versioned
        try (BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT)) {
            checkRelX1VersionAndXdExistence(nodeId1, stores, storageCursors, BlockFormatVersion.GLORIOUS_FUTURE);
            checkRelX1VersionAndXdExistence(nodeId2, stores, storageCursors, BlockFormatVersion.GLORIOUS_FUTURE);
        }
    }

    @Test
    void changeToX1ShouldUpdateRelXdAsWell() throws Exception {
        int propertyKeyId = 1;
        long nodeId1 = 1;
        long nodeId2 = 2;
        int relationshipTypeDense = 2;
        int relationshipTypeSparse = MutableRelationshipsTest.getFilterTrueNegativeFor(relationshipTypeDense);
        int relationshipTypeDense2 = MutableRelationshipsTest.getFilterTrueNegativeFor(relationshipTypeSparse);
        createAndApplyTransaction(
                (target, ctx, cursors) -> {
                    target.visitCreatedNode(nodeId1);
                    target.visitCreatedNode(nodeId2);
                    List<FlatRelationshipModifications.RelationshipData> relationships = new ArrayList<>();

                    // Give them all a property - otherwise no value is written and it's the value that contains the
                    // version
                    Set<StorageProperty> property =
                            Collections.singleton(new PropertyKeyValue(propertyKeyId, intValue(100)));
                    for (int i = 0; i < MAX_SPARSE_RELS_PER_TYPE + 1; i++) {
                        relationships.add(new FlatRelationshipModifications.RelationshipData(
                                ctx.reserveRelationship(nodeId1, nodeId2, relationshipTypeDense, true, true),
                                relationshipTypeDense,
                                nodeId1,
                                nodeId2,
                                property));
                    }
                    // One sparse
                    relationships.add(new FlatRelationshipModifications.RelationshipData(
                            ctx.reserveRelationship(nodeId1, nodeId2, relationshipTypeSparse, true, true),
                            relationshipTypeSparse,
                            nodeId1,
                            nodeId2,
                            property));
                    target.visitRelationshipModifications(
                            creations(relationships.toArray(FlatRelationshipModifications.RelationshipData[]::new)));
                },
                LatestVersions.LATEST_KERNEL_VERSION_PROVIDER);

        // x1 and dense rels start on 'latest' format version
        Stores stores = storageEngine.stores();
        BlockFormatVersion expectedStartVersion =
                stores.layoutVersion().latestSupportedVersion(LatestVersions.LATEST_KERNEL_VERSION);
        try (BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT)) {
            checkRelX1VersionAndXdExistence(nodeId1, stores, storageCursors, expectedStartVersion);
            checkRelX1VersionAndXdExistence(nodeId2, stores, storageCursors, expectedStartVersion);

            try (DenseRelationshipCursor cursor = stores.denseStore.allocateCursor(NULL_CONTEXT, INSTANCE)) {
                stores.denseStore.getRelationships(
                        cursor, nodeId1, relationshipTypeDense, Direction.OUTGOING, NULL, false, true);
                while (cursor.next()) {
                    assertThat(cursor.valueVersion()).isEqualTo(expectedStartVersion);
                }
            }
        }

        // Add another dense type to update the bloom filter in x1
        TransactionContext transactionContext = (target, ctx, cursors) -> {
            List<FlatRelationshipModifications.RelationshipData> relationships = new ArrayList<>();
            Set<StorageProperty> property = Collections.singleton(new PropertyKeyValue(propertyKeyId, intValue(100)));
            for (int i = 0; i < MAX_SPARSE_RELS_PER_TYPE + 1; i++) {
                relationships.add(new FlatRelationshipModifications.RelationshipData(
                        ctx.reserveRelationship(nodeId1, nodeId2, relationshipTypeDense2, false, false),
                        relationshipTypeDense2,
                        nodeId1,
                        nodeId2,
                        property));
            }
            target.visitRelationshipModifications(
                    creations(relationships.toArray(FlatRelationshipModifications.RelationshipData[]::new)));
        };

        KernelVersionProvider kernelVersionProvider = fixed(KernelVersion.GLORIOUS_FUTURE);

        // Let's check the generated transaction directly for the xd writing since the format hasn't
        // actually changed = it's not visible in the store.
        try (var context = storageEngine.newCommandCreationContext(false, INSTANCE);
                var storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                var reader = storageEngine.newReader()) {
            BlockStorageEngineForTest.SingleTxToApply tx =
                    toTx(storageEngine, context, storageCursors, reader, transactionContext, kernelVersionProvider);
            CommandBatch storageCommands = tx.commandBatch();
            assertThat(storageCommands.commandCount()).isEqualTo(4); // Two counts and both sides of rel
            assertThat(storageCommands.kernelVersion()).isEqualTo(KernelVersion.GLORIOUS_FUTURE);
            AtomicInteger relationshipCommandFound = new AtomicInteger();
            storageCommands.accept(element -> {
                if (element instanceof RelationshipsCommand command) {
                    relationshipCommandFound.incrementAndGet();
                    assertThat(command.xd).isNotNull();
                }
                return false;
            });
            assertThat(relationshipCommandFound.get()).isEqualTo(2);
        }

        createAndApplyTransaction(transactionContext, kernelVersionProvider);

        try (BlockCachedStoreCursors storageCursors = storageEngine.createStorageCursors(NULL_CONTEXT)) {
            checkRelX1VersionAndXdExistence(nodeId1, stores, storageCursors, GLORIOUS_FUTURE);
            checkRelX1VersionAndXdExistence(nodeId2, stores, storageCursors, GLORIOUS_FUTURE);

            try (DenseRelationshipCursor cursor = stores.denseStore.allocateCursor(NULL_CONTEXT, INSTANCE)) {
                stores.denseStore.getRelationships(
                        cursor, nodeId1, relationshipTypeDense, Direction.OUTGOING, NULL, false, true);
                while (cursor.next()) {
                    assertThat(cursor.valueVersion()).isEqualTo(expectedStartVersion);
                }
                stores.denseStore.getRelationships(
                        cursor, nodeId1, relationshipTypeDense2, Direction.OUTGOING, NULL, false, true);
                while (cursor.next()) {
                    assertThat(cursor.valueVersion()).isEqualTo(GLORIOUS_FUTURE);
                }
            }
        }
    }

    private static X1Record checkNodeX1Version(
            BlockNodeCursor nodeCursor,
            long nodeId,
            Stores stores,
            BlockCachedStoreCursors storageCursors,
            BlockFormatVersion expectedVersion) {
        nodeCursor.single(nodeId);
        nodeCursor.next();
        X1Record x1 = stores.x1Store.node.newRecord();
        stores.x1Store.node.read(storageCursors, x1, nodeId);
        assertThat(x1.version()).isEqualTo(expectedVersion);
        return x1;
    }

    private static void checkNodeX1VersionAndXdExistence(
            BlockNodeCursor nodeCursor,
            long nodeId,
            Stores stores,
            BlockCachedStoreCursors storageCursors,
            BlockFormatVersion expectedVersion) {
        X1Record x1Record = checkNodeX1Version(nodeCursor, nodeId, stores, storageCursors, expectedVersion);
        assertThat(x1Record.hasXd()).isTrue();
    }

    private static X1Record checkRelX1Version(
            long nodeId, Stores stores, BlockCachedStoreCursors storageCursors, BlockFormatVersion expectedVersion) {
        final var x1 = stores.x1Store.relationships.newRecord();
        stores.x1Store.relationships.read(storageCursors, x1, nodeId);
        x1.throwIfNotInUse();
        assertThat(x1.version()).isEqualTo(expectedVersion);
        return x1;
    }

    private static void checkRelX1VersionAndXdExistence(
            long nodeId, Stores stores, BlockCachedStoreCursors storageCursors, BlockFormatVersion expectedVersion) {
        X1Record x1Record = checkRelX1Version(nodeId, stores, storageCursors, expectedVersion);
        assertThat(x1Record.hasXd()).isTrue();
    }

    private static void checkVersionOfBigPropertyValue(
            BlockNodeCursor nodeCursor,
            BlockPropertyCursor propertyCursor,
            BlockCachedStoreCursors storageCursors,
            Stores stores,
            BlockFormatVersion expectedVersion,
            int propertyKey) {
        nodeCursor.properties(propertyCursor, PropertySelection.selection(propertyKey));
        checkVersionOfBigPropertyValue(propertyCursor, storageCursors, stores, expectedVersion);
    }

    private static void checkVersionOfBigPropertyValue(
            BlockRelationshipTraversalCursor relCursor,
            BlockPropertyCursor propertyCursor,
            BlockCachedStoreCursors storageCursors,
            Stores stores,
            BlockFormatVersion expectedVersion,
            int propertyKey) {
        relCursor.properties(propertyCursor, PropertySelection.selection(propertyKey));
        checkVersionOfBigPropertyValue(propertyCursor, storageCursors, stores, expectedVersion);
    }

    private static void checkVersionOfBigPropertyValue(
            BlockPropertyCursor propertyCursor,
            BlockCachedStoreCursors storageCursors,
            Stores stores,
            BlockFormatVersion expectedVersion) {
        propertyCursor.next();
        Value value = propertyCursor.rawPropertyValue();
        BigPropertyReadPointerValue value1 = (BigPropertyReadPointerValue) value;
        BlockFormatVersion blockFormatVersion =
                stores.bigPropertyValueStore.getVersion(storageCursors, value1.pointer());
        assertThat(blockFormatVersion).isEqualTo(expectedVersion);
    }

    private void createAndApplyTransaction(TransactionContext transaction, KernelVersionProvider kernelVersionProvider)
            throws Exception {
        BlockStorageEngineForTest.createAndApplyTransaction(storageEngine, transaction, kernelVersionProvider);
    }

    static BlockStoreVersion FUTURE_MAJOR =
            new BlockStoreVersion(BlockLayoutVersionFuture.INSTANCE, BlockFormatVersion.V1.versionByte, false, "None");
    static BlockStoreVersion FUTURE_MAJOR_AND_MINOR =
            new BlockStoreVersion(BlockLayoutVersionFuture.INSTANCE, GLORIOUS_FUTURE.versionByte, false, "None");
    static BlockStoreVersion[] VERSIONS_WITH_FUTURE =
            ArrayUtil.concat(BlockStoreVersions.INSTANCE.knownFormats, FUTURE_MAJOR, FUTURE_MAJOR_AND_MINOR);

    public static class BlockLayoutVersionFuture extends BlockLayoutVersion_V1 {
        static BlockLayoutVersionFuture INSTANCE = new BlockLayoutVersionFuture();

        public BlockLayoutVersionFuture() {
            super();
        }

        @Override
        public int majorVersion() {
            if (super.majorVersion() < 0) {
                return Byte.MIN_VALUE;
            }
            return Byte.MAX_VALUE;
        }

        @Override
        public BlockFormatVersion versionOrUnknown(byte versionByte) {
            versionByte = (byte) (versionByte & MASK);
            if (versionByte == GLORIOUS_FUTURE.versionByte) {
                return GLORIOUS_FUTURE;
            }
            return super.versionOrUnknown(versionByte);
        }

        @Override
        public BlockFormatVersion latestSupportedVersion(KernelVersion kernelVersion) {
            if (kernelVersion == KernelVersion.GLORIOUS_FUTURE) {
                return GLORIOUS_FUTURE;
            }
            return super.latestSupportedVersion(kernelVersion);
        }

        @Override
        public boolean validVersion(BlockFormatVersion version) {
            return version == GLORIOUS_FUTURE || super.validVersion(version);
        }
    }
}
