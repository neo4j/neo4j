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
import static org.neo4j.internal.blockformat.BlockStorageEngineForTest.createAndApplyTransaction;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.kernel.impl.api.FlatRelationshipModifications.creations;
import static org.neo4j.kernel.impl.api.FlatRelationshipModifications.relationship;
import static org.neo4j.kernel.impl.api.FlatRelationshipModifications.singleUpdate;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;
import static org.neo4j.storageengine.api.PropertySelection.ALL_PROPERTY_KEYS;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import org.eclipse.collections.api.IntIterable;
import org.eclipse.collections.api.factory.primitive.IntLists;
import org.eclipse.collections.api.factory.primitive.LongLists;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.eclipse.collections.api.list.primitive.LongList;
import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.neo4j.collection.PrimitiveLongResourceIterator;
import org.neo4j.internal.blockformat.BlockStorageEngineForTest.Builder;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.io.fs.FileSystemAbstraction;
import org.neo4j.io.layout.Neo4jLayout;
import org.neo4j.io.pagecache.PageCache;
import org.neo4j.kernel.impl.api.FlatRelationshipModifications.RelationshipData;
import org.neo4j.kernel.lifecycle.LifeSupport;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.StorageEntityScanCursor;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.storageengine.api.StoragePropertyCursor;
import org.neo4j.test.RandomSupport;
import org.neo4j.test.extension.Inject;
import org.neo4j.test.extension.RandomSupportExtension;
import org.neo4j.test.extension.pagecache.PageCacheExtension;
import org.neo4j.test.utils.TestDirectory;
import org.neo4j.values.storable.Values;

@PageCacheExtension
@RandomSupportExtension
class BigPropertyValueStoreFreeIdsTest {
    @Inject
    private FileSystemAbstraction fs;

    @Inject
    private PageCache pageCache;

    @Inject
    private TestDirectory directory;

    @Inject
    private RandomSupport random;

    private LifeSupport life;
    private BlockDatabaseLayout layout;
    private BlockStorageEngine storageEngine;
    private Stores stores;

    @BeforeEach
    void start() throws Exception {
        layout = BlockDatabaseLayout.of(Neo4jLayout.of(directory.homePath()), DEFAULT_DATABASE_NAME);
        storageEngine = new Builder(fs, layout, pageCache).build();
        life = new LifeSupport();
        life.add(storageEngine);
        life.start();
        stores = storageEngine.stores();
    }

    @AfterEach
    void stop() {
        life.shutdown();
    }

    @Test
    void shouldTraverseGraphAndFindUsedBigValueIds() throws Exception {
        // given
        var numNodes = random.nextInt(100, 200);
        var nodeIds = new long[numNodes];
        var numRelationships = numNodes * random.nextInt(10, 20);
        var relationshipIds = new long[numRelationships];
        // create nodes and relationships with much of their properties being big values
        createAndApplyTransaction(storageEngine, (target, context, storeCursors) -> {
            for (var i = 0; i < numNodes; i++) {
                var id = context.reserveNode();
                target.visitCreatedNode(id);
                target.visitNodePropertyChanges(id, randomProperties(), IntLists.immutable.empty());
                nodeIds[i] = id;
            }
            var relationships = new RelationshipData[numRelationships];
            for (var i = 0; i < numRelationships; i++) {
                var startNode = random.among(nodeIds);
                var endNode = random.among(nodeIds);
                var type = random.nextInt(4);
                var id = context.reserveRelationship(startNode, endNode, type, true, true);
                relationships[i] = relationship(id, type, startNode, endNode, randomProperties());
                relationshipIds[i] = id;
            }
            target.visitRelationshipModifications(creations(relationships));
        });
        // and also delete the properties of like 25% of this data
        createAndApplyTransaction(storageEngine, (target, context, storeCursors) -> {
            try (var cursors = storageEngine.createStorageCursors(NULL_CONTEXT);
                    var reader = storageEngine.newReader();
                    var nodeCursor = reader.allocateNodeCursor(NULL_CONTEXT, cursors, INSTANCE);
                    var relationshipCursor = reader.allocateRelationshipScanCursor(NULL_CONTEXT, cursors, INSTANCE);
                    var propertyCursor = reader.allocatePropertyCursor(NULL_CONTEXT, cursors, INSTANCE)) {
                var numNodesToDelete = numNodes / 4;
                var deleteNodeIds = LongSets.mutable.empty();
                for (var i = 0; i < numNodesToDelete; i++) {
                    var id = randomId(nodeIds, deleteNodeIds);
                    target.visitNodePropertyChanges(
                            id, Collections.emptyList(), properties(nodeCursor, propertyCursor, id));
                }
                var numRelationshipsToDelete = numRelationships / 4;
                var deletedRelationshipIds = LongSets.mutable.empty();
                for (var i = 0; i < numRelationshipsToDelete; i++) {
                    var id = randomId(relationshipIds, deletedRelationshipIds);
                    var properties = properties(relationshipCursor, propertyCursor, id);
                    target.visitRelationshipModifications(singleUpdate(
                            id,
                            relationshipCursor.type(),
                            relationshipCursor.sourceNodeReference(),
                            relationshipCursor.targetNodeReference(),
                            Collections.emptyList(),
                            properties));
                }
            }
        });
        IdGenerator bigPropertyValueIdGenerator = stores.bigPropertyValueStore.idGenerator();
        var bigValueFreeIdsBeforeRebuild = asList(bigPropertyValueIdGenerator.notUsedIdsIterator());
        bigValueFreeIdsBeforeRebuild =
                trimHighestDeleted(bigValueFreeIdsBeforeRebuild, bigPropertyValueIdGenerator.getHighId());

        // when letting the rebuilder build the list of IDs
        var rebuilder = new BigPropertyValueStoreFreeIds(stores, NULL_CONTEXT, 10, INSTANCE);
        var usedIdsSeenDuringRebuild = LongLists.mutable.empty();
        rebuilder.accept((id, numberOfIds) -> {
            for (int i = 0; i < numberOfIds; i++) {
                usedIdsSeenDuringRebuild.add(id + i);
            }
        });

        // then the found IDs should have the same free IDs as the state before the rebuild
        var bigValueFreeIdsAfterRebuild = asFreeIds(usedIdsSeenDuringRebuild.toSortedArray());
        assertThat(bigValueFreeIdsAfterRebuild).isEqualTo(bigValueFreeIdsBeforeRebuild);
    }

    /**
     * Say you have the big value store looking like this (0:unused, 1:used):
     * <pre>
     *     [100111100101010010000]
     *                           ^ highId
     * </pre>
     * Rebuilding this ID generator will end up like this:
     * <pre>
     *     [10011110010101001]
     * </pre>
     * Because after the last used ID there's conceptually an infinite number of deleted IDs above it,
     * but the rebuilt ID generator won't care about those, only up to the last used.
     *
     * @param ids free IDs seen from the ID generator.
     * @param highId high ID of that ID generator.
     * @return the {@code ids} trimmed down to the last used ID, trimming the unused IDs above that.
     */
    private LongList trimHighestDeleted(LongList ids, long highId) {
        var trimmed = 0;
        while (ids.get(ids.size() - 1 - trimmed) == highId - 1 - trimmed) {
            trimmed++;
        }
        // It seems that they haven't implemented LongArrayList#sublist yet
        return LongLists.immutable.of(Arrays.copyOf(ids.toArray(), ids.size() - trimmed));
    }

    private IntIterable properties(
            StorageEntityScanCursor<?> entityCursor, StoragePropertyCursor propertyCursor, long id) {
        entityCursor.single(id);
        entityCursor.next();
        var properties = IntLists.mutable.empty();
        entityCursor.properties(propertyCursor, ALL_PROPERTY_KEYS);
        while (propertyCursor.next()) {
            properties.add(propertyCursor.propertyKey());
        }
        return properties;
    }

    private long randomId(long[] ids, MutableLongSet deleteIds) {
        long id;
        do {
            id = random.among(ids);
        } while (!deleteIds.add(id));
        return id;
    }

    private Collection<StorageProperty> randomProperties() {
        var properties = new ArrayList<StorageProperty>();
        var numProperties = random.nextInt(1, 5);
        for (var i = 0; i < numProperties; i++) {
            properties.add(new PropertyKeyValue(i, Values.stringValue(random.nextAlphaNumericString(30, 400))));
        }
        return properties;
    }

    private LongList asList(PrimitiveLongResourceIterator iterator) {
        try (iterator) {
            var list = LongLists.mutable.empty();
            while (iterator.hasNext()) {
                list.add(iterator.next());
            }
            return list;
        }
    }

    private LongList asFreeIds(long[] usedIds) {
        var list = LongLists.mutable.empty();
        var prevUsedId = -1L;
        for (int i = 0; i < usedIds.length; i++) {
            assert i == 0 || usedIds[i] > usedIds[i - 1];
            long usedId = usedIds[i];
            while (++prevUsedId < usedId) {
                list.add(prevUsedId);
            }
        }
        return list;
    }
}
