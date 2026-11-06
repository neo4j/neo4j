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

import java.io.IOException;
import java.util.Arrays;
import org.eclipse.collections.api.factory.primitive.LongLists;
import org.eclipse.collections.api.factory.primitive.LongSets;
import org.eclipse.collections.api.list.primitive.LongList;
import org.eclipse.collections.api.set.primitive.MutableLongSet;
import org.junit.jupiter.api.Test;
import org.neo4j.graphdb.Entity;
import org.neo4j.graphdb.RelationshipType;
import org.neo4j.internal.id.IdController;

class BlockBigPropertyValueStoreRebuildIT extends BlockBaseIT {
    @Test
    void shouldRebuild() throws Exception {
        // given
        var type = RelationshipType.withName("TYPE");
        var numEntities = 10;
        var nodeIds = new String[numEntities];
        try (var tx = blockDb.beginTx()) {
            for (var n = 0; n < numEntities; n++) {
                var node = tx.createNode();
                setProperties(node);
                nodeIds[n] = node.getElementId();
                for (var r = 0; r < numEntities; r++) {
                    node.createRelationshipTo(tx.createNode(), type);
                }
            }
            tx.commit();
        }
        doMaintenance();
        for (int i = 0; i < 100; i++) {
            try (var tx = blockDb.beginTx()) {
                for (int j = 0; j < 10; j++) {
                    var node = tx.getNodeByElementId(random.among(nodeIds));
                    setProperty(node);
                    var relationship =
                            random.among(node.getRelationships().stream().toList());
                    setProperty(relationship);
                }
                tx.commit();
                doMaintenance();
            }
        }

        // when
        var freeIdsBefore = snapshotFreeBigValueIds();
        shutdownDbms(false);
        layout.idFile(BlockDatabaseFile.BIG_PROPERTY_STORE).get().delete(fileSystem);
        setUp();

        // then
        verifyFreeBigValueIds(freeIdsBefore);
    }

    @Test
    void shouldRebuildAfterDegreesStore() throws IOException {
        // given dense relationships with big property values
        var type = RelationshipType.withName("TYPE");
        MutableLongSet relationships = LongSets.mutable.empty();
        try (var tx = blockDb.beginTx()) {
            var node = tx.createNode();
            for (int i = 0; i < 1_000; i++) {
                var relationship = node.createRelationshipTo(tx.createNode(), type);
                relationship.setProperty("key", random.nextAlphaNumericString(100, 500));
                relationships.add(relationship.getId());
            }
            tx.commit();
        }
        try (var tx = blockDb.beginTx()) {
            for (long relationshipId : random.selection(relationships.toArray(), 0, 10, false)) {
                tx.getRelationshipById(relationshipId).removeProperty("key");
            }
            tx.commit();
        }
        var freeIdsBefore = snapshotFreeBigValueIds();
        shutdownDbms(false);
        layout.idFile(BlockDatabaseFile.BIG_PROPERTY_STORE).get().delete(fileSystem);
        layout.relationshipDegreeStore().delete(fileSystem);

        // when
        setUp();

        // then
        verifyFreeBigValueIds(freeIdsBefore);
    }

    private LongList snapshotFreeBigValueIds() throws IOException {
        return trimHighestDeleted(
                snapshotFreeBigPropertyValueStoreIds(),
                blockDb.getDependencyResolver()
                        .resolveDependency(BlockStorageEngine.class)
                        .stores()
                        .bigPropertyValueStore
                        .getHighId());
    }

    private void verifyFreeBigValueIds(LongList freeIdsBefore) throws IOException {
        // make sure it's recovered
        blockDb.beginTx().close();
        var freeIdsAfter = snapshotFreeBigPropertyValueStoreIds();
        assertThat(freeIdsAfter).isEqualTo(freeIdsBefore);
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
        while (ids.size() > trimmed && ids.get(ids.size() - 1 - trimmed) == highId - 1 - trimmed) {
            trimmed++;
        }
        // It seems that they haven't implemented LongArrayList#sublist yet
        return LongLists.immutable.of(Arrays.copyOf(ids.toArray(), ids.size() - trimmed));
    }

    private void doMaintenance() {
        blockDb.getDependencyResolver().resolveDependency(IdController.class).maintenance();
    }

    private LongList snapshotFreeBigPropertyValueStoreIds() throws IOException {
        var iterator = blockDb.getDependencyResolver()
                .resolveDependency(BlockStorageEngine.class)
                .stores()
                .bigPropertyValueStore
                .idGenerator()
                .notUsedIdsIterator();
        var list = LongLists.mutable.empty();
        while (iterator.hasNext()) {
            list.add(iterator.next());
        }
        return list;
    }

    private void setProperties(Entity entity) {
        var numProperties = random.nextInt(1, 5);
        for (var i = 0; i < numProperties; i++) {
            setProperty(entity);
        }
    }

    private void setProperty(Entity entity) {
        entity.setProperty(randomKey(), randomLargeValue());
    }

    private Object randomLargeValue() {
        return random.nextAlphaNumericString(100, 2_000);
    }

    private String randomKey() {
        return String.valueOf(random.nextInt(10));
    }
}
