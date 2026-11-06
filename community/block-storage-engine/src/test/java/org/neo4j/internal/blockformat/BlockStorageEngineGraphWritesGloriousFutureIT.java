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

import static java.util.Collections.emptyList;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.HashSet;
import java.util.Set;
import java.util.function.Function;
import org.apache.commons.lang3.mutable.MutableLong;
import org.apache.commons.lang3.mutable.MutableObject;
import org.eclipse.collections.api.factory.primitive.IntLists;
import org.eclipse.collections.api.factory.primitive.IntSets;
import org.eclipse.collections.api.set.primitive.ImmutableIntSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.neo4j.collection.trackable.HeapTrackingArrayList;
import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseInternalSettings;
import org.neo4j.internal.blockformat.VectorPropertyValueRecord.VectorRecordId;
import org.neo4j.internal.helpers.collection.Visitor;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.kernel.impl.api.FlatRelationshipModifications.RelationshipData;
import org.neo4j.storageengine.api.PropertyKeyValue;
import org.neo4j.storageengine.api.StorageCommand;
import org.neo4j.storageengine.api.StorageEngineTransaction;
import org.neo4j.storageengine.api.StorageProperty;
import org.neo4j.values.storable.ValueType;
import org.neo4j.values.storable.VectorArray;

public class BlockStorageEngineGraphWritesGloriousFutureIT extends BlockStorageEngineGraphWritesIT {
    @Override
    protected BlockStorageEngineForTest.Builder customizeStorageEngineBuilder(
            BlockStorageEngineForTest.Builder builder) {
        return builder.with(Config.defaults(
                GraphDatabaseInternalSettings.latest_kernel_version, KernelVersion.GLORIOUS_FUTURE.version()));
    }

    @Test
    void shouldCreateNodesAndRelationshipsWithUUIDValues() throws Exception {
        // given
        MutableLong nodeId = new MutableLong();
        MutableObject<RelationshipData> relationshipId = new MutableObject<>();
        ImmutableIntSet labels = IntSets.immutable.of(0, 1);
        Set<StorageProperty> properties = Set.of(
                new PropertyKeyValue(0, random.nextValue(ValueType.INT)),
                new PropertyKeyValue(1, random.nextValue(ValueType.UUID)));

        // when
        createAndApplyTransaction((BlockStorageEngineForTest.TransactionContext) (target, context, storeCursors) -> {
            nodeId.setValue(createNode(target, context, labels, properties));
            relationshipId.setValue(
                    createRelationship(target, context, nodeId.longValue(), 1, nodeId.longValue(), properties));
        });

        // then
        assertContentsOfNode(nodeId.longValue(), labels, properties, Set.of(relationshipId.getValue()));
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 100}) // 2 able to be inlined, 100 will be a big value
    void shouldCreateEntitiesWithVectorArrayProperty(int length) throws Exception {
        // given
        MutableLong nodeId = new MutableLong();
        Set<RelationshipData> relationships = new HashSet<>();
        VectorArray vectorArray = random.randomValues().nextVectorArray(length, length);
        Set<StorageProperty> properties = Set.of(new PropertyKeyValue(0, vectorArray));

        // when
        createAndApplyTransaction((target, context, storeCursors) -> {
            nodeId.setValue(createNode(target, context));
            target.visitNodePropertyChanges(nodeId.longValue(), properties, IntLists.immutable.empty());
            relationships.add(
                    createRelationship(target, context, nodeId.longValue(), 1, nodeId.longValue(), properties));
        });

        // then
        assertContentsOfNode(nodeId.longValue(), IntSets.immutable.empty(), properties, relationships);
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 100}) // 2 able to be inlined, 100 will be a big value
    void shouldDeleteVectorValuesWhenOverwritingVectorArray(int length) throws Exception {
        // given
        MutableLong nodeId = new MutableLong();
        Set<RelationshipData> relationships = new HashSet<>();
        StorageEngineTransaction tx1 = createAndApplyTransaction((target, context, storeCursors) -> {
            VectorArray vectorArray = random.randomValues().nextVectorArray(length, length);
            Set<StorageProperty> properties = Set.of(new PropertyKeyValue(0, vectorArray));
            nodeId.setValue(createNode(target, context));
            target.visitNodePropertyChanges(nodeId.longValue(), properties, IntLists.immutable.empty());
            relationships.add(
                    createRelationship(target, context, nodeId.longValue(), 1, nodeId.longValue(), properties));
        });
        Set<VectorRecordId> createdVectorRecords = gatherCreatedVectorRecords(tx1);

        // when
        VectorArray vectorArray = random.randomValues().nextVectorArray(length, length);
        Set<StorageProperty> properties = Set.of(new PropertyKeyValue(0, vectorArray));
        StorageEngineTransaction tx2 = createAndApplyTransaction((target, context, storeCursors) -> {
            target.visitNodePropertyChanges(nodeId.longValue(), properties, IntLists.immutable.empty());
            RelationshipData relationship = relationships.iterator().next();
            updateRelationship(target, relationship, properties, IntLists.immutable.empty());
            relationships.clear();
            relationships.add(new RelationshipData(
                    relationship.id(),
                    relationship.type(),
                    relationship.startNode(),
                    relationship.endNode(),
                    properties));
        });

        // then
        Set<VectorRecordId> deletedVectorRecords = gatherDeletedVectorRecords(tx2);
        assertThat(deletedVectorRecords).containsExactlyInAnyOrderElementsOf(createdVectorRecords);
        assertContentsOfNode(nodeId.longValue(), IntSets.immutable.empty(), properties, relationships);
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 100}) // 2 able to be inlined, 100 will be a big value
    void shouldDeleteVectorValuesWhenDeletingOwningEntity(int length) throws Exception {
        // given
        MutableLong nodeId = new MutableLong();
        Set<RelationshipData> relationships = new HashSet<>();
        StorageEngineTransaction tx1 = createAndApplyTransaction((target, context, storeCursors) -> {
            VectorArray vectorArray = random.randomValues().nextVectorArray(length, length);
            Set<StorageProperty> properties = Set.of(new PropertyKeyValue(0, vectorArray));
            nodeId.setValue(createNode(target, context));
            target.visitNodePropertyChanges(nodeId.longValue(), properties, IntLists.immutable.empty());
            // sparse relationship
            relationships.add(
                    createRelationship(target, context, nodeId.longValue(), 1, nodeId.longValue(), properties));
            // dense relationship
            long otherNode = createNode(target, context);
            for (int i = 0; i < DENSE_THRESHOLD; i++) {
                createRelationship(target, context, otherNode, 2, otherNode, emptyList());
            }
            relationships.add(createRelationship(target, context, otherNode, 2, otherNode, properties));
        });
        Set<VectorRecordId> createdVectorRecords = gatherCreatedVectorRecords(tx1);

        // when
        StorageEngineTransaction tx2 = createAndApplyTransaction((target, context, storeCursors) -> {
            target.visitDeletedNode(nodeId.longValue());
            for (RelationshipData relationship : relationships) {
                deleteRelationship(target, relationship);
            }
        });

        // then
        Set<VectorRecordId> deletedVectorRecords = gatherDeletedVectorRecords(tx2);
        assertThat(deletedVectorRecords).containsExactlyInAnyOrderElementsOf(createdVectorRecords);
    }

    private Set<VectorRecordId> gatherCreatedVectorRecords(StorageEngineTransaction tx) throws IOException {
        return gatherVectorRecords(tx, cmd -> cmd.createdVectorValueRecords);
    }

    private Set<VectorRecordId> gatherDeletedVectorRecords(StorageEngineTransaction tx) throws IOException {
        return gatherVectorRecords(tx, cmd -> cmd.deletedVectorValueRecords);
    }

    private static Set<VectorRecordId> gatherVectorRecords(
            StorageEngineTransaction tx,
            Function<X1XdCommand, HeapTrackingArrayList<VectorPropertyValueRecord>> selector)
            throws IOException {
        Set<VectorRecordId> vectorRecords = new HashSet<>();
        tx.commandBatch().accept((Visitor<StorageCommand, IOException>) element -> {
            if (element instanceof X1XdCommand x1XdCommand) {
                HeapTrackingArrayList<VectorPropertyValueRecord> records = selector.apply(x1XdCommand);
                if (records != null) {
                    for (VectorPropertyValueRecord record : records) {
                        vectorRecords.add(record.vectorRecordId());
                    }
                }
            }
            return false;
        });
        return vectorRecords;
    }
}
