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
package org.neo4j.internal.blockformat.consistency;

import static org.assertj.core.api.Assertions.assertThat;
import static org.neo4j.internal.blockformat.GraphUpdates.VersionCustomizations.SUPPORT_EVERYTHING;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;

import java.io.IOException;
import java.util.function.BiFunction;
import org.apache.commons.lang3.mutable.MutableLong;
import org.junit.jupiter.api.BeforeEach;
import org.neo4j.exceptions.KernelException;
import org.neo4j.graphdb.Vector;
import org.neo4j.internal.blockformat.BigPropertyValueReader;
import org.neo4j.internal.blockformat.BigPropertyValueStore;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockCommand;
import org.neo4j.internal.blockformat.BlockFormatVersion;
import org.neo4j.internal.blockformat.BlockLayoutVersion_V1;
import org.neo4j.internal.blockformat.MutableProperties;
import org.neo4j.internal.blockformat.NodeCommand;
import org.neo4j.internal.blockformat.NodeRelsFormat;
import org.neo4j.internal.blockformat.PropertyValueFormat;
import org.neo4j.internal.blockformat.RelationshipsCommand;
import org.neo4j.internal.blockformat.SparseRelationshipsFormat;
import org.neo4j.internal.blockformat.VByte;
import org.neo4j.internal.blockformat.VectorPropertyValueRecord;
import org.neo4j.internal.blockformat.VectorValueReaders;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.EntityType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.InconsistencyType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.StoreType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.TokenType;
import org.neo4j.io.pagecache.CursorException;
import org.neo4j.logging.Level;
import org.neo4j.memory.EmptyMemoryTracker;
import org.neo4j.storageengine.api.cursor.StoreCursors;
import org.neo4j.storageengine.util.IdUpdateListener;
import org.neo4j.values.storable.Value;

public class NonInlineValueStoreCheckerIT extends BlockConsistencyCheckerBaseIT {
    // blocks of 3 made up of the tuple key|size|value-offset
    private static final int PROPERTY_KEY_VALUE_OFFSETS_BLOCK_SIZE = 3;
    private static final int PROPERTY_KEY_VALUE_OFFSETS_VALUES_OFFSET = 2;

    private final BiFunction<Context, Integer, Value> largeTextValue = (context, keyId) -> {
        final var dataSize = Math.max(
                context.stores().bigPropertyValueStore.recordUnitDataSize(),
                context.stores().dynamicNodeStore.recordUnitDataSize());
        return random.randomValues().nextAsciiTextValue(dataSize * 1000, dataSize * 2000);
    };
    private final BiFunction<Context, Integer, Value> mediumTextValue = (context, keyId) -> {
        final var dataSize = Math.max(
                context.stores().bigPropertyValueStore.recordUnitDataSize(),
                context.stores().dynamicNodeStore.recordUnitDataSize());
        return random.randomValues().nextAsciiTextValue(dataSize, dataSize * 3);
    };

    private final BiFunction<Context, Integer, Value> vectorValueDim4096Float32 =
            (context, keyId) -> random.randomValues().nextFloat32Vector(4096, 4096);
    private final BiFunction<Context, Integer, Value> vectorValueDim8Float32 =
            (context, keyId) -> random.randomValues().nextFloat32Vector(8, 8);

    @BeforeEach
    protected void overrideFlags() {
        // The use of DirectDataCreator bypasses count stores; therefore, all non-transactional mutations in these
        // tests will cause additional 'expected' inconsistencies, purely due to the nature of this testing.
        flags = flags.withoutCheckCounts();
    }

    @ConsistentDatabaseTest
    final void nodeWithBigProperty() throws Exception {
        try (var context = new Context()) {
            createNodeWithBigProperties(context);
        }
    }

    @ConsistentDatabaseTest
    final void nodeWithVectorProperty() throws Exception {
        try (var context = new Context()) {
            createNodeWithVectorProperties(context);
        }
    }

    @ConsistentDatabaseTest
    final void nodeWithDeletedVectorProperty() throws Exception {
        try (var context = new Context()) {
            long nodeId;
            try (var tx = context.beginKtx()) {
                nodeId = tx.dataWrite().nodeCreate();
                setNodeProperty(context, tx, nodeId, random.randomValues().nextVectorValue());
                tx.commit();
            }
            try (var tx = context.beginKtx()) {
                tx.dataWrite().nodeDelete(nodeId);
                tx.commit();
            }
        }
    }

    @ConsistentDatabaseTest
    final void relationshipWithBigProperty() throws Exception {
        try (var context = new Context()) {
            createRelationshipWithBigProperties(context);
        }
    }

    @ConsistentDatabaseTest
    final void relationshipWithVectorProperty() throws Exception {
        try (var context = new Context()) {
            createRelationshipWithVectorProperties(context);
        }
    }

    @InconsistentDatabaseTest
    final void nodeRecordWithInvalidBigPropertyPointer() throws Exception {
        var pointerDelta = 13;
        long x1Id;
        int property;
        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                createPropertyKeys(tx, 42); // throw away
                x1Id = tx.dataWrite().nodeCreate();
                property = setNodeProperties(context, tx, x1Id, 2, largeTextValue)[1];
                tx.commit();
            }

            try (var cursors = context.storeCursors();
                    var applier = context.directTransactionApplier(cursors)) {
                final var nodeReader = clonedDataNodeReader(x1Id, context.stores(), cursors);

                assertThat(nodeReader.arePropertiesInX1()).isTrue();
                // shift the pointer to some other location
                updateLocationForPointer(
                        x1Id,
                        org.neo4j.common.EntityType.NODE,
                        nodeReader.propertiesBuffer(),
                        context.stores().bigPropertyValueStore,
                        context.stores().vectorStores,
                        cursors,
                        1,
                        pointerDelta);

                final var command = new NodeCommand(
                        context.serialization(), x1Id, BlockCommand.Mode.UPDATE, EmptyMemoryTracker.INSTANCE);
                command.setX1(null, nodeReader.x1().data().array());
                applier.visit(command);
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.BIG_PROPERTY_VALUE_STORE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The value in the",
                                    StoreType.BIG_PROPERTY_VALUE.store(),
                                    "for the",
                                    token(TokenType.PROPERTY_KEY, property),
                                    "is not valid for",
                                    EntityType.NODE.withId(x1Id)));
        }
    }

    @InconsistentDatabaseTest
    final void nodeRecordWithInvalidVectorPointer() throws Exception {
        var pointerDelta = 13;
        long x1Id;
        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                createPropertyKeys(tx, 42); // throw away
                x1Id = tx.dataWrite().nodeCreate();
                // We create 2 vectors that will end up in the same vector store.
                // This is important, because we need the 2nd one to have a pointer > 0.
                // Otherwise, messing with this pointer will increase the number of bytes
                // needed to encode the pointer, leading to a BufferOverflowException
                setNodeProperties(context, tx, x1Id, 2, vectorValueDim4096Float32);
                tx.commit();
            }

            try (var cursors = context.storeCursors();
                    var applier = context.directTransactionApplier(cursors)) {
                final var nodeReader = clonedDataNodeReader(x1Id, context.stores(), cursors);

                assertThat(nodeReader.arePropertiesInX1()).isTrue();
                // shift the pointer to some other location
                updateLocationForPointer(
                        x1Id,
                        org.neo4j.common.EntityType.NODE,
                        nodeReader.propertiesBuffer(),
                        context.stores().bigPropertyValueStore,
                        context.stores().vectorStores,
                        cursors,
                        1,
                        pointerDelta);

                final var command = new NodeCommand(
                        context.serialization(), x1Id, BlockCommand.Mode.UPDATE, EmptyMemoryTracker.INSTANCE);
                command.setX1(null, nodeReader.x1().data().array());
                applier.visit(command);
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.UNEXPECTED_EXCEPTION)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "There has been an exception whilst trying to read the",
                                    StoreType.VECTOR.store(),
                                    IOException.class.getName(),
                                    "Unable to position the cursor for"))
                    .assertWarning()
                    .assertLog(log -> log.as("log contains warning")
                            .containsSubsequence(
                                    Level.WARN.name(),
                                    "A property for",
                                    EntityType.NODE.x1WithId(x1Id),
                                    "is found in the",
                                    StoreType.VECTOR.name(),
                                    "that was not found in the corresponding",
                                    StoreType.NODE.name()));
        }
    }

    @InconsistentDatabaseTest
    final void relationshipRecordWithInvalidBigPropertyPointer() throws Exception {
        var propertyCount = 3;
        long internalRelId;
        int property;
        try (var context = new Context()) {
            long x1Id, relationshipId;
            try (var tx = context.beginKtx()) {
                createPropertyKeys(tx, 42); // throw away
                x1Id = tx.dataWrite().nodeCreate();
                relationshipId = tx.dataWrite()
                        .relationshipCreate(
                                x1Id,
                                tx.tokenWrite()
                                        .relationshipTypeGetOrCreateForName(
                                                relTypeSupplier.get().name()),
                                tx.dataWrite().nodeCreate());
                property = setRelationshipProperties(context, tx, relationshipId, propertyCount, largeTextValue)[
                        propertyCount - 1];
                tx.commit();
            }

            try (var cursors = context.storeCursors();
                    var applier = context.directTransactionApplier(cursors)) {
                final var relReader = clonedRelationshipReader(x1Id, context.stores(), cursors);
                final var x1Header = NodeRelsFormat.readRelationshipX1DataHeader(
                        relReader.x1().data());

                final var rels = new SparseRelationshipsFormat.Reader();
                rels.initialize(
                        relReader.getSparseTypesBufferFromLoaded(),
                        x1Id,
                        NodeRelsFormat.relationshipX1HeaderRelationshipsSize(x1Header));

                assertThat(rels.nextGroup()).isTrue();
                assertThat(rels.nextRelationship()).isTrue();
                internalRelId = rels.currentRelationshipId();

                updateLocationForPointer(
                        relationshipId,
                        org.neo4j.common.EntityType.RELATIONSHIP,
                        rels.currentPropertiesBuffer(),
                        context.stores().bigPropertyValueStore,
                        context.stores().vectorStores,
                        cursors,
                        propertyCount - 1,
                        12);

                final var command = new RelationshipsCommand(
                        context.serialization(), x1Id, BlockCommand.Mode.UPDATE, EmptyMemoryTracker.INSTANCE);
                command.setX1(null, relReader.x1().data().array());
                applier.visit(command);
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    // manipulated the incoming/outgoing property equivalence
                    .assertInconsistency(InconsistencyType.RELATIONSHIP)
                    .assertInconsistency(InconsistencyType.BIG_PROPERTY_VALUE_STORE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The value in the",
                                    StoreType.BIG_PROPERTY_VALUE.store(),
                                    "for the",
                                    token(TokenType.PROPERTY_KEY, property),
                                    "is not valid for",
                                    EntityType.RELATIONSHIP.withId(internalRelId)));
        }
    }

    @InconsistentDatabaseTest
    final void relationshipRecordWithInvalidVectorPointer() throws Exception {
        var propertyCount = 3;
        long x1Id, relationshipId;
        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                createPropertyKeys(tx, 42); // throw away
                x1Id = tx.dataWrite().nodeCreate();
                relationshipId = tx.dataWrite()
                        .relationshipCreate(
                                x1Id,
                                tx.tokenWrite()
                                        .relationshipTypeGetOrCreateForName(
                                                relTypeSupplier.get().name()),
                                tx.dataWrite().nodeCreate());
                // We create vectors that will end up in the same vector store.
                // This is important, because we need the 2nd one to have a pointer > 0.
                // Otherwise, messing with this pointer will increase the number of bytes
                // needed to encode the pointer, leading to a BufferOverflowException
                setRelationshipProperties(context, tx, relationshipId, propertyCount, vectorValueDim4096Float32);
                tx.commit();
            }

            try (var cursors = context.storeCursors();
                    var applier = context.directTransactionApplier(cursors)) {
                final var relReader = clonedRelationshipReader(x1Id, context.stores(), cursors);
                final var x1Header = NodeRelsFormat.readRelationshipX1DataHeader(
                        relReader.x1().data());

                final var rels = new SparseRelationshipsFormat.Reader();
                rels.initialize(
                        relReader.getSparseTypesBufferFromLoaded(),
                        x1Id,
                        NodeRelsFormat.relationshipX1HeaderRelationshipsSize(x1Header));

                assertThat(rels.nextGroup()).isTrue();
                assertThat(rels.nextRelationship()).isTrue();

                updateLocationForPointer(
                        relationshipId,
                        org.neo4j.common.EntityType.RELATIONSHIP,
                        rels.currentPropertiesBuffer(),
                        context.stores().bigPropertyValueStore,
                        context.stores().vectorStores,
                        cursors,
                        propertyCount - 1,
                        12);

                final var command = new RelationshipsCommand(
                        context.serialization(), x1Id, BlockCommand.Mode.UPDATE, EmptyMemoryTracker.INSTANCE);
                command.setX1(null, relReader.x1().data().array());
                applier.visit(command);
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    // manipulated the incoming/outgoing property equivalence
                    .assertInconsistency(InconsistencyType.RELATIONSHIP)
                    .assertInconsistency(InconsistencyType.UNEXPECTED_EXCEPTION)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "There has been an exception whilst trying to read the",
                                    StoreType.VECTOR.store(),
                                    IOException.class.getName(),
                                    "Unable to position the cursor for"))
                    .assertWarning()
                    .assertLog(log -> log.as("log contains warning")
                            .containsSubsequence(
                                    Level.WARN.name(),
                                    "A property for",
                                    EntityType.RELATIONSHIP.withId(relationshipId),
                                    "is found in the",
                                    StoreType.VECTOR.name(),
                                    "that was not found in the corresponding",
                                    StoreType.RELATIONSHIP.name()));
        }
    }

    @InconsistentDatabaseTest
    final void nodeWithNotInUseBigProperty() throws Exception {
        final long x1Id;
        final int property;
        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                createPropertyKeys(tx, 42); // throw away
                x1Id = tx.dataWrite().nodeCreate();
                property = setNodeProperties(context, tx, x1Id, 1, largeTextValue)[0];
                tx.commit();
            }

            final var store = context.stores().bigPropertyValueStore;
            long bigStoreId;
            try (var cursors = context.storeCursors()) {
                final var nodeReader = getNodeReader(x1Id, context.stores(), cursors);
                assertThat(nodeReader.arePropertiesInX1()).isTrue();
                bigStoreId = pointerFrom(
                        x1Id,
                        org.neo4j.common.EntityType.NODE,
                        nodeReader.propertiesBuffer(),
                        context.stores().bigPropertyValueStore,
                        context.stores().vectorStores,
                        cursors,
                        0);
            }

            try (var writeCursor = store.openWriteCursorAtId(bigStoreId, NULL_CONTEXT)) {
                final var offset = writeCursor.getOffset();
                // drop the in use flag
                writeCursor.putByte(offset, (byte) (writeCursor.getByte() & 0x7F));
                writeCursor.checkAndClearCursorException();
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.BIG_PROPERTY_VALUE_STORE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The value in the",
                                    StoreType.BIG_PROPERTY_VALUE.store(),
                                    "for the",
                                    token(TokenType.PROPERTY_KEY, property),
                                    "is not valid for",
                                    EntityType.NODE.withId(x1Id)));
        }
    }

    @InconsistentDatabaseTest
    final void nodeWithNotInUseVector() throws Exception {
        final long x1Id;
        final int property;
        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                createPropertyKeys(tx, 42); // throw away
                x1Id = tx.dataWrite().nodeCreate();
                property = setNodeProperties(context, tx, x1Id, 1, vectorValueDim4096Float32)[0];
                tx.commit();
            }

            final var store = context.stores().vectorStores.getOrCreateNew(Vector.CoordinateType.FLOAT32, 4096);
            long vectorStoreId;
            try (var cursors = context.storeCursors()) {
                final var nodeReader = getNodeReader(x1Id, context.stores(), cursors);
                assertThat(nodeReader.arePropertiesInX1()).isTrue();
                vectorStoreId = pointerFrom(
                        x1Id,
                        org.neo4j.common.EntityType.NODE,
                        nodeReader.propertiesBuffer(),
                        context.stores().bigPropertyValueStore,
                        context.stores().vectorStores,
                        cursors,
                        0);
            }
            try (var cursor = store.openWriteCursor(NULL_CONTEXT)) {
                store.delete(vectorStoreId, IdUpdateListener.DIRECT, NULL_CONTEXT, cursor);
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.VECTOR_STORE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The value in the",
                                    StoreType.VECTOR.store(),
                                    "for the",
                                    token(TokenType.PROPERTY_KEY, property),
                                    "is not valid for",
                                    EntityType.NODE.withId(x1Id)));
        }
    }

    @InconsistentDatabaseTest
    final void relationshipWithNotInUseBigProperty() throws Exception {
        final long internalRelId;
        final int property;
        try (var context = new Context()) {
            long x1Id;
            try (var tx = context.beginKtx()) {
                createPropertyKeys(tx, 42); // throw away
                x1Id = tx.dataWrite().nodeCreate();
                var relationshipId = tx.dataWrite()
                        .relationshipCreate(
                                x1Id,
                                tx.tokenWrite()
                                        .relationshipTypeGetOrCreateForName(
                                                relTypeSupplier.get().name()),
                                tx.dataWrite().nodeCreate());
                property = setRelationshipProperties(context, tx, relationshipId, 2, largeTextValue)[1];
                tx.commit();
            }

            final var store = context.stores().bigPropertyValueStore;
            long bigStoreId;
            try (var cursors = context.storeCursors()) {
                final var relReader = getRelationshipReader(x1Id, context.stores(), cursors);
                final var x1Header = NodeRelsFormat.readRelationshipX1DataHeader(
                        relReader.x1().data());

                final var rels = new SparseRelationshipsFormat.Reader();
                rels.initialize(
                        relReader.getSparseTypesBufferFromLoaded(),
                        x1Id,
                        NodeRelsFormat.relationshipX1HeaderRelationshipsSize(x1Header));

                assertThat(rels.nextGroup()).isTrue();
                assertThat(rels.nextRelationship()).isTrue();
                internalRelId = rels.currentRelationshipId();

                bigStoreId = pointerFrom(
                        x1Id,
                        org.neo4j.common.EntityType.RELATIONSHIP,
                        rels.currentPropertiesBuffer(),
                        context.stores().bigPropertyValueStore,
                        context.stores().vectorStores,
                        cursors,
                        1);
            }

            try (var writeCursor = store.openWriteCursorAtId(bigStoreId, NULL_CONTEXT)) {
                final var offset = writeCursor.getOffset();
                // drop the in use flag
                writeCursor.putByte(offset, (byte) (writeCursor.getByte() & 0x7F));
                writeCursor.checkAndClearCursorException();
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.BIG_PROPERTY_VALUE_STORE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The value in the",
                                    StoreType.BIG_PROPERTY_VALUE.store(),
                                    "for the",
                                    token(TokenType.PROPERTY_KEY, property),
                                    "is not valid for",
                                    EntityType.RELATIONSHIP.withId(internalRelId)));
        }
    }

    @InconsistentDatabaseTest
    final void relationshipWithNotInUseVector() throws Exception {
        final long internalRelId;
        final int property;
        try (var context = new Context()) {
            long x1Id;
            try (var tx = context.beginKtx()) {
                createPropertyKeys(tx, 42); // throw away
                x1Id = tx.dataWrite().nodeCreate();
                var relationshipId = tx.dataWrite()
                        .relationshipCreate(
                                x1Id,
                                tx.tokenWrite()
                                        .relationshipTypeGetOrCreateForName(
                                                relTypeSupplier.get().name()),
                                tx.dataWrite().nodeCreate());
                property = setRelationshipProperties(context, tx, relationshipId, 2, vectorValueDim4096Float32)[1];
                tx.commit();
            }

            final var store = context.stores().vectorStores.getOrCreateNew(Vector.CoordinateType.FLOAT32, 4096);
            long vectorStoreId;
            try (var cursors = context.storeCursors()) {
                final var relReader = getRelationshipReader(x1Id, context.stores(), cursors);
                final var x1Header = NodeRelsFormat.readRelationshipX1DataHeader(
                        relReader.x1().data());

                final var rels = new SparseRelationshipsFormat.Reader();
                rels.initialize(
                        relReader.getSparseTypesBufferFromLoaded(),
                        x1Id,
                        NodeRelsFormat.relationshipX1HeaderRelationshipsSize(x1Header));

                assertThat(rels.nextGroup()).isTrue();
                assertThat(rels.nextRelationship()).isTrue();
                internalRelId = rels.currentRelationshipId();

                vectorStoreId = pointerFrom(
                        x1Id,
                        org.neo4j.common.EntityType.RELATIONSHIP,
                        rels.currentPropertiesBuffer(),
                        context.stores().bigPropertyValueStore,
                        context.stores().vectorStores,
                        cursors,
                        1);
            }

            try (var cursor = store.openWriteCursor(NULL_CONTEXT)) {
                store.delete(vectorStoreId, IdUpdateListener.DIRECT, NULL_CONTEXT, cursor);
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.VECTOR_STORE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The value in the",
                                    StoreType.VECTOR.store(),
                                    "for the",
                                    token(TokenType.PROPERTY_KEY, property),
                                    "is not valid for",
                                    EntityType.RELATIONSHIP.withId(internalRelId)));
        }
    }

    @InconsistentDatabaseTest
    final void invalidVersionInBigProperty() throws Exception {
        final long x1Id;
        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                createPropertyKeys(tx, 42); // throw away
                x1Id = tx.dataWrite().nodeCreate();
                setNodeProperties(context, tx, x1Id, 1, largeTextValue);
                tx.commit();
            }

            final var store = context.stores().bigPropertyValueStore;
            long bigStoreId;
            try (var cursors = context.storeCursors()) {
                final var nodeReader = getNodeReader(x1Id, context.stores(), cursors);
                assertThat(nodeReader.arePropertiesInX1()).isTrue();
                bigStoreId = pointerFrom(
                        x1Id,
                        org.neo4j.common.EntityType.NODE,
                        nodeReader.propertiesBuffer(),
                        context.stores().bigPropertyValueStore,
                        context.stores().vectorStores,
                        cursors,
                        0);
            }

            try (var writeCursor = store.openWriteCursorAtId(bigStoreId, NULL_CONTEXT)) {
                final var offset = writeCursor.getOffset();
                // drop the version flag
                writeCursor.putByte(offset, (byte) (writeCursor.getByte() & 0x80));
                writeCursor.checkAndClearCursorException();
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.UNEXPECTED_EXCEPTION)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "There has been an exception whilst trying to read the",
                                    StoreType.BIG_PROPERTY_VALUE.store(),
                                    CursorException.class.getName(),
                                    BlockFormatVersion.UNKNOWN.name(),
                                    "is not a valid version."))
                    .assertInconsistency(InconsistencyType.UNEXPECTED_EXCEPTION)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "There has been an exception whilst trying to read the",
                                    StoreType.BIG_PROPERTY_VALUE.store(),
                                    CursorException.class.getName(),
                                    BlockFormatVersion.UNKNOWN.name(),
                                    "is not a valid version."));
        }
    }

    @InconsistentDatabaseTest
    final void invalidVersionInVector() throws Exception {
        final long x1Id;
        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                createPropertyKeys(tx, 42); // throw away
                x1Id = tx.dataWrite().nodeCreate();
                setNodeProperties(context, tx, x1Id, 1, vectorValueDim4096Float32);
                tx.commit();
            }

            final var store = context.stores().vectorStores.getOrCreateNew(Vector.CoordinateType.FLOAT32, 4096);
            long vectorStoreId;
            VectorPropertyValueRecord vectorPropertyValueRecord;
            try (var cursors = context.storeCursors()) {
                final var nodeReader = getNodeReader(x1Id, context.stores(), cursors);
                assertThat(nodeReader.arePropertiesInX1()).isTrue();
                vectorStoreId = pointerFrom(
                        x1Id,
                        org.neo4j.common.EntityType.NODE,
                        nodeReader.propertiesBuffer(),
                        context.stores().bigPropertyValueStore,
                        context.stores().vectorStores,
                        cursors,
                        0);
                // Read vector, update version, write back
                vectorPropertyValueRecord = store.read(
                        vectorStoreId, x1Id, org.neo4j.common.EntityType.NODE, EmptyMemoryTracker.INSTANCE, cursors);
            }
            var updatedVectorPropertyValueRecord = new VectorPropertyValueRecord(
                    vectorPropertyValueRecord.vectorRecordId(),
                    vectorPropertyValueRecord.ownerId(),
                    vectorPropertyValueRecord.ownerType(),
                    BlockFormatVersion.UNKNOWN.versionByte,
                    vectorPropertyValueRecord.buffer());
            try (var cursor = store.openWriteCursor(NULL_CONTEXT)) {
                store.write(
                        cursor,
                        updatedVectorPropertyValueRecord,
                        BlockLayoutVersion_V1.INSTANCE,
                        BlockFormatVersion.UNKNOWN,
                        IdUpdateListener.DIRECT,
                        NULL_CONTEXT,
                        EmptyMemoryTracker.INSTANCE);
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.UNEXPECTED_EXCEPTION)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "There has been an exception whilst trying to read the",
                                    StoreType.VECTOR.store(),
                                    CursorException.class.getName(),
                                    BlockFormatVersion.UNKNOWN.name(),
                                    "is not a valid version."))
                    .assertInconsistency(InconsistencyType.UNEXPECTED_EXCEPTION)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "There has been an exception whilst trying to read the",
                                    StoreType.VECTOR.store(),
                                    CursorException.class.getName(),
                                    BlockFormatVersion.UNKNOWN.name(),
                                    "is not a valid version."));
        }
    }

    @InconsistentDatabaseTest
    final void mismatchedOwnerTypeInBigProperty() throws Exception {
        final long x1Id;
        final int property;
        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                createPropertyKeys(tx, 42); // throw away
                x1Id = tx.dataWrite().nodeCreate();
                property = setNodeProperties(context, tx, x1Id, 1, largeTextValue)[0];
                tx.commit();
            }

            final var store = context.stores().bigPropertyValueStore;
            long bigStoreId;
            try (var cursors = context.storeCursors()) {
                final var nodeReader = getNodeReader(x1Id, context.stores(), cursors);
                assertThat(nodeReader.arePropertiesInX1()).isTrue();
                bigStoreId = pointerFrom(
                        x1Id,
                        org.neo4j.common.EntityType.NODE,
                        nodeReader.propertiesBuffer(),
                        context.stores().bigPropertyValueStore,
                        context.stores().vectorStores,
                        cursors,
                        0);
            }

            try (var writeCursor = store.openWriteCursorAtId(bigStoreId, NULL_CONTEXT)) {
                writeCursor.getByte(); // version
                writeCursor.getByte(); // idSize
                final var header = writeCursor.getByte();
                // flip the type bit (3) in the header
                writeCursor.putByte(writeCursor.getOffset() - 1, (byte) (header ^ (1 << 2)));
                writeCursor.checkAndClearCursorException();
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.BIG_PROPERTY_VALUE_STORE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The value in the",
                                    StoreType.BIG_PROPERTY_VALUE.store(),
                                    "for the",
                                    token(TokenType.PROPERTY_KEY, property),
                                    "is not valid for",
                                    EntityType.NODE.withId(x1Id)))
                    .assertWarning()
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "A property for",
                                    EntityType.RELATIONSHIP.withId(x1Id),
                                    "is found in the",
                                    StoreType.BIG_PROPERTY_VALUE.store(),
                                    "that was not found in the corresponding",
                                    StoreType.RELATIONSHIP.store()));
        }
    }

    @InconsistentDatabaseTest
    final void mismatchedOwnerTypeInVector() throws Exception {
        final long x1Id;
        final int property;
        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                createPropertyKeys(tx, 42); // throw away
                x1Id = tx.dataWrite().nodeCreate();
                property = setNodeProperties(context, tx, x1Id, 1, vectorValueDim4096Float32)[0];
                tx.commit();
            }

            final var store = context.stores().vectorStores.getOrCreateNew(Vector.CoordinateType.FLOAT32, 4096);
            long vectorStoreId;
            VectorPropertyValueRecord vectorPropertyValueRecord;
            try (var cursors = context.storeCursors()) {
                final var nodeReader = getNodeReader(x1Id, context.stores(), cursors);
                assertThat(nodeReader.arePropertiesInX1()).isTrue();
                vectorStoreId = pointerFrom(
                        x1Id,
                        org.neo4j.common.EntityType.NODE,
                        nodeReader.propertiesBuffer(),
                        context.stores().bigPropertyValueStore,
                        context.stores().vectorStores,
                        cursors,
                        0);

                // Read vector, update owner type, write back
                vectorPropertyValueRecord = store.read(
                        vectorStoreId, x1Id, org.neo4j.common.EntityType.NODE, EmptyMemoryTracker.INSTANCE, cursors);
            }
            var updatedVectorPropertyValueRecord = new VectorPropertyValueRecord(
                    vectorPropertyValueRecord.vectorRecordId(),
                    vectorPropertyValueRecord.ownerId(),
                    org.neo4j.common.EntityType.RELATIONSHIP,
                    vectorPropertyValueRecord.specificFormatVersion(),
                    vectorPropertyValueRecord.buffer());
            try (var cursor = store.openWriteCursor(NULL_CONTEXT)) {
                store.write(
                        cursor,
                        updatedVectorPropertyValueRecord,
                        BlockLayoutVersion_V1.INSTANCE,
                        BlockFormatVersion.UNKNOWN,
                        IdUpdateListener.DIRECT,
                        NULL_CONTEXT,
                        EmptyMemoryTracker.INSTANCE);
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.VECTOR_STORE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The value in the",
                                    StoreType.VECTOR.store(),
                                    "for the",
                                    token(TokenType.PROPERTY_KEY, property),
                                    "is not valid for",
                                    EntityType.NODE.withId(x1Id)))
                    .assertWarning()
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.WARN.name(),
                                    "A property for",
                                    EntityType.RELATIONSHIP.withId(x1Id),
                                    "is found in the",
                                    StoreType.VECTOR.store(),
                                    "that was not found in the corresponding",
                                    StoreType.RELATIONSHIP.store()));
        }
    }

    @InconsistentDatabaseTest
    final void mismatchedOwnerIdInBigProperty() throws Exception {
        final long x1Id;
        final int property;
        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                createPropertyKeys(tx, 42); // throw away
                x1Id = tx.dataWrite().nodeCreate();
                property = setNodeProperties(context, tx, x1Id, 1, largeTextValue)[0];
                tx.commit();
            }

            final var store = context.stores().bigPropertyValueStore;
            long bigStoreId;
            try (var cursors = context.storeCursors()) {
                final var nodeReader = getNodeReader(x1Id, context.stores(), cursors);
                assertThat(nodeReader.arePropertiesInX1()).isTrue();
                bigStoreId = pointerFrom(
                        x1Id,
                        org.neo4j.common.EntityType.NODE,
                        nodeReader.propertiesBuffer(),
                        context.stores().bigPropertyValueStore,
                        context.stores().vectorStores,
                        cursors,
                        0);
            }

            try (var writeCursor = store.openWriteCursorAtId(bigStoreId, NULL_CONTEXT)) {
                writeCursor.getByte(); // version
                writeCursor.getByte(); // idSize
                final var header = writeCursor.getByte();
                if (!BigPropertyValueStore.isLast(header)) {
                    writeCursor.getBytes(new byte[6]); // next ID
                }

                BigPropertyValueStore.getRemainingBytesToRead(writeCursor, header);
                VByte.encodeLongValue(x1Id + 1, writeCursor);
                writeCursor.checkAndClearCursorException();
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.BIG_PROPERTY_VALUE_STORE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The value in the",
                                    StoreType.BIG_PROPERTY_VALUE.store(),
                                    "for the",
                                    token(TokenType.PROPERTY_KEY, property),
                                    "is not valid for",
                                    EntityType.NODE.withId(x1Id)))
                    .assertWarning()
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "A property for",
                                    EntityType.NODE.withId(x1Id + 1),
                                    "is found in the",
                                    StoreType.BIG_PROPERTY_VALUE.store(),
                                    "that was not found in the corresponding",
                                    StoreType.NODE.store()));
        }
    }

    @InconsistentDatabaseTest
    final void mismatchedOwnerIdInVector() throws Exception {
        final long x1Id;
        final int property;
        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                createPropertyKeys(tx, 42); // throw away
                x1Id = tx.dataWrite().nodeCreate();
                property = setNodeProperties(context, tx, x1Id, 1, vectorValueDim4096Float32)[0];
                tx.commit();
            }

            final var store = context.stores().vectorStores.getOrCreateNew(Vector.CoordinateType.FLOAT32, 4096);
            long vectorStoreId;
            VectorPropertyValueRecord vectorPropertyValueRecord;
            try (var cursors = context.storeCursors()) {
                final var nodeReader = getNodeReader(x1Id, context.stores(), cursors);
                assertThat(nodeReader.arePropertiesInX1()).isTrue();
                vectorStoreId = pointerFrom(
                        x1Id,
                        org.neo4j.common.EntityType.NODE,
                        nodeReader.propertiesBuffer(),
                        context.stores().bigPropertyValueStore,
                        context.stores().vectorStores,
                        cursors,
                        0);

                // Read vector, update owner ID, write back
                vectorPropertyValueRecord = store.read(
                        vectorStoreId, x1Id, org.neo4j.common.EntityType.NODE, EmptyMemoryTracker.INSTANCE, cursors);
            }
            var updatedVectorPropertyValueRecord = new VectorPropertyValueRecord(
                    vectorPropertyValueRecord.vectorRecordId(),
                    555,
                    vectorPropertyValueRecord.ownerType(),
                    vectorPropertyValueRecord.specificFormatVersion(),
                    vectorPropertyValueRecord.buffer());
            try (var cursor = store.openWriteCursor(NULL_CONTEXT)) {
                store.write(
                        cursor,
                        updatedVectorPropertyValueRecord,
                        BlockLayoutVersion_V1.INSTANCE,
                        BlockFormatVersion.UNKNOWN,
                        IdUpdateListener.DIRECT,
                        NULL_CONTEXT,
                        EmptyMemoryTracker.INSTANCE);
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.VECTOR_STORE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The value in the",
                                    StoreType.VECTOR.store(),
                                    "for the",
                                    token(TokenType.PROPERTY_KEY, property),
                                    "is not valid for",
                                    EntityType.NODE.withId(x1Id)))
                    .assertWarning()
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "A property for",
                                    EntityType.NODE.withId(555),
                                    "is found in the",
                                    StoreType.VECTOR.store(),
                                    "that was not found in the corresponding",
                                    StoreType.NODE.store()));
        }
    }

    @InconsistentDatabaseTest
    final void invalidRecordsBlockInBigProperty() throws Exception {
        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                createPropertyKeys(tx, 42); // throw away
                var nodeId = tx.dataWrite().nodeCreate();
                setNodeProperties(context, tx, nodeId, 1, largeTextValue);
                tx.commit();
            }

            final var lastBlockId = new MutableLong();
            final var store = context.stores().bigPropertyValueStore;
            try (var cursors = context.storeCursors()) {
                store.visitAllRecordChains(cursors, false, (record, nextId) -> lastBlockId.setValue(record.id()));
            }

            try (var writeCursor = store.openWriteCursorAtId(lastBlockId.longValue(), NULL_CONTEXT)) {
                writeCursor.getByte(); // version
                // push the size past the high ID
                writeCursor.putByte((byte) 0xff);
                writeCursor.checkAndClearCursorException();
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.UNEXPECTED_EXCEPTION)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "There has been an exception whilst trying to read the",
                                    StoreType.BIG_PROPERTY_VALUE.store(),
                                    "The record chain",
                                    "spans past the high ID"));
        }
    }

    @InconsistentDatabaseTest
    final void danglingBigProperty() throws Exception {
        final long x1Id;
        try (var context = new Context()) {
            // Write a node without properties
            try (var tx = context.beginKtx()) {
                x1Id = tx.dataWrite().nodeCreate();
                tx.commit();
            }

            // Read the node record to be able to restore it to this (consistent) state, later.
            var stores = context.stores();
            var nodeAccessor = stores.x1Store.node;
            var nodeRecord = stores.x1Store.node.newRecord();
            assertThat(nodeAccessor.read(context.storeCursors(), nodeRecord, x1Id))
                    .isTrue();

            // Add a property
            try (var tx = context.beginKtx()) {
                createPropertyKeys(tx, 42); // throw away
                setNodeProperties(context, tx, x1Id, 1, largeTextValue);
                tx.commit();
            }

            // Restore the node record to the state before adding a property.
            try (var pageCursor = stores.x1Store.openWriteCursor(NULL_CONTEXT)) {
                nodeAccessor.write(
                        x1Id,
                        BlockFormatVersion.V1,
                        -1,
                        nodeRecord.data().array(),
                        pageCursor,
                        IdUpdateListener.DIRECT,
                        NULL_CONTEXT);
            }
        }
        // The property in the non-inline store is now "dangling".

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertWarning()
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.WARN.name(),
                                    "A property for",
                                    EntityType.NODE.withId(x1Id),
                                    "is found in the",
                                    StoreType.BIG_PROPERTY_VALUE.store(),
                                    "that was not found in the corresponding",
                                    StoreType.NODE.store()));
        }
    }

    @InconsistentDatabaseTest
    final void danglingVectorProperty() throws Exception {
        final long x1Id;
        try (var context = new Context()) {
            // Write a node without properties
            try (var tx = context.beginKtx()) {
                x1Id = tx.dataWrite().nodeCreate();
                tx.commit();
            }

            // Read the node record to be able to restore it to this (consistent) state, later.
            var stores = context.stores();
            var nodeAccessor = stores.x1Store.node;
            var nodeRecord = stores.x1Store.node.newRecord();
            assertThat(nodeAccessor.read(context.storeCursors(), nodeRecord, x1Id))
                    .isTrue();

            // Add a property
            try (var tx = context.beginKtx()) {
                createPropertyKeys(tx, 42); // throw away
                setNodeProperties(context, tx, x1Id, 1, vectorValueDim4096Float32);
                tx.commit();
            }

            // Restore the node record to the state before adding a property.
            try (var pageCursor = stores.x1Store.openWriteCursor(NULL_CONTEXT)) {
                nodeAccessor.write(
                        x1Id,
                        BlockFormatVersion.V1,
                        -1,
                        nodeRecord.data().array(),
                        pageCursor,
                        IdUpdateListener.DIRECT,
                        NULL_CONTEXT);
            }
        }
        // The property in the non-inline store is now "dangling".

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertWarning()
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.WARN.name(),
                                    "A property for",
                                    EntityType.NODE.withId(x1Id),
                                    "is found in the",
                                    StoreType.VECTOR.store(),
                                    "that was not found in the corresponding",
                                    StoreType.NODE.store()));
        }
    }

    @InconsistentDatabaseTest
    final void manyDanglingBigProperties() throws Exception {
        long[] nodeIds;
        try (var context = new Context()) {
            nodeIds = createNodesWithDanglingNonInlinedProperty(context, 1_000, false, mediumTextValue);
        }

        assertDanglingPropertyWarnings(nodeIds, StoreType.BIG_PROPERTY_VALUE);
    }

    @InconsistentDatabaseTest
    final void manyDanglingVectorProperties() throws Exception {
        long[] nodeIds;
        try (var context = new Context()) {
            nodeIds = createNodesWithDanglingNonInlinedProperty(context, 1_000, false, vectorValueDim8Float32);
        }

        assertDanglingPropertyWarnings(nodeIds, StoreType.VECTOR);
    }

    @InconsistentDatabaseTest
    final void manyDanglingBigPropertiesOnOwnersWithValidBigProperties() throws Exception {
        long[] nodeIds;
        try (var context = new Context()) {
            nodeIds = createNodesWithDanglingNonInlinedProperty(context, 1_000, true, mediumTextValue);
        }

        assertDanglingPropertyWarnings(nodeIds, StoreType.BIG_PROPERTY_VALUE);
    }

    @InconsistentDatabaseTest
    final void manyDanglingVectorPropertiesOnOwnersWithValidVectorProperties() throws Exception {
        long[] nodeIds;
        try (var context = new Context()) {
            nodeIds = createNodesWithDanglingNonInlinedProperty(context, 1_000, true, vectorValueDim8Float32);
        }

        assertDanglingPropertyWarnings(nodeIds, StoreType.VECTOR);
    }

    @InconsistentDatabaseTest
    final void missingVectorStore() throws Exception {
        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                long x1Id = tx.dataWrite().nodeCreate();
                setNodeProperty(context, tx, x1Id, random.randomValues().nextInt16Vector(76, 76));
                setNodeProperty(context, tx, x1Id, random.randomValues().nextFloat64Vector(3, 3));
                tx.commit();
            }

            context.stores()
                    .databaseLayout
                    .vectorStore(Vector.CoordinateType.INTEGER16, 76)
                    .delete(fileSystem);
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.UNEXPECTED_EXCEPTION)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(), "Failed to open database files, likely due to corruption."));
        }
    }

    @InconsistentDatabaseTest
    final void vectorIdUsedInStoreUnusedInIdGen() throws Exception {
        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                createPropertyKeys(tx, 42); // throw away
                long x1Id = tx.dataWrite().nodeCreate();
                setNodeProperties(context, tx, x1Id, 10, vectorValueDim4096Float32);
                tx.commit();
            }

            var store = context.stores().vectorStores.getOrCreateNew(Vector.CoordinateType.FLOAT32, 4096);
            var idGenerator = store.idGenerator();

            // Mark one ID as unused in ID-generator. Leave untouched in store.
            var firstID = idGenerator.usedIdsIterator().next();
            IdUpdateListener.DIRECT.markIdAsUnused(idGenerator, firstID, 1, NULL_CONTEXT);
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.ID_GENERATOR)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "IDs for VectorStoreIdType[coordinate=FLOAT32, dimensions=4096]",
                                    "have mismatching state between store and id generator."));
        }
    }

    @InconsistentDatabaseTest
    final void vectorIdUnusedInStoreUsedInIdGen() throws Exception {
        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                createPropertyKeys(tx, 42); // throw away
                long x1Id = tx.dataWrite().nodeCreate();
                setNodeProperties(context, tx, x1Id, 10, vectorValueDim4096Float32);
                tx.commit();
            }

            var store = context.stores().vectorStores.getOrCreateNew(Vector.CoordinateType.FLOAT32, 4096);
            var idGenerator = store.idGenerator();

            // Mark one extra ID as used in ID-generator. Leave untouched in store.
            var nextId = idGenerator.nextId(NULL_CONTEXT);
            IdUpdateListener.DIRECT.markIdAsUsed(idGenerator, nextId, 1, NULL_CONTEXT);
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.ID_GENERATOR)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "IDs for VectorStoreIdType[coordinate=FLOAT32, dimensions=4096]",
                                    "have mismatching state between store and id generator."));
        }
    }

    @ConsistentDatabaseTest
    final void shouldNotReportVectorIdMismatchIfNotConfiguredTo() throws Exception {
        flags = flags.withoutCheckGraph();

        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                createPropertyKeys(tx, 42); // throw away
                long x1Id = tx.dataWrite().nodeCreate();
                setNodeProperties(context, tx, x1Id, 10, vectorValueDim4096Float32);
                tx.commit();
            }

            var store = context.stores().vectorStores.getOrCreateNew(Vector.CoordinateType.FLOAT32, 4096);
            var idGenerator = store.idGenerator();

            // Mark one extra ID as used in ID-generator. Leave untouched in store.
            var nextId = idGenerator.nextId(NULL_CONTEXT);
            IdUpdateListener.DIRECT.markIdAsUsed(idGenerator, nextId, 1, NULL_CONTEXT);
        }
    }

    @InconsistentDatabaseTest
    final void shouldReportVectorIdMismatchEvenIfNotCheckingPropertyOwners() throws Exception {
        flags = flags.withoutCheckPropertyOwners();

        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                createPropertyKeys(tx, 42); // throw away
                long x1Id = tx.dataWrite().nodeCreate();
                setNodeProperties(context, tx, x1Id, 10, vectorValueDim4096Float32);
                tx.commit();
            }

            var store = context.stores().vectorStores.getOrCreateNew(Vector.CoordinateType.FLOAT32, 4096);
            var idGenerator = store.idGenerator();

            // Mark one extra ID as used in ID-generator. Leave untouched in store.
            var nextId = idGenerator.nextId(NULL_CONTEXT);
            IdUpdateListener.DIRECT.markIdAsUsed(idGenerator, nextId, 1, NULL_CONTEXT);
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.ID_GENERATOR)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "IDs for VectorStoreIdType[coordinate=FLOAT32, dimensions=4096]",
                                    "have mismatching state between store and id generator."));
        }
    }

    private long pointerFrom(
            long ownerId,
            org.neo4j.common.EntityType ownerType,
            BlockByteBuffer propsBuffer,
            BigPropertyValueReader bigValueReader,
            VectorValueReaders vectorValueReaders,
            StoreCursors storeCursors,
            int propertyIndex) {
        // Determine correct position
        int propertyPosition = propertyPosition(propsBuffer, propertyIndex);

        // Read pointer
        propsBuffer.position(propertyPosition);
        PropertyValueFormat.ReadPointerValue pv = (PropertyValueFormat.ReadPointerValue) PropertyValueFormat.read(
                ownerId, ownerType, propsBuffer, bigValueReader, vectorValueReaders, storeCursors, null);
        return pv.pointer();
    }

    private void updateLocationForPointer(
            long ownerId,
            org.neo4j.common.EntityType ownerType,
            BlockByteBuffer propsBuffer,
            BigPropertyValueReader bigValueReader,
            VectorValueReaders vectorValueReaders,
            StoreCursors storeCursors,
            int propertyIndex,
            int delta) {
        // Determine correct position
        int propertyPosition = propertyPosition(propsBuffer, propertyIndex);

        // Read pointer
        propsBuffer.position(propertyPosition);
        PropertyValueFormat.ReadPointerValue pv = (PropertyValueFormat.ReadPointerValue) PropertyValueFormat.read(
                ownerId, ownerType, propsBuffer, bigValueReader, vectorValueReaders, storeCursors, null);
        long pointer = pv.pointer();

        // Write updated pointer
        propsBuffer.position(propertyPosition);
        PropertyValueFormat propertyValueFormat = new PropertyValueFormat(ownerId, ownerType, SUPPORT_EVERYTHING);
        propertyValueFormat.prepare(propsBuffer);
        propertyValueFormat.writePointer(pv.getExternalType(), pointer + delta, pv.metadata());
    }

    private int propertyPosition(BlockByteBuffer propsBuffer, int propertyIndex) {
        final int[] keyValueOffsets = MutableProperties.collectKeySizeOffsets(propsBuffer);
        return keyValueOffsets[
                (propertyIndex * PROPERTY_KEY_VALUE_OFFSETS_BLOCK_SIZE) + PROPERTY_KEY_VALUE_OFFSETS_VALUES_OFFSET];
    }

    private void createNodeWithBigProperties(Context context) throws KernelException {
        try (var tx = context.beginKtx()) {
            long nodeId = tx.dataWrite().nodeCreate();
            setNodeProperty(context, tx, nodeId, random.randomValues().nextIntValue(5));
            setNodeProperties(context, tx, nodeId, 1, largeTextValue);
            tx.commit();
        }
    }

    private void createNodeWithVectorProperties(Context context) throws KernelException {
        try (var tx = context.beginKtx()) {
            long nodeId = tx.dataWrite().nodeCreate();
            setNodeProperty(context, tx, nodeId, random.randomValues().nextIntValue(5));
            setNodeProperty(context, tx, nodeId, random.randomValues().nextVectorValue());
            tx.commit();
        }
    }

    private void createRelationshipWithBigProperties(Context context) throws KernelException {
        try (var tx = context.beginKtx()) {
            var nodeId = tx.dataWrite().nodeCreate();
            var write = tx.dataWrite();
            var target = write.nodeCreate();
            var type = tx.tokenWrite()
                    .relationshipTypeGetOrCreateForName(relTypeSupplier.get().name());
            long relId = write.relationshipCreate(nodeId, type, target);
            setRelationshipProperty(context, tx, relId, random.randomValues().nextIntValue(5));
            setRelationshipProperties(context, tx, relId, 1, largeTextValue);
            tx.commit();
        }
    }

    private void createRelationshipWithVectorProperties(Context context) throws KernelException {
        try (var tx = context.beginKtx()) {
            var nodeId = tx.dataWrite().nodeCreate();
            var write = tx.dataWrite();
            var target = write.nodeCreate();
            var type = tx.tokenWrite()
                    .relationshipTypeGetOrCreateForName(relTypeSupplier.get().name());
            long relId = write.relationshipCreate(nodeId, type, target);
            setRelationshipProperty(context, tx, relId, random.randomValues().nextIntValue(5));
            setRelationshipProperty(context, tx, relId, random.randomValues().nextVectorValue());
            tx.commit();
        }
    }

    private long[] createNodesWithDanglingNonInlinedProperty(
            Context context,
            int numberOfNodes,
            boolean withValidProperty,
            BiFunction<Context, Integer, Value> valueGenerator)
            throws Exception {
        var nodeIds = new long[numberOfNodes];
        int danglingKey;
        try (var tx = context.beginKtx()) {
            createPropertyKeys(tx, 42); // throw away
            int validKey = tx.tokenWrite().propertyKeyGetOrCreateForName("validNonInlineProperty");
            danglingKey = tx.tokenWrite().propertyKeyGetOrCreateForName("danglingNonInlineProperty");
            for (int i = 0; i < numberOfNodes; i++) {
                nodeIds[i] = tx.dataWrite().nodeCreate();
                if (withValidProperty) {
                    tx.dataWrite().nodeSetProperty(nodeIds[i], validKey, valueGenerator.apply(context, validKey));
                }
            }
            tx.commit();
        }

        // Read the node records to be able to restore them (only the node side) to this consistent state, later.
        var stores = context.stores();
        var nodeAccessor = stores.x1Store.node;
        var nodeRecordData = new byte[numberOfNodes][];
        for (int i = 0; i < numberOfNodes; i++) {
            var nodeRecord = nodeAccessor.newRecord();
            assertThat(nodeAccessor.read(context.storeCursors(), nodeRecord, nodeIds[i]))
                    .isTrue();
            nodeRecordData[i] = nodeRecord.data().array().clone();
        }

        // Use normal semantics to create the non-inlined properties,
        // which upon restoring the node records will look like dangling records.
        try (var tx = context.beginKtx()) {
            for (long nodeId : nodeIds) {
                tx.dataWrite().nodeSetProperty(nodeId, danglingKey, valueGenerator.apply(context, danglingKey));
            }
            tx.commit();
        }

        // Restore the node records to the state before adding the dangling property.
        try (var pageCursor = stores.x1Store.openWriteCursor(NULL_CONTEXT)) {
            for (int i = 0; i < numberOfNodes; i++) {
                nodeAccessor.write(
                        nodeIds[i],
                        BlockFormatVersion.V1,
                        -1,
                        nodeRecordData[i],
                        pageCursor,
                        IdUpdateListener.DIRECT,
                        NULL_CONTEXT);
            }
        }
        return nodeIds;
    }

    private void assertDanglingPropertyWarnings(long[] nodeIds, StoreType store) throws Exception {
        try (var assertions = expectedInconsistencies()) {
            assertions.assertWarnings(nodeIds.length);
            for (long nodeId : nodeIds) {
                var expectedWarning =
                        "A property for `%s` is found in the %s that was not found in the corresponding %s"
                                .formatted(EntityType.NODE.withId(nodeId), store.store(), StoreType.NODE.store());
                assertions.assertLog(log ->
                        log.as("log contains warning for node %d", nodeId).contains(expectedWarning));
            }
        }
    }
}
