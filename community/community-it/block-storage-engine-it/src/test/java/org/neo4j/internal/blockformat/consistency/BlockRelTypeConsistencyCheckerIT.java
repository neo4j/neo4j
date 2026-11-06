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
import static org.neo4j.internal.blockformat.MutableRelationships.MAX_SPARSE_RELS_PER_TYPE;
import static org.neo4j.internal.blockformat.metadata.TokenNamePartitioner.numberOfPartitions;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;

import java.util.Arrays;
import org.eclipse.collections.impl.factory.primitive.LongLists;
import org.neo4j.consistency.checking.ConsistencyFlags;
import org.neo4j.internal.blockformat.BlockByteBuffer;
import org.neo4j.internal.blockformat.BlockCommand;
import org.neo4j.internal.blockformat.DynamicRecord;
import org.neo4j.internal.blockformat.NodeRelsFormat;
import org.neo4j.internal.blockformat.RelationshipId;
import org.neo4j.internal.blockformat.RelationshipTypeBloomFilter;
import org.neo4j.internal.blockformat.RelationshipsCommand;
import org.neo4j.internal.blockformat.SparseRelationshipsFormat;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.EntityType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.InconsistencyType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.StoreType;
import org.neo4j.internal.blockformat.consistency.BlockConsistencyChecker.TokenType;
import org.neo4j.io.pagecache.tracing.DatabaseFlushEvent;
import org.neo4j.logging.Level;

class BlockRelTypeConsistencyCheckerIT extends BlockGraphDataConsistencyCheckerBaseIT {

    @ConsistentDatabaseTest
    final void knownRelTypeOnX1Rel() throws Exception {
        try (var context = new Context()) {
            final long x1SourceId;
            final long x1TargetId;
            try (var tx = context.beginKtx()) {
                x1SourceId = tx.dataWrite().nodeCreate();
                x1TargetId = tx.dataWrite().nodeCreate();
                tx.dataWrite().relationshipCreate(x1SourceId, createRelationshipType(tx), x1TargetId);
                tx.commit();
            }

            try (var cursors = context.storeCursors()) {
                LongLists.immutable.of(x1SourceId, x1TargetId).forEach(x1Id -> {
                    var rel = getRelationshipReader(x1Id, context.stores(), cursors);
                    assertThat(rel.xd())
                            .as("`%s` does not exist", EntityType.RELATIONSHIP.xd())
                            .isNull();
                });
            }
        }
    }

    @InconsistentDatabaseTest
    final void unknownRelTypeOnX1Rel() throws Exception {
        final long x1SourceId;
        final long x1TargetId;
        final int fakeRelType;

        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                createRelationshipTypes(tx, 42); // throw away
                x1SourceId = tx.dataWrite().nodeCreate();
                x1TargetId = tx.dataWrite().nodeCreate();
                fakeRelType = Math.toIntExact(context.stores()
                        .relationshipTypeTokenStore
                        .idGenerator()
                        .nextConsecutiveIdRange(numberOfPartitions("token"), 0, NULL_CONTEXT)
                        .id());
                tx.dataWrite().relationshipCreate(x1SourceId, fakeRelType, x1TargetId);
                tx.commit();
            }

            try (var cursors = context.storeCursors()) {
                LongLists.immutable.of(x1SourceId, x1TargetId).forEach(x1Id -> {
                    var rel = getRelationshipReader(x1Id, context.stores(), cursors);
                    assertThat(rel.xd())
                            .as("`%s` does not exist", EntityType.RELATIONSHIP.xd())
                            .isNull();
                });
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.RELATIONSHIP_TYPE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    TokenType.RELATIONSHIP_TYPE.withId(fakeRelType),
                                    "found whilst reading",
                                    EntityType.RELATIONSHIP.x1WithId(x1SourceId),
                                    "does not exist in the store"))
                    .assertInconsistency(InconsistencyType.RELATIONSHIP_TYPE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    TokenType.RELATIONSHIP_TYPE.withId(fakeRelType),
                                    "found whilst reading",
                                    EntityType.RELATIONSHIP.x1WithId(x1TargetId),
                                    "does not exist in the store"));
        }
    }

    @ConsistentDatabaseTest
    final void knownRelTypesOnXdRel() throws Exception {
        try (var context = new Context()) {
            final long x1SourceId;
            final long x1TargetId;
            try (var tx = context.beginKtx()) {
                x1SourceId = createSparseRelationshipRecordWithDynamicComponent(tx, context.stores());
                x1TargetId = tx.dataWrite().nodeCreate();
                tx.dataWrite().relationshipCreate(x1SourceId, createRelationshipType(tx), x1TargetId);
                tx.commit();
            }

            try (var cursors = context.storeCursors()) {
                var rel = getRelationshipReader(x1SourceId, context.stores(), cursors);
                assertThat(rel.xd())
                        .as("`%s` exists", EntityType.RELATIONSHIP.xd())
                        .isNotNull();

                assertThat(rel.xd().inUse())
                        .as(
                                "`%s` is in use",
                                EntityType.RELATIONSHIP.xdWithId(rel.xd().id()))
                        .isTrue();

                assertThat(rel.getDenseTypesFilter())
                        .as(
                                "`%s` does not have a %s bloom filter",
                                EntityType.RELATIONSHIP.xdWithId(rel.xd().id()), TokenType.RELATIONSHIP_TYPE)
                        .isNull();

                rel = getRelationshipReader(x1TargetId, context.stores(), cursors);
                assertThat(rel.xd())
                        .as("`%s` does not exist", EntityType.RELATIONSHIP.xd())
                        .isNull();
            }
        }
    }

    @InconsistentDatabaseTest
    final void unknownRelTypeOnXdRel() throws Exception {
        final long x1SourceId;
        final long x1TargetId;
        final int fakeRelType;

        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                createRelationshipTypes(tx, 42); // throw away
                fakeRelType = Math.toIntExact(context.stores()
                        .relationshipTypeTokenStore
                        .idGenerator()
                        .nextConsecutiveIdRange(numberOfPartitions("token"), 0, NULL_CONTEXT)
                        .id());
                x1SourceId = createSparseRelationshipRecordWithDynamicComponent(tx, context.stores());
                x1TargetId = tx.dataWrite().nodeCreate();
                tx.dataWrite().relationshipCreate(x1SourceId, fakeRelType, x1TargetId);
                tx.commit();
            }

            try (var cursors = context.storeCursors()) {
                var rel = getRelationshipReader(x1SourceId, context.stores(), cursors);
                assertThat(rel.xd())
                        .as("`%s` exists", EntityType.RELATIONSHIP.xd())
                        .isNotNull();

                assertThat(rel.xd().inUse())
                        .as(
                                "`%s` is in use",
                                EntityType.RELATIONSHIP.xdWithId(rel.xd().id()))
                        .isTrue();

                assertThat(rel.getDenseTypesFilter())
                        .as(
                                "`%s` does not have a %s bloom filter",
                                EntityType.RELATIONSHIP.xdWithId(rel.xd().id()), TokenType.RELATIONSHIP_TYPE)
                        .isNull();

                rel = getRelationshipReader(x1TargetId, context.stores(), cursors);
                assertThat(rel.xd())
                        .as("`%s` does not exist", EntityType.RELATIONSHIP.xd())
                        .isNull();
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.RELATIONSHIP_TYPE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    TokenType.RELATIONSHIP_TYPE.withId(fakeRelType),
                                    "found whilst reading",
                                    EntityType.RELATIONSHIP.xd(),
                                    EntityType.RELATIONSHIP.x1WithId(x1SourceId),
                                    "does not exist in the store"))
                    .assertInconsistency(InconsistencyType.RELATIONSHIP_TYPE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    TokenType.RELATIONSHIP_TYPE.withId(fakeRelType),
                                    "found whilst reading",
                                    EntityType.RELATIONSHIP.x1WithId(x1TargetId),
                                    "does not exist in the store"));
        }
    }

    @InconsistentDatabaseTest
    final void negativeRelTypesInX1() throws Exception {
        flags = flags.withoutCheckIndexes();

        final long x1Id;
        var highRelType = FOUR_BYTE_SIZE_MINIMUM_ID;

        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                createRelationshipTypes(tx, 42); // throw away
                writeRelationshipTypesDirectly(context.stores(), highRelType);
                x1Id = tx.dataWrite().nodeCreate();
                tx.dataWrite()
                        .relationshipCreate(x1Id, highRelType, tx.dataWrite().nodeCreate());
                tx.commit();
            }

            try (var cursors = context.storeCursors();
                    var applier = context.directTransactionApplier(cursors)) {
                var relData = cloneToBuffer(getRelationshipReader(x1Id, context.stores(), cursors)
                        .x1()
                        .data());
                relData.putInt(
                        NodeRelsFormat.X1_RELATIONSHIP_DATA_HEADER_SIZE + SparseRelationshipsFormat.GROUP_HEADER_SIZE,
                        -highRelType);

                var command =
                        new RelationshipsCommand(context.serialization(), x1Id, BlockCommand.Mode.UPDATE, INSTANCE);
                command.setX1(null, relData.array());
                applier.visit(command);
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.RELATIONSHIP_TYPE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "Invalid token",
                                    TokenType.RELATIONSHIP_TYPE.withId(-highRelType),
                                    "was found whilst reading",
                                    EntityType.RELATIONSHIP.x1WithId(x1Id)))
                    .assertInconsistency(InconsistencyType.RELATIONSHIP, 2);
        }
    }

    @InconsistentDatabaseTest
    final void negativeRelTypesInXd() throws Exception {
        flags = flags.withoutCheckIndexes();

        final long x1Id;
        final int numberOfRelTypes;

        try (var context = new Context()) {
            final int highRelType;
            try (var tx = context.beginKtx()) {
                x1Id = tx.dataWrite().nodeCreate();
                numberOfRelTypes = numberOfRelationshipTypesEstimateForTypesOnXd(context.stores());
                var relTypes = createRelationshipTypes(tx, numberOfRelTypes);

                // to ensure a 4-byte encoding of the diff between high relationship and the relationship at
                // numberOfRelTypes
                highRelType = FOUR_BYTE_SIZE_MINIMUM_ID + numberOfRelTypes;
                writeRelationshipTypesDirectly(context.stores(), highRelType);

                for (int relType : relTypes) {
                    tx.dataWrite()
                            .relationshipCreate(x1Id, relType, tx.dataWrite().nodeCreate());
                }
                tx.dataWrite()
                        .relationshipCreate(x1Id, highRelType, tx.dataWrite().nodeCreate());
                tx.commit();
            }

            try (var cursors = context.storeCursors();
                    var applier = context.directTransactionApplier(cursors)) {
                var beforeXd =
                        getRelationshipReader(x1Id, context.stores(), cursors).xd();
                var relData = cloneToBuffer(beforeXd.data());

                var xdHeader = NodeRelsFormat.readRelationshipXDDataHeader(relData.position(0));
                DynamicRecord.readOwnerId(relData);

                var relsReader = new SparseRelationshipsFormat.Reader();
                relsReader.initialize(relData, x1Id, NodeRelsFormat.relationshipXDHeaderRelationshipsSize(xdHeader));

                var startPos = NodeRelsFormat.XD_RELATIONSHIP_DATA_HEADER_SIZE + DynamicRecord.OWNER_ID_SIZE;
                for (int i = 0; i < numberOfRelTypes; i++) {
                    var groupHeader = relData.position(startPos).getInt();
                    SparseRelationshipsFormat.decodeTypeDelta(groupHeader, relData);
                    startPos = relData.position() + SparseRelationshipsFormat.totalSizeFromHeader(groupHeader);
                }

                // nudge passed the header and byte-bomb the rel type ID
                relData.position(startPos).getInt();
                relData.putInt(-highRelType);

                var afterXd =
                        new DynamicRecord(beforeXd.id(), beforeXd.idSize(), beforeXd.inUse(), relData.position(0));

                var command =
                        new RelationshipsCommand(context.serialization(), x1Id, BlockCommand.Mode.UPDATE, INSTANCE);
                command.setXD(beforeXd, afterXd);
                applier.visit(command);
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.RELATIONSHIP_TYPE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "Invalid token",
                                    "was found whilst reading",
                                    EntityType.RELATIONSHIP.x1WithId(x1Id)))
                    .assertInconsistency(InconsistencyType.RELATIONSHIP, 2);
        }
    }

    @InconsistentDatabaseTest
    final void duplicateRelTypesInX1() throws Exception {
        final long x1Id;
        final int relType;

        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                createRelationshipTypes(tx, 42); // throw away
                relType = createRelationshipType(tx);
                var otherType = createRelationshipType(tx);

                x1Id = tx.dataWrite().nodeCreate();
                tx.dataWrite().relationshipCreate(x1Id, relType, tx.dataWrite().nodeCreate());
                tx.dataWrite()
                        .relationshipCreate(x1Id, otherType, tx.dataWrite().nodeCreate());
                tx.commit();
            }

            try (var cursors = context.storeCursors();
                    var applier = context.directTransactionApplier(cursors)) {
                var relData = cloneToBuffer(getRelationshipReader(x1Id, context.stores(), cursors)
                        .x1()
                        .data());

                var groupHeader = relData.position(NodeRelsFormat.X1_RELATIONSHIP_DATA_HEADER_SIZE)
                        .getInt();
                var groupSize =
                        SparseRelationshipsFormat.totalSizeFromHeader(groupHeader) + 1; // nudge for the encoded type
                // setting a 0 here results in a 0-delta to the last ID => duplicates
                relData.put(relData.position() + groupSize + SparseRelationshipsFormat.GROUP_HEADER_SIZE, (byte) 0);

                var command =
                        new RelationshipsCommand(context.serialization(), x1Id, BlockCommand.Mode.UPDATE, INSTANCE);
                command.setX1(null, relData.array());
                applier.visit(command);
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.RELATIONSHIP_TYPE_TOKEN_STORE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The RELATIONSHIP indexed tokens for",
                                    EntityType.NODE.x1WithId(x1Id),
                                    "are not a subset of the relationship types found in the",
                                    StoreType.RELATIONSHIP.store(),
                                    Arrays.toString(new int[] {relType, relType + 1}),
                                    "vs.",
                                    Arrays.toString(new int[] {relType, relType})))
                    .assertInconsistency(InconsistencyType.RELATIONSHIP_TYPE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "Duplicated token",
                                    token(TokenType.RELATIONSHIP_TYPE, relType),
                                    "was found whilst reading",
                                    EntityType.RELATIONSHIP.x1WithId(x1Id)))
                    // We hash with type on both ends of the relationship there will be a mismatch and
                    // since we changed type on one end this should mismatch. The relationshipId is also
                    // calculated based on the type so that will change as well.
                    .assertInconsistency(InconsistencyType.RELATIONSHIP, 3);
        }
    }

    @InconsistentDatabaseTest
    final void duplicatedRelTypesInXd() throws Exception {
        final long x1Id;
        final long xdId;
        final int relType;

        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                createRelationshipTypes(tx, 42); // throw away

                x1Id = tx.dataWrite().nodeCreate();

                var numberOfRelTypes = numberOfRelationshipTypesEstimateForTypesOnXd(context.stores());
                var relTypes = createRelationshipTypes(tx, numberOfRelTypes);
                for (int type : relTypes) {
                    tx.dataWrite().relationshipCreate(x1Id, type, tx.dataWrite().nodeCreate());
                }

                relType = Arrays.stream(relTypes).min().getAsInt();
                tx.commit();
            }

            try (var cursors = context.storeCursors();
                    var applier = context.directTransactionApplier(cursors)) {
                var beforeXd =
                        getRelationshipReader(x1Id, context.stores(), cursors).xd();
                xdId = beforeXd.id();
                var relData = cloneToBuffer(beforeXd.data());

                var xdHeader = NodeRelsFormat.readRelationshipXDDataHeader(relData.position(0));
                DynamicRecord.readOwnerId(relData);

                var relsReader = new SparseRelationshipsFormat.Reader();
                relsReader.initialize(relData, x1Id, NodeRelsFormat.relationshipXDHeaderRelationshipsSize(xdHeader));

                var groupHeader = relData.position(
                                NodeRelsFormat.XD_RELATIONSHIP_DATA_HEADER_SIZE + DynamicRecord.OWNER_ID_SIZE)
                        .getInt();
                var groupSize =
                        SparseRelationshipsFormat.totalSizeFromHeader(groupHeader) + 1; // nudge for the encoded type
                // setting a 0 here results in a 0-delta to the last ID => duplicates
                relData.put(relData.position() + groupSize + SparseRelationshipsFormat.GROUP_HEADER_SIZE, (byte) 0);

                var afterXd =
                        new DynamicRecord(beforeXd.id(), beforeXd.idSize(), beforeXd.inUse(), relData.position(0));

                var command =
                        new RelationshipsCommand(context.serialization(), x1Id, BlockCommand.Mode.UPDATE, INSTANCE);
                command.setXD(beforeXd, afterXd);
                applier.visit(command);
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.RELATIONSHIP_TYPE_TOKEN_STORE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The RELATIONSHIP indexed tokens for",
                                    EntityType.NODE.x1WithId(x1Id),
                                    "are not a subset of the relationship types found in the",
                                    StoreType.RELATIONSHIP.store()))
                    .assertInconsistency(InconsistencyType.RELATIONSHIP_TYPE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "Duplicated token",
                                    token(TokenType.RELATIONSHIP_TYPE, relType),
                                    "was found whilst reading",
                                    EntityType.RELATIONSHIP.xdWithId(xdId)))
                    .assertInconsistency(InconsistencyType.RELATIONSHIP, 10)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The properties for the outgoing / incoming RELATIONSHIP",
                                    EntityType.NODE.x1WithId(x1Id),
                                    "differ"))
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(Level.ERROR.name(), "Duplicate relationship ID"));
        }
    }

    @InconsistentDatabaseTest
    final void outOfOrderRelTypesInX1() throws Exception {
        flags = flags.withoutCheckIndexes();

        final long x1Id;
        final int lowRelType;

        try (var context = new Context()) {
            final int highRelType;
            try (var tx = context.beginKtx()) {
                createRelationshipTypes(tx, 42); // throw away
                lowRelType = createRelationshipType(tx);
                highRelType = FOUR_BYTE_SIZE_MINIMUM_ID + lowRelType; // to ensure a 4-byte encoding

                writeRelationshipTypesDirectly(context.stores(), highRelType);

                x1Id = tx.dataWrite().nodeCreate();
                tx.dataWrite()
                        .relationshipCreate(x1Id, lowRelType, tx.dataWrite().nodeCreate());
                tx.dataWrite()
                        .relationshipCreate(x1Id, highRelType, tx.dataWrite().nodeCreate());
                tx.commit();
            }

            try (var cursors = context.storeCursors();
                    var applier = context.directTransactionApplier(cursors)) {
                var relData = cloneToBuffer(getRelationshipReader(x1Id, context.stores(), cursors)
                        .x1()
                        .data());

                var groupHeader = relData.position(NodeRelsFormat.X1_RELATIONSHIP_DATA_HEADER_SIZE)
                        .getInt();
                var groupSize =
                        SparseRelationshipsFormat.totalSizeFromHeader(groupHeader) + 1; // nudge for the encoded type
                // setting a -1 here results in a -ve-delta to the last ID => out of order
                relData.putInt(relData.position() + groupSize + SparseRelationshipsFormat.GROUP_HEADER_SIZE, -1);

                var command =
                        new RelationshipsCommand(context.serialization(), x1Id, BlockCommand.Mode.UPDATE, INSTANCE);
                command.setX1(null, relData.array());
                applier.visit(command);
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.RELATIONSHIP_TYPE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "Tokens",
                                    token(TokenType.RELATIONSHIP_TYPE, lowRelType),
                                    "and",
                                    token(TokenType.RELATIONSHIP_TYPE, lowRelType - 1),
                                    "were found out of order whilst reading",
                                    EntityType.RELATIONSHIP.x1WithId(x1Id)))
                    .assertInconsistency(InconsistencyType.RELATIONSHIP, 2);
        }
    }

    @InconsistentDatabaseTest
    final void outOfOrderRelTypesInXd() throws Exception {
        flags = flags.withoutCheckIndexes();

        final long x1Id;
        final long xdId;
        final int numberOfRelTypes;

        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                x1Id = tx.dataWrite().nodeCreate();
                numberOfRelTypes = numberOfRelationshipTypesEstimateForTypesOnXd(context.stores());
                var highRelType = FOUR_BYTE_SIZE_MINIMUM_ID + numberOfRelTypes; // to ensure a 4-byte encoding

                var relTypes = createRelationshipTypes(tx, numberOfRelTypes);
                writeRelationshipTypesDirectly(context.stores(), highRelType);
                for (int relType : relTypes) {
                    tx.dataWrite()
                            .relationshipCreate(x1Id, relType, tx.dataWrite().nodeCreate());
                }
                tx.dataWrite()
                        .relationshipCreate(x1Id, highRelType, tx.dataWrite().nodeCreate());
                tx.commit();
            }

            try (var cursors = context.storeCursors();
                    var applier = context.directTransactionApplier(cursors)) {
                var beforeXd =
                        getRelationshipReader(x1Id, context.stores(), cursors).xd();
                xdId = beforeXd.id();
                var relData = cloneToBuffer(beforeXd.data());

                var xdHeader = NodeRelsFormat.readRelationshipXDDataHeader(relData.position(0));
                DynamicRecord.readOwnerId(relData);

                var relsReader = new SparseRelationshipsFormat.Reader();
                relsReader.initialize(relData, x1Id, NodeRelsFormat.relationshipXDHeaderRelationshipsSize(xdHeader));

                var startPos = NodeRelsFormat.XD_RELATIONSHIP_DATA_HEADER_SIZE + DynamicRecord.OWNER_ID_SIZE;
                for (int i = 0; i < numberOfRelTypes; i++) {
                    var groupHeader = relData.position(startPos).getInt();
                    SparseRelationshipsFormat.decodeTypeDelta(groupHeader, relData);
                    startPos = relData.position() + SparseRelationshipsFormat.totalSizeFromHeader(groupHeader);
                }

                // nudge passed the header and byte-bomb the rel type ID
                relData.position(startPos).getInt();
                // setting a -1 here results in a -ve-delta to the last ID => out of order
                relData.putInt(-1);

                var afterXd =
                        new DynamicRecord(beforeXd.id(), beforeXd.idSize(), beforeXd.inUse(), relData.position(0));

                var command =
                        new RelationshipsCommand(context.serialization(), x1Id, BlockCommand.Mode.UPDATE, INSTANCE);
                command.setXD(beforeXd, afterXd);
                applier.visit(command);
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.RELATIONSHIP_TYPE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "Tokens",
                                    token(TokenType.RELATIONSHIP_TYPE, numberOfRelTypes - 1),
                                    "and",
                                    token(TokenType.RELATIONSHIP_TYPE, numberOfRelTypes - 2),
                                    "were found out of order whilst reading",
                                    EntityType.RELATIONSHIP.xdWithId(xdId)))
                    .assertInconsistency(InconsistencyType.RELATIONSHIP, 2);
        }
    }

    @InconsistentDatabaseTest
    final void entriesOnlyInDenseStore() throws Exception {
        long node1;
        long node2;
        long relationshipId1;
        long relationshipId2;
        var relType = 1;
        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                node1 = tx.dataWrite().nodeCreate();
                node2 = tx.dataWrite().nodeCreate();
                for (int i = 0; i < 300; i++) {
                    tx.dataWrite().relationshipCreate(node1, relType, node2);
                }
                tx.commit();
            }
            var denseStore = context.stores().denseStore;
            try (var updater = denseStore.newUpdater(NULL_CONTEXT)) {

                var emptyBuffer = BlockByteBuffer.allocate(0);
                relationshipId1 = node1 + 2;
                updater.insertRelationship(
                        RelationshipId.toCompact(relationshipId1),
                        node1,
                        relType,
                        node1 + 100,
                        true,
                        context.latestSupportedVersion(),
                        emptyBuffer,
                        false);
                relationshipId2 = node2 + 2;
                updater.insertRelationship(
                        RelationshipId.toCompact(relationshipId2),
                        node2,
                        relType,
                        node2 + 100,
                        false,
                        context.latestSupportedVersion(),
                        emptyBuffer,
                        false);
            }
            denseStore.checkpoint(DatabaseFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, NULL_CONTEXT);
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.RELATIONSHIP)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The matching incoming",
                                    EntityType.RELATIONSHIP.withId(relationshipId1),
                                    "from",
                                    EntityType.NODE.x1WithId(node1),
                                    "to",
                                    EntityType.NODE.x1WithId(node1 + 100),
                                    "of",
                                    TokenType.RELATIONSHIP_TYPE.withId(relType),
                                    "is missing"))
                    .assertInconsistency(InconsistencyType.RELATIONSHIP)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The matching outgoing",
                                    EntityType.RELATIONSHIP.withId(relationshipId2),
                                    "from",
                                    EntityType.NODE.x1WithId(node2 + 100),
                                    "to",
                                    EntityType.NODE.x1WithId(node2),
                                    "of",
                                    TokenType.RELATIONSHIP_TYPE.withId(relType),
                                    "is missing"))
                    .assertInconsistency(InconsistencyType.RELATIONSHIP, 2)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "has at least one node outside the graph (above high id ",
                                    EntityType.NODE.x1WithId(node2 + 1)));
        }
    }

    @ConsistentDatabaseTest
    final void multipleRelsOfSameSourceTypeAndTarget() {
        flags = ConsistencyFlags.ALL;

        var numberOfRels = 5;
        try (var context = new Context()) {
            try (var tx = context.beginTx()) {
                var source = tx.createNode();
                var target = tx.createNode();
                var type = relTypeSupplier.get();
                var property = propKeySupplier.get();

                for (int i = 0; i < numberOfRels; i++) {
                    var relationship = source.createRelationshipTo(target, type);
                    if (i > 0) {
                        relationship.setProperty(property, i);
                    }
                }

                tx.commit();
            }
        }
    }

    @ConsistentDatabaseTest
    final void relWithDenseComponent() throws Exception {
        var numberOfDenseRels = MAX_SPARSE_RELS_PER_TYPE + 1;
        final long x1Id;
        final int singleRel;
        final int denseRel;

        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                singleRel = createRelationshipType(tx);
                denseRel = createRelationshipType(tx);

                x1Id = tx.dataWrite().nodeCreate();
                tx.dataWrite()
                        .relationshipCreate(x1Id, singleRel, tx.dataWrite().nodeCreate());

                for (int i = 0; i < numberOfDenseRels; i++) {
                    tx.dataWrite()
                            .relationshipCreate(x1Id, denseRel, tx.dataWrite().nodeCreate());
                }
                tx.commit();
            }

            try (var cursors = context.storeCursors()) {
                var reader = getRelationshipReader(x1Id, context.stores(), cursors);
                var x1 = reader.x1().data();
                var x1DataHeader = NodeRelsFormat.readRelationshipX1DataHeader(x1);

                assertThat(NodeRelsFormat.relationshipX1DataHeaderMayHaveDense(x1DataHeader))
                        .as("should have a Bloom filter in x1")
                        .isTrue();

                var bloomFilter = RelationshipTypeBloomFilter.empty(
                                context.stores().recordSizes.relationshipTypeBloomFilterNumLongs)
                        .deserialize(x1.position(NodeRelsFormat.x1RelTypeFilterPosition(x1DataHeader)));
                assertThat(bloomFilter.mayHaveType(singleRel))
                        .as("the single relationship should not be in the Bloom filter")
                        .isFalse();
                assertThat(bloomFilter.mayHaveType(denseRel))
                        .as("the dense relationship should be in the Bloom filter")
                        .isTrue();
            }
        }
    }

    /**
     * The types of a dense node are read from the degree store and from its remaining sparse groups. A type held by
     * both therefore only becomes visible once the two are merged.
     */
    @InconsistentDatabaseTest
    final void relTypeInBothTheDegreeStoreAndASparseGroup() throws Exception {
        // this is a corruption of the relationship store alone, so it must be found without checking the indexes
        flags = flags.withoutCheckIndexes();

        long x1Id;
        int sparseRel;
        int denseRel;

        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                sparseRel = createRelationshipType(tx);
                denseRel = createRelationshipType(tx);

                x1Id = tx.dataWrite().nodeCreate();
                tx.dataWrite()
                        .relationshipCreate(x1Id, sparseRel, tx.dataWrite().nodeCreate());
                for (int i = 0; i < MAX_SPARSE_RELS_PER_TYPE + 1; i++) {
                    tx.dataWrite()
                            .relationshipCreate(x1Id, denseRel, tx.dataWrite().nodeCreate());
                }
                tx.commit();
            }

            // make the degree store claim the sparsely stored type as a dense one as well; its count still matches
            // the single sparse relationship, so the degree store itself looks sound
            changeDegreeStoreCount(context, x1Id, sparseRel, 1);
        }

        int[] duplicatedTypes = new int[] {sparseRel, sparseRel, denseRel};
        Arrays.sort(duplicatedTypes);
        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.RELATIONSHIP_TYPE)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    "The RELATIONSHIP tokens for",
                                    EntityType.NODE.x1WithId(x1Id),
                                    "found in the",
                                    StoreType.RELATIONSHIP.store(),
                                    "contain duplicates",
                                    Arrays.toString(duplicatedTypes))
                            // If the log contained one of the two errors below, then we wouldn't need the extra
                            // duplicate check in StoreReader.checkForDuplicateRelationshipTypes.
                            .doesNotContain("Duplicated token")
                            .doesNotContain("was found in its own Bloom filter"));
        }
    }

    @InconsistentDatabaseTest
    final void sparseRelsInBloomFilter() throws Exception {
        final long x1Id;
        final long xdId;
        final int relType;
        try (var context = new Context()) {
            try (var tx = context.beginKtx()) {
                relType = createRelationshipType(tx);
                x1Id = createSparseRelationshipRecordWithDynamicComponent(tx, context.stores());
                tx.dataWrite().relationshipCreate(x1Id, relType, tx.dataWrite().nodeCreate());
                tx.commit();
            }

            try (var cursors = context.storeCursors();
                    var applier = context.directTransactionApplier(cursors)) {
                var command =
                        new RelationshipsCommand(context.serialization(), x1Id, BlockCommand.Mode.UPDATE, INSTANCE);

                var reader = getRelationshipReader(x1Id, context.stores(), cursors);
                var newX1 = cloneToBuffer(reader.x1().data()).position(0);

                NodeRelsFormat.writeRelationshipX1DataHeader(newX1, 0, true, false);

                var filter = RelationshipTypeBloomFilter.empty(
                        context.stores().recordSizes.relationshipTypeBloomFilterNumLongs);
                filter.add(relType);
                filter.serialize(newX1);

                command.setX1(null, newX1.array());
                command.setXDUnchanged(reader.x1().xdId());
                applier.visit(command);

                xdId = reader.xdId();
            }
        }

        try (var assertions = expectedInconsistencies()) {
            assertions
                    .assertInconsistency(InconsistencyType.RELATIONSHIP)
                    .assertLog(log -> log.as("log contains error")
                            .containsSubsequence(
                                    Level.ERROR.name(),
                                    token(TokenType.RELATIONSHIP_TYPE, relType),
                                    "in",
                                    EntityType.RELATIONSHIP.withIds(x1Id, xdId),
                                    "was found in its own Bloom filter"));
        }
    }
}
