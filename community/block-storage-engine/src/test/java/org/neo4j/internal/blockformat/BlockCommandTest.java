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
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.neo4j.memory.EmptyMemoryTracker.INSTANCE;

import org.junit.jupiter.api.Test;
import org.neo4j.collection.trackable.HeapTrackingArrayList;
import org.neo4j.common.EntityType;
import org.neo4j.configuration.Config;
import org.neo4j.graphdb.Vector;
import org.neo4j.internal.blockformat.VectorPropertyValueRecord.VectorRecordId;
import org.neo4j.internal.schema.IndexPrototype;
import org.neo4j.internal.schema.SchemaDescriptors;
import org.neo4j.kernel.KernelVersion;
import org.neo4j.lock.LockGroup;
import org.neo4j.lock.LockService;
import org.neo4j.lock.LockType;
import org.neo4j.storageengine.api.TransactionApplicationMode;

class BlockCommandTest {
    @Test
    void shouldAcquireLockForNodeCommand() {
        // given
        long nodeId = 123;
        var command = new NodeCommand(serialization(), nodeId, BlockCommand.Mode.CREATE, INSTANCE);
        var lockService = mock(LockService.class);
        var lockClient = mock(LockService.Client.class);
        when(lockService.newClient()).thenReturn(lockClient);

        // when
        command.lockForParallelRecovery(lockClient, TransactionApplicationMode.RECOVERY);

        // then
        verify(lockClient).acquireNodeLock(nodeId, LockType.EXCLUSIVE);
        verify(lockClient)
                .acquireCustomLock(
                        BlockCommand.RECOVERY_LOCK_TYPE_SCHEMA_BOUNDARY, EntityType.NODE.ordinal(), LockType.SHARED);
    }

    @Test
    void shouldAcquireXdLocksForNodeCommand() {
        // given
        long nodeId = 456;
        long xdId = 789;
        int xdIdSize = 3;
        var command = new NodeCommand(serialization(), nodeId, BlockCommand.Mode.CREATE, INSTANCE);
        command.setXD(null, new DynamicRecord(xdId, xdIdSize, true, BlockByteBuffer.wrap(new byte[2])));
        var lockService = mock(LockService.Client.class);

        // when
        command.lockForParallelRecovery(lockService, TransactionApplicationMode.RECOVERY);

        // then
        verify(lockService).acquireNodeLock(nodeId, LockType.EXCLUSIVE);
        for (int i = 0; i < xdIdSize; i++) {
            verify(lockService)
                    .acquireCustomLock(BlockCommand.RECOVERY_LOCK_TYPE_NODE_XD, xdId + i, LockType.EXCLUSIVE);
        }
    }

    @Test
    void shouldAcquireBigValueLocksForNodeCommand() {
        // given
        long nodeId = 111;
        long bigValueId = 123;
        int bigValueIdSize = 4;
        var command = new NodeCommand(serialization(), nodeId, BlockCommand.Mode.CREATE, INSTANCE);
        command.createdBigValueRecord(new BigPropertyValueRecord(
                bigValueId, bigValueIdSize, BlockFormatVersion.V1.versionByte, BlockByteBuffer.wrap(new byte[5])));
        var lockService = mock(LockService.Client.class);

        // when
        command.lockForParallelRecovery(lockService, TransactionApplicationMode.RECOVERY);

        // then
        verify(lockService).acquireNodeLock(nodeId, LockType.EXCLUSIVE);
        for (int i = 0; i < bigValueIdSize; i++) {
            verify(lockService)
                    .acquireCustomLock(BlockCommand.RECOVERY_LOCK_TYPE_BIG_VALUE, bigValueId, LockType.EXCLUSIVE);
        }
    }

    @Test
    void shouldAcquireVectorValueLocksForNodeCommand() {
        // given
        long nodeId = 111;
        VectorRecordId vectorRecordId =
                new VectorRecordId(new VectorStoreIdType(Vector.CoordinateType.FLOAT32, 1538), 123);
        var command = new NodeCommand(serialization(), nodeId, BlockCommand.Mode.CREATE, INSTANCE);
        command.createdVectorValueRecord(new VectorPropertyValueRecord(
                vectorRecordId,
                nodeId,
                EntityType.NODE,
                BlockFormatVersion.V1.versionByte,
                BlockByteBuffer.allocate(5)));
        var lockService = mock(LockService.Client.class);

        // when
        command.lockForParallelRecovery(lockService, TransactionApplicationMode.RECOVERY);

        // then
        verify(lockService).acquireNodeLock(nodeId, LockType.EXCLUSIVE);
        verify(lockService)
                .acquireCustomLock(
                        BlockCommand.RECOVERY_LOCK_TYPE_VECTOR_STORE,
                        vectorRecordId.idType().hashCode(),
                        LockType.SHARED);
        verify(lockService)
                .acquireCustomLock(
                        BlockCommand.RECOVERY_LOCK_TYPE_VECTOR_VALUE, vectorRecordId.hash(), LockType.EXCLUSIVE);
    }

    @Test
    void shouldAcquireLockForRelationshipsCommand() {
        // given
        long nodeId = 123;
        var command = new RelationshipsCommand(serialization(), nodeId, BlockCommand.Mode.CREATE, INSTANCE);
        var lockService = mock(LockService.Client.class);

        // when
        var lockGroup = mock(LockGroup.class);
        command.lockForParallelRecovery(lockService, TransactionApplicationMode.RECOVERY);

        // then
        verify(lockService).acquireNodeLock(nodeId, LockType.EXCLUSIVE);
    }

    @Test
    void shouldAcquireXdLocksForRelationshipCommand() {
        // given
        long nodeId = 222;
        long xdId = 987;
        int xdIdSize = 2;
        var command = new RelationshipsCommand(serialization(), nodeId, BlockCommand.Mode.CREATE, INSTANCE);
        command.setXD(null, new DynamicRecord(xdId, xdIdSize, true, BlockByteBuffer.wrap(new byte[2])));
        var lockService = mock(LockService.Client.class);

        // when
        command.lockForParallelRecovery(lockService, TransactionApplicationMode.RECOVERY);

        // then
        verify(lockService).acquireNodeLock(nodeId, LockType.EXCLUSIVE);
        verify(lockService)
                .acquireCustomLock(
                        BlockCommand.RECOVERY_LOCK_TYPE_SCHEMA_BOUNDARY,
                        EntityType.RELATIONSHIP.ordinal(),
                        LockType.SHARED);
        for (int i = 0; i < xdIdSize; i++) {
            verify(lockService)
                    .acquireCustomLock(BlockCommand.RECOVERY_LOCK_TYPE_RELATIONSHIPS_XD, xdId + i, LockType.EXCLUSIVE);
        }
    }

    @Test
    void shouldAcquireBigValueLocksForRelationshipCommand() {
        // given
        long nodeId = 111;
        long bigValueId = 123;
        int bigValueIdSize = 4;
        var command = new RelationshipsCommand(serialization(), nodeId, BlockCommand.Mode.CREATE, INSTANCE);
        command.createdBigValueRecord(new BigPropertyValueRecord(
                bigValueId, bigValueIdSize, BlockFormatVersion.V1.versionByte, BlockByteBuffer.wrap(new byte[5])));
        var lockService = mock(LockService.Client.class);

        // when
        command.lockForParallelRecovery(lockService, TransactionApplicationMode.RECOVERY);

        // then
        verify(lockService).acquireNodeLock(nodeId, LockType.EXCLUSIVE);
        for (int i = 0; i < bigValueIdSize; i++) {
            verify(lockService)
                    .acquireCustomLock(BlockCommand.RECOVERY_LOCK_TYPE_BIG_VALUE, bigValueId, LockType.EXCLUSIVE);
        }
    }

    @Test
    void shouldAcquireVectorValueLocksForRelationshipsCommand() {
        // given
        long nodeId = 111;
        VectorRecordId vectorRecordId =
                new VectorRecordId(new VectorStoreIdType(Vector.CoordinateType.FLOAT32, 1538), 123);
        var command = new RelationshipsCommand(serialization(), nodeId, BlockCommand.Mode.CREATE, INSTANCE);
        command.createdVectorValueRecord(new VectorPropertyValueRecord(
                vectorRecordId,
                nodeId,
                EntityType.RELATIONSHIP,
                BlockFormatVersion.V1.versionByte,
                BlockByteBuffer.allocate(5)));
        var lockService = mock(LockService.Client.class);

        // when
        command.lockForParallelRecovery(lockService, TransactionApplicationMode.RECOVERY);

        // then
        verify(lockService).acquireNodeLock(nodeId, LockType.EXCLUSIVE);
        verify(lockService)
                .acquireCustomLock(
                        BlockCommand.RECOVERY_LOCK_TYPE_VECTOR_STORE,
                        vectorRecordId.idType().hashCode(),
                        LockType.SHARED);
        verify(lockService)
                .acquireCustomLock(
                        BlockCommand.RECOVERY_LOCK_TYPE_VECTOR_VALUE, vectorRecordId.hash(), LockType.EXCLUSIVE);
    }

    @Test
    void shouldAcquireLockForSchemaCommand() {
        // given
        long ruleId = 123;
        var command = new BlockCommand.Schema(
                serialization(),
                IndexPrototype.forSchema(SchemaDescriptors.forLabel(1, 2))
                        .withName("test")
                        .materialise(ruleId),
                BlockCommand.Mode.CREATE);
        var lockService = mock(LockService.Client.class);

        // when
        var lockGroup = mock(LockGroup.class);
        command.lockForParallelRecovery(lockService, TransactionApplicationMode.RECOVERY);

        // then
        verify(lockService).acquireCustomLock(anyInt(), eq((long) EntityType.NODE.ordinal()), eq(LockType.EXCLUSIVE));
    }

    @Test
    void shouldAcquireExclusiveLockForOntologyCommand() {
        var command = new BlockCommand.OntologyCommand(serialization(), "a", "b");
        var lockClient = mock(LockService.Client.class);

        command.lockForParallelRecovery(lockClient, TransactionApplicationMode.RECOVERY);

        verify(lockClient).acquireCustomLock(BlockCommand.RECOVERY_LOCK_TYPE_ONTOLOGY, 0, LockType.EXCLUSIVE);
    }

    @Test
    @SuppressWarnings("unchecked")
    void shouldCloseAllBigValueAndVectorRecordsWhenOneCloseFails() {
        var command = new NodeCommand(serialization(), 1L, BlockCommand.Mode.CREATE, INSTANCE);
        HeapTrackingArrayList<BigPropertyValueRecord> createdBigValue = mock(HeapTrackingArrayList.class);
        HeapTrackingArrayList<BigPropertyValueRecord> deletedBigValue = mock(HeapTrackingArrayList.class);
        HeapTrackingArrayList<VectorPropertyValueRecord> createdVectorValue = mock(HeapTrackingArrayList.class);
        HeapTrackingArrayList<VectorPropertyValueRecord> deletedVectorValue = mock(HeapTrackingArrayList.class);
        command.createdBigValueRecords = createdBigValue;
        command.deletedBigValueRecords = deletedBigValue;
        command.createdVectorValueRecords = createdVectorValue;
        command.deletedVectorValueRecords = deletedVectorValue;
        doThrow(new RuntimeException("close failed")).when(createdVectorValue).close();

        assertThatThrownBy(command::clearBigValueAndVectorRecords).isInstanceOf(RuntimeException.class);

        verify(createdBigValue).close();
        verify(deletedBigValue).close();
        verify(createdVectorValue).close();
        verify(deletedVectorValue).close();
        assertThat(command.createdBigValueRecords).isNull();
        assertThat(command.deletedBigValueRecords).isNull();
        assertThat(command.createdVectorValueRecords).isNull();
        assertThat(command.deletedVectorValueRecords).isNull();
    }

    private BlockCommandSerialization serialization() {
        return BlockCommandReaderFactory.INSTANCE.get(KernelVersion.getLatestVersion(Config.defaults()));
    }
}
