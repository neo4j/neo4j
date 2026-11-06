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
package org.neo4j.id;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.neo4j.io.pagecache.context.CursorContext.NULL_CONTEXT;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.neo4j.internal.blockformat.BlockStoreIdType;
import org.neo4j.internal.blockformat.Stores;
import org.neo4j.internal.blockformat.id.BlockBatchedTransactionIdSequenceProvider;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.internal.id.IdGeneratorSupplier;
import org.neo4j.internal.id.IdSequence.ConsecutiveId;
import org.neo4j.internal.id.range.ContinuousIdRange;
import org.neo4j.io.pagecache.context.CursorContext;

class BlockBatchedTransactionIdSequenceProviderTest {
    private IdGeneratorSupplier idGeneratorSupplier;
    private IdGenerator idGenerator;
    private Stores stores;

    @BeforeEach
    void setUp() {
        idGeneratorSupplier = mock(IdGeneratorSupplier.class);
        idGenerator = mock(IdGenerator.class);

        when(idGeneratorSupplier.get(any())).thenReturn(idGenerator);
        when(idGenerator.nextPageRange(any(), anyInt()))
                .thenReturn(new ContinuousIdRange(100, 10, 120))
                .thenReturn(new ContinuousIdRange(200, 10, 120));

        stores = mock(Stores.class);
    }

    @Test
    void createAndReuseBatchSequences() {
        var sequenceProvider = new BlockBatchedTransactionIdSequenceProvider(idGeneratorSupplier, stores);
        var idSequence1 = sequenceProvider.getIdSequence(BlockStoreIdType.X1);
        var idSequence2 = sequenceProvider.getIdSequence(BlockStoreIdType.X1);
        var idSequence3 = sequenceProvider.getIdSequence(BlockStoreIdType.X1);
        var idSequence4 = sequenceProvider.getIdSequence(BlockStoreIdType.X1);

        assertThat(idSequence1).isSameAs(idSequence2);
        assertThat(idSequence2).isSameAs(idSequence3);
        assertThat(idSequence3).isSameAs(idSequence4);
        assertThat(idSequence4).isSameAs(idSequence1);
    }

    @Test
    void releaseIdSequencesOnRelease() {
        var sequenceProvider = new BlockBatchedTransactionIdSequenceProvider(idGeneratorSupplier, stores);
        var idSequence1 = sequenceProvider.getIdSequence(BlockStoreIdType.X1);

        sequenceProvider.release(CursorContext.NULL_CONTEXT);

        var idSequence2 = sequenceProvider.getIdSequence(BlockStoreIdType.X1);

        assertThat(idSequence1).isNotSameAs(idSequence2);
    }

    @Test
    void rangeIsEmptyAfterReleaseAndNewRequestedOnNextCall() {
        var sequenceProvider = new BlockBatchedTransactionIdSequenceProvider(idGeneratorSupplier, stores);
        var idSequence = sequenceProvider.getIdSequence(BlockStoreIdType.X1);

        assertThat(idSequence.nextId(CursorContext.NULL_CONTEXT)).isEqualTo(100);

        sequenceProvider.release(CursorContext.NULL_CONTEXT);

        assertThat(idSequence.nextId(CursorContext.NULL_CONTEXT)).isEqualTo(200);
    }

    @Test
    void failToResetSequencesWhenRangesWereSwitched() {
        var sequenceProvider = new BlockBatchedTransactionIdSequenceProvider(idGeneratorSupplier, stores);

        var idSequence = sequenceProvider.getIdSequence(BlockStoreIdType.X1);
        for (int i = 0; i < 19; i++) {
            idSequence.nextId(CursorContext.NULL_CONTEXT);
        }

        assertThat(sequenceProvider.reset()).isFalse();
    }

    @Test
    void ableToResetSequencesWhenRangesNotSwitched() {
        var sequenceProvider = new BlockBatchedTransactionIdSequenceProvider(idGeneratorSupplier, stores);

        var idSequence = sequenceProvider.getIdSequence(BlockStoreIdType.X1);
        for (int i = 0; i < 9; i++) {
            idSequence.nextId(CursorContext.NULL_CONTEXT);
        }

        assertThat(sequenceProvider.reset()).isTrue();
    }

    @ParameterizedTest
    @EnumSource(
            value = BlockStoreIdType.class,
            names = {"LABEL_TOKEN", "RELATIONSHIP_TYPE_TOKEN", "PROPERTY_KEY_TOKEN"})
    void tokenIdsSpanningSeveralPartitionsComeDirectlyFromIdGenerator(BlockStoreIdType tokenType) {
        when(idGenerator.nextConsecutiveIdRange(3, 0, NULL_CONTEXT)).thenReturn(new ConsecutiveId(7, 3));
        var sequenceProvider = new BlockBatchedTransactionIdSequenceProvider(idGeneratorSupplier, stores);

        var ids = sequenceProvider.getIdSequence(tokenType).nextConsecutiveIdRange(3, 0, NULL_CONTEXT);

        assertThat(ids).isEqualTo(new ConsecutiveId(7, 3));
        verify(idGenerator, never()).nextPageRange(any(), anyInt());
    }

    @Test
    void ableToResetProviderWithoutAnyAllocations() {
        var sequenceProvider = new BlockBatchedTransactionIdSequenceProvider(idGeneratorSupplier, stores);
        assertThat(sequenceProvider.reset()).isTrue();
    }
}
