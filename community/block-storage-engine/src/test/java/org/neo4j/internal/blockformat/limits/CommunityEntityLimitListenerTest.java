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
package org.neo4j.internal.blockformat.limits;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;
import org.neo4j.graphdb.GraphDatabaseService;
import org.neo4j.internal.blockformat.BlockStorageEngineFactory;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.api.KernelTransaction;
import org.neo4j.kernel.api.exceptions.Status;
import org.neo4j.kernel.impl.store.stats.StoreEntityCounters;
import org.neo4j.kernel.internal.event.TxStateTransactionDataSnapshot;

class CommunityEntityLimitListenerTest {
    private static final long MAX_NODES = 100;
    private static final long MAX_RELS = 50;

    private final KernelTransaction transaction = mock(KernelTransaction.class);
    private final GraphDatabaseService db = mock(GraphDatabaseService.class);
    private final StoreEntityCounters counters = mock(StoreEntityCounters.class);
    private final CommunityEntityLimitListener listener =
            new CommunityEntityLimitListener(() -> counters, MAX_NODES, MAX_RELS);

    CommunityEntityLimitListenerTest() {
        when(transaction.cursorContext()).thenReturn(CursorContext.NULL_CONTEXT);
    }

    @Test
    void shouldHaveSameIdOnBlockSefAndListenerFactory() {
        // The listener lives in kernel module to avoid unnecessary block->kernel dependency
        // It can not use instanceOf, so it relies on ID. Test to guarantee they are always the same
        assertThat(CommunityEntityLimitExtensionFactory.BLOCK_STORAGE_ENGINE_FACTORY_ID)
                .isEqualTo(BlockStorageEngineFactory.ID);
    }

    @Test
    void shouldAllowTransactionWithoutDataChanges() {
        setCounts(MAX_NODES, MAX_RELS);
        var data = tx(0, 0, 0, 0);

        assertThatCode(() -> listener.beforeCommit(data, transaction, db)).doesNotThrowAnyException();
    }

    @Test
    void shouldAllowCreationUpToLimit() {
        setCounts(MAX_NODES - 5, MAX_RELS - 5);
        var data = tx(5, 0, 5, 0);

        assertThatCode(() -> listener.beforeCommit(data, transaction, db)).doesNotThrowAnyException();
    }

    @Test
    void shouldRejectNodeCreationAboveLimit() {
        setCounts(MAX_NODES - 5, 0);
        var data = tx(6, 0, 0, 0);

        assertThatThrownBy(() -> listener.beforeCommit(data, transaction, db))
                .isInstanceOf(EntityLimitExceededException.class)
                .hasMessageContaining("limit of " + MAX_NODES + " nodes")
                .satisfies(e -> assertThat(((EntityLimitExceededException) e).status())
                        .isEqualTo(Status.Transaction.TransactionHookFailed));
    }

    @Test
    void shouldRejectRelationshipCreationAboveLimit() {
        setCounts(0, MAX_RELS);
        var data = tx(0, 0, 1, 0);

        assertThatThrownBy(() -> listener.beforeCommit(data, transaction, db))
                .isInstanceOf(EntityLimitExceededException.class)
                .hasMessageContaining("limit of " + MAX_RELS + " relationships");
    }

    @Test
    void shouldCountDeletionsInSameTransactionTowardsLimit() {
        setCounts(MAX_NODES, MAX_RELS);
        var data = tx(3, 3, 2, 2);

        assertThatCode(() -> listener.beforeCommit(data, transaction, db)).doesNotThrowAnyException();
    }

    @Test
    void shouldRejectWhenDeletionsDoNotCompensateCreations() {
        setCounts(MAX_NODES, 0);
        var data = tx(3, 2, 0, 0);

        assertThatThrownBy(() -> listener.beforeCommit(data, transaction, db))
                .isInstanceOf(EntityLimitExceededException.class);
    }

    @Test
    void shouldAlwaysAllowDeletionsEvenWhenAboveLimit() {
        setCounts(MAX_NODES + 10, MAX_RELS + 10);
        var data = tx(0, 4, 0, 4);

        assertThatCode(() -> listener.beforeCommit(data, transaction, db)).doesNotThrowAnyException();
    }

    private void setCounts(long nodes, long relationships) {
        when(counters.nodes(any())).thenReturn(nodes);
        when(counters.relationships(any())).thenReturn(relationships);
    }

    private static TxStateTransactionDataSnapshot tx(
            long createdNodes, long deletedNodes, long createdRels, long deletedRels) {
        var data = mock(TxStateTransactionDataSnapshot.class);
        when(data.hasDataChanges())
                .thenReturn(createdNodes > 0 || deletedNodes > 0 || createdRels > 0 || deletedRels > 0);
        when(data.numCreatedNodes()).thenReturn(createdNodes);
        when(data.numDeletedNodes()).thenReturn(deletedNodes);
        when(data.numCreatedRelationships()).thenReturn(createdRels);
        when(data.numDeletedRelationships()).thenReturn(deletedRels);
        return data;
    }
}
