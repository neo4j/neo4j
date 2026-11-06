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

import java.util.Collections;
import java.util.Set;
import java.util.function.Supplier;
import org.neo4j.common.EntityType;
import org.neo4j.graphdb.GraphDatabaseService;
import org.neo4j.graphdb.event.TransactionData;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.kernel.api.KernelTransaction;
import org.neo4j.kernel.impl.store.stats.StoreEntityCounters;
import org.neo4j.kernel.internal.event.InternalTransactionEventListener;
import org.neo4j.kernel.internal.event.TxStateTransactionDataSnapshot;

/** Caps the number of nodes and relationships in a block format database. Deletions are always allowed. */
public class CommunityEntityLimitListener extends InternalTransactionEventListener.Adapter<Void> {
    public static final long MAX_NODES = 34_359_738_368L; // 2^35, same as aligned
    public static final long MAX_RELATIONSHIPS = 34_359_738_368L; // 2^35, same as aligned;

    private final Supplier<StoreEntityCounters> countsSupplier;
    private final long maxNodes;
    private final long maxRelationships;

    public CommunityEntityLimitListener(Supplier<StoreEntityCounters> countsSupplier) {
        this(countsSupplier, MAX_NODES, MAX_RELATIONSHIPS);
    }

    CommunityEntityLimitListener(Supplier<StoreEntityCounters> countsSupplier, long maxNodes, long maxRelationships) {
        this.countsSupplier = countsSupplier;
        this.maxNodes = maxNodes;
        this.maxRelationships = maxRelationships;
    }

    @Override
    public Void beforeCommit(
            TxStateTransactionDataSnapshot data, KernelTransaction transaction, GraphDatabaseService databaseService)
            throws EntityLimitExceededException {
        if (data.hasDataChanges()) {
            StoreEntityCounters counts = countsSupplier.get();
            CursorContext ctx = transaction.cursorContext();

            assertEntitiesWithinLimits(
                    data.numCreatedNodes(), data.numDeletedNodes(), counts.nodes(ctx), maxNodes, EntityType.NODE);
            assertEntitiesWithinLimits(
                    data.numCreatedRelationships(),
                    data.numDeletedRelationships(),
                    counts.relationships(ctx),
                    maxRelationships,
                    EntityType.RELATIONSHIP);
        }
        return null;
    }

    private static void assertEntitiesWithinLimits(long created, long deleted, long current, long max, EntityType type)
            throws EntityLimitExceededException {
        // Disallow transactions with creations, ending up above max
        if (created > 0 && current + created - deleted > max) {
            throw EntityLimitExceededException.exceeded(type, max);
        }
    }

    @Override
    public Set<TransactionData.DataSelection> transactionDataSelection() {
        return Collections.emptySet();
    }
}
