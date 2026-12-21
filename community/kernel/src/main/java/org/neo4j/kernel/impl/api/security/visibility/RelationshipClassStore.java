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
package org.neo4j.kernel.impl.api.security.visibility;

import java.util.concurrent.locks.StampedLock;
import org.eclipse.collections.api.block.procedure.primitive.LongIntProcedure;
import org.eclipse.collections.impl.map.mutable.primitive.LongIntHashMap;

/**
 * The visibility class id of each relationship, keyed by relationship id. Relationship ids are sparse in the block
 * format (they encode a scheme, the node id, the type and a local id), so this is a hash map rather than an array:
 * striped, with optimistic lock-free reads. An absent id reads as {@link ClassTable#UNKNOWN}, which is always a
 * legal value: a reader that meets it decides from the properties.
 *
 * <p>Reference implementation limit: the map lives on the heap, at roughly 20 to 30 bytes per relationship. A
 * production version would keep it beside the relationship data in the storage engine (for example as a field of a
 * dense-id format, or in the page cache), maintained by the transaction applier.
 */
final class RelationshipClassStore {
    private static final int STRIPE_BITS = 6;

    private final Stripe[] stripes = new Stripe[1 << STRIPE_BITS];

    RelationshipClassStore() {
        for (int i = 0; i < stripes.length; i++) {
            stripes[i] = new Stripe();
        }
    }

    private static final class Stripe {
        final StampedLock lock = new StampedLock();
        final LongIntHashMap classes = new LongIntHashMap();
    }

    private Stripe stripe(long relationshipId) {
        return stripes[(int) ((relationshipId * 0x9E3779B97F4A7C15L) >>> (Long.SIZE - STRIPE_BITS))];
    }

    int get(long relationshipId) {
        Stripe stripe = stripe(relationshipId);
        long stamp = stripe.lock.tryOptimisticRead();
        if (stamp != 0) {
            try {
                int classId = stripe.classes.get(relationshipId);
                if (stripe.lock.validate(stamp)) {
                    return classId;
                }
            } catch (RuntimeException e) {
                // a concurrent resize; read again under the lock
            }
        }
        stamp = stripe.lock.readLock();
        try {
            return stripe.classes.get(relationshipId);
        } finally {
            stripe.lock.unlockRead(stamp);
        }
    }

    void set(long relationshipId, int classId) {
        Stripe stripe = stripe(relationshipId);
        long stamp = stripe.lock.writeLock();
        try {
            if (classId == ClassTable.UNKNOWN) {
                stripe.classes.remove(relationshipId);
            } else {
                stripe.classes.put(relationshipId, classId);
            }
        } finally {
            stripe.lock.unlockWrite(stamp);
        }
    }

    long size() {
        long size = 0;
        for (Stripe stripe : stripes) {
            long stamp = stripe.lock.readLock();
            try {
                size += stripe.classes.size();
            } finally {
                stripe.lock.unlockRead(stamp);
            }
        }
        return size;
    }

    /** Visits every entry. Only for a quiet store: at shutdown, or under the commit write lock. */
    void forEach(LongIntProcedure action) {
        for (Stripe stripe : stripes) {
            long stamp = stripe.lock.readLock();
            try {
                stripe.classes.forEachKeyValue(action);
            } finally {
                stripe.lock.unlockRead(stamp);
            }
        }
    }
}
