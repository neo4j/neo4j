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

import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReferenceArray;

/**
 * The visibility class id of each node, keyed by node id. Node ids are dense in every Community store format, so
 * this is a paged array: four bytes per node, allocated a page at a time. Lookups take no lock.
 *
 * <p>The store is derived from the declared input properties, like an index. {@link ClassTable#UNKNOWN} is always
 * a legal value: a reader that meets it decides from the properties.
 *
 * <p>Reference implementation limit: the array lives on the heap. A production version would keep it in a paged
 * file maintained by the storage engine's transaction applier, so that recovery, replication and backup carry it.
 */
final class NodeClassStore {
    private static final int PAGE_BITS = 16;
    private static final int PAGE_SIZE = 1 << PAGE_BITS;
    private static final int PAGE_MASK = PAGE_SIZE - 1;
    // 2^35 nodes, the Community Edition limit of the block format and of the aligned record format.
    private static final int MAX_PAGES = 1 << (35 - PAGE_BITS);

    private final AtomicReferenceArray<AtomicIntegerArray> pages = new AtomicReferenceArray<>(MAX_PAGES);
    private final AtomicLong highId = new AtomicLong(-1);

    int get(long nodeId) {
        if (nodeId < 0 || (nodeId >>> PAGE_BITS) >= MAX_PAGES) {
            return ClassTable.UNKNOWN;
        }
        AtomicIntegerArray page = pages.get((int) (nodeId >>> PAGE_BITS));
        return page == null ? ClassTable.UNKNOWN : page.get((int) (nodeId & PAGE_MASK));
    }

    void set(long nodeId, int classId) {
        if (nodeId < 0 || (nodeId >>> PAGE_BITS) >= MAX_PAGES) {
            return; // out of range: stays unknown, which is always safe
        }
        int pageId = (int) (nodeId >>> PAGE_BITS);
        AtomicIntegerArray page = pages.get(pageId);
        if (page == null) {
            if (classId == ClassTable.UNKNOWN) {
                return;
            }
            pages.compareAndSet(pageId, null, new AtomicIntegerArray(PAGE_SIZE));
            page = pages.get(pageId);
        }
        page.set((int) (nodeId & PAGE_MASK), classId);
        highId.accumulateAndGet(nodeId, Math::max);
    }

    /** @return the highest node id ever set, or -1. */
    long highId() {
        return highId.get();
    }
}
