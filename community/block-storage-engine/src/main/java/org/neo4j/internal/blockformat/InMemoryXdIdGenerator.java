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

import static org.neo4j.internal.blockformat.BlockConstants.NULL;
import static org.neo4j.io.async.AsyncBlockAccessor.EMPTY_ASYNC_BLOCK_ACCESSOR;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import org.eclipse.collections.api.factory.primitive.LongLists;
import org.eclipse.collections.api.list.primitive.LongList;
import org.eclipse.collections.api.list.primitive.MutableLongList;
import org.neo4j.internal.batchimport.HighestId;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.internal.id.IdUtils;
import org.neo4j.io.IOUtils;
import org.neo4j.io.pagecache.context.CursorContext;
import org.neo4j.io.pagecache.tracing.FileFlushEvent;
import org.neo4j.util.concurrent.AsyncApply;
import org.neo4j.util.concurrent.Work;
import org.neo4j.util.concurrent.WorkSync;

/**
 * More efficient import-specific version of generator of IDs for XD stores.
 * It works by allocating IDs page by page to each thread that does allocation,
 * tracking skipped IDs at the end of pages in the meantime and accepting no
 * external updates, which means that deleted IDs will be reused. However, this OK
 * since the use case is import where deletions aren't really a thing.
 */
public class InMemoryXdIdGenerator extends IdGenerator.Delegate {
    private final int idsPerPage;
    private final int batchSize;
    private final AtomicLong nextPage = new AtomicLong();
    private final HighestId highId = new HighestId();
    private final MutableLongList leftOvers = LongLists.mutable.empty();
    private MutableLongList skippedIds;
    private final CopyOnWriteArrayList<XdIdGenerator> allLocalIdGenerators = new CopyOnWriteArrayList<>();
    private final ThreadLocal<InMemoryXdIdGenerator.XdIdGenerator> localIdGenerators = ThreadLocal.withInitial(() -> {
        var local = new XdIdGenerator();
        allLocalIdGenerators.add(local);
        return local;
    });
    private final WorkSync<IdGenerator, DeletionsWork> deletionsWorkSync;

    private final TransactionalMarker specialTransactionalMarker;

    public InMemoryXdIdGenerator(IdGenerator actualIdGenerator, int idsPerPage) {
        this(actualIdGenerator, idsPerPage, 10_000, 0);
    }

    InMemoryXdIdGenerator(IdGenerator actualIdGenerator, int idsPerPage, int batchSize, long startPageId) {
        super(actualIdGenerator);
        this.deletionsWorkSync = new WorkSync<>(actualIdGenerator);
        this.idsPerPage = idsPerPage;
        this.batchSize = batchSize;
        this.skippedIds = newIdBatch();
        this.specialTransactionalMarker = new NoOpMarker() {
            @Override
            public void markDeletedAndFree(long id, int numberOfIds, boolean bridgeOnDelete) {
                localIdGenerators.get().queueDelete(IdUtils.combinedIdAndNumberOfIds(id, numberOfIds, false));
            }

            @Override
            public void markDeleted(long id, int numberOfIds, boolean bridgeOnDelete) {
                localIdGenerators.get().queueDelete(IdUtils.combinedIdAndNumberOfIds(id, numberOfIds, false));
            }
        };
        this.nextPage.set(startPageId);
    }

    @Override
    public ConsecutiveId nextConsecutiveIdRange(int numberOfIds, int flags, CursorContext cursorContext) {
        return localIdGenerators.get().nextConsecutiveIdRange(numberOfIds);
    }

    @Override
    public TransactionalMarker transactionalMarker(CursorContext cursorContext) {
        return specialTransactionalMarker;
    }

    @Override
    public ContextualMarker contextualMarker(CursorContext cursorContext) {
        return NOOP_MARKER;
    }

    @Override
    public void close() {
        IOUtils.closeAllUnchecked(
                () -> allLocalIdGenerators.forEach(InMemoryXdIdGenerator.XdIdGenerator::close),
                this::internalClose,
                () -> super.checkpoint(FileFlushEvent.NULL, EMPTY_ASYNC_BLOCK_ACCESSOR, CursorContext.NULL_CONTEXT),
                super::close);
    }

    @Override
    public long getHighId() {
        long threadLocalHighId =
                allLocalIdGenerators.stream().mapToLong(g -> g.nextId).max().orElse(0);
        return Math.max(threadLocalHighId, highId.get());
    }

    private MutableLongList newIdBatch() {
        return LongLists.mutable.withInitialCapacity(batchSize);
    }

    private void internalClose() {
        synchronized (this) {
            if (!skippedIds.isEmpty()) {
                applyDeletes(skippedIds);
            }

            var leftOverDeletes =
                    LongLists.immutable.ofAll(leftOvers.primitiveStream().filter(combinedId -> {
                        long id = IdUtils.idFromCombinedId(combinedId);
                        return id / idsPerPage < nextPage.get() - 1;
                    }));
            applyDeletes(leftOverDeletes);
        }

        delegate.setHighId(highId.get());
        delegate.markHighestWrittenAtHighId();
    }

    private void queueSkippedId(long id, int numberOfIds) {
        LongList toApply = null;
        synchronized (this) {
            skippedIds.add(IdUtils.combinedIdAndNumberOfIds(id, numberOfIds, false));
            if (skippedIds.size() == batchSize) {
                toApply = skippedIds;
                skippedIds = newIdBatch();
            }
        }

        if (toApply != null) {
            applyDeletes(toApply);
        }
    }

    private synchronized void registerLeftOver(long id, int numberOfIds) {
        leftOvers.add(IdUtils.combinedIdAndNumberOfIds(id, numberOfIds, false));
    }

    private void applyDeletes(LongList toApply) {
        try {
            deletionsWorkSync.apply(new DeletionsWork(toApply));
        } catch (ExecutionException e) {
            throw new RuntimeException(e);
        }
    }

    private class XdIdGenerator implements AutoCloseable {
        // next ID that we can hand out
        private long nextId = NULL;
        // high ID on this current page (i.e. effectively first ID on next page)
        private long pageHighId = idsPerPage;
        private MutableLongList queuedDeletes = newIdBatch();
        private AsyncApply currentApply;

        private ConsecutiveId nextConsecutiveIdRange(int numberOfIds) {
            if (numberOfIds > idsPerPage) {
                throw new IllegalArgumentException(
                        "Requested " + numberOfIds + " number of IDs whereas the largest supported is " + idsPerPage);
            }
            if (nextId == NULL || nextId + numberOfIds > pageHighId) {
                if (nextId != NULL) {
                    int skippedIds = (int) (pageHighId - nextId);
                    if (skippedIds > 0) {
                        queueSkippedId(nextId, skippedIds);
                    }
                }

                nextId = nextPage.getAndIncrement() * idsPerPage;
                pageHighId = nextId + idsPerPage;
            }

            long id = nextId;
            nextId += numberOfIds;
            return new ConsecutiveId(id, numberOfIds);
        }

        void queueDelete(long combinedId) {
            if (queuedDeletes.size() == batchSize) {
                awaitCurrentApplyIfAny();
                currentApply = deletionsWorkSync.applyAsync(new DeletionsWork(queuedDeletes));
                queuedDeletes = newIdBatch();
            }
            queuedDeletes.add(combinedId);
        }

        private void awaitCurrentApplyIfAny() {
            if (currentApply != null) {
                try {
                    currentApply.await();
                    currentApply = null;
                } catch (ExecutionException e) {
                    throw new RuntimeException(e);
                }
            }
        }

        @Override
        public void close() {
            awaitCurrentApplyIfAny();
            if (nextId != NULL && nextId < pageHighId) {
                registerLeftOver(nextId, (int) (pageHighId - nextId));
            }
            if (!queuedDeletes.isEmpty()) {
                applyDeletes(queuedDeletes);
            }
            highId.offer(nextId);
        }
    }

    private static class DeletionsWork implements Work<IdGenerator, DeletionsWork> {
        private final List<LongList> batches = new ArrayList<>();

        DeletionsWork(LongList toApply) {
            batches.add(toApply);
        }

        @Override
        public DeletionsWork combine(DeletionsWork work) {
            batches.addAll(work.batches);
            return this;
        }

        @Override
        public void apply(IdGenerator idGenerator) {
            try (var marker = idGenerator.transactionalMarker(CursorContext.NULL_CONTEXT)) {
                for (LongList batch : batches) {
                    batch.forEach(combinedId -> {
                        long id = IdUtils.idFromCombinedId(combinedId);
                        int numberOfIds = IdUtils.numberOfIdsFromCombinedId(combinedId);
                        marker.markDeleted(id, numberOfIds);
                    });
                }
            }
        }
    }
}
