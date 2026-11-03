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
package org.neo4j.index.internal.gbptree;

import static java.lang.String.format;
import static org.neo4j.index.internal.gbptree.Generation.stableGeneration;
import static org.neo4j.index.internal.gbptree.Generation.unstableGeneration;
import static org.neo4j.index.internal.gbptree.TreeNodeUtil.NO_NODE_FLAG;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import org.neo4j.index.internal.gbptree.MultiRootGBPTree.Monitor;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.PagedFile;
import org.neo4j.io.pagecache.context.CursorContext;

/**
 * A {@link SortedLoad} into a tree which is empty when the load is opened. Each range is built by a
 * {@link SortedLoadBuilder} of its leaves and the level above them, in newly acquired nodes. Publishing links the last
 * leaf and level-above node of each range to the first ones of the next range, appends the separators between the
 * ranges and those which moved up out of each range to the levels above, which are built like a single sorted load
 * builds them, and replaces the empty root with the top node. The stable tree is never touched. A load which is not
 * published returns the nodes it built to the free list when it is closed.
 * <p>
 * Also holds the locks, generation and root exchange of a {@link GBPTreeSortedLoadWriter}.
 */
class GBPTreeSortedLoad<K, V> implements SortedLoad<K, V> {
    private final Layout<K, V> layout;
    private final PagedFile pagedFile;
    private final LeafNodeBehaviour<K, V> leafNode;
    private final InternalNodeBehaviour<K> internalNode;
    private final byte layerType;
    private final TreeRootExchange rootExchange;
    private final ReadWriteLock checkpointLock;
    private final ReadWriteLock writerLock;
    private final FreelistIdProvider freeList;
    private final Monitor monitor;
    private final Consumer<Throwable> exceptionMessageAppender;
    private final StructureWriteLog structureWriteLog;
    private final List<RangeWriter> ranges;
    private final boolean exclusive;
    private final TreeNodeLatchService rootLatchService;
    private final boolean appendFastPath;

    private boolean open;
    private TreeNodeLatch rootLatch;
    private boolean published;
    private CursorContext cursorContext;
    private int cursorFlags;
    private long stableGeneration;
    private long unstableGeneration;
    private Root oldRoot;
    private boolean reuseRoot;

    /**
     * @param exclusive whether to be the only writer of the tree, rather than of the data tree.
     * @param rootLatchService used to latch the root of a multi-root tree's data tree with, or {@code null} for a single-root
     * tree.
     */
    GBPTreeSortedLoad(
            Layout<K, V> layout,
            PagedFile pagedFile,
            LeafNodeBehaviour<K, V> leafNode,
            InternalNodeBehaviour<K> internalNode,
            byte layerType,
            TreeRootExchange rootExchange,
            ReadWriteLock checkpointLock,
            ReadWriteLock writerLock,
            FreelistIdProvider freeList,
            Monitor monitor,
            Consumer<Throwable> exceptionMessageAppender,
            StructureWriteLog structureWriteLog,
            int numberOfRanges,
            boolean exclusive,
            TreeNodeLatchService rootLatchService,
            boolean appendFastPath) {
        this.layout = layout;
        this.pagedFile = pagedFile;
        this.leafNode = leafNode;
        this.internalNode = internalNode;
        this.layerType = layerType;
        this.rootExchange = rootExchange;
        this.checkpointLock = checkpointLock;
        this.writerLock = writerLock;
        this.freeList = freeList;
        this.monitor = monitor;
        this.exceptionMessageAppender = exceptionMessageAppender;
        this.structureWriteLog = structureWriteLog;
        this.ranges = new ArrayList<>(Collections.nCopies(numberOfRanges, null));
        this.exclusive = exclusive;
        this.rootLatchService = rootLatchService;
        this.appendFastPath = appendFastPath;
    }

    void initialize(
            LongSupplier generationSupplier, BooleanSupplier mustEagerlyFlushSupplier, CursorContext cursorContext)
            throws IOException {
        checkpointLock.readLock().lock();
        if (!writerLock().tryLock()) {
            checkpointLock.readLock().unlock();
            throw appendTreeInformation(
                    new IllegalStateException(
                            exclusive
                                    ? "Single writer from GBPTree#writer() is already acquired by someone else or one or more parallel writers are active"
                                    : "Sorted load of a data tree cannot co-exist with the single writer from GBPTree#writer()"));
        }
        open = true;
        boolean success = false;
        try {
            this.cursorContext = cursorContext;
            cursorFlags = PagedFile.PF_SHARED_WRITE_LOCK;
            if (mustEagerlyFlushSupplier.getAsBoolean()) {
                cursorFlags |= PagedFile.PF_EAGER_FLUSH;
            }
            long generation = generationSupplier.getAsLong();
            stableGeneration = stableGeneration(generation);
            unstableGeneration = unstableGeneration(generation);
            oldRoot = rootExchange.getRoot(cursorContext);
            if (rootLatchService != null) {
                latchRoot(cursorContext);
            }
            try (PageCursor cursor = pagedFile.io(0L /*ignored*/, cursorFlags, cursorContext)) {
                oldRoot.goTo(cursor);
                if (!TreeNodeUtil.isLeaf(cursor) || TreeNodeUtil.keyCount(cursor) != 0) {
                    throw new IllegalStateException(
                            format("A sorted load requires an empty tree, but root %s is not an empty leaf", oldRoot));
                }
                // Not part of the stable tree, so it can be built in place
                reuseRoot = rootLatchService != null && TreeNodeUtil.generation(cursor) == unstableGeneration;
            }
            success = true;
        } catch (Throwable e) {
            exceptionMessageAppender.accept(e);
            throw e;
        } finally {
            if (!success) {
                close();
            }
        }
    }

    private Lock writerLock() {
        return exclusive ? writerLock.writeLock() : writerLock.readLock();
    }

    /**
     * Latches the root until the load is closed.
     */
    private void latchRoot(CursorContext cursorContext) {
        while (true) {
            TreeNodeLatch latch = rootLatchService.latch(oldRoot.id());
            if (!latch.tryAcquireWrite()) {
                latch.deref();
                throw new IllegalStateException(format(
                        "A sorted load must be the only writer of its data tree, but root %s is held by another writer",
                        oldRoot));
            }
            Root rootAfterLatch;
            try {
                rootAfterLatch = rootExchange.getRoot(cursorContext);
            } catch (Throwable t) {
                latch.releaseWrite();
                latch.deref();
                throw t;
            }
            if (rootAfterLatch.equals(oldRoot)) {
                rootLatch = latch;
                return;
            }
            latch.releaseWrite();
            latch.deref();
            oldRoot = rootAfterLatch;
        }
    }

    SortedLoadBuilder<K, V> newBuilder(int maxInternalLevels, CursorContext cursorContext) throws IOException {
        return newBuilder(maxInternalLevels, NO_NODE_FLAG, cursorContext);
    }

    SortedLoadBuilder<K, V> newWriterBuilder(CursorContext cursorContext) throws IOException {
        return newBuilder(SortedLoadBuilder.UNBOUNDED, reuseRoot ? oldRoot.id() : NO_NODE_FLAG, cursorContext);
    }

    private SortedLoadBuilder<K, V> newBuilder(int maxInternalLevels, long firstLeafId, CursorContext cursorContext)
            throws IOException {
        return new SortedLoadBuilder<>(
                layout,
                pagedFile,
                leafNode,
                internalNode,
                layerType,
                freeList,
                monitor,
                structureWriteLog.newSession(),
                cursorFlags,
                stableGeneration,
                unstableGeneration,
                maxInternalLevels,
                appendFastPath,
                firstLeafId,
                cursorContext);
    }

    @Override
    public synchronized Writer<K, V> rangeWriter(int range, CursorContext cursorContext) throws IOException {
        if (!open || published) {
            throw appendTreeInformation(new IllegalStateException("The sorted load is closed or already published"));
        }
        if (range < 0 || range >= ranges.size()) {
            throw new IllegalArgumentException(
                    format("Range %d is outside of the %d ranges of this sorted load", range, ranges.size()));
        }
        if (ranges.get(range) != null) {
            throw new IllegalStateException(format("Range %d has already been written", range));
        }
        RangeWriter writer = new RangeWriter(range);
        ranges.set(range, writer);
        return writer;
    }

    @Override
    public synchronized void publish() throws IOException {
        if (!open || published) {
            throw appendTreeInformation(new IllegalStateException("The sorted load is closed or already published"));
        }
        for (RangeWriter range : ranges) {
            if (range != null && (range.open || range.failed || range.builder.broken())) {
                throw appendTreeInformation(new IllegalStateException(format(
                        "Range %d of the sorted load is %s, nothing is published",
                        range.range, range.open ? "still being written" : "incomplete")));
            }
        }
        SortedLoadBuilder<K, V> top = newBuilder(SortedLoadBuilder.UNBOUNDED, cursorContext);
        try (top) {
            K separator = layout.newKey();
            SortedLoadBuilder<K, V> previous = null;
            long loneLeaf = NO_NODE_FLAG;
            for (RangeWriter range : ranges) {
                if (range == null || range.builder.isEmpty()) {
                    continue;
                }
                SortedLoadBuilder<K, V> current = range.builder;
                boolean hasInternalLevel = current.numberOfInternalLevels() > 0;
                if (previous == null) {
                    if (hasInternalLevel) {
                        continueWith(top, current);
                    } else {
                        loneLeaf = current.firstLeafId();
                    }
                } else {
                    if (leafNode.keyComparator().compare(previous.lastKey(), current.firstKey()) >= 0) {
                        throw new IllegalArgumentException(format(
                                "The ranges of a sorted load must be in ascending key order, but range %d starts with %s after %s",
                                range.range, current.firstKey(), previous.lastKey()));
                    }
                    layout.minimalSplitter(previous.lastKey(), current.firstKey(), separator);
                    top.linkLeaves(previous.lastLeafId(), current.firstLeafId());
                    if (!hasInternalLevel) {
                        top.addToInternalLevel(0, loneLeaf, separator, current.firstLeafId());
                    } else {
                        if (top.numberOfInternalLevels() == 0) {
                            top.startInternalLevel(loneLeaf);
                        }
                        long left = top.lastNodeId(0);
                        long right = current.firstNodeId(0);
                        top.linkLeaves(left, right);
                        top.addToInternalLevel(1, left, separator, right);
                        continueWith(top, current);
                    }
                }
                previous = current;
            }
            long newRootId = top.numberOfInternalLevels() == 0 ? loneLeaf : top.topNodeId();
            if (newRootId != NO_NODE_FLAG) {
                publishRoot(newRootId);
            }
            published = true;
        } catch (Throwable t) {
            if (!published) {
                try {
                    top.releaseBuiltNodes();
                } catch (Throwable releaseFailure) {
                    t.addSuppressed(releaseFailure);
                }
            }
            exceptionMessageAppender.accept(t);
            throw t;
        }
    }

    /**
     * Continues the level above the leaves from the rightmost node the range has on it, and appends the separators which
     * moved up out of the range to the level above that.
     */
    private void continueWith(SortedLoadBuilder<K, V> top, SortedLoadBuilder<K, V> range) throws IOException {
        top.continueInternalLevel(0, range.lastNodeId(0), range.lastNodeKeyCount(0));
        long left = range.firstNodeId(0);
        for (SortedLoadBuilder.Promotion<K> promotion : range.promotions()) {
            top.addToInternalLevel(1, left, promotion.separator(), promotion.rightChild());
            left = promotion.rightChild();
        }
    }

    void publishRoot(long newRootId) throws IOException {
        long oldRootId = oldRoot.id();
        if (reuseRoot) {
            if (newRootId != oldRootId) {
                rootExchange.setRoot(new Root(newRootId, unstableGeneration), cursorContext);
            }
            published = true;
            return;
        }
        StructureWriteLog.Session log = structureWriteLog.newSession();
        log.createSuccessor(unstableGeneration, -1, oldRootId, newRootId);
        rootExchange.setRoot(new Root(newRootId, unstableGeneration), cursorContext);
        published = true;
        log.addToFreelist(unstableGeneration, oldRootId);
        freeList.releaseId(
                stableGeneration,
                unstableGeneration,
                oldRootId,
                CursorCreator.bind(pagedFile, PagedFile.PF_SHARED_WRITE_LOCK, cursorContext));
    }

    @Override
    public synchronized void close() {
        if (!open) {
            throw appendTreeInformation(new IllegalStateException(
                    format("Tried to close sorted load, but it is already closed. %s", this)));
        }

        open = false;
        try {
            if (!published) {
                releaseClosedRanges();
            }
        } finally {
            try {
                if (rootLatch != null) {
                    rootLatch.releaseWrite();
                    rootLatch.deref();
                    rootLatch = null;
                }
            } finally {
                writerLock().unlock();
                checkpointLock.readLock().unlock();
            }
        }
    }

    /**
     * Returns the nodes of the ranges which were written but not published to the free list. A range which is still
     * open is left alone, since its writer may still be using its nodes.
     */
    private void releaseClosedRanges() {
        try {
            for (RangeWriter range : ranges) {
                if (range != null && !range.open) {
                    range.builder.releaseBuiltNodes();
                }
            }
        } catch (IOException e) {
            throw appendTreeInformation(new UncheckedIOException(e));
        }
    }

    <T extends Exception> T appendTreeInformation(T exception) {
        exceptionMessageAppender.accept(exception);
        return exception;
    }

    @Override
    public String toString() {
        return format("%s[oldRoot:%s, ranges:%d]", getClass().getSimpleName(), oldRoot, ranges.size());
    }

    private class RangeWriter implements Writer<K, V> {
        private final int range;
        private final SortedLoadBuilder<K, V> builder;
        private volatile boolean open = true;
        private volatile boolean failed;

        RangeWriter(int range) throws IOException {
            this.range = range;
            this.builder = newBuilder(1, cursorContext);
        }

        @Override
        public void put(K key, V value) {
            merge(key, value, ValueMergers.overwrite());
        }

        @Override
        public void merge(K key, V value, ValueMerger<K, V> valueMerger) {
            if (!open || failed) {
                throw appendTreeInformation(new IllegalStateException(format(
                        "Range %d of the sorted load is %s",
                        range, open ? "failed and will not be published" : "closed")));
            }
            try {
                builder.merge(key, value, valueMerger);
            } catch (IOException e) {
                failed = true;
                exceptionMessageAppender.accept(e);
                throw new UncheckedIOException(e);
            } catch (Throwable t) {
                failed = true;
                exceptionMessageAppender.accept(t);
                throw t;
            }
        }

        @Override
        public void mergeIfExists(K key, V value, ValueMerger<K, V> valueMerger) {
            throw new UnsupportedOperationException("A sorted load only adds entries");
        }

        @Override
        public V remove(K key) {
            throw new UnsupportedOperationException("A sorted load only adds entries");
        }

        @Override
        public void execute(TreeWriteOperation<K, V> operation) {
            throw new UnsupportedOperationException("A sorted load only adds entries");
        }

        @Override
        public void yield() {}

        @Override
        public void close() {
            if (!open) {
                throw appendTreeInformation(
                        new IllegalStateException(format("Range %d of the sorted load is already closed", range)));
            }
            try {
                builder.close();
            } finally {
                open = false;
            }
        }

        @Override
        public String toString() {
            return format("%s[range:%d, %s]", getClass().getSimpleName(), range, builder);
        }
    }
}
