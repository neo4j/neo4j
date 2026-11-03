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
import static org.neo4j.index.internal.gbptree.PointerChecking.checkOutOfBounds;
import static org.neo4j.index.internal.gbptree.TreeNodeUtil.NO_NODE_FLAG;
import static org.neo4j.io.pagecache.PagedFile.PF_SHARED_WRITE_LOCK;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.eclipse.collections.api.factory.primitive.LongLists;
import org.eclipse.collections.api.list.primitive.MutableLongList;
import org.neo4j.index.internal.gbptree.MultiRootGBPTree.Monitor;
import org.neo4j.io.IOUtils;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.PagedFile;
import org.neo4j.io.pagecache.context.CursorContext;

/**
 * Builds a run of tree nodes bottom-up from keys given in ascending order, in newly acquired nodes. Leaves are filled
 * completely, like {@link DataTree#W_SPLIT_KEEP_ALL_LEFT} would, and every internal level gets the separators of the level
 * below appended to its rightmost node, a separator which does not fit moving up a level instead of being copied.
 * <p>
 * At most {@code maxInternalLevels} internal levels are built. A separator which would move above them is recorded as a
 * {@link Promotion} instead, for whoever joins this run with others to put in the level above.
 * <p>
 * A key which compares equal to the previous key, using the same comparison as the tree does when it finds where a key
 * goes, is merged with it through the {@link ValueMerger}, like the tree would do.
 * <p>
 * Not thread-safe, but different SortedLoadBuilder instances on the same tree can work concurrently since ids are acquired from the
 * shared, synchronized, {@link FreelistIdProvider}.
 */
class SortedLoadBuilder<K, V> implements AutoCloseable {
    static final int UNBOUNDED = Integer.MAX_VALUE;

    private final Layout<K, V> layout;
    private final PagedFile pagedFile;
    private final LeafNodeBehaviour<K, V> leafNode;
    private final InternalNodeBehaviour<K> internalNode;
    private final byte layerType;
    private final FreelistIdProvider freeList;
    private final Monitor monitor;
    private final StructureWriteLog.Session structureWriteLog;
    private final CursorContext cursorContext;
    private final int cursorFlags;
    private final long stableGeneration;
    private final long unstableGeneration;
    private final int maxInternalLevels;
    private final boolean appendFastPath;
    private final long reusedFirstLeafId;
    private final K firstKey;
    private final K lastKey;
    private final K splitter;
    private final ValueHolder<V> lastValue;
    private final List<InternalLevel> internalLevels = new ArrayList<>();
    private final List<Promotion<K>> promotions = new ArrayList<>();
    private final MutableLongList builtNodes = LongLists.mutable.empty();

    private PageCursor leafCursor;
    private long firstLeafId = NO_NODE_FLAG;
    private long leafId = NO_NODE_FLAG;
    private int leafKeyCount;
    private boolean broken;

    /**
     * @param reusedFirstLeafId empty leaf to build the first leaf in, or {@link TreeNodeUtil#NO_NODE_FLAG} for a new one.
     */
    SortedLoadBuilder(
            Layout<K, V> layout,
            PagedFile pagedFile,
            LeafNodeBehaviour<K, V> leafNode,
            InternalNodeBehaviour<K> internalNode,
            byte layerType,
            FreelistIdProvider freeList,
            Monitor monitor,
            StructureWriteLog.Session structureWriteLog,
            int cursorFlags,
            long stableGeneration,
            long unstableGeneration,
            int maxInternalLevels,
            boolean appendFastPath,
            long reusedFirstLeafId,
            CursorContext cursorContext)
            throws IOException {
        this.layout = layout;
        this.pagedFile = pagedFile;
        this.leafNode = leafNode;
        this.internalNode = internalNode;
        this.layerType = layerType;
        this.freeList = freeList;
        this.monitor = monitor;
        this.structureWriteLog = structureWriteLog;
        this.cursorFlags = cursorFlags;
        this.stableGeneration = stableGeneration;
        this.unstableGeneration = unstableGeneration;
        this.maxInternalLevels = maxInternalLevels;
        this.appendFastPath = appendFastPath && leafNode.supportsAppendFastPath();
        this.reusedFirstLeafId = reusedFirstLeafId;
        this.cursorContext = cursorContext;
        this.firstKey = layout.newKey();
        this.lastKey = layout.newKey();
        this.splitter = layout.newKey();
        this.lastValue = new ValueHolder<>(layout.newValue());
        this.leafCursor = pagedFile.io(0L /*ignored*/, cursorFlags, cursorContext);
    }

    /**
     * Adds the entry after the previously added one, or merges it with the previous one if their keys compare equal.
     *
     * @throws IllegalArgumentException if the key comes before the previous one, in which case nothing has changed.
     */
    void merge(K key, V value, ValueMerger<K, V> valueMerger) throws IOException {
        leafNode.validateKeyValueSize(key, value);
        if (leafId != NO_NODE_FLAG) {
            int comparison = leafNode.keyComparator().compare(key, lastKey);
            if (comparison < 0) {
                throw new IllegalArgumentException(
                        format("A sorted load requires keys in ascending order, but got %s after %s", key, lastKey));
            }
            if (comparison == 0) {
                mergeWithLast(key, value, valueMerger);
                valueMerger.completed();
                return;
            }
        }

        append(key, value, valueMerger);
    }

    /**
     * @return whether a write failed half-way, leaving the nodes in a state that must not be published.
     */
    boolean broken() {
        return broken;
    }

    boolean isEmpty() {
        return firstLeafId == NO_NODE_FLAG;
    }

    long firstLeafId() {
        return firstLeafId;
    }

    long lastLeafId() {
        return leafId;
    }

    K firstKey() {
        return firstKey;
    }

    K lastKey() {
        return lastKey;
    }

    int numberOfInternalLevels() {
        return internalLevels.size();
    }

    long firstNodeId(int level) {
        return internalLevels.get(level).firstNodeId;
    }

    long lastNodeId(int level) {
        return internalLevels.get(level).nodeId;
    }

    int lastNodeKeyCount(int level) {
        return internalLevels.get(level).keyCount;
    }

    /**
     * @return the separators which moved above the top internal level this builder builds, in order, each with the node
     * on that level to its right. The node to the left of the first one is {@link #firstNodeId(int) the first node} on
     * that level.
     */
    List<Promotion<K>> promotions() {
        return promotions;
    }

    /**
     * @return the node at the top of what has been built, or {@link TreeNodeUtil#NO_NODE_FLAG} if nothing has.
     */
    long topNodeId() {
        return internalLevels.isEmpty() ? leafId : internalLevels.getLast().nodeId;
    }

    private void mergeWithLast(K key, V value, ValueMerger<K, V> valueMerger) throws IOException {
        int pos = leafKeyCount - 1;
        leafNode.valueAt(leafCursor, lastValue, pos, cursorContext);
        ValueMerger.MergeResult result;
        if (lastValue.deleted) {
            result = ValueMerger.MergeResult.REPLACED;
        } else {
            result = valueMerger.merge(lastKey, key, lastValue.value, value);
        }
        switch (result) {
            case UNCHANGED -> {}
            case REPLACED, MERGED -> {
                V mergedValue = result == ValueMerger.MergeResult.REPLACED ? value : lastValue.value;
                leafNode.validateKeyValueSize(key, mergedValue);
                broken = true;
                boolean replaced = leafNode.setValueAt(
                        leafCursor,
                        mergedValue,
                        pos,
                        leafKeyCount,
                        cursorContext,
                        stableGeneration,
                        unstableGeneration);
                if (!replaced) {
                    leafKeyCount = leafNode.removeKeyValueAt(
                            leafCursor, pos, leafKeyCount, stableGeneration, unstableGeneration, cursorContext);
                    TreeNodeUtil.setKeyCount(leafCursor, leafKeyCount);
                    if (leafKeyCount == 0) {
                        insertKeyValue(key, mergedValue);
                    } else {
                        leafNode.keyAt(leafCursor, lastKey, leafKeyCount - 1, cursorContext);
                        append(key, mergedValue);
                    }
                }

                checkOutOfBounds(leafCursor);
                broken = false;
            }
            case REMOVED ->
                throw new UnsupportedOperationException("A sorted load does not support removing entries by merging");
        }
    }

    private void append(K key, V value, ValueMerger<K, V> valueMerger) throws IOException {
        valueMerger.added(key, value);
        broken = true;
        boolean first = leafId == NO_NODE_FLAG;
        if (first) {
            leafId = reusedFirstLeafId != NO_NODE_FLAG ? reusedFirstLeafId : newLeafId();
            firstLeafId = leafId;
            TreeNodeUtil.goTo(leafCursor, "first leaf in sorted load", leafId);
            leafNode.initialize(leafCursor, layerType, stableGeneration, unstableGeneration);
            builtNodes.add(leafId);
            leafKeyCount = 0;
        }
        append(key, value);
        if (first) {
            layout.copyKey(lastKey, firstKey);
        }
        broken = false;
        checkOutOfBounds(leafCursor);
        valueMerger.completed();
    }

    private void append(K key, V value) throws IOException {
        if (appendFastPath
                && leafNode.tryAppendKeyValue(
                        leafCursor, key, value, leafKeyCount, stableGeneration, unstableGeneration, cursorContext)) {
            TreeNodeUtil.setKeyCount(leafCursor, ++leafKeyCount);
            layout.copyKeyAsStored(key, lastKey);
            return;
        }
        Overflow overflow = leafNode.overflow(leafCursor, leafKeyCount, key, value, cursorContext);
        if (overflow == Overflow.YES) {
            layout.minimalSplitter(lastKey, key, splitter);
            long left = leafId;
            long right = newLeafId();
            structureWriteLog.split(unstableGeneration, -1, left, right);
            // Initialized before it is linked, since readers can reach a reused first leaf
            TreeNodeUtil.goTo(leafCursor, "new leaf in sorted load", right);
            leafNode.initialize(leafCursor, layerType, stableGeneration, unstableGeneration);
            builtNodes.add(right);
            TreeNodeUtil.setLeftSibling(leafCursor, left, stableGeneration, unstableGeneration);
            TreeNodeUtil.goTo(leafCursor, "leaf in sorted load", left);
            TreeNodeUtil.setRightSibling(leafCursor, right, stableGeneration, unstableGeneration);
            TreeNodeUtil.goTo(leafCursor, "new leaf in sorted load", right);
            leafId = right;
            leafKeyCount = 0;
            addToInternalLevel(0, left, splitter, right);
        } else if (overflow == Overflow.NO_NEED_DEFRAG) {
            leafKeyCount =
                    leafNode.defragment(leafCursor, leafKeyCount, stableGeneration, unstableGeneration, cursorContext);
        }

        insertKeyValue(key, value);
        leafNode.keyAt(leafCursor, lastKey, leafKeyCount - 1, cursorContext);
    }

    private void insertKeyValue(K key, V value) throws IOException {
        leafNode.insertKeyValueAt(
                leafCursor,
                key,
                value,
                leafKeyCount,
                leafKeyCount,
                stableGeneration,
                unstableGeneration,
                cursorContext);
        TreeNodeUtil.setKeyCount(leafCursor, ++leafKeyCount);
    }

    /**
     * Appends {@code separator} with {@code rightChild} to the rightmost node on the given internal level, creating the
     * level with {@code leftChild} as its first child if it does not exist yet. Level 0 is the one right above the leaves.
     */
    void addToInternalLevel(int level, long leftChild, K separator, long rightChild) throws IOException {
        if (level == maxInternalLevels) {
            promotions.add(new Promotion<>(layout.copyKey(separator), rightChild));
            return;
        }
        InternalLevel internal =
                level == internalLevels.size() ? newInternalLevel(leftChild) : internalLevels.get(level);

        PageCursor cursor = internal.cursor;
        Overflow overflow = internalNode.overflow(cursor, internal.keyCount, separator);
        if (overflow == Overflow.YES) {
            long left = internal.nodeId;
            long right = acquireNewId(cursor);
            structureWriteLog.split(unstableGeneration, -1, left, right);
            TreeNodeUtil.setRightSibling(cursor, right, stableGeneration, unstableGeneration);
            TreeNodeUtil.goTo(cursor, "new internal node in sorted load", right);
            internalNode.initialize(cursor, layerType, stableGeneration, unstableGeneration);
            builtNodes.add(right);
            TreeNodeUtil.setLeftSibling(cursor, left, stableGeneration, unstableGeneration);
            internalNode.setChildAt(cursor, rightChild, 0, stableGeneration, unstableGeneration);
            internal.nodeId = right;
            internal.keyCount = 0;
            checkOutOfBounds(cursor);
            addToInternalLevel(level + 1, left, separator, right);
            return;
        }
        if (overflow == Overflow.NO_NEED_DEFRAG) {
            internalNode.defragment(cursor, internal.keyCount);
        }
        internalNode.insertKeyAndRightChildAt(
                cursor,
                separator,
                rightChild,
                internal.keyCount,
                internal.keyCount,
                stableGeneration,
                unstableGeneration,
                cursorContext);
        internal.keyCount++;
        TreeNodeUtil.setKeyCount(cursor, internal.keyCount);
        checkOutOfBounds(cursor);
    }

    /**
     * Creates the next internal level with a single node which has {@code firstChild} as its only child.
     */
    void startInternalLevel(long firstChild) throws IOException {
        newInternalLevel(firstChild);
    }

    private InternalLevel newInternalLevel(long firstChild) throws IOException {
        InternalLevel internal = new InternalLevel(pagedFile.io(0L /*ignored*/, cursorFlags, cursorContext));
        internalLevels.add(internal);
        internal.nodeId = acquireNewId(internal.cursor);
        internal.firstNodeId = internal.nodeId;
        structureWriteLog.growTree(unstableGeneration, internal.nodeId);
        TreeNodeUtil.goTo(internal.cursor, "new level in sorted load", internal.nodeId);
        internalNode.initialize(internal.cursor, layerType, stableGeneration, unstableGeneration);
        builtNodes.add(internal.nodeId);
        internalNode.setChildAt(internal.cursor, firstChild, 0, stableGeneration, unstableGeneration);
        monitor.treeGrowth();
        return internal;
    }

    /**
     * Continues the given internal level from an existing node with {@code keyCount} keys, built by another builder, which
     * becomes its rightmost node. The level is created if it does not exist yet.
     */
    void continueInternalLevel(int level, long nodeId, int keyCount) throws IOException {
        InternalLevel internal;
        if (level == internalLevels.size()) {
            internal = new InternalLevel(pagedFile.io(0L /*ignored*/, cursorFlags, cursorContext));
            internalLevels.add(internal);
            internal.firstNodeId = nodeId;
        } else {
            internal = internalLevels.get(level);
        }
        internal.nodeId = nodeId;
        internal.keyCount = keyCount;
        TreeNodeUtil.goTo(internal.cursor, "continued level in sorted load", nodeId);
    }

    /**
     * Makes {@code left} and {@code right}, two nodes on the same level, siblings of each other.
     */
    void linkLeaves(long left, long right) throws IOException {
        TreeNodeUtil.goTo(leafCursor, "left sibling in sorted load", left);
        TreeNodeUtil.setRightSibling(leafCursor, right, stableGeneration, unstableGeneration);
        TreeNodeUtil.goTo(leafCursor, "right sibling in sorted load", right);
        TreeNodeUtil.setLeftSibling(leafCursor, left, stableGeneration, unstableGeneration);
    }

    private long newLeafId() throws IOException {
        return acquireNewId(leafCursor);
    }

    private long acquireNewId(PageCursor cursor) throws IOException {
        return freeList.acquireNewId(stableGeneration, CursorCreator.bind(cursor), cursorContext);
    }

    /**
     * Returns the nodes this builder initialized, and the offload pages of their keys, to the free list, for when what it
     * built is not going to be published. Nothing else refers to them, since they were acquired in the unstable
     * generation and never made reachable. A node which was acquired but not yet initialized is left, rather than read
     * as whatever it held before. A reused first leaf is emptied instead.
     */
    void releaseBuiltNodes() throws IOException {
        // cursorFlags could have PF_EAGER_FLUSH set - which we _don't_ want to pass thru to freeList.releaseId
        try (PageCursor cursor = pagedFile.io(0L /*ignored*/, PF_SHARED_WRITE_LOCK, cursorContext)) {
            CursorCreator releasingCursorCreator = CursorCreator.bind(cursor);
            MutableLongList offloadIds = LongLists.mutable.empty();
            while (!builtNodes.isEmpty()) {
                long id = builtNodes.getLast();
                TreeNodeUtil.goTo(cursor, "node of an unpublished sorted load", id);
                SharedNodeBehaviour<K> node = TreeNodeUtil.isLeaf(cursor) ? leafNode : internalNode;
                int keyCount = TreeNodeUtil.keyCount(cursor);
                offloadIds.clear();
                for (int pos = 0; pos < keyCount; pos++) {
                    long offloadId = node.offloadIdAt(cursor, pos);
                    if (offloadId != TreeNodeUtil.NO_OFFLOAD_ID) {
                        offloadIds.add(offloadId);
                    }
                }
                if (id == reusedFirstLeafId) {
                    leafNode.initialize(cursor, layerType, stableGeneration, unstableGeneration);
                }
                for (int i = 0; i < offloadIds.size(); i++) {
                    release(offloadIds.get(i), releasingCursorCreator);
                }
                if (id != reusedFirstLeafId) {
                    release(id, releasingCursorCreator);
                }
                builtNodes.removeAtIndex(builtNodes.size() - 1);
            }
        }
    }

    private void release(long id, CursorCreator cursorCreator) throws IOException {
        structureWriteLog.addToFreelist(unstableGeneration, id);
        freeList.releaseId(stableGeneration, unstableGeneration, id, cursorCreator);
    }

    @Override
    public void close() {
        List<AutoCloseable> cursors = new ArrayList<>();
        if (leafCursor != null) {
            cursors.add(leafCursor);
            leafCursor = null;
        }
        for (InternalLevel level : internalLevels) {
            if (level.cursor != null) {
                cursors.add(level.cursor);
                level.cursor = null;
            }
        }
        IOUtils.closeAllUnchecked(cursors);
    }

    @Override
    public String toString() {
        return format(
                "%s[firstLeaf:%d, leaf:%d, levels:%d]",
                getClass().getSimpleName(), firstLeafId, leafId, internalLevels.size() + 1);
    }

    record Promotion<K>(K separator, long rightChild) {}

    private static class InternalLevel {
        private PageCursor cursor;
        private long firstNodeId;
        private long nodeId;
        private int keyCount;

        InternalLevel(PageCursor cursor) {
            this.cursor = cursor;
        }
    }
}
