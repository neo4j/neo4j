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

import java.io.IOException;
import org.neo4j.io.pagecache.PageCursor;
import org.neo4j.io.pagecache.context.CursorContext;

public interface LeafNodeBehaviour<KEY, VALUE> extends SharedNodeBehaviour<KEY> {
    void initialize(PageCursor cursor, byte layerType, long stableGeneration, long unstableGeneration);

    void keyValueAt(PageCursor cursor, KEY intoKey, ValueHolder<VALUE> intoValue, int pos, CursorContext cursorContext)
            throws IOException;

    /**
     * Reads key and only the deleted-state of the value visible (as dictated by the cursorContext), not the value.
     */
    void keyAndValueDeletedStateAt(
            PageCursor cursor, KEY intoKey, ValueHolder<VALUE> intoValue, int pos, CursorContext cursorContext)
            throws IOException;

    void insertKeyValueAt(
            PageCursor cursor,
            KEY key,
            VALUE value,
            int pos,
            int keyCount,
            long stableGeneration,
            long unstableGeneration,
            CursorContext cursorContext)
            throws IOException;

    int removeKeyValueAt(
            PageCursor cursor,
            int pos,
            int keyCount,
            long stableGeneration,
            long unstableGeneration,
            CursorContext cursorContext)
            throws IOException;

    ValueHolder<VALUE> valueAt(PageCursor cursor, ValueHolder<VALUE> into, int pos, CursorContext cursorContext)
            throws IOException;

    boolean setValueAt(
            PageCursor cursor,
            VALUE value,
            int pos,
            int keyCount,
            CursorContext cursorContext,
            long stableGeneration,
            long unstableGeneration)
            throws IOException;

    int keyValueSizeCap();

    int inlineKeyValueSizeCap();

    void validateKeyValueSize(KEY key, VALUE value);

    int maxKeyCount();

    Overflow overflow(PageCursor cursor, int currentKeyCount, KEY newKey, VALUE newValue, CursorContext cursorContext)
            throws IOException;

    /**
     * Like {@link #insertKeyValueAt} at position {@code keyCount}, but only if {@link #overflow} would answer
     * {@link Overflow#NO}. The key count is not updated.
     *
     * @return whether the key and value were inserted. If not, the leaf is unchanged.
     */
    boolean tryAppendKeyValue(
            PageCursor cursor,
            KEY key,
            VALUE value,
            int keyCount,
            long stableGeneration,
            long unstableGeneration,
            CursorContext cursorContext)
            throws IOException;

    /**
     * @return whether the append fast path may be used.
     */
    boolean supportsAppendFastPath();

    @Override
    int availableSpace(PageCursor cursor, int currentKeyCount);

    int underflowThreshold();

    /**
     * returns new key count after defragment
     */
    int defragment(
            PageCursor cursor,
            int keyCount,
            long stableGeneration,
            long unstableGeneration,
            CursorContext cursorContext)
            throws IOException;

    boolean underflow(PageCursor cursor, int keyCount);

    int canRebalance(PageCursor leftCursor, int leftKeyCount, PageCursor rightCursor, int rightKeyCount);

    boolean canMerge(PageCursor leftCursor, int leftKeyCount, PageCursor rightCursor, int rightKeyCount);

    int findSplitterForInsert(
            PageCursor cursor,
            int keyCount,
            KEY newKey,
            VALUE newValue,
            int insertPos,
            KEY newSplitter,
            double ratioToKeepInLeftOnSplit,
            CursorContext cursorContext);

    int findSplitterForUpdate(
            PageCursor cursor,
            int keyCount,
            KEY key,
            VALUE newValue,
            VALUE oldValue,
            int replacePos,
            KEY newSplitter,
            CursorContext cursorContext);

    void doSplitAndInsert(
            PageCursor leftCursor,
            int leftKeyCount,
            PageCursor rightCursor,
            int insertPos,
            KEY newKey,
            VALUE newValue,
            int splitPos,
            long stableGeneration,
            long unstableGeneration,
            CursorContext cursorContext)
            throws IOException;

    void doSplitAndUpdate(
            PageCursor leftCursor,
            PageCursor rightCursor,
            int keyCount,
            int splitPos,
            int updatePos,
            VALUE newValue,
            long stableGeneration,
            long unstableGeneration,
            CursorContext cursorContext)
            throws IOException;

    void moveKeyValuesFromLeftToRight(
            PageCursor leftCursor,
            int leftKeyCount,
            PageCursor rightCursor,
            int rightKeyCount,
            int fromPosInLeftNode,
            long stableGeneration,
            long unstableGeneration,
            CursorContext cursorContext)
            throws IOException;

    void copyKeyValuesFromLeftToRight(
            PageCursor leftCursor,
            int leftKeyCount,
            PageCursor rightCursor,
            int rightKeyCount,
            long stableGeneration,
            long unstableGeneration,
            CursorContext cursorContext)
            throws IOException;

    int totalSpaceOfKeyValue(KEY key, VALUE value);

    /**
     * Total space that will be freed in the leaf if that pair is removed
     */
    default int totalSpaceRemovedOfKeyValue(KEY key, VALUE value) {
        return totalSpaceOfKeyValue(key, value);
    }

    void printNode(
            PageCursor cursor,
            boolean includeValue,
            boolean includeAllocSpace,
            long stableGeneration,
            long unstableGeneration,
            CursorContext cursorContext);

    String checkMetaConsistency(PageCursor cursor);

    <ROOT_KEY> void deepVisitValue(PageCursor cursor, int pos, GBPTreeVisitor<ROOT_KEY, KEY, VALUE> visitor)
            throws IOException;

    boolean reasonableKeyCount(int keyCount);
}
