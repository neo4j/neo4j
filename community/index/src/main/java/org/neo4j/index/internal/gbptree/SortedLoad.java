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
import org.neo4j.io.pagecache.context.CursorContext;

/**
 * Builds an empty tree bottom-up from a number of contiguous key ranges, each written in ascending key order by its own
 * {@link #rangeWriter(int, CursorContext) range writer}, possibly concurrently from different threads. Every key of a
 * range must be lower than every key of the ranges after it. Each range writer behaves like a
 * {@link DataTree#W_SORTED_LOAD} writer, except that nothing becomes visible when it is closed: when all range writers
 * are closed, {@link #publish()} joins the ranges into one tree and makes it visible. Without a successful {@link #publish()}
 * nothing that was written becomes visible.
 * <p>
 * The load is the only writer of the tree from when it is opened until it is {@link #close() closed}, which has to be
 * done by the thread that opened it.
 */
public interface SortedLoad<KEY, VALUE> extends AutoCloseable {
    /**
     * @param range the range to write, from 0 up to, but not including, the number of ranges the load was opened with.
     * Every range can be written once, by one thread.
     * @param cursorContext page cursor context for the thread writing the range.
     * @return a writer which only adds entries, in ascending key order. It is to be closed by the thread writing the range.
     */
    Writer<KEY, VALUE> rangeWriter(int range, CursorContext cursorContext) throws IOException;

    /**
     * Joins the written ranges into one tree and makes it visible. All range writers which were opened must have been closed
     * without failing, ranges which were never opened count as empty.
     *
     * @throws IllegalStateException if a range writer is still open or failed.
     * @throws IllegalArgumentException if the keys of a range are not all lower than those of the ranges after it.
     */
    void publish() throws IOException;

    @Override
    void close();
}
