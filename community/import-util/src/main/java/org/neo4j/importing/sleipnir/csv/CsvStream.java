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
package org.neo4j.importing.sleipnir.csv;

import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;

/**
 * A scan for the field separators and line endings outside quoted fields, carrying its quote and escape state
 * from one call to the next. {@link OffsetCsvStream} writes what it finds as offsets, {@link DualBitmaskCsvStream}
 * as bitmasks.
 */
public interface CsvStream {

    Charset TARGET_ENCODING = StandardCharsets.UTF_8;

    /**
     * Called at end of stream to verify all state is correct.
     *
     * @throws IllegalStateException if there are unclosed quotes and unmatched escape.
     */
    void validateEnd();

    /**
     * Reset all internal state kept between scans.
     */
    void reset();

    /**
     * As {@link #reset()}, but for input that starts somewhere other than at the start of a row - which is
     * what scanning for a chunk boundary does, since where the row starts is the thing being looked for.
     *
     * @param state what a scan of the input before this one ended with: {@link #endState()} of whichever
     * stream scanned it.
     */
    void resetAt(ScanState state);

    /**
     * @return what the input scanned so far ended with, for {@link #resetAt} to continue from.
     */
    ScanState endState();

    /**
     * Scans forward for the start of a row: the byte after the first line ending that is not inside a quoted
     * field. Continues from this stream's current state, and leaves it as at the position returned.
     *
     * @param from offset to start looking at.
     * @return the offset just past that line ending, or -1 if the buffer ends before one is found.
     */
    int nextRowStart(ByteBuffer buffer, int from);
}
