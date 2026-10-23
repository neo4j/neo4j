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

/**
 * Emits field separators and line endings as two masks per 64-byte block, interleaved as
 * {@code [separators, lineEndings]}, so rows can be counted and found without assuming a column count.
 */
public abstract class DualBitmaskCsvStream extends AbstractCsvStream {
    private long rowCount;

    protected DualBitmaskCsvStream(Dialect dialect) {
        super(dialect);
        if (!strictQuotes) {
            // The vector dual streams inline the strict rule, so only strict can mean the same everywhere.
            throw new IllegalArgumentException("Dual-bitmask streams support only " + QuoteMode.STRICT + " quoting");
        }
    }

    /**
     * Writes two masks per 64-byte block, interleaved as {@code [separators, lineEndings]}: bit {@code i} of a
     * pair stands for byte {@code i} of its block, counted from buffer index 0. A trailing partial block gets a
     * final pair whose bits past the end of the input are clear.
     * <p>
     * Scans the buffer from index 0 to its limit, whatever its position, and leaves the position at the limit.
     *
     * @return the number of masks written, two per block.
     */
    public abstract int indexBitmasks(ByteBuffer buffer, long[] destination);

    /**
     * Rows the most recent {@link #indexBitmasks} call completed: the line endings it found outside quoted
     * fields. A final row without a line ending is not among them, since a stream cannot tell the end of the
     * input from the end of a chunk; the caller that knows the input ended counts that row itself.
     */
    public final long rowCount() {
        return rowCount;
    }

    /**
     * @return how large a {@code destination} array {@link #indexBitmasks} may need for an input of the given
     * length: two masks per 64 bytes, rounded up.
     */
    public final int destinationCapacityFor(int inputLength) {
        return 2 * (inputLength / 64 + 2);
    }

    protected final void setRowCount(long rowCount) {
        this.rowCount = rowCount;
    }

    /**
     * Counts rows in a second pass over the written masks.
     *
     * @param count number of masks written, i.e. what {@link #indexBitmasks} returns.
     */
    protected static long countRows(long[] masks, int count) {
        long rows = 0;
        for (int i = 1; i < count; i += 2) {
            rows += Long.bitCount(masks[i]);
        }
        return rows;
    }

    /**
     * Scalar pass over a trailing partial block, writing the separator mask then the line-ending mask. Bit
     * {@code i} of either corresponds to input byte {@code from + i}, so bits at or above {@code length} stay
     * clear and the caller needs the input length to know how many bits of the final pair are meaningful.
     *
     * @return the next {@code cursor} to use.
     */
    protected final int tailMasks(ByteBuffer buffer, int from, int length, long[] destination, int cursor) {
        long separators = 0;
        long lineEndings = 0;
        for (int i = 0; i < length; i++) {
            switch (step(buffer, from + i)) {
                case SEPARATOR -> separators |= 1L << i;
                case LINE_ENDING -> lineEndings |= 1L << i;
                default -> {}
            }
        }
        destination[cursor++] = separators;
        destination[cursor++] = lineEndings;
        return cursor;
    }
}
