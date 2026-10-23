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

import static java.lang.Long.numberOfTrailingZeros;
import static org.neo4j.importing.sleipnir.csv.SWARUtil.eqMask;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * Finds the offsets of the field separators and line endings outside quoted fields, using
 * SIMD-within-a-register.
 */
public class SWARCsvStream extends AbstractCsvStream implements OffsetCsvStream {
    public SWARCsvStream(Dialect dialect) {
        super(dialect);
    }

    @Override
    public int indexSeparators(ByteBuffer buffer, int baseOffset, int[] destination) {
        assert buffer.order() == ByteOrder.LITTLE_ENDIAN;

        int indexCursor = 0; // Current append index to the "offsets" array

        // Align to 64 byte iterations
        int tail = buffer.limit() & (Long.SIZE - 1);
        int limit = buffer.limit() - tail;
        int offset = 0;
        while (offset < limit) {
            long l0 = buffer.getLong(offset);
            long l1 = buffer.getLong(offset + 8);
            long l2 = buffer.getLong(offset + 16);
            long l3 = buffer.getLong(offset + 24);
            long l4 = buffer.getLong(offset + 32);
            long l5 = buffer.getLong(offset + 40);
            long l6 = buffer.getLong(offset + 48);
            long l7 = buffer.getLong(offset + 56);

            long separator = eqMask(separatorCharacterNeedle, l0, l1, l2, l3, l4, l5, l6, l7);
            long end = eqMask(NEW_LINE_NEEDLE, l0, l1, l2, l3, l4, l5, l6, l7);
            long quote = eqMask(quoteCharacterNeedle, l0, l1, l2, l3, l4, l5, l6, l7);

            long escapedCharacters = 0;
            if (legacyStyleEscape) {
                long escape = eqMask(ESCAPE_NEEDLE, l0, l1, l2, l3, l4, l5, l6, l7);
                escapedCharacters = nextEscapedBitmask(escape);
            }

            long delimiters = separator | end;
            long inString = inStringBitmask(quote, escapedCharacters, delimiters);
            long index = delimiters & ~inString;
            indexCursor = extractIndexes(destination, indexCursor, baseOffset + offset, index);
            offset += 64;
        }

        buffer.position(limit);
        indexCursor = processTail(buffer, baseOffset, indexCursor, destination);

        return indexCursor;
    }

    protected int processTail(ByteBuffer buffer, int baseOffset, int indexCursor, int[] destination) {
        for (int position = buffer.position(); position < buffer.limit(); position++) {
            if (step(buffer, position) != NOTHING) {
                destination[indexCursor++] = baseOffset + position;
            }
        }
        scanned(buffer);
        return indexCursor;
    }

    /**
     * Extract all separators from the {@code bitmap} to the destination {@code indexes}.
     *
     * @param indexes array to insert the offsets to.
     * @param indexesCursor current insert-point in {@code indexes}.
     * @param offset current offset of chunk.
     * @param bitmask bitmask with all separators.
     * @return the next {@code indexesCursor} to use.
     */
    protected static int extractIndexes(int[] indexes, int indexesCursor, int offset, long bitmask) {
        int cnt = Long.bitCount(bitmask);
        int nextBase = indexesCursor + cnt;
        // Unrolled loop to avoid miss predicted branches
        indexes[indexesCursor] = offset + numberOfTrailingZeros(bitmask);
        bitmask &= bitmask - 1; // Clear lowest bit
        indexes[indexesCursor + 1] = offset + numberOfTrailingZeros(bitmask);
        bitmask &= bitmask - 1;
        indexes[indexesCursor + 2] = offset + numberOfTrailingZeros(bitmask);
        bitmask &= bitmask - 1;
        indexes[indexesCursor + 3] = offset + numberOfTrailingZeros(bitmask);
        bitmask &= bitmask - 1;
        indexes[indexesCursor + 4] = offset + numberOfTrailingZeros(bitmask);
        bitmask &= bitmask - 1;
        indexes[indexesCursor + 5] = offset + numberOfTrailingZeros(bitmask);
        bitmask &= bitmask - 1;
        indexes[indexesCursor + 6] = offset + numberOfTrailingZeros(bitmask);
        bitmask &= bitmask - 1;
        indexes[indexesCursor + 7] = offset + numberOfTrailingZeros(bitmask);
        bitmask &= bitmask - 1;
        if (cnt > 8) {
            indexes[indexesCursor + 8] = offset + numberOfTrailingZeros(bitmask);
            bitmask &= bitmask - 1;
            indexes[indexesCursor + 9] = offset + numberOfTrailingZeros(bitmask);
            bitmask &= bitmask - 1;
            indexes[indexesCursor + 10] = offset + numberOfTrailingZeros(bitmask);
            bitmask &= bitmask - 1;
            indexes[indexesCursor + 11] = offset + numberOfTrailingZeros(bitmask);
            bitmask &= bitmask - 1;
            indexes[indexesCursor + 12] = offset + numberOfTrailingZeros(bitmask);
            bitmask &= bitmask - 1;
            indexes[indexesCursor + 13] = offset + numberOfTrailingZeros(bitmask);
            bitmask &= bitmask - 1;
            indexes[indexesCursor + 14] = offset + numberOfTrailingZeros(bitmask);
            bitmask &= bitmask - 1;
            indexes[indexesCursor + 15] = offset + numberOfTrailingZeros(bitmask);
            bitmask &= bitmask - 1;
        }
        if (cnt > 16) {
            indexesCursor += 16;
            do {
                indexes[indexesCursor] = offset + numberOfTrailingZeros(bitmask);
                bitmask &= bitmask - 1;
                indexesCursor++;
            } while (bitmask != 0);
        }
        return nextBase;
    }
}
