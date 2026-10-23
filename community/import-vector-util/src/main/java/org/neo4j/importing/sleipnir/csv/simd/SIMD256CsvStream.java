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
package org.neo4j.importing.sleipnir.csv.simd;

import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import jdk.incubator.vector.ByteVector;
import jdk.incubator.vector.VectorSpecies;
import org.neo4j.importing.sleipnir.csv.Dialect;
import org.neo4j.importing.sleipnir.csv.SWARCsvStream;

public class SIMD256CsvStream extends SWARCsvStream {
    private static final VectorSpecies<Byte> SIMD32 = ByteVector.SPECIES_256;

    public SIMD256CsvStream(Dialect dialect) {
        super(dialect);
    }

    @Override
    public int indexSeparators(ByteBuffer buffer, int baseOffset, int[] destination) {
        // From index 0, as every scalar path reads it: ofBuffer would start the segment at the position.
        MemorySegment memorySegment = MemorySegment.ofBuffer(buffer.position(0));
        // Held as locals rather than fields - vector values in fields are liable to be boxed.
        ByteVector separatorNeedle = ByteVector.broadcast(SIMD32, separatorCharacter);
        ByteVector quoteNeedle = ByteVector.broadcast(SIMD32, quoteCharacter);
        ByteVector newLineNeedle = ByteVector.broadcast(SIMD32, NEW_LINE_CHARACTER);
        ByteVector escapeNeedle = ByteVector.broadcast(SIMD32, ESCAPE_CHARACTER);

        int indexCursor = 0; // Current append index to the "offsets" array

        int size = (int) memorySegment.byteSize();
        int tail = size & (Long.SIZE - 1);
        int limit = size - tail;
        int offset = 0;
        while (offset < limit) {
            ByteVector lo = ByteVector.fromMemorySegment(SIMD32, memorySegment, offset, ByteOrder.LITTLE_ENDIAN);
            ByteVector hi = ByteVector.fromMemorySegment(SIMD32, memorySegment, offset + 32, ByteOrder.LITTLE_ENDIAN);

            long separator = getMask(lo, hi, separatorNeedle);
            long end = getMask(lo, hi, newLineNeedle);
            long quote = getMask(lo, hi, quoteNeedle);

            long escapedCharacters = 0;
            if (legacyStyleEscape) {
                long escape = getMask(lo, hi, escapeNeedle);
                escapedCharacters = nextEscapedBitmask(escape);
            }

            long inString = inStringBitmask(quote, escapedCharacters, separator | end);
            long index = (end | separator) & ~inString;
            indexCursor = extractIndexes(destination, indexCursor, baseOffset + offset, index);

            offset += 64;
        }

        buffer.position(limit);
        return processTail(buffer, baseOffset, indexCursor, destination);
    }

    private static long getMask(ByteVector lo, ByteVector hi, ByteVector needle) {
        return lo.eq(needle).toLong() | (hi.eq(needle).toLong() << 32);
    }
}
