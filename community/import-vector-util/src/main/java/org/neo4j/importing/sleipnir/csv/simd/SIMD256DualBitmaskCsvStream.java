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

import static org.neo4j.importing.sleipnir.csv.SWARUtil.prefixXor;

import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import jdk.incubator.vector.ByteVector;
import jdk.incubator.vector.VectorSpecies;
import org.neo4j.importing.sleipnir.csv.Dialect;
import org.neo4j.importing.sleipnir.csv.DualBitmaskCsvStream;

public class SIMD256DualBitmaskCsvStream extends DualBitmaskCsvStream {
    private static final VectorSpecies<Byte> SIMD32 = ByteVector.SPECIES_256;

    public SIMD256DualBitmaskCsvStream(Dialect dialect) {
        super(dialect);
    }

    @Override
    public int indexBitmasks(ByteBuffer buffer, long[] destination) {
        // From index 0, as every scalar path reads it: ofBuffer would start the segment at the position.
        MemorySegment memorySegment = MemorySegment.ofBuffer(buffer.position(0));
        int size = (int) memorySegment.byteSize();
        int tail = size & (Long.SIZE - 1);
        int limit = size - tail;

        int cursor = scanBlocks(memorySegment, limit, destination);
        if (tail != 0) {
            cursor = tailMasks(buffer, limit, tail, destination, cursor);
        }

        scanned(buffer);
        setRowCount(countRows(destination, cursor));
        return cursor;
    }

    /**
     * The hot loop, kept to itself and kept small: everything carried between blocks is a local, and the rows
     * are counted afterwards by {@link #countRows} rather than here.
     * <p>
     * The arithmetic is {@link SIMD512DualBitmaskCsvStream}'s, block for block; only how a block's masks are
     * read differs.
     *
     * @return the number of masks written.
     */
    private int scanBlocks(MemorySegment memorySegment, int limit, long[] destination) {
        ByteVector separatorNeedle = ByteVector.broadcast(SIMD32, separatorCharacter);
        ByteVector quoteNeedle = ByteVector.broadcast(SIMD32, quoteCharacter);
        ByteVector newLineNeedle = ByteVector.broadcast(SIMD32, NEW_LINE_CHARACTER);
        ByteVector escapeNeedle = ByteVector.broadcast(SIMD32, ESCAPE_CHARACTER);
        boolean escaping = legacyStyleEscape;

        long carry = prevIterInsideQuote;
        long backward = previousJustifiesQuote ? 1 : 0;
        int cursor = 0;

        for (int offset = 0; offset < limit; offset += 64) {
            ByteVector lo = ByteVector.fromMemorySegment(SIMD32, memorySegment, offset, ByteOrder.LITTLE_ENDIAN);
            ByteVector hi = ByteVector.fromMemorySegment(SIMD32, memorySegment, offset + 32, ByteOrder.LITTLE_ENDIAN);

            long separator = mask(lo, hi, separatorNeedle);
            long end = mask(lo, hi, newLineNeedle);
            long quote = mask(lo, hi, quoteNeedle);

            long candidates = quote;
            if (escaping) {
                candidates = quote & ~nextEscapedBitmask(mask(lo, hi, escapeNeedle));
            }

            long delimiters = separator | end;
            long quoted = prefixXor(candidates) ^ carry;
            long unjustified = candidates & ~(((candidates | delimiters) << 1) | backward);
            long counted = candidates;
            if ((unjustified & ~(quoted ^ candidates)) != 0) {
                counted = countedQuotes(candidates, unjustified, carry);
                quoted = prefixXor(counted) ^ carry;
            }
            carry = quoted >> 63;
            backward = (delimiters | counted) >>> 63;

            long outsideString = ~quoted;
            destination[cursor++] = separator & outsideString;
            destination[cursor++] = end & outsideString;
        }

        prevIterInsideQuote = carry;
        // backward already holds the last block's answer, and the value the caller set if no block ran.
        previousJustifiesQuote = backward != 0;
        return cursor;
    }

    private static long mask(ByteVector lo, ByteVector hi, ByteVector needle) {
        return lo.eq(needle).toLong() | (hi.eq(needle).toLong() << 32);
    }
}
