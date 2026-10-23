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

/**
 * Emits raw 64-bit masks per 64-byte block - one for field separators, one for line endings - instead of
 * expanding them into individual offsets.
 * <p>
 * {@code extractIndexes} dominates the offset-emitting scan loop: at the ~9 separators per block that real
 * node data produces it stores eight offsets unconditionally and another eight whenever {@code cnt > 8},
 * moving roughly one output byte per input byte. Two masks move 16 bytes per 64 and remove that coin-flip
 * branch, measured at five times the offset-emitting form. The tzcnt walk is relocated rather than removed:
 * whoever consumes a mask still has to expand it, but does so on another core, and the offsets array is
 * never written on one thread and read back on another.
 * <p>
 * Separators and line endings are kept apart because that is what a consumer needs. A single merged mask
 * forces it to infer row boundaries from column arity, which only holds for fixed-arity rows with no quoted
 * newlines. The merged form measured ~11-14% faster; the second mask is worth that.
 * <p>
 * Output is interleaved per block as {@code [separators, lineEndings]}. Requires native 512-bit vectors;
 * {@link org.neo4j.importing.sleipnir.csv.SWARDualBitmaskCsvStream} is the fallback everywhere else.
 */
public class SIMD512DualBitmaskCsvStream extends DualBitmaskCsvStream {
    private static final VectorSpecies<Byte> SIMD64 = ByteVector.SPECIES_512;

    public SIMD512DualBitmaskCsvStream(Dialect dialect) {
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
     * The arithmetic is {@link org.neo4j.importing.sleipnir.csv.SWARCsvStream#inStringBitmask}'s, spelled out
     * here because holding that state in fields costs this loop about a third of its throughput. The contract
     * tests hold both to one reference over thousands of random inputs.
     *
     * @return the number of masks written.
     */
    private int scanBlocks(MemorySegment memorySegment, int limit, long[] destination) {
        ByteVector separatorNeedle = ByteVector.broadcast(SIMD64, separatorCharacter);
        ByteVector quoteNeedle = ByteVector.broadcast(SIMD64, quoteCharacter);
        ByteVector newLineNeedle = ByteVector.broadcast(SIMD64, NEW_LINE_CHARACTER);
        ByteVector escapeNeedle = ByteVector.broadcast(SIMD64, ESCAPE_CHARACTER);
        boolean escaping = legacyStyleEscape;

        long carry = prevIterInsideQuote;
        long backward = previousJustifiesQuote ? 1 : 0;
        int cursor = 0;

        for (int offset = 0; offset < limit; offset += 64) {
            ByteVector block = ByteVector.fromMemorySegment(SIMD64, memorySegment, offset, ByteOrder.LITTLE_ENDIAN);

            long separator = block.eq(separatorNeedle).toLong();
            long end = block.eq(newLineNeedle).toLong();
            long quote = block.eq(quoteNeedle).toLong();

            long candidates = quote;
            if (escaping) {
                candidates = quote & ~nextEscapedBitmask(block.eq(escapeNeedle).toLong());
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
}
