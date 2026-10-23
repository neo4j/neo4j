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

import static org.neo4j.importing.sleipnir.csv.SWARUtil.eqMask;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * The dual-bitmask scan without the Vector API, for hosts without native vectors of at least 256 bits or a
 * JVM without {@code jdk.incubator.vector}.
 */
public class SWARDualBitmaskCsvStream extends DualBitmaskCsvStream {
    public SWARDualBitmaskCsvStream(Dialect dialect) {
        super(dialect);
    }

    @Override
    public int indexBitmasks(ByteBuffer buffer, long[] destination) {
        assert buffer.order() == ByteOrder.LITTLE_ENDIAN;

        int size = buffer.limit();
        int tail = size & (Long.SIZE - 1);
        int limit = size - tail;

        int cursor = 0;
        for (int offset = 0; offset < limit; offset += 64) {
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

            long outsideString = ~inStringBitmask(quote, escapedCharacters, separator | end);
            destination[cursor++] = separator & outsideString;
            destination[cursor++] = end & outsideString;
        }

        if (tail != 0) {
            cursor = tailMasks(buffer, limit, tail, destination, cursor);
        }

        scanned(buffer);
        setRowCount(countRows(destination, cursor));
        return cursor;
    }
}
