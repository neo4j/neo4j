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
package org.neo4j.internal.blockformat.importer.parsers;

import static org.neo4j.importing.sleipnir.csv.CsvStream.TARGET_ENCODING;
import static org.neo4j.internal.helpers.Numbers.getOverflowMessage;

import java.nio.ByteBuffer;
import org.neo4j.internal.blockformat.importer.exceptions.NotParsableValueException;
import org.neo4j.string.UTF8;

public final class LongParser {

    private LongParser() {}

    /**
     * Parse a long value from the given buffer, between the given offsets.
     * The value can be optionally preceded and/or followed by whitespace, and can be optionally preceded by a minus
     * sign to indicate a negative value. If the value is not a valid long, a {@link NotParsableValueException} is
     * thrown.
     *
     * @param buffer the UTF-8 encoded buffer containing the value to parse.
     * @param offsetStart the offset in the buffer where the value starts (inclusive).
     * @param offsetEnd the offset in the buffer where the value ends (exclusive).
     * @return the parsed long value.
     * @throws NotParsableValueException if the bytes do not represent a valid long, or the value overflows.
     */
    public static long parse(ByteBuffer buffer, int offsetStart, int offsetEnd) throws NotParsableValueException {
        offsetStart = UTF8.ltrim(buffer, offsetStart, offsetEnd);
        offsetEnd = UTF8.rtrim(buffer, offsetStart, offsetEnd);

        int remainingLength = offsetEnd - offsetStart;
        int numberOffset = offsetStart;

        var unitFactor = 1;
        if (remainingLength > 0 && buffer.get(numberOffset) == '-') {
            unitFactor = -1;
            numberOffset++;
            remainingLength--;
        }

        if (remainingLength < 1) {
            throw new NotParsableValueException("Not an integer: \""
                    + TARGET_ENCODING.decode(buffer.slice(offsetStart, offsetEnd - offsetStart)) + "\"");
        }

        // Leading zeros can be ignored
        while (remainingLength > 0 && buffer.get(numberOffset) == '0') {
            numberOffset++;
            remainingLength--;
        }

        // Mirrors the digit-accumulation half of Long.parseLong, reading digits straight from the buffer: accumulate
        // into the negative range so Long.MIN_VALUE stays representable, bounds checking each digit before applying it.
        // Without that, a magnitude past Long.MAX_VALUE wraps around and can keep the expected sign, e.g. 2^64 + 5
        // would parse as 5.
        long limit = unitFactor == 1 ? -Long.MAX_VALUE : Long.MIN_VALUE;
        long multmin = limit / 10;
        long result = 0;
        for (int i = 0; i < remainingLength; i++) {
            int digit = digit(buffer, numberOffset + i, offsetStart, offsetEnd);
            // Catching this before the multiply: result * 10 would itself overflow.
            if (result < multmin) {
                throw overflow(buffer, offsetStart, offsetEnd);
            }
            result *= 10;
            // The next digit would push the magnitude past the limit.
            if (result < limit + digit) {
                throw overflow(buffer, offsetStart, offsetEnd);
            }
            result -= digit;
        }
        return unitFactor == 1 ? -result : result;
    }

    private static NotParsableValueException overflow(ByteBuffer buffer, int offsetStart, int offsetEnd) {
        return new NotParsableValueException(getOverflowMessage(
                TARGET_ENCODING
                        .decode(buffer.slice(offsetStart, offsetEnd - offsetStart))
                        .toString(),
                "long"));
    }

    private static int digit(ByteBuffer buffer, int index, int offsetStart, int offsetEnd)
            throws NotParsableValueException {
        int a = (buffer.get(index) & 0xff) - '0';
        if (a < 0 || a > 9) {
            throw new NotParsableValueException("Not an integer: \""
                    + TARGET_ENCODING.decode(buffer.slice(offsetStart, offsetEnd - offsetStart)) + "\"");
        }
        return a;
    }
}
