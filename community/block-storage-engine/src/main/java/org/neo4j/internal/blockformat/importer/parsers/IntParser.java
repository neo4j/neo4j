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

import static org.neo4j.internal.helpers.Numbers.getOverflowMessage;

import java.nio.ByteBuffer;
import org.neo4j.internal.blockformat.importer.exceptions.NotParsableValueException;

public final class IntParser {
    private IntParser() {}
    /**
     * Parse an int value from the given buffer between the given offsets.
     * Delegates to {@link LongParser} and validates the result fits in int range.
     *
     * @throws NotParsableValueException if the bytes do not represent a valid integer, or the value overflows
     */
    public static int parse(ByteBuffer buffer, int offsetStart, int offsetEnd) throws NotParsableValueException {
        long value = LongParser.parse(buffer, offsetStart, offsetEnd);
        try {
            return Math.toIntExact(value);
        } catch (ArithmeticException e) {
            throw new NotParsableValueException(getOverflowMessage(String.valueOf(value), "int"), e);
        }
    }
}
