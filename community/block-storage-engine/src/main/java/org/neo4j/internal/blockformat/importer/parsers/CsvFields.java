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

import java.nio.ByteBuffer;
import org.neo4j.string.UTF8;

public final class CsvFields {

    private CsvFields() {}

    /**
     * Return the start offset, inside {@code buffer}, between {@code offsetStart} and {@code offsetEnd}, where the
     * field's value begins, after trimming whitespace if {@code trimStrings} is {@code true}.
     *
     * @param trimStrings the {@link org.neo4j.csv.reader.Configuration#trimStrings()} setting of the import.
     * @return the offset, at or after {@code offsetStart}, where the field's value begins.
     */
    public static int valueStart(ByteBuffer buffer, int offsetStart, int offsetEnd, boolean trimStrings) {
        return trimStrings ? UTF8.ltrim(buffer, offsetStart, offsetEnd) : offsetStart;
    }

    /**
     * Returns the end offset, inside {@code buffer}, between {@code offsetStart} and {@code offsetEnd}, where the
     * field's value ends, after trimming whitespace if {@code trimStrings} is {@code true}.
     *
     * @param offsetStart must be the return value of {@link #valueStart} for the same field.
     * @param trimStrings the {@link org.neo4j.csv.reader.Configuration#trimStrings()} setting of the import.
     * @return the offset, at or before {@code offsetEnd}, where the field's value ends.
     */
    public static int valueEnd(ByteBuffer buffer, int offsetStart, int offsetEnd, boolean trimStrings) {
        if (trimStrings) {
            return UTF8.rtrim(buffer, offsetStart, offsetEnd);
        }
        // For our lovely Windows users:
        // Even when we're not trimming, exclude '\r'
        return offsetStart < offsetEnd && buffer.get(offsetEnd - 1) == '\r' ? offsetEnd - 1 : offsetEnd;
    }

    /**
     * Whether a field holds no value between its boundaries, quotes excluded.
     *
     * @param quoteChar the {@link org.neo4j.csv.reader.Configuration#quotationCharacter()} of the import.
     * @param trimStrings the {@link org.neo4j.csv.reader.Configuration#trimStrings()} setting of the import.
     */
    public static boolean hasNoValue(
            ByteBuffer buffer, int offsetStart, int offsetEnd, char quoteChar, boolean trimStrings) {
        offsetStart = valueStart(buffer, offsetStart, offsetEnd, trimStrings);
        offsetEnd = valueEnd(buffer, offsetStart, offsetEnd, trimStrings);
        if (offsetStart == offsetEnd) {
            return true;
        }
        return offsetEnd - offsetStart == 2
                && buffer.get(offsetStart) == quoteChar
                && buffer.get(offsetEnd - 1) == quoteChar;
    }
}
