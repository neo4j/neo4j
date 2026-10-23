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

/**
 * Everything a scan carries past the end of the input it was given, so that a scan of what follows - by this
 * stream or a fresh one, see {@link CsvStream#resetAt} - reads it as one scan over the whole would.
 *
 * @param insideQuotedField whether the input ended inside a quoted field.
 * @param nextByteEscaped whether the input ended with an escape character, so the next byte is escaped. Not
 * something {@code lastByte} can say: a backslash escapes only at the end of an odd run.
 * @param lastByteCountedQuote whether the last byte is a quote that counted, so a quote right after it is the
 * second half of a doubled pair. Not something {@code lastByte} can say: a stray quote is data.
 * @param lastByte the last byte of the input, or -1 if there was none. A quote's meaning depends on the byte
 * before it, so that byte is part of the state.
 */
public record ScanState(
        boolean insideQuotedField, boolean nextByteEscaped, boolean lastByteCountedQuote, int lastByte) {
    /** The state at the start of the input, which is also the start of a row. */
    public static final ScanState START = new ScanState(false, false, false, -1);

    public ScanState {
        if (lastByte < -1 || lastByte > 0xff) {
            throw new IllegalArgumentException("Not a byte: " + lastByte);
        }
    }
}
