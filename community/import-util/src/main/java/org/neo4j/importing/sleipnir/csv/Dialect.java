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

import java.util.Objects;

/**
 * The CSV syntax an input is written in - the three things every layer of the pipeline needs to agree on.
 * <p>
 * It travels as one value because agreement is the whole point: the scanner decides where fields end, the
 * header parser splits the first line, and the row cursor removes quotes, and any two of them disagreeing
 * about the quote character produces values that are wrong rather than an error that is visible.
 * <p>
 * The dialect is RFC 4180 with one deliberate departure: {@code legacyStyleEscape} enables backslash
 * escaping, and the scanner treats a backslash as escaping whatever byte follows it, wherever it appears.
 * Reproducing the old reader's narrower rule - a backslash is significant only inside a quoted field, and
 * only before a quote or another backslash - would put branches in a loop that runs at GiB/s.
 *
 * @param separator field separator.
 * @param quote quote character. A field is quoted when it both begins and ends with this.
 * @param legacyStyleEscape whether a backslash escapes the byte after it.
 * @param lineEnding how rows end. The scan reads both the same way; see {@link LineEnding}.
 * @param quoteMode which quotes are significant. {@link QuoteMode#STRICT} unless a caller says otherwise.
 */
public record Dialect(
        char separator, char quote, boolean legacyStyleEscape, LineEnding lineEnding, QuoteMode quoteMode) {
    public Dialect {
        Objects.requireNonNull(lineEnding);
        Objects.requireNonNull(quoteMode);
        ascii(separator, "separator");
        ascii(quote, "quote");
        if (separator == quote) {
            throw new IllegalArgumentException("'%s' cannot be both separator and quote".formatted(separator));
        }
        if (separator == '\n' || quote == '\n') {
            throw new IllegalArgumentException("A newline cannot be the separator or the quote");
        }
        if (legacyStyleEscape && (separator == '\\' || quote == '\\')) {
            throw new IllegalArgumentException(
                    "A backslash cannot be the separator or the quote when it is the escape character");
        }
    }

    /** The scan matches single bytes of UTF-8, where only ASCII is one byte. */
    private static void ascii(char c, String role) {
        if (c >= 0x80) {
            throw new IllegalArgumentException("'%s' is not supported as %s".formatted(c, role));
        }
    }

    /** Assumes {@link LineEnding#LF}. */
    public static Dialect defaults() {
        return new Dialect(',', '"', false, LineEnding.LF);
    }

    public Dialect(char separator, char quote, boolean legacyStyleEscape, LineEnding lineEnding) {
        this(separator, quote, legacyStyleEscape, lineEnding, QuoteMode.STRICT);
    }

    public Dialect(char separator, char quote, boolean legacyStyleEscape) {
        this(separator, quote, legacyStyleEscape, LineEnding.LF);
    }

    public Dialect withLineEnding(LineEnding lineEnding) {
        return new Dialect(separator, quote, legacyStyleEscape, lineEnding, quoteMode);
    }

    public Dialect withQuoteMode(QuoteMode quoteMode) {
        return new Dialect(separator, quote, legacyStyleEscape, lineEnding, quoteMode);
    }

    /** @return a stream emitting separator offsets */
    public OffsetCsvStream newStream() {
        return CsvStreamFactory.create(this);
    }

    /** @return a stream emitting separator and line-ending masks */
    public DualBitmaskCsvStream newDualBitmaskStream() {
        return CsvStreamFactory.createDualBitmask(this);
    }
}
