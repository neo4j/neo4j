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
package org.neo4j.internal.blockformat.importer;

import org.neo4j.csv.reader.Configuration;
import org.neo4j.csv.reader.Extractor;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.blockformat.importer.exceptions.NotParsableValueException;
import org.neo4j.internal.blockformat.importer.parsers.ColumnParser;
import org.neo4j.internal.blockformat.importer.parsers.CsvFields;
import org.neo4j.internal.blockformat.importer.parsers.IntParser;
import org.neo4j.internal.blockformat.importer.parsers.LongParser;
import org.neo4j.internal.blockformat.importer.parsers.StringParser;

/**
 * Resolves the {@link ColumnParser} for a CSV column from its {@link Header.Entry header entry}. Shared by the
 * id-mapping pass and the store-applying pass so a given column is parsed identically in both — important for
 * composite ids, where the two passes must agree on both the assembled key and which rows are valid.
 */
final class ColumnParsers {
    private ColumnParsers() {}

    /**
     * @param entry the column header entry; its {@link Extractor} decides the value type.
     * @param stringParser the reader's {@link StringParser}, reused for string columns and as the front-end for the
     *     extractor fallback.
     * @param csvConfig the configuration of the import
     * @return a parser producing {@link Integer} for {@code int}, {@link Long} for {@code long}, {@link String} for
     *     string columns, and whatever the column's {@link Extractor} produces otherwise. A column holding no value
     *     yields {@code null}.
     */
    static ColumnParser resolve(Header.Entry entry, StringParser stringParser, Configuration csvConfig) {
        Extractor<?> extractor = entry.extractor();
        Class<?> extractedClass = extractor == null ? String.class : extractor.extractedClass();
        if (extractedClass == String.class) {
            return stringParser;
        }
        if (extractedClass == int.class) {
            return numericColumn(csvConfig, IntParser::parse);
        }
        if (extractedClass == long.class) {
            return numericColumn(csvConfig, LongParser::parse);
        }
        // Fallback for extractors without a bespoke byte-level parser (boolean, temporal, spatial, vectors, arrays,
        // ...). Route through the StringParser so quote stripping, escape handling, trimming and empty->null behaviour
        // mirror what BufferedCharSeeker would have produced, then hand the text (plus the column's optionalParameter)
        // to the extractor. hadQuotes is passed as false: only StringExtractor (unused here) and TextValueExtractor
        // (not used by the importer) consult that flag.
        return (buffer, start, end) -> {
            String parsed = stringParser.parse(buffer, start, end);
            if (parsed == null) {
                return null;
            }
            char[] data = parsed.toCharArray();
            try {
                Object extracted = extractor.extract(data, 0, data.length, false, entry.optionalParameter());
                return extractor.isEmpty(extracted) ? null : extracted;
            } catch (ArithmeticException | IllegalStateException | IllegalArgumentException e) {
                // Extractors signal bad values with raw unchecked exceptions (not-a-number, overflow, unclosed array
                // bracket, wrong char length, vector dimension mismatch); rethrow typed so the row is bad-collected
                // instead of failing the import.
                throw new NotParsableValueException(e.getMessage(), e);
            }
        };
    }

    /**
     * @param csvConfig the configuration of the import.
     * @return a parser for an integer {@code :ID} column, producing {@link Long}, or {@code null} for a row that
     *     declares no external id at all.
     */
    static ColumnParser integerIdColumn(Configuration csvConfig) {
        return numericColumn(csvConfig, LongParser::parse);
    }

    private static ColumnParser numericColumn(Configuration csvConfig, ColumnParser parser) {
        char quoteChar = csvConfig.quotationCharacter();
        boolean trimStrings = csvConfig.trimStrings();
        return (buffer, start, end) -> {
            if (CsvFields.hasNoValue(buffer, start, end, quoteChar, trimStrings)) {
                return null;
            }
            int valueStart = CsvFields.valueStart(buffer, start, end, trimStrings);
            int valueEnd = CsvFields.valueEnd(buffer, valueStart, end, trimStrings);
            // The classic importer's BufferedCharSeeker strips quotes before numeric extraction; do the same here so
            // a quoted number parses identically regardless of which reader produced the field.
            if (valueEnd - valueStart >= 2
                    && buffer.get(valueStart) == quoteChar
                    && buffer.get(valueEnd - 1) == quoteChar) {
                valueStart++;
                valueEnd--;
            }
            return parser.parse(buffer, valueStart, valueEnd);
        };
    }
}
