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
import org.neo4j.internal.blockformat.importer.exceptions.InternalDataAfterQuoteException;
import org.neo4j.internal.blockformat.importer.exceptions.InternalIllegalQuoteException;
import org.neo4j.internal.blockformat.importer.exceptions.InternalParserException;
import org.neo4j.internal.blockformat.importer.exceptions.NotParsableValueException;

/**
 * Parses a single CSV column value out of a UTF-8 encoded {@link ByteBuffer} byte range. Implementations are typically
 * resolved once per column at file-processor construction and reused across rows.
 * <p>
 * The value type returned is implementation-specific: {@code IntParser} returns {@link Integer}, {@code LongParser}
 * returns {@link Long}, {@code StringParser} returns {@link String}, and the {@code char[]} fallback returns whatever
 * the underlying {@link org.neo4j.csv.reader.Extractor} produces. {@code null} is returned for empty input where the
 * implementation chooses to preserve historical "empty means null" behaviour.
 *
 * @see org.neo4j.csv.reader.Extractor
 */
@FunctionalInterface
public interface ColumnParser {
    /**
     * @param buffer UTF-8 encoded buffer containing the column bytes. Position and limit must not be modified.
     * @param start  byte offset where the column starts (inclusive).
     * @param end    byte offset where the column ends (exclusive).
     * @return the parsed value, or {@code null} for an empty range when the implementation maps empty to null.
     * @throws InternalDataAfterQuoteException if a quoted value has trailing data after the closing quote.
     * @throws InternalIllegalQuoteException   if an unquoted value contains an unescaped quote character.
     * @throws NotParsableValueException   if the column's extractor or parser rejects the value.
     */
    Object parse(ByteBuffer buffer, int start, int end) throws InternalParserException;
}
