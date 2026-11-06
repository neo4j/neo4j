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

import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CoderResult;
import java.nio.charset.CodingErrorAction;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.internal.blockformat.importer.exceptions.InternalDataAfterQuoteException;
import org.neo4j.internal.blockformat.importer.exceptions.InternalIllegalQuoteException;

public class StringParser implements ColumnParser {
    private final boolean trim;
    private final boolean emptyQuotedStringsAsNull;
    private final int quoteChar;
    private final int escapeCharacter;
    private final ByteBuffer parseBuffer;
    private final boolean legacyStyleQuoting;
    private final CharsetDecoder decoder;
    private final CharBuffer outputBuffer;

    public StringParser(Configuration config, int chunkSize) {
        this.trim = config.trimStrings();
        this.emptyQuotedStringsAsNull = config.emptyQuotedStringsAsNull();
        this.quoteChar = config.quotationCharacter();
        this.legacyStyleQuoting = config.legacyStyleQuoting();
        this.escapeCharacter = legacyStyleQuoting ? '\\' : config.quotationCharacter();
        this.parseBuffer = ByteBuffer.allocateDirect(chunkSize);
        this.decoder = TARGET_ENCODING
                .newDecoder()
                .onMalformedInput(CodingErrorAction.REPLACE)
                .onUnmappableCharacter(CodingErrorAction.REPLACE);
        this.outputBuffer = CharBuffer.allocate((int) Math.ceil(decoder.maxCharsPerByte() * chunkSize));
    }

    /**
     * Parse a string value from the given buffer, between the given offsets.
     * The string can be optionally preceded and/or followed by whitespace, which will be trimmed if the trim option
     * is enabled. If the string is quoted, the quotes will be removed and any escaped quotes or escape characters
     * will be unescaped. If the string is not quoted, it must not contain any quotes.
     * If the string is empty (after trimming, if enabled) and emptyQuotedStringsAsNull is enabled, null will be
     * returned instead of an empty string.
     *
     * @param buffer      a UTF-8 encoded buffer containing the string to parse. The string is expected to be between offsetStart and offsetEnd.
     *                    This buffer must not be modified by this method, and its position and limit will not be changed by this method.
     * @param offsetStart the offset in the buffer where the string starts (inclusive)
     * @param offsetEnd   the offset in the buffer where the string ends (exclusive)
     * @return the parsed string.
     */
    @Override
    public String parse(ByteBuffer buffer, int offsetStart, int offsetEnd)
            throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        offsetStart = CsvFields.valueStart(buffer, offsetStart, offsetEnd, trim);
        offsetEnd = CsvFields.valueEnd(buffer, offsetStart, offsetEnd, trim);

        if (offsetStart == offsetEnd) {
            // preserve null behavior of ye olden importer
            return null;
        }

        int ch;
        boolean quoted = false;
        ch = buffer.get(offsetStart);
        if (ch == quoteChar) {
            offsetStart++;
            if (offsetStart == offsetEnd || buffer.get(offsetEnd - 1) != quoteChar) {
                // Loop through the buffer from start to closing quote+1
                for (int i = offsetStart; i < offsetEnd; i++) {
                    if (buffer.get(i) == quoteChar) {
                        int badPosition = i + 1;
                        throw new InternalDataAfterQuoteException(badPosition);
                    }
                }
                // A quote that never closes. The scan keeps it open to the end of the input and reports it there, so
                // only a caller not behind the scan gets here.
                throw new InternalIllegalQuoteException(offsetStart - 1);
            }
            offsetEnd--;
            quoted = true;
        }

        if (!quoted) {
            // Check that we have no quotes in the string.
            for (int position = offsetStart; position < offsetEnd; position++) {
                ch = buffer.get(position);
                if (ch == quoteChar) {
                    throw new InternalIllegalQuoteException(position);
                }
            }

            // We must not alter position and limit, so we remember them and reset them before returning.
            int bufferLimit = buffer.limit();
            int bufferPosition = buffer.position();
            buffer.limit(offsetEnd);
            buffer.position(offsetStart);
            String result = toString(buffer);
            buffer.limit(bufferLimit);
            buffer.position(bufferPosition);
            return result;
        }

        // guaranteed to be quoted
        parseBuffer.clear();
        for (int position = offsetStart; position < offsetEnd; position++) {
            ch = buffer.get(position);
            if (ch == escapeCharacter) {
                int peekedCh = buffer.get(position + 1);
                if (peekedCh == quoteChar || peekedCh == escapeCharacter) {
                    parseBuffer.put((byte) peekedCh);
                    position++;
                } else if (legacyStyleQuoting) {
                    // This is maintaining a weirdness of BufferedCharSeeker in legacy style quoting.
                    // When something else than '\' or '"' follows a '\', it just treats the '\' as a
                    // normal character and continues parsing.
                    parseBuffer.put((byte) ch);
                } else {
                    throw new InternalDataAfterQuoteException(position);
                }
                continue;
            }

            parseBuffer.put((byte) ch);
        }
        if (emptyQuotedStringsAsNull && parseBuffer.position() == 0) {
            return null;
        }
        parseBuffer.flip();
        return toString(parseBuffer);
    }

    private String toString(ByteBuffer buffer) {
        outputBuffer.clear();
        decoder.reset();

        try {
            CoderResult decodeResult = decoder.decode(buffer, outputBuffer, true);
            if (!decodeResult.isUnderflow()) {
                decodeResult.throwException();
            }
            CoderResult decodeFlushResult = decoder.flush(outputBuffer);
            if (!decodeFlushResult.isUnderflow()) {
                decodeFlushResult.throwException();
            }
        } catch (CharacterCodingException e) {
            throw new RuntimeException(e);
        }

        return outputBuffer.flip().toString();
    }
}
