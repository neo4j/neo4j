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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.AssertionsForClassTypes.assertThat;
import static org.assertj.core.api.AssertionsForClassTypes.assertThatThrownBy;

import java.nio.ByteBuffer;
import org.junit.jupiter.api.Test;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.internal.blockformat.importer.exceptions.InternalDataAfterQuoteException;
import org.neo4j.internal.blockformat.importer.exceptions.InternalIllegalQuoteException;

class StringParserTest {

    @Test
    void shouldParseSimpleString() throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        var parser = createParser(false, false, false);
        assertParsedValue(parser, "hello", "hello");
    }

    @Test
    void shouldReturnNullForEmptyString() throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        var parser = createParser(false, false, false);
        assertParsedValue(parser, "", null);
    }

    @Test
    void shouldParseStringWithSpaces() throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        var parser = createParser(false, false, false);
        assertParsedValue(parser, "hello world", "hello world");
    }

    @Test
    void shouldTrimLeadingWhitespace() throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        var parser = createParser(true, false, false);
        assertParsedValue(parser, "  hello", "hello");
        assertParsedValue(parser, "\thello", "hello");
    }

    @Test
    void shouldTrimTrailingWhitespace() throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        var parser = createParser(true, false, false);
        assertParsedValue(parser, "hello  ", "hello");
        assertParsedValue(parser, "hello\t", "hello");
    }

    @Test
    void shouldTrimLeadingAndTrailingWhitespace()
            throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        var parser = createParser(true, false, false);
        assertParsedValue(parser, "  hello  ", "hello");
        assertParsedValue(parser, "\thello\t", "hello");
    }

    @Test
    void shouldNotTrimWhenTrimIsFalse() throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        var parser = createParser(false, false, false);
        assertParsedValue(parser, "  hello  ", "  hello  ");
    }

    @Test
    void shouldParseWhitespaceOnlyStringWhenNotTrimming()
            throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        var parser = createParser(false, false, false);
        assertParsedValue(parser, "   ", "   ");
        assertParsedValue(parser, "\t\t", "\t\t");
        assertParsedValue(parser, " \t ", " \t ");
    }

    @Test
    void shouldReturnNullForWhitespaceOnlyStringWhenTrimming()
            throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        var parser = createParser(true, false, false);
        assertParsedValue(parser, "   ", null);
        assertParsedValue(parser, "\t\t", null);
        assertParsedValue(parser, " \t ", null);
    }

    @Test
    void shouldRemoveTrailingCarriageReturnWhenNotTrimming()
            throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        var parser = createParser(false, false, false);
        assertParsedValue(parser, "hello\r", "hello");
    }

    @Test
    void shouldParseQuotedString() throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        var parser = createParser(false, false, false);
        assertParsedValue(parser, "\"hello\"", "hello");
    }

    @Test
    void shouldParseQuotedStringWithSpaces() throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        var parser = createParser(false, false, false);
        assertParsedValue(parser, "\"hello world\"", "hello world");
    }

    @Test
    void shouldParseQuotedStringWithLeadingWhitespace()
            throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        var parser = createParser(false, false, false);
        assertParsedValue(parser, "\"  hello\"", "  hello");
    }

    @Test
    void shouldParseQuotedStringWithTrailingWhitespace()
            throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        var parser = createParser(false, false, false);
        assertParsedValue(parser, "\"hello  \"", "hello  ");
    }

    @Test
    void shouldTrimBeforeQuotes() throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        var parser = createParser(true, false, false);
        assertParsedValue(parser, "  \"hello\"  ", "hello");
    }

    @Test
    void shouldParseQuotedStringWithEscapedQuote()
            throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        var parser = createParser(false, false, false);
        assertParsedValue(parser, "\"hello\"\"world\"", "hello\"world");
    }

    @Test
    void shouldParseQuotedStringWithMultipleEscapedQuotes()
            throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        var parser = createParser(false, false, false);
        assertParsedValue(parser, "\"hello\"\"world\"\"test\"", "hello\"world\"test");
    }

    @Test
    void shouldParseQuotedStringWithEscapedQuoteAtStart()
            throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        var parser = createParser(false, false, false);
        assertParsedValue(parser, "\"\"\"hello\"", "\"hello");
    }

    @Test
    void shouldParseQuotedStringWithEscapedQuoteAtEnd()
            throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        var parser = createParser(false, false, false);
        assertParsedValue(parser, "\"hello\"\"\"", "hello\"");
    }

    @Test
    void shouldParseLegacyStyleQuotingWithBackslash()
            throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        var parser = createParser(false, true, false);
        assertParsedValue(parser, "\"hello\\\"world\"", "hello\"world");
    }

    @Test
    void shouldParseEmptyQuotedStringAsEmptyString()
            throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        var parser = createParser(false, false, false);
        assertParsedValue(parser, "\"\"", "");
    }

    @Test
    void shouldParseEmptyQuotedStringAsNull() throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        var parser = createParser(false, false, true);
        assertParsedValue(parser, "\"\"", null);
    }

    @Test
    void shouldThrowOnMismatchedQuotesAtEnd() {
        var parser = createParser(false, false, false);
        assertThrowsIllegalQuote(parser, "\"hello", 0);
    }

    @Test
    void shouldThrowOnALoneQuoteLeftAtTheStartByTrimming() {
        var parser = createParser(true, false, false);
        assertThrowsIllegalQuote(parser, " \"hello", 1);
    }

    @Test
    void shouldThrowOnAFieldThatIsALoneQuote() {
        var parser = createParser(true, false, false);
        assertThrowsIllegalQuote(parser, "\"", 0);
        assertThrowsIllegalQuote(parser, " \" ", 1);
    }

    @Test
    void shouldThrowOnBadEscape() {
        var parser = createParser(false, false, false);
        assertThrowsDataAfterQuote(parser, "\"hello\"a\"", 6);
    }

    @Test
    void shouldHandleBadEscapeWithLegacyQuoting()
            throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        // this is strange but it's what BufferedCharSeeker does
        var parser = createParser(false, true, false);
        assertParsedValue(parser, "\"hello\\a\"", "hello\\a");
    }

    @Test
    void shouldThrowOnQuoteInUnquotedString() {
        var parser = createParser(false, false, false);
        assertThrowsIllegalQuote(parser, "hello\"world", 5);
    }

    @Test
    void shouldHandleUnicodeCharacters() throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        var parser = createParser(false, false, false);
        assertParsedValue(parser, "hello 世界", "hello 世界");
        assertParsedValue(parser, "\"hello 世界\"", "hello 世界");
    }

    @Test
    void shouldNotChangePositionAndLimit() throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        var parser = createParser(false, false, false);
        byte[] bytes = "helloworld".getBytes(UTF_8);
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        buffer.position(1);
        buffer.limit(9);
        String result = parser.parse(buffer, 2, 8);
        assertThat(result).isEqualTo("llowor");
        assertThat(buffer.position()).isEqualTo(1);
        assertThat(buffer.limit()).isEqualTo(9);
    }

    private StringParser createParser(boolean trim, boolean legacyStyleQuoting, boolean emptyQuotedStringsAsNull) {
        Configuration config = Configuration.newBuilder()
                .withTrimStrings(trim)
                .withQuotationCharacter('"')
                .withLegacyStyleQuoting(legacyStyleQuoting)
                .withEmptyQuotedStringsAsNull(emptyQuotedStringsAsNull)
                .build();
        return new StringParser(config, 1024);
    }

    private void assertParsedValue(StringParser parser, String input, String expected)
            throws InternalDataAfterQuoteException, InternalIllegalQuoteException {
        byte[] bytes = input.getBytes(UTF_8);
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        String result = parser.parse(buffer, 0, bytes.length);
        assertThat(result).isEqualTo(expected);
    }

    private void assertThrowsDataAfterQuote(StringParser parser, String input, int expectedOffset) {
        byte[] bytes = input.getBytes(UTF_8);
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        InternalDataAfterQuoteException exception =
                (InternalDataAfterQuoteException) assertThatThrownBy(() -> parser.parse(buffer, 0, bytes.length))
                        .isInstanceOf(InternalDataAfterQuoteException.class)
                        .actual();
        assertThat(exception.offset()).isEqualTo(expectedOffset);
    }

    private void assertThrowsIllegalQuote(StringParser parser, String input, int expectedOffset) {
        byte[] bytes = input.getBytes(UTF_8);
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        InternalIllegalQuoteException exception =
                (InternalIllegalQuoteException) assertThatThrownBy(() -> parser.parse(buffer, 0, bytes.length))
                        .isInstanceOf(InternalIllegalQuoteException.class)
                        .actual();
        assertThat(exception.offset()).isEqualTo(expectedOffset);
    }
}
