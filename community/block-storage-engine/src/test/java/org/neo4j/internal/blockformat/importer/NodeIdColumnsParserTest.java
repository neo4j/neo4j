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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.csv.reader.Extractors;
import org.neo4j.internal.batchimport.input.csv.Header.Entry;
import org.neo4j.internal.batchimport.input.csv.IdValueBuilder;
import org.neo4j.internal.batchimport.input.csv.Type;
import org.neo4j.internal.blockformat.importer.exceptions.RowProcessingException;
import org.neo4j.internal.blockformat.importer.parsers.StringParser;

class NodeIdColumnsParserTest {
    private static final Extractors EXTRACTORS = new Extractors();
    private static final Configuration CONFIG = Configuration.COMMAS;

    private final CollectingSink sink = new CollectingSink();

    @Test
    void shouldEmitSingleStringIdAsIs() throws IOException, RowProcessingException {
        Entry[] entries = {stringIdEntry(null), propertyEntry("p")};
        IdColumnsParser parser = stringParser(entries);

        parser.offer(0, "abc");
        parser.finishRow();

        assertThat(sink.ids).containsExactly("abc");
    }

    @Test
    void shouldEmitNoneForSingleEmptyStringId() throws IOException, RowProcessingException {
        Entry[] entries = {stringIdEntry(null)};
        IdColumnsParser parser = stringParser(entries);

        parser.offer(0, null);
        parser.finishRow();

        assertThat(sink.ids).containsExactly(CollectingSink.NONE);
    }

    @Test
    void shouldEmitNoneForSingleMissingStringId() throws IOException, RowProcessingException {
        Entry[] entries = {stringIdEntry(null)};
        IdColumnsParser parser = stringParser(entries);

        // A row that ends before its trailing id column is the same as an absent id.
        parser.finishRow();

        assertThat(sink.ids).containsExactly(CollectingSink.NONE);
    }

    @Test
    void shouldAssembleCompositeStringIdLikeIdValueBuilder() throws IOException, RowProcessingException {
        Entry[] entries = {stringIdEntry("a"), propertyEntry("p"), stringIdEntry("b")};
        IdColumnsParser parser = stringParser(entries);

        parser.offer(0, "x");
        parser.offer(2, "y");
        parser.finishRow();

        assertThat(sink.ids).containsExactly("x" + IdValueBuilder.DELIMITER + "y");
    }

    @Test
    void shouldAssembleCompositeStringIdFromPresentPartsWhenRowEndsEarly() throws IOException, RowProcessingException {
        Entry[] entries = {stringIdEntry("a"), stringIdEntry("b")};
        IdColumnsParser parser = stringParser(entries);

        // Only the first part is present: the id is that part on its own, not a composite with an empty tail.
        parser.offer(0, "x");
        parser.finishRow();

        assertThat(sink.ids).containsExactly("x");
    }

    @Test
    void shouldEmitNoneForCompositeIdWithAllPartsEmpty() throws IOException, RowProcessingException {
        Entry[] entries = {stringIdEntry("a"), stringIdEntry("b")};
        IdColumnsParser parser = stringParser(entries);

        parser.offer(0, null);
        parser.offer(1, null);
        parser.finishRow();

        assertThat(sink.ids).containsExactly(CollectingSink.NONE);
    }

    @Test
    void shouldDiscardPartialIdOnClear() throws IOException, RowProcessingException {
        Entry[] entries = {stringIdEntry("a"), stringIdEntry("b")};
        IdColumnsParser parser = stringParser(entries);

        parser.offer(0, "leaked");
        parser.clear();
        parser.offer(0, "x");
        parser.offer(1, "y");
        parser.finishRow();

        assertThat(sink.ids).containsExactly("x" + IdValueBuilder.DELIMITER + "y");
    }

    @Test
    void shouldRejectCompositePartsInDifferentGroups() throws IOException, RowProcessingException {
        Entry[] entries = {
            new Entry("a", Type.ID, new Group(0, null), EXTRACTORS.string()),
            new Entry("b", Type.ID, new Group(1, "other"), EXTRACTORS.string())
        };
        IdColumnsParser parser = stringParser(entries);

        parser.offer(0, "x");
        assertThatThrownBy(() -> parser.offer(1, "y")).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void shouldEmitLongForIntegerId() throws IOException, RowProcessingException {
        Entry[] entries = {new Entry(null, Type.ID, new Group(0, null), EXTRACTORS.long_())};
        IdColumnsParser parser = integerParser(entries);

        parser.offer(0, 42L);
        parser.finishRow();
        parser.offer(0, null);
        parser.finishRow();

        assertThat(sink.ids).containsExactly(42L, CollectingSink.NONE);
    }

    @Test
    void shouldEmitNoneForMissingIntegerId() throws IOException, RowProcessingException {
        Entry[] entries = {new Entry(null, Type.ID, new Group(0, null), EXTRACTORS.long_())};
        IdColumnsParser parser = integerParser(entries);

        parser.finishRow();

        assertThat(sink.ids).containsExactly(CollectingSink.NONE);
    }

    @Test
    void shouldKeepDelimitedPositionOfEmptyMiddlePart() throws IOException, RowProcessingException {
        Entry[] entries = {stringIdEntry("a"), stringIdEntry("b"), stringIdEntry("c")};
        IdColumnsParser parser = stringParser(entries);

        parser.offer(0, "x");
        parser.offer(1, null);
        parser.offer(2, "y");
        parser.finishRow();

        String middle = "x" + IdValueBuilder.DELIMITER + IdValueBuilder.DELIMITER + "y";

        assertThat(sink.ids).containsExactly(middle);
    }

    @Test
    void shouldKeepTrailingDelimiterForEmptyLastPart() throws IOException, RowProcessingException {
        Entry[] entries = {stringIdEntry("a"), stringIdEntry("b")};
        IdColumnsParser parser = stringParser(entries);

        parser.offer(0, "x");
        parser.offer(1, null);
        parser.finishRow();

        assertThat(sink.ids).containsExactly("x" + IdValueBuilder.DELIMITER);
    }

    @Test
    void shouldConcatenateWithoutDelimiterWhenDelimitIdsFalse() throws IOException, RowProcessingException {
        Entry[] entries = {stringIdEntry("a"), stringIdEntry("b")};
        IdColumnsParser parser = stringParser(entries, false);

        parser.offer(0, "x");
        parser.offer(1, "y");
        parser.finishRow();

        assertThat(sink.ids).containsExactly("xy");
    }

    @Test
    void shouldSkipEmptyPartWithoutDelimiterWhenDelimitIdsFalse() throws IOException, RowProcessingException {
        Entry[] entries = {stringIdEntry("a"), stringIdEntry("b")};
        IdColumnsParser parser = stringParser(entries, false);

        parser.offer(0, "x");
        parser.offer(1, null);
        parser.finishRow();

        assertThat(sink.ids).containsExactly("x");
    }

    @Test
    void shouldEmitStringFormOfTypedSingleColumnId() throws IOException, RowProcessingException {
        Entry[] entries = {new Entry(null, Type.ID, new Group(0, null), EXTRACTORS.long_())};
        IdColumnsParser parser = stringParser(entries);

        parser.offer(0, 42L);
        parser.finishRow();

        assertThat(sink.ids).containsExactly("42");
    }

    @Test
    void shouldResetStateAfterEmission() throws IOException, RowProcessingException {
        Entry[] entries = {stringIdEntry("a"), stringIdEntry("b")};
        IdColumnsParser parser = stringParser(entries);

        parser.offer(0, "a");
        parser.offer(1, "b");
        parser.finishRow();
        parser.offer(0, "c");
        parser.offer(1, "d");
        parser.finishRow();

        String first = "a" + IdValueBuilder.DELIMITER + "b";
        String second = "c" + IdValueBuilder.DELIMITER + "d";

        assertThat(sink.ids).containsExactly(first, second);
    }

    @Test
    void shouldExposeParserPerIdColumn() {
        Entry[] entries = {stringIdEntry("a"), propertyEntry("p"), stringIdEntry("b")};
        IdColumnsParser parser = stringParser(entries);

        assertThat(parser.parserFor(0)).isNotNull();
        assertThat(parser.parserFor(2)).isNotNull();
        assertThat(parser.parserFor(1)).isNull();
    }

    @Test
    void shouldRejectCompositeIntegerIdColumns() {
        Entry[] entries = {
            new Entry("a", Type.ID, new Group(0, null), EXTRACTORS.long_()),
            new Entry("b", Type.ID, new Group(0, null), EXTRACTORS.long_())
        };

        assertThatThrownBy(() -> integerParser(entries))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Composite integer ids are not supported");
    }

    @Test
    void shouldReturnSharedParserForAnyColumn() {
        Entry[] entries = {new Entry(null, Type.ID, new Group(0, null), EXTRACTORS.long_())};
        IdColumnsParser parser = integerParser(entries);

        assertThat(parser.parserFor(0)).isNotNull();
        assertThat(parser.parserFor(0)).isSameAs(parser.parserFor(7));
    }

    private IdColumnsParser stringParser(Entry[] entries) {
        return stringParser(entries, true);
    }

    private IdColumnsParser stringParser(Entry[] entries, boolean delimitIds) {
        return new IdColumnsParser.StringIdColumnsParser(
                delimitIds,
                NodeIdColumns.of(entries),
                entries,
                new StringParser(CONFIG, CONFIG.bufferSize()),
                CONFIG,
                sink);
    }

    private IdColumnsParser integerParser(Entry[] entries) {
        return new IdColumnsParser.IntegerIdColumnsParser(NodeIdColumns.of(entries), CONFIG, sink);
    }

    private static Entry stringIdEntry(String name) {
        return new Entry(name, Type.ID, new Group(0, null), EXTRACTORS.string());
    }

    private static Entry propertyEntry(String name) {
        return new Entry(name, Type.PROPERTY, new Group(0, null), EXTRACTORS.string());
    }

    private static class CollectingSink implements IdColumnsParser.IdSink {
        static final Object NONE = new Object();
        final List<Object> ids = new ArrayList<>();

        @Override
        public void acceptString(String id) {
            ids.add(id);
        }

        @Override
        public void acceptLong(long id) {
            ids.add(id);
        }

        @Override
        public void acceptNone() {
            ids.add(NONE);
        }
    }
}
