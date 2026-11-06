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

import java.io.IOException;
import org.eclipse.collections.api.list.primitive.IntList;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.batchimport.input.csv.IdValueBuilder;
import org.neo4j.internal.blockformat.importer.exceptions.NotParsableValueException;
import org.neo4j.internal.blockformat.importer.exceptions.RowProcessingException;
import org.neo4j.internal.blockformat.importer.parsers.ColumnParser;
import org.neo4j.internal.blockformat.importer.parsers.StringParser;

/**
 * Parses and assembles the external id of one entity (a node, or one of the nodes of a relationship) from its 1..n id
 * columns. One instance per file processor and id-column set; stateful within a row and reset after every emitted
 * or aborted id, so instances must not be shared between processors.
 * <p>
 * {@link #offer} must be called for the row's id columns in ascending header order, matching the readers' column
 * iteration order.
 */
interface IdColumnsParser {

    /**
     * Receives the assembled external id of a row. Exactly one callback fires per completed id.
     */
    interface IdSink {
        /** A string id ({@link IdType#STRING}), single-column or composite. Never {@code null}. */
        void acceptString(String id) throws IOException;

        /** An integer id ({@link IdType#INTEGER} / {@link IdType#ACTUAL}). */
        void acceptLong(long id) throws IOException;

        /**
         * The row declares no external id at all for this id-column set (every column empty). Node readers map this
         * to the anonymous id; relationship readers reject it, since a relationship cannot be anonymous.
         */
        void acceptNone() throws IOException, RowProcessingException;
    }

    /**
     * The parser for the id column at header index {@code columnIndex}, resolved at construction. Used by the
     * id-mapping pass, which parses id columns directly at buffer offsets; the property passes resolve parsers
     * via the reader's {@code idColumnParser} instead.
     */
    ColumnParser parserFor(int columnIndex);

    /** Offers the parsed value of the row's next present id column. Integer ids emit to the sink here; string ids
     * accumulate parts and emit in {@link #finishRow()}. */
    void offer(int columnIndex, Object parsedValue) throws IOException, RowProcessingException;

    /**
     * Finalizes the row's id after its present id columns have been offered, emitting it to the sink. A row that ended
     * before some of its trailing id columns were reached assembles its id from the parts it has, the same way the
     * legacy {@code CsvInputParser} does; a row with no parts at all has no id and emits {@link IdSink#acceptNone()}.
     * Called exactly once per row, after {@link #offer(int, Object)} and before the row's non-id columns are processed.
     */
    void finishRow() throws IOException, RowProcessingException;

    /** Discards a partially assembled id (row abort, or id-column parse failure). */
    void clear();

    /**
     * Assembles single-column and composite string ids via {@link IdValueBuilder}, the same combiner the legacy
     * {@code CsvInputParser} uses, so every pass agrees on the assembled key. A single-column id contributes its
     * raw part; typed parts of a composite id are validated by their declared parser and joined via their string
     * form.
     */
    final class StringIdColumnsParser implements IdColumnsParser {
        private final IdValueBuilder idValueBuilder;
        private final Header.Entry[] headerEntries;
        private final ColumnParser[] parserByColumnIndex;
        private final IdSink sink;

        StringIdColumnsParser(
                boolean delimitIds,
                NodeIdColumns nodeIdColumns,
                Header.Entry[] headerEntries,
                StringParser stringParser,
                Configuration csvConfig,
                IdSink sink) {
            this.idValueBuilder = new IdValueBuilder(delimitIds);
            this.headerEntries = headerEntries;
            IntList allIndexes = nodeIdColumns.allIndexes();
            this.parserByColumnIndex = new ColumnParser[headerEntries.length];
            for (int i = 0; i < allIndexes.size(); i++) {
                int index = allIndexes.get(i);
                parserByColumnIndex[index] = ColumnParsers.resolve(headerEntries[index], stringParser, csvConfig);
            }
            this.sink = sink;
        }

        @Override
        public ColumnParser parserFor(int columnIndex) {
            return parserByColumnIndex[columnIndex];
        }

        @Override
        public void offer(int columnIndex, Object parsedValue) {
            idValueBuilder.part(parsedValue, headerEntries[columnIndex]);
        }

        @Override
        public void finishRow() throws IOException, RowProcessingException {
            Object id = idValueBuilder.value();
            clear();
            if (id == null) {
                sink.acceptNone();
            } else {
                // A single-column id is its raw part, which for a typed id column (e.g. {id-type:long}) is not
                // a String; use its string form, the same way a typed part contributes to a composite key.
                sink.acceptString(id instanceof String s ? s : String.valueOf(id));
            }
        }

        @Override
        public void clear() {
            idValueBuilder.clear();
        }
    }

    /** A single integer id column; an empty column means the row declares no external id. */
    final class IntegerIdColumnsParser implements IdColumnsParser {
        private final ColumnParser parser;
        private final IdSink sink;
        // Mutable state, valid within a single row: whether the row's single id column was present.
        private boolean offered;

        IntegerIdColumnsParser(NodeIdColumns nodeIdColumns, Configuration csvConfig, IdSink sink) {
            if (nodeIdColumns.allIndexes().size() > 1) {
                throw new IllegalArgumentException("Composite integer ids are not supported");
            }
            this.parser = ColumnParsers.integerIdColumn(csvConfig);
            this.sink = sink;
        }

        @Override
        public ColumnParser parserFor(int columnIndex) {
            return parser;
        }

        @Override
        public void offer(int columnIndex, Object parsedValue) throws IOException, RowProcessingException {
            offered = true;
            if (parsedValue == null) {
                sink.acceptNone();
            } else {
                try {
                    sink.acceptLong((Long) parsedValue);
                } catch (ArithmeticException e) {
                    // The id parsed as a long but lies outside the encodable id range; the id mapper's
                    // LongEncoder signals that with a raw ArithmeticException, so type it at the boundary.
                    throw new NotParsableValueException(e.getMessage(), e);
                }
            }
        }

        @Override
        public void finishRow() throws IOException, RowProcessingException {
            if (!offered) {
                // The row ended before its single id column, so it carries no id at all.
                sink.acceptNone();
            }
            offered = false;
        }

        @Override
        public void clear() {
            offered = false;
        }
    }
}
