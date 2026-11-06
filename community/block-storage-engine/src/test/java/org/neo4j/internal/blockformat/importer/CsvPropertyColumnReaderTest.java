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
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.junit.jupiter.api.Named.named;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;
import static org.neo4j.csv.reader.Configuration.COMMAS;

import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.file.Path;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.batchimport.api.input.FileGroup;
import org.neo4j.batchimport.api.input.Group;
import org.neo4j.batchimport.api.input.IdType;
import org.neo4j.common.EntityType;
import org.neo4j.csv.reader.Configuration;
import org.neo4j.csv.reader.Extractor;
import org.neo4j.csv.reader.Extractors;
import org.neo4j.csv.reader.Readables;
import org.neo4j.internal.batchimport.input.csv.CsvHeaderExtractor;
import org.neo4j.internal.batchimport.input.csv.Header;
import org.neo4j.internal.batchimport.input.csv.Header.Entry;
import org.neo4j.internal.batchimport.input.csv.Type;
import org.neo4j.internal.blockformat.importer.RelationshipsToImportLater.NodeMarker;
import org.neo4j.values.storable.CSVHeaderInformation;
import org.neo4j.values.storable.TimeValue;

public class CsvPropertyColumnReaderTest {

    abstract static class Base extends AbstractCsvReaderTestBase {

        protected static final Extractors EXTRACTORS = new Extractors();

        abstract int chunkSize();

        // -- string (null extractor) --

        @ParameterizedTest
        @MethodSource("idColTypes")
        void shouldIncludeAllColumnsInRowMap(IdColType idColType) throws IOException {
            var entries = new Entry[] {
                stringPropertyEntry("firstName"), stringPropertyEntry("lastName"), idEntry("heroId", idColType.idType())
            };
            Object[] expectedIds = idColType.ids().limit(2).toArray();
            Path csv = writeCsv(entries, """
                    Peter,Parker,%s
                    Gwen,Stacy,%s
                    """.formatted(expectedIds[0], expectedIds[1]));

            var visitor = process(csv, entries, idColType.idType());

            idColType.assertIds(visitor.ids, 2);
            assertThat(visitor.rowProps)
                    .satisfiesExactly(
                            row -> assertRowHasKeyValues(
                                    row,
                                    prop("firstName", "Peter"),
                                    prop("lastName", "Parker"),
                                    prop("heroId", expectedIds[0])),
                            row -> assertRowHasKeyValues(
                                    row,
                                    prop("firstName", "Gwen"),
                                    prop("lastName", "Stacy"),
                                    prop("heroId", expectedIds[1])));
        }

        @ParameterizedTest
        @MethodSource("idColTypes")
        void shouldParseAllColumnsWhenIdIsFirst(IdColType idColType) throws IOException {
            var entries = new Entry[] {
                idEntry("heroId", idColType.idType()), stringPropertyEntry("firstName"), stringPropertyEntry("lastName")
            };
            Object[] expectedIds = idColType.ids().limit(2).toArray();
            Path csv = writeCsv(entries, """
                    %s,Peter,Parker
                    %s,Gwen,Stacy
                    """.formatted(expectedIds[0], expectedIds[1]));

            var visitor = process(csv, entries, idColType.idType());

            idColType.assertIds(visitor.ids, 2);
            assertRowHasKeyValues(
                    visitor.rowProps.getFirst(),
                    prop("heroId", expectedIds[0]),
                    prop("firstName", "Peter"),
                    prop("lastName", "Parker"));
        }

        @Test
        void shouldTreatTrailingColumnsOfShortRowAsAbsentWithNoIdColumns() throws IOException {
            var entries = new Entry[] {stringPropertyEntry("firstName"), stringPropertyEntry("alias")};
            Path csv = writeCsv(entries, """
                    Peter,spider-man
                    Gwen
                    Miles,prowler
                    """);

            var collector = new CollectingBadCollector();
            var visitor = process(csv, entries, IdType.STRING, collector);

            // The short row keeps the column it has and simply has no alias, rather than reading the alias from the row
            // below it.
            assertThat(visitor.rowProps)
                    .satisfiesExactly(
                            row -> assertRowHasKeyValues(row, prop("firstName", "Peter"), prop("alias", "spider-man")),
                            row -> assertRowHasKeyValues(row, prop("firstName", "Gwen"))
                                    .containsOnlyKeys("firstName"),
                            row -> assertRowHasKeyValues(row, prop("firstName", "Miles"), prop("alias", "prowler")));
            assertThat(collector.extraColumns).isEmpty();
        }

        @Test
        void shouldTreatTrailingColumnsOfShortRowAsAbsentWhenIdColumnIsPresent() throws IOException {
            var entries = new Entry[] {
                idEntry("heroId", IdType.STRING), stringPropertyEntry("firstName"), stringPropertyEntry("alias")
            };
            Path csv = writeCsv(entries, """
                    a,Peter,spider-man
                    b,Gwen
                    c,Miles,prowler
                    """);

            var collector = new CollectingBadCollector();
            var visitor = process(csv, entries, IdType.STRING, collector);

            // Nothing is missing from the short row's id column, so the row is kept; its absent alias must not come
            // from the next row's id.
            assertThat(visitor.rowProps)
                    .satisfiesExactly(
                            row -> assertRowHasKeyValues(
                                    row, prop("heroId", "a"), prop("firstName", "Peter"), prop("alias", "spider-man")),
                            row -> assertRowHasKeyValues(row, prop("heroId", "b"), prop("firstName", "Gwen"))
                                    .containsOnlyKeys("heroId", "firstName"),
                            row -> assertRowHasKeyValues(
                                    row, prop("heroId", "c"), prop("firstName", "Miles"), prop("alias", "prowler")));
            assertThat(visitor.ids).containsExactly("a", "b", "c");
            assertThat(collector.extraColumns).isEmpty();
        }

        @ParameterizedTest
        @MethodSource("idColTypes")
        void shouldTreatMissingTrailingIdColumnAsAnonymousNode(IdColType idColType) throws IOException {
            var entries = new Entry[] {
                stringPropertyEntry("firstName"), stringPropertyEntry("lastName"), idEntry("heroId", idColType.idType())
            };
            Object[] expectedIds = idColType.ids().limit(1).toArray();
            Path csv = writeCsv(entries, """
                    Peter,Parker,%s
                    Gwen,Stacy
                    Miles,Morales
                    """.formatted(expectedIds[0]));

            var collector = new CollectingBadCollector();
            var visitor = process(csv, entries, idColType.idType(), collector);

            assertThat(visitor.ids).containsExactly(expectedIds[0], ANONYMOUS, ANONYMOUS);
            assertThat(visitor.rowProps)
                    .satisfiesExactly(
                            row -> assertRowHasKeyValues(
                                    row,
                                    prop("heroId", expectedIds[0]),
                                    prop("firstName", "Peter"),
                                    prop("lastName", "Parker")),
                            row -> assertRowHasKeyValues(row, prop("firstName", "Gwen"), prop("lastName", "Stacy")),
                            row -> assertRowHasKeyValues(row, prop("firstName", "Miles"), prop("lastName", "Morales")));
        }

        @Test
        void shouldSkipZeroLengthLines() throws IOException {
            var entries = new Entry[] {
                idEntry("heroId", IdType.STRING), stringPropertyEntry("firstName"), stringPropertyEntry("alias")
            };
            Path csv = writeCsv(entries, """
                    a,Peter,spider-man

                    b,Gwen,ghost-spider

                    """);

            var collector = new CollectingBadCollector();
            var visitor = process(csv, entries, IdType.STRING, collector);

            assertThat(visitor.rowProps)
                    .satisfiesExactly(
                            row -> assertRowHasKeyValues(
                                    row, prop("heroId", "a"), prop("firstName", "Peter"), prop("alias", "spider-man")),
                            row -> assertRowHasKeyValues(
                                    row,
                                    prop("heroId", "b"),
                                    prop("firstName", "Gwen"),
                                    prop("alias", "ghost-spider")));
            assertThat(visitor.ids).containsExactly("a", "b");
            assertThat(collector.extraColumns).isEmpty();
        }

        @Test
        void shouldKeepLineHoldingOnlyWhitespaceAsARow() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), stringPropertyEntry("firstName")};
            Path csv = writeCsv(entries, """
                    a,Peter
                    \s\s\s
                    b,Gwen
                    """);

            var collector = new CollectingBadCollector();
            var visitor = process(csv, entries, IdType.STRING, collector);

            assertThat(visitor.rowProps)
                    .satisfiesExactly(
                            row -> assertRowHasKeyValues(row, prop("heroId", "a"), prop("firstName", "Peter")),
                            row -> assertRowHasKeyValues(row, prop("heroId", "   "))
                                    .containsOnlyKeys("heroId"),
                            row -> assertRowHasKeyValues(row, prop("heroId", "b"), prop("firstName", "Gwen")));
            assertThat(visitor.ids).containsExactly("a", "   ", "b");
            assertThat(collector.extraColumns).isEmpty();
        }

        @Test
        void shouldSkipZeroLengthLinesWithWindowsLineEndings() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), stringPropertyEntry("firstName")};
            Path csv = writeCsv(entries, """
                    a,Peter\r
                    \r
                    \s\s\s\r
                    b,Gwen\r
                    \r
                    """);
            var collector = new CollectingBadCollector();
            var visitor = process(csv, entries, IdType.STRING, collector);
            assertThat(visitor.rowProps)
                    .satisfiesExactly(
                            row -> assertRowHasKeyValues(row, prop("heroId", "a"), prop("firstName", "Peter")),
                            row -> assertRowHasKeyValues(row, prop("heroId", "   "))
                                    .containsOnlyKeys("heroId"),
                            row -> assertRowHasKeyValues(row, prop("heroId", "b"), prop("firstName", "Gwen")));
            assertThat(visitor.ids).containsExactly("a", "   ", "b");
            assertThat(collector.extraColumns).isEmpty();
        }

        @ParameterizedTest
        @MethodSource("idColTypes")
        void shouldParseWithNoIdColumns(IdColType idColType) throws IOException {
            var entries = new Entry[] {stringPropertyEntry("firstName"), stringPropertyEntry("lastName")};
            Path csv = writeCsv(entries, """
                    Peter,Parker
                    Gwen,Stacy
                    """);

            var visitor = process(csv, entries, idColType.idType());

            // A row with no ID column has no external id, so it is visited as an anonymous node.
            assertThat(visitor.ids).containsExactly(ANONYMOUS, ANONYMOUS);

            assertThat(visitor.rowProps)
                    .satisfiesExactly(
                            row -> assertRowHasKeyValues(row, prop("firstName", "Peter"), prop("lastName", "Parker")),
                            row -> assertRowHasKeyValues(row, prop("firstName", "Gwen"), prop("lastName", "Stacy")));
        }

        @ParameterizedTest
        @MethodSource("idColTypes")
        void shouldVisitAbortedRowWithNoIdColumns(IdColType idColType) throws IOException {
            var entries = new Entry[] {stringPropertyEntry("firstName"), stringPropertyEntry("alias")};
            Path csv = writeCsv(entries, """
                    Peter,spider-man
                    Gwen,si""lk
                    Miles,prowler
                    """);

            var visitor = process(csv, entries, idColType.idType(), new CollectingBadCollector());

            assertThat(visitor.abortedRowCount).isEqualTo(1);
            assertThat(visitor.rowProps).hasSize(2);
            assertThat(visitor.ids).hasSize(2);
        }

        @Test
        void shouldParseAnonymousNodes() throws IOException {
            var entries = new Entry[] {
                stringPropertyEntry("firstName"), stringPropertyEntry("lastName"), idEntry("heroId", IdType.STRING)
            };
            Path csv = writeCsv(entries, """
                    Peter,Parker,Spiderman
                    The,Hulk,
                    Gwen,Stacy,Spider-Woman
                    """);

            var visitor = process(csv, entries, IdType.STRING);

            assertThat(visitor.ids).containsExactly("Spiderman", ANONYMOUS, "Spider-Woman");

            assertThat(visitor.rowProps)
                    .satisfiesExactly(
                            row -> assertRowHasKeyValues(
                                    row,
                                    prop("firstName", "Peter"),
                                    prop("lastName", "Parker"),
                                    prop("heroId", "Spiderman")),
                            row -> assertRowHasKeyValues(row, prop("firstName", "The"), prop("lastName", "Hulk")),
                            row -> assertRowHasKeyValues(
                                    row,
                                    prop("firstName", "Gwen"),
                                    prop("lastName", "Stacy"),
                                    prop("heroId", "Spider-Woman")));
        }

        @Test
        void shouldParseAnonymousNodesWithIntegerIds() throws IOException {
            var entries = new Entry[] {
                stringPropertyEntry("firstName"), stringPropertyEntry("lastName"), idEntry("heroId", IdType.INTEGER)
            };
            Path csv = writeCsv(entries, """
                    Peter,Parker,1
                    The,Hulk,
                    Gwen,Stacy,3
                    """);

            var visitor = process(csv, entries, IdType.INTEGER);

            // An empty id column means no external id: the row is visited as an anonymous node.
            assertThat(visitor.ids).containsExactly(1L, ANONYMOUS, 3L);

            assertThat(visitor.rowProps)
                    .satisfiesExactly(
                            row -> assertRowHasKeyValues(
                                    row, prop("firstName", "Peter"), prop("lastName", "Parker"), prop("heroId", 1L)),
                            row -> assertRowHasKeyValues(row, prop("firstName", "The"), prop("lastName", "Hulk")),
                            row -> assertRowHasKeyValues(
                                    row, prop("firstName", "Gwen"), prop("lastName", "Stacy"), prop("heroId", 3L)));
        }

        @Test
        void shouldIncludeAllColumnsWithCompositeId() throws IOException {
            var entries = new Entry[] {
                idEntry("firstName", IdType.STRING), idEntry("lastName", IdType.STRING), stringPropertyEntry("alias")
            };
            Path csv = writeCsv(entries, """
                    Peter,Parker,spider-man
                    Gwen,Stacy,spider-woman
                    """);

            var visitor = process(csv, entries, IdType.STRING);

            assertThat(visitor.rowProps)
                    .satisfiesExactly(
                            row -> assertRowHasKeyValues(
                                    row,
                                    prop("firstName", "Peter"),
                                    prop("lastName", "Parker"),
                                    prop("alias", "spider-man")),
                            row -> assertRowHasKeyValues(
                                    row,
                                    prop("firstName", "Gwen"),
                                    prop("lastName", "Stacy"),
                                    prop("alias", "spider-woman")));
        }

        @Test
        void shouldImportNodesWithCompositeIds() throws IOException {
            var entries = new Entry[] {
                idEntry("id1", IdType.STRING), idEntry("id2", IdType.STRING), stringPropertyEntry("name")
            };
            Path csv = writeCsv(entries, """
                    a1,a2,Alice
                    b1,b2,Bob
                    c1,c2,Charlie
                    """);

            var visitor = process(csv, entries, IdType.STRING);

            assertThat(visitor.ids).containsExactly("a1" + '\007' + "a2", "b1" + '\007' + "b2", "c1" + '\007' + "c2");
            assertThat(visitor.rowProps)
                    .satisfiesExactly(
                            row -> assertRowHasKeyValues(row, prop("name", "Alice")),
                            row -> assertRowHasKeyValues(row, prop("name", "Bob")),
                            row -> assertRowHasKeyValues(row, prop("name", "Charlie")));
        }

        @Test
        void shouldPreserveColumnTypesOfCompositeIdParts() throws IOException {
            var entries = new Entry[] {
                idEntry("id1", EXTRACTORS.int_()),
                idEntry("id2", EXTRACTORS.int_()),
                idEntry("untyped", IdType.STRING),
                stringPropertyEntry("name")
            };
            Path csv = writeCsv(entries, """
                    1,2,x,Alice
                    3,4,y,Bob
                    """);

            var visitor = process(csv, entries, IdType.STRING);

            // int-typed id parts keep their declared type; the untyped part falls back to string. The composite key
            // joins each part's string form, so it is unaffected by a part's stored type.
            assertThat(visitor.ids)
                    .containsExactly("1" + '\007' + "2" + '\007' + "x", "3" + '\007' + "4" + '\007' + "y");
            assertThat(visitor.rowProps)
                    .satisfiesExactly(
                            row -> assertRowHasKeyValues(
                                    row, prop("id1", 1), prop("id2", 2), prop("untyped", "x"), prop("name", "Alice")),
                            row -> assertRowHasKeyValues(
                                    row, prop("id1", 3), prop("id2", 4), prop("untyped", "y"), prop("name", "Bob")));
        }

        @Test
        void shouldValidateUntypedCompositeIdPartsUnderConfiguredIntegerType() throws IOException {
            // --id-type integer assigns an untyped :ID column the long extractor; a composite id downgrades the
            // resolved IdMapper type to STRING, but each part is still validated as a long. A non-numeric part is
            // rejected rather than silently coerced to a string; numeric parts assemble into the string key.
            var entries = new Entry[] {
                idEntry("id1", IdType.INTEGER), idEntry("id2", IdType.INTEGER), stringPropertyEntry("name")
            };
            Path csv = writeCsv(entries, """
                    a1,a2,Alice
                    1,2,Bob
                    """);

            var collector = new CollectingBadCollector();
            var visitor = process(csv, entries, IdType.STRING, collector);

            assertThat(visitor.abortedRowCount).isEqualTo(1);
            assertThat(visitor.ids).containsExactly("1" + '\007' + "2");
            assertThat(visitor.rowProps).hasSize(1);
            assertRowHasKeyValues(visitor.rowProps.getFirst(), prop("id1", 1L), prop("id2", 2L), prop("name", "Bob"));
        }

        @ParameterizedTest
        @MethodSource("idColTypes")
        void shouldNotStoreUnnamedIdColumnAsProperty(IdColType idColType) throws IOException {
            Entry[] entries = new Entry[] {
                idEntry(null, idColType.idType()), stringPropertyEntry("firstName"), stringPropertyEntry("lastName")
            };
            Object[] expectedIds = idColType.ids().limit(1).toArray();
            Path csv = writeCsv(entries, """
                    %s,Peter,Parker
                    """.formatted(expectedIds[0]));

            NodeRowCollectingVisitor visitor = process(csv, entries, idColType.idType());

            idColType.assertIds(visitor.ids, 1);
            assertRowHasKeyValues(visitor.rowProps.getFirst(), prop("firstName", "Peter"), prop("lastName", "Parker"))
                    .doesNotContainKey(null)
                    .hasSize(2);
        }

        @ParameterizedTest
        @MethodSource("idColTypes")
        void shouldStoreNamedIdColumnAsProperty(IdColType idColType) throws IOException {
            Entry[] entries = new Entry[] {idEntry("heroId", idColType.idType()), stringPropertyEntry("firstName")};
            Object[] expectedIds = idColType.ids().limit(1).toArray();
            Path csv = writeCsv(entries, """
                    %s,Peter
                    """.formatted(expectedIds[0]));

            NodeRowCollectingVisitor visitor = process(csv, entries, idColType.idType());

            idColType.assertIds(visitor.ids, 1);
            assertRowHasKeyValues(
                    visitor.rowProps.getFirst(), prop("heroId", expectedIds[0]), prop("firstName", "Peter"));
        }

        @Test
        void shouldHandleQuotedValuesInNonIdColumns() throws IOException {
            var entries = new Entry[] {stringPropertyEntry("description"), idEntry("heroId", IdType.STRING)};
            Path csv = writeCsv(entries, """
                    "friendly, neighborhood",spider-man
                    "amazing, spectacular",spider-woman
                    """);

            var visitor = process(csv, entries, IdType.STRING);

            assertRowHasKeyValues(visitor.rowProps.get(0), prop("description", "friendly, neighborhood"));
            assertRowHasKeyValues(visitor.rowProps.get(1), prop("description", "amazing, spectacular"));
        }

        @Test
        void shouldParseEmptyStringValueAsNull() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), stringPropertyEntry("alias")};
            Path csv = writeCsv(entries, """
                    spider-man,
                    spider-woman,silk
                    """);

            var visitor = process(csv, entries, IdType.STRING);

            assertThat(visitor.rowProps.get(0)).doesNotContainKey("alias");
            assertRowHasKeyValues(visitor.rowProps.get(1), prop("alias", "silk"));
        }

        @Test
        void shouldSkipRowAndCollectOnDataAfterQuote() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), stringPropertyEntry("alias")};
            Path csv = writeCsv(entries, """
                    spider-man,"Pete"r
                    spider-woman,silk
                    """);

            var collector = new CollectingBadCollector();
            process(csv, entries, IdType.STRING, collector);

            assertThat(collector.dataAfterQuotes)
                    .containsExactly(new CollectingBadCollector.DataAfterQuote(2, "\"Pete\"r"));
        }

        @Test
        void shouldSkipRowAndCollectOnIllegalQuote() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), stringPropertyEntry("alias")};
            Path csv = writeCsv(entries, """
                    spider-man,Pe""ter
                    spider-woman,silk
                    """);

            var collector = new CollectingBadCollector();
            process(csv, entries, IdType.STRING, collector);

            assertThat(collector.illegalQuotes)
                    .containsExactly(new CollectingBadCollector.IllegalQuote(2, "Pe\"\"ter"));
        }

        @Test
        void shouldAbortAndNotContaminateNextRowOnDataAfterQuoteError() throws IOException {
            var entries = new Entry[] {
                idEntry("heroId", IdType.STRING), stringPropertyEntry("firstName"), stringPropertyEntry("alias")
            };
            Path csv = writeCsv(entries, """
                    spider-man,Peter,"Pete"r
                    spider-woman,Gwen,silk
                    """);

            var collector = new CollectingBadCollector();
            var visitor = process(csv, entries, IdType.STRING, collector);

            assertThat(visitor.abortedRowCount).isEqualTo(1);
            assertThat(visitor.rowProps).hasSize(1);
            assertRowHasKeyValues(
                    visitor.rowProps.getFirst(),
                    prop("heroId", "spider-woman"),
                    prop("firstName", "Gwen"),
                    prop("alias", "silk"));
        }

        @Test
        void shouldAbortAndNotContaminateNextRowOnIllegalQuoteError() throws IOException {
            var entries = new Entry[] {
                idEntry("heroId", IdType.STRING), stringPropertyEntry("firstName"), stringPropertyEntry("alias")
            };
            Path csv = writeCsv(entries, """
                    spider-man,Peter,Pe""ter
                    spider-woman,Gwen,silk
                    """);

            var collector = new CollectingBadCollector();
            var visitor = process(csv, entries, IdType.STRING, collector);

            assertThat(visitor.abortedRowCount).isEqualTo(1);
            assertThat(visitor.rowProps).hasSize(1);
            assertRowHasKeyValues(
                    visitor.rowProps.getFirst(),
                    prop("heroId", "spider-woman"),
                    prop("firstName", "Gwen"),
                    prop("alias", "silk"));
        }

        // -- id column parse errors abort the row --

        @Test
        void shouldAbortRowOnInvalidIntegerIdColumn() throws IOException {
            var entries = new Entry[] {
                idEntry("heroId", IdType.INTEGER), stringPropertyEntry("firstName"), stringPropertyEntry("lastName")
            };
            Path csv = writeCsv(entries, """
                    notanint,Peter,Parker
                    42,Gwen,Stacy
                    """);

            var collector = new CollectingBadCollector();
            var visitor = process(csv, entries, IdType.INTEGER, collector);

            assertThat(visitor.abortedRowCount).isEqualTo(1);
            assertThat(visitor.ids).containsExactly(42L);
            assertThat(visitor.rowProps).hasSize(1);
            assertRowHasKeyValues(
                    visitor.rowProps.getFirst(),
                    prop("heroId", 42L),
                    prop("firstName", "Gwen"),
                    prop("lastName", "Stacy"));
            assertThat(collector.invalidIds)
                    .containsExactly(new CollectingBadCollector.InvalidId(2, "notanint", EntityType.NODE));
        }

        @Test
        void shouldLeaveCarriageReturnOfCrlfRowOutOfReportedInvalidIdValue() throws IOException {
            var entries = new Entry[] {
                stringPropertyEntry("firstName"), stringPropertyEntry("lastName"), idEntry("heroId", IdType.INTEGER)
            };
            Path csv = writeCsv(entries, "Peter,Parker,notanint\r\nGwen,Stacy,42\r\n");

            var collector = new CollectingBadCollector();
            var visitor = process(csv, entries, IdType.INTEGER, collector);

            assertThat(visitor.ids).containsExactly(42L);
            assertThat(collector.invalidIds)
                    .containsExactly(new CollectingBadCollector.InvalidId(2, "notanint", EntityType.NODE));
        }

        @Test
        void shouldAbortRowOnWhitespaceOnlyIntegerIdColumn() throws IOException {
            var entries = new Entry[] {
                idEntry("heroId", IdType.INTEGER), stringPropertyEntry("firstName"), stringPropertyEntry("lastName")
            };
            Path csv = writeCsv(entries, """
                    \s,Peter,Parker
                    42,Gwen,Stacy
                    """);

            var collector = new CollectingBadCollector();
            var visitor = process(csv, entries, IdType.INTEGER, collector);

            assertThat(visitor.abortedRowCount).isEqualTo(1);
            assertThat(visitor.ids).containsExactly(42L);
            assertThat(visitor.rowProps).hasSize(1);
            assertRowHasKeyValues(
                    visitor.rowProps.getFirst(),
                    prop("heroId", 42L),
                    prop("firstName", "Gwen"),
                    prop("lastName", "Stacy"));
            assertThat(collector.invalidIds)
                    .containsExactly(new CollectingBadCollector.InvalidId(2, " ", EntityType.NODE));
        }

        @Test
        void shouldAbortRowOnDataAfterQuoteInStringIdColumn() throws IOException {
            var entries = new Entry[] {
                idEntry("heroId", IdType.STRING), stringPropertyEntry("firstName"), stringPropertyEntry("lastName")
            };
            Path csv = writeCsv(entries, """
                    "Pete"r,Peter,Parker
                    spider-woman,Gwen,Stacy
                    """);

            var collector = new CollectingBadCollector();
            var visitor = process(csv, entries, IdType.STRING, collector);

            assertThat(visitor.abortedRowCount).isEqualTo(1);
            assertThat(visitor.ids).containsExactly("spider-woman");
            assertThat(visitor.rowProps).hasSize(1);
            assertRowHasKeyValues(
                    visitor.rowProps.getFirst(),
                    prop("heroId", "spider-woman"),
                    prop("firstName", "Gwen"),
                    prop("lastName", "Stacy"));
            assertThat(collector.dataAfterQuotes)
                    .containsExactly(new CollectingBadCollector.DataAfterQuote(2, "\"Pete\"r"));
        }

        @Test
        void shouldAbortRowOnIllegalQuoteInStringIdColumn() throws IOException {
            var entries = new Entry[] {
                idEntry("heroId", IdType.STRING), stringPropertyEntry("firstName"), stringPropertyEntry("lastName")
            };
            Path csv = writeCsv(entries, """
                    Pe""ter,Peter,Parker
                    spider-woman,Gwen,Stacy
                    """);

            var collector = new CollectingBadCollector();
            var visitor = process(csv, entries, IdType.STRING, collector);

            assertThat(visitor.abortedRowCount).isEqualTo(1);
            assertThat(visitor.ids).containsExactly("spider-woman");
            assertThat(visitor.rowProps).hasSize(1);
            assertRowHasKeyValues(
                    visitor.rowProps.getFirst(),
                    prop("heroId", "spider-woman"),
                    prop("firstName", "Gwen"),
                    prop("lastName", "Stacy"));
            assertThat(collector.illegalQuotes)
                    .containsExactly(new CollectingBadCollector.IllegalQuote(2, "Pe\"\"ter"));
        }

        @Test
        void shouldAbortRowOnDataAfterQuoteInCompositePart() throws IOException {
            var entries = new Entry[] {
                idEntry("firstName", IdType.STRING), idEntry("lastName", IdType.STRING), stringPropertyEntry("alias")
            };
            Path csv = writeCsv(entries, """
                    "Pete"r,Parker,spider-man
                    Gwen,Stacy,spider-woman
                    """);

            var collector = new CollectingBadCollector();
            var visitor = process(csv, entries, IdType.STRING, collector);

            assertThat(visitor.abortedRowCount).isEqualTo(1);
            assertThat(visitor.ids).containsExactly("Gwen" + '\007' + "Stacy");
            assertThat(visitor.rowProps).hasSize(1);
            assertRowHasKeyValues(
                    visitor.rowProps.getFirst(),
                    prop("firstName", "Gwen"),
                    prop("lastName", "Stacy"),
                    prop("alias", "spider-woman"));
            assertThat(collector.dataAfterQuotes)
                    .containsExactly(new CollectingBadCollector.DataAfterQuote(2, "\"Pete\"r"));
        }

        // -- int --

        @Test
        void shouldParseIntColumnAsInteger() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("age", EXTRACTORS.int_())};
            Path csv = writeCsv(entries, """
                    spider-man,17
                    spider-woman,65
                    """);

            var visitor = process(csv, entries, IdType.STRING);

            assertRowHasKeyValues(visitor.rowProps.get(0), prop("age", 17));
            assertRowHasKeyValues(visitor.rowProps.get(1), prop("age", 65));
        }

        @Test
        void shouldParseQuotedIntColumnAsInteger() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("age", EXTRACTORS.int_())};
            Path csv = writeCsv(entries, "spider-man,\"17\"");

            var visitor = process(csv, entries, IdType.STRING);

            assertRowHasKeyValues(visitor.rowProps.getFirst(), prop("age", 17));
        }

        @ParameterizedTest(name = "trimStrings={0} age=<{1}>")
        @MethodSource("quotedIntegerValuesWithSpaces")
        void shouldParseQuotedIntColumnWithSpaces(boolean trimStrings, String age) throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("age", EXTRACTORS.int_())};
            Path csv = writeCsv(entries, "spider-man," + age);

            var visitor = process(
                    csv,
                    entries,
                    IdType.STRING,
                    Configuration.newBuilder().withTrimStrings(trimStrings).build(),
                    new CollectingBadCollector());

            assertRowHasKeyValues(visitor.rowProps.getFirst(), prop("age", 30));
        }

        private static Stream<Arguments> quotedIntegerValuesWithSpaces() {
            return Stream.of(
                    Arguments.of(true, "\"30\""),
                    Arguments.of(true, " \"30\""),
                    Arguments.of(true, "\"30\" "),
                    Arguments.of(true, "\" 30 \""),
                    Arguments.of(true, " \" 30 \" "),
                    Arguments.of(true, " 30 "),
                    Arguments.of(false, "\"30\""),
                    Arguments.of(false, "\" 30 \""),
                    Arguments.of(false, " 30 "));
        }

        @Test
        void shouldReturnNullForEmptyIntColumn() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("age", EXTRACTORS.int_())};
            Path csv = writeCsv(entries, "spider-man,");

            var visitor = process(csv, entries, IdType.STRING);

            assertThat(visitor.rowProps.getFirst()).doesNotContainKey("age");
        }

        private static Stream<Arguments> invalidNumericValues() {
            return Stream.of(
                    Arguments.of(
                            named("int", EXTRACTORS.int_()), "age", "notanint", 65, "Not an integer: \"notanint\""),
                    Arguments.of(
                            named("intOverflow", EXTRACTORS.int_()),
                            "age",
                            "3000000000",
                            65,
                            "Value 3000000000 is too big to be represented as int"),
                    Arguments.of(
                            named("float", EXTRACTORS.float_()),
                            "power",
                            "notafloat",
                            1.5,
                            "Not a number: \"notafloat\""),
                    Arguments.of(
                            named("long", EXTRACTORS.long_()),
                            "score",
                            "notalong",
                            65L,
                            "Not an integer: \"notalong\""),
                    Arguments.of(
                            named("longArray", EXTRACTORS.longArray()),
                            "ids",
                            "9999999999999999999;5",
                            65L,
                            "Value 9999999999999999999 is too big to be represented as long"));
        }

        @ParameterizedTest
        @MethodSource("invalidNumericValues")
        void shouldSkipRowAndCollectOnInvalidNumericValue(
                Extractor<?> extractor, String column, String badValue, Object goodValue, String message)
                throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry(column, extractor)};
            Path csv = writeCsv(entries, """
                    spider-man,%s
                    spider-woman,%s
                    """.formatted(badValue, goodValue));

            var collector = new CollectingBadCollector();
            var visitor = process(csv, entries, IdType.STRING, collector);

            assertThat(collector.badProperties)
                    .containsExactly(new CollectingBadCollector.BadProperty(2, column, badValue, message));
            assertThat(collector.invalidIds).isEmpty();
            assertThat(visitor.abortedRowCount).isEqualTo(1);
            assertThat(visitor.rowProps).hasSize(1);
            assertRowHasKeyValues(visitor.rowProps.getFirst(), prop("heroId", "spider-woman"));
        }

        @Test
        void shouldLeaveCarriageReturnOfCrlfRowOutOfReportedBadPropertyValue() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("age", EXTRACTORS.int_())};
            Path csv = writeCsv(entries, "spider-man,notanint\r\nspider-woman,65\r\n");

            var collector = new CollectingBadCollector();
            process(csv, entries, IdType.STRING, collector);

            assertThat(collector.badProperties)
                    .containsExactly(new CollectingBadCollector.BadProperty(
                            2, "age", "notanint", "Not an integer: \"notanint\""));
        }

        @Test
        void shouldAbortAndNotContaminateNextRowOnInvalidNumberError() throws IOException {
            var entries = new Entry[] {
                idEntry("heroId", IdType.STRING), stringPropertyEntry("firstName"), entry("age", EXTRACTORS.int_())
            };
            Path csv = writeCsv(entries, """
                    spider-man,Peter,notanint
                    spider-woman,Gwen,25
                    """);

            var collector = new CollectingBadCollector();
            var visitor = process(csv, entries, IdType.STRING, collector);

            assertThat(visitor.abortedRowCount).isEqualTo(1);
            assertThat(visitor.rowProps).hasSize(1);
            assertRowHasKeyValues(
                    visitor.rowProps.getFirst(),
                    prop("heroId", "spider-woman"),
                    prop("firstName", "Gwen"),
                    prop("age", 25));
        }

        // -- long --

        @Test
        void shouldParseLongColumnAsLong() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("score", EXTRACTORS.long_())};
            Path csv = writeCsv(entries, "spider-man,9876543210");

            var visitor = process(csv, entries, IdType.STRING);

            assertRowHasKeyValues(visitor.rowProps.getFirst(), prop("score", 9876543210L));
        }

        @Test
        void shouldParseQuotedLongColumnAsLong() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("score", EXTRACTORS.long_())};
            Path csv = writeCsv(entries, "spider-man,\"9876543210\"");

            var visitor = process(csv, entries, IdType.STRING);

            assertRowHasKeyValues(visitor.rowProps.getFirst(), prop("score", 9876543210L));
        }

        @Test
        void shouldReturnNullForEmptyLongColumn() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("score", EXTRACTORS.long_())};
            Path csv = writeCsv(entries, "spider-man,");

            var visitor = process(csv, entries, IdType.STRING);

            assertThat(visitor.rowProps.getFirst()).doesNotContainKey("score");
        }

        // -- columns holding no value --

        private static Stream<Named<Extractor<?>>> extractors() {
            return Stream.<Extractor<?>>of(
                            EXTRACTORS.string(),
                            EXTRACTORS.int_(),
                            EXTRACTORS.long_(),
                            EXTRACTORS.short_(),
                            EXTRACTORS.byte_(),
                            EXTRACTORS.boolean_(),
                            EXTRACTORS.char_(),
                            EXTRACTORS.float_(),
                            EXTRACTORS.double_(),
                            EXTRACTORS.point(),
                            EXTRACTORS.date(),
                            EXTRACTORS.time(),
                            EXTRACTORS.dateTime(),
                            EXTRACTORS.localTime(),
                            EXTRACTORS.localDateTime(),
                            EXTRACTORS.duration(),
                            EXTRACTORS.stringArray(),
                            EXTRACTORS.intArray(),
                            EXTRACTORS.longArray(),
                            EXTRACTORS.shortArray(),
                            EXTRACTORS.byteArray(),
                            EXTRACTORS.booleanArray(),
                            EXTRACTORS.floatArray(),
                            EXTRACTORS.doubleArray(),
                            EXTRACTORS.pointArray(),
                            EXTRACTORS.dateArray(),
                            EXTRACTORS.timeArray(),
                            EXTRACTORS.dateTimeArray(),
                            EXTRACTORS.localTimeArray(),
                            EXTRACTORS.localDateTimeArray(),
                            EXTRACTORS.durationArray(),
                            EXTRACTORS.int8Vector(),
                            EXTRACTORS.int16Vector(),
                            EXTRACTORS.int32Vector(),
                            EXTRACTORS.int64Vector(),
                            EXTRACTORS.float32Vector(),
                            EXTRACTORS.float64Vector())
                    .map(extractor -> named(extractor.name(), extractor));
        }

        @ParameterizedTest
        @MethodSource("extractors")
        void shouldReturnNullForEmptyColumn(Extractor<?> extractor) throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("value", extractor)};
            Path csv = writeCsv(entries, "spider-man,");

            var collector = new CollectingBadCollector();
            var visitor = process(csv, entries, IdType.STRING, collector);

            assertThat(visitor.abortedRowCount).isZero();
            assertThat(visitor.rowProps.getFirst()).doesNotContainKey("value");
            assertThat(collector.badProperties).isEmpty();
        }

        @ParameterizedTest
        @MethodSource("extractors")
        void shouldReturnNullForQuotedEmptyColumn(Extractor<?> extractor) throws IOException {
            // For a string column "" is not null.
            assumeFalse(extractor.equals(EXTRACTORS.string()));

            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("value", extractor)};
            Path csv = writeCsv(entries, "spider-man,\"\"");

            var collector = new CollectingBadCollector();
            var visitor = process(csv, entries, IdType.STRING, collector);

            assertThat(visitor.abortedRowCount).isZero();
            assertThat(visitor.rowProps.getFirst()).doesNotContainKey("value");
            assertThat(collector.badProperties).isEmpty();
        }

        @ParameterizedTest
        @MethodSource("extractors")
        void shouldReturnNullForEmptyTrailingColumnWithWindowsLineEndings(Extractor<?> extractor) throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("value", extractor)};
            Path csv = writeCsv(entries, """
                    spider-man,\r
                    spider-woman,\r
                    """);

            var collector = new CollectingBadCollector();
            var visitor = process(csv, entries, IdType.STRING, collector);

            assertThat(visitor.abortedRowCount).isZero();
            assertThat(visitor.rowProps).allSatisfy(row -> assertThat(row).doesNotContainKey("value"));
            assertThat(collector.badProperties).isEmpty();
        }

        @ParameterizedTest
        @MethodSource("extractors")
        void shouldReturnNullForWhitespaceOnlyColumnWhenTrimmingStrings(Extractor<?> extractor) throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("value", extractor)};
            Path csv = writeCsv(entries, "spider-man, ");

            var collector = new CollectingBadCollector();
            var visitor = process(
                    csv,
                    entries,
                    IdType.STRING,
                    Configuration.newBuilder().withTrimStrings(true).build(),
                    collector);

            assertThat(visitor.abortedRowCount).isZero();
            assertThat(visitor.rowProps.getFirst()).doesNotContainKey("value");
            assertThat(collector.badProperties).isEmpty();
        }

        @Test
        void shouldKeepQuotedEmptyStringColumn() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), stringPropertyEntry("value")};
            Path csv = writeCsv(entries, "spider-man,\"\"");

            var visitor = process(csv, entries, IdType.STRING);

            assertRowHasKeyValues(visitor.rowProps.getFirst(), prop("heroId", "spider-man"), prop("value", ""));
        }

        @Test
        void shouldReturnNullForQuotedEmptyStringColumnWhenEmptyQuotedStringsAsNull() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), stringPropertyEntry("value")};
            Path csv = writeCsv(entries, "spider-man,\"\"");

            var visitor = process(
                    csv,
                    entries,
                    IdType.STRING,
                    Configuration.newBuilder()
                            .withEmptyQuotedStringsAsNull(true)
                            .build(),
                    new CollectingBadCollector());

            assertThat(visitor.rowProps.getFirst()).doesNotContainKey("value");
        }

        // -- short --

        @Test
        void shouldParseShortColumnAsShort() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("level", EXTRACTORS.short_())};
            Path csv = writeCsv(entries, "spider-man,1000");

            var visitor = process(csv, entries, IdType.STRING);

            assertRowHasKeyValues(visitor.rowProps.getFirst(), prop("level", (short) 1000));
        }

        // -- byte --

        @Test
        void shouldParseByteColumnAsByte() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("rank", EXTRACTORS.byte_())};
            Path csv = writeCsv(entries, "spider-man,42");

            var visitor = process(csv, entries, IdType.STRING);

            assertRowHasKeyValues(visitor.rowProps.getFirst(), prop("rank", (byte) 42));
        }

        // -- boolean --

        @Test
        void shouldParseBooleanColumn() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("active", EXTRACTORS.boolean_())};
            Path csv = writeCsv(entries, """
                    spider-man,true
                    spider-woman,false
                    """);

            var visitor = process(csv, entries, IdType.STRING);

            assertRowHasKeyValues(visitor.rowProps.get(0), prop("active", true));
            assertRowHasKeyValues(visitor.rowProps.get(1), prop("active", false));
        }

        // -- float --

        @Test
        void shouldParseFloatColumnAsFloat() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("power", EXTRACTORS.float_())};
            Path csv = writeCsv(entries, "spider-man,1.5");

            var visitor = process(csv, entries, IdType.STRING);

            assertRowHasKeyValues(visitor.rowProps.getFirst(), prop("power", 1.5f));
        }

        // -- double --

        @Test
        void shouldParseDoubleColumnAsDouble() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("weight", EXTRACTORS.double_())};
            Path csv = writeCsv(entries, "spider-man,2.5");

            var visitor = process(csv, entries, IdType.STRING);

            assertRowHasKeyValues(visitor.rowProps.getFirst(), prop("weight", 2.5));
        }

        @Test
        void shouldReturnNullForEmptyDoubleColumn() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("weight", EXTRACTORS.double_())};
            Path csv = writeCsv(entries, "spider-man,");

            var visitor = process(csv, entries, IdType.STRING);

            assertThat(visitor.rowProps.getFirst()).doesNotContainKey("weight");
        }

        @Test
        void shouldParseQuotedDoubleColumnValue() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("weight", EXTRACTORS.double_())};
            Path csv = writeCsv(entries, """
                    spider-man,"2.5"
                    """);

            var visitor = process(csv, entries, IdType.STRING);

            assertRowHasKeyValues(visitor.rowProps.getFirst(), prop("weight", 2.5));
        }

        // -- char --

        @Test
        void shouldParseCharColumnAsCharacter() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("initial", EXTRACTORS.char_())};
            Path csv = writeCsv(entries, "spider-man,P");

            var visitor = process(csv, entries, IdType.STRING);

            assertRowHasKeyValues(visitor.rowProps.getFirst(), prop("initial", 'P'));
        }

        // -- temporal --

        @Test
        void shouldParseDateColumn() throws IOException {
            String raw = "2024-01-15";
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("birthday", EXTRACTORS.date())};
            Path csv = writeCsv(entries, "spider-man," + raw);

            var visitor = process(csv, entries, IdType.STRING);

            assertThat(visitor.rowProps.getFirst().get("birthday"))
                    .isEqualTo(EXTRACTORS.date().extract(raw.toCharArray(), 0, raw.length(), false));
        }

        @Test
        void shouldParseTimeColumn() throws IOException {
            String raw = "12:30:00Z";
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("wakeUp", EXTRACTORS.time())};
            Path csv = writeCsv(entries, "spider-man," + raw);

            var visitor = process(csv, entries, IdType.STRING);

            assertThat(visitor.rowProps.getFirst().get("wakeUp"))
                    .isEqualTo(EXTRACTORS.time().extract(raw.toCharArray(), 0, raw.length(), false));
        }

        @Test
        void shouldParseLocalTimeColumn() throws IOException {
            String raw = "12:30:00";
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("wakeUp", EXTRACTORS.localTime())};
            Path csv = writeCsv(entries, "spider-man," + raw);

            var visitor = process(csv, entries, IdType.STRING);

            assertThat(visitor.rowProps.getFirst().get("wakeUp"))
                    .isEqualTo(EXTRACTORS.localTime().extract(raw.toCharArray(), 0, raw.length(), false));
        }

        @Test
        void shouldParseDateTimeColumn() throws IOException {
            String raw = "2024-01-15T12:30:00Z";
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("timestamp", EXTRACTORS.dateTime())};
            Path csv = writeCsv(entries, "spider-man," + raw);

            var visitor = process(csv, entries, IdType.STRING);

            assertThat(visitor.rowProps.getFirst().get("timestamp"))
                    .isEqualTo(EXTRACTORS.dateTime().extract(raw.toCharArray(), 0, raw.length(), false));
        }

        @Test
        void shouldParseLocalDateTimeColumn() throws IOException {
            String raw = "2024-01-15T12:30:00";
            var entries =
                    new Entry[] {idEntry("heroId", IdType.STRING), entry("timestamp", EXTRACTORS.localDateTime())};
            Path csv = writeCsv(entries, "spider-man," + raw);

            var visitor = process(csv, entries, IdType.STRING);

            assertThat(visitor.rowProps.getFirst().get("timestamp"))
                    .isEqualTo(EXTRACTORS.localDateTime().extract(raw.toCharArray(), 0, raw.length(), false));
        }

        @Test
        void shouldParseDurationColumn() throws IOException {
            String raw = "P1Y2M3DT4H";
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("tenure", EXTRACTORS.duration())};
            Path csv = writeCsv(entries, "spider-man," + raw);

            var visitor = process(csv, entries, IdType.STRING);

            assertThat(visitor.rowProps.getFirst().get("tenure"))
                    .isEqualTo(EXTRACTORS.duration().extract(raw.toCharArray(), 0, raw.length(), false));
        }

        // -- arrays (default array delimiter is ';') --

        @Test
        void shouldParseStringArrayColumn() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("aliases", EXTRACTORS.stringArray())};
            Path csv = writeCsv(entries, "spider-man,peter;pete;spidey");

            var visitor = process(csv, entries, IdType.STRING);

            assertRowHasKeyValues(
                    visitor.rowProps.getFirst(), prop("aliases", new String[] {"peter", "pete", "spidey"}));
        }

        @Test
        void shouldParseIntArrayColumn() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("scores", EXTRACTORS.intArray())};
            Path csv = writeCsv(entries, "spider-man,1;2;3");

            var visitor = process(csv, entries, IdType.STRING);

            assertRowHasKeyValues(visitor.rowProps.getFirst(), prop("scores", new int[] {1, 2, 3}));
        }

        @Test
        void shouldParseLongArrayColumn() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("ids", EXTRACTORS.longArray())};
            Path csv = writeCsv(entries, "spider-man,100;200;300");

            var visitor = process(csv, entries, IdType.STRING);

            assertRowHasKeyValues(visitor.rowProps.getFirst(), prop("ids", new long[] {100L, 200L, 300L}));
        }

        @Test
        void shouldParseDoubleArrayColumn() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("ratios", EXTRACTORS.doubleArray())};
            Path csv = writeCsv(entries, "spider-man,0.5;1.5;2.5");

            var visitor = process(csv, entries, IdType.STRING);

            assertRowHasKeyValues(visitor.rowProps.getFirst(), prop("ratios", new double[] {0.5, 1.5, 2.5}));
        }

        @Test
        void shouldParseFloatArrayColumn() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("coords", EXTRACTORS.floatArray())};
            Path csv = writeCsv(entries, "spider-man,0.5;1.5;2.5");

            var visitor = process(csv, entries, IdType.STRING);

            assertRowHasKeyValues(visitor.rowProps.getFirst(), prop("coords", new float[] {0.5f, 1.5f, 2.5f}));
        }

        @Test
        void shouldParseBooleanArrayColumn() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("flags", EXTRACTORS.booleanArray())};
            Path csv = writeCsv(entries, "spider-man,true;false;true");

            var visitor = process(csv, entries, IdType.STRING);

            assertRowHasKeyValues(visitor.rowProps.getFirst(), prop("flags", new boolean[] {true, false, true}));
        }

        @Test
        void shouldParseDateArrayColumn() throws IOException {
            String raw = "2024-01-15;2024-06-01";
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("dates", EXTRACTORS.dateArray())};
            Path csv = writeCsv(entries, "spider-man," + raw);

            var visitor = process(csv, entries, IdType.STRING);

            assertThat(visitor.rowProps.getFirst().get("dates"))
                    .isEqualTo(EXTRACTORS.dateArray().extract(raw.toCharArray(), 0, raw.length(), false));
        }

        @Test
        void shouldParseDurationArrayColumn() throws IOException {
            String raw = "P1Y;P2M;P3D";
            var entries =
                    new Entry[] {idEntry("heroId", IdType.STRING), entry("durations", EXTRACTORS.durationArray())};
            Path csv = writeCsv(entries, "spider-man," + raw);

            var visitor = process(csv, entries, IdType.STRING);

            assertThat(visitor.rowProps.getFirst().get("durations"))
                    .isEqualTo(EXTRACTORS.durationArray().extract(raw.toCharArray(), 0, raw.length(), false));
        }

        // -- vectors (default vector delimiter is ';') --

        @Test
        void shouldParseFloat32VectorColumn() throws IOException {
            String raw = "1.0;2.5;-3.25";
            var entries =
                    new Entry[] {idEntry("heroId", IdType.STRING), entry("embedding", EXTRACTORS.float32Vector())};
            Path csv = writeCsv(entries, "spider-man," + raw);

            var visitor = process(csv, entries, IdType.STRING);

            assertThat(visitor.rowProps.getFirst().get("embedding"))
                    .isEqualTo(EXTRACTORS.float32Vector().extract(raw.toCharArray(), 0, raw.length(), false));
        }

        @Test
        void shouldParseFloat64VectorColumn() throws IOException {
            String raw = "0.1;0.2;0.3;0.4";
            var entries =
                    new Entry[] {idEntry("heroId", IdType.STRING), entry("embedding", EXTRACTORS.float64Vector())};
            Path csv = writeCsv(entries, "spider-man," + raw);

            var visitor = process(csv, entries, IdType.STRING);

            assertThat(visitor.rowProps.getFirst().get("embedding"))
                    .isEqualTo(EXTRACTORS.float64Vector().extract(raw.toCharArray(), 0, raw.length(), false));
        }

        @Test
        void shouldParseInt32VectorColumn() throws IOException {
            String raw = "1;2;3;4";
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("ids", EXTRACTORS.int32Vector())};
            Path csv = writeCsv(entries, "spider-man," + raw);

            var visitor = process(csv, entries, IdType.STRING);

            assertThat(visitor.rowProps.getFirst().get("ids"))
                    .isEqualTo(EXTRACTORS.int32Vector().extract(raw.toCharArray(), 0, raw.length(), false));
        }

        @Test
        void shouldParseQuotedVectorColumn() throws IOException {
            String raw = "1.0;2.0;3.0";
            var entries =
                    new Entry[] {idEntry("heroId", IdType.STRING), entry("embedding", EXTRACTORS.float32Vector())};
            Path csv = writeCsv(entries, "spider-man,\"" + raw + "\"");

            var visitor = process(csv, entries, IdType.STRING);

            assertThat(visitor.rowProps.getFirst().get("embedding"))
                    .isEqualTo(EXTRACTORS.float32Vector().extract(raw.toCharArray(), 0, raw.length(), false));
        }

        // -- char[] fallback path (BufferedCharSeeker mirroring + optionalParameter forwarding) --

        @Test
        void shouldUnescapeQuotesInsideQuotedArrayCell() throws IOException {
            // BufferedCharSeeker treats "" inside a quoted field as an escaped ", so the array elements should be
            // a"b and c"d - not a""b and c""d.
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), entry("aliases", EXTRACTORS.stringArray())};
            Path csv = writeCsv(entries, "spider-man,\"a\"\"b;c\"\"d\"");

            var visitor = process(csv, entries, IdType.STRING);

            assertRowHasKeyValues(visitor.rowProps.getFirst(), prop("aliases", new String[] {"a\"b", "c\"d"}));
        }

        @Test
        void shouldForwardOptionalParameterToTimeExtractor() throws IOException {
            // Without the timezone optionalParameter, the time extractor falls back to UTC. With it, the parsed
            // OffsetTime carries the +10:00 offset declared in the header.
            CSVHeaderInformation timezoneHeader = TimeValue.parseHeaderInformation("{timezone:+10:00}");
            var entries = new Entry[] {
                idEntry("heroId", IdType.STRING), entryWithOptionalParameter("at", EXTRACTORS.time(), timezoneHeader)
            };
            Path csv = writeCsv(entries, "spider-man,02:41:34");

            var visitor = process(csv, entries, IdType.STRING);

            assertThat(visitor.rowProps.getFirst().get("at"))
                    .isEqualTo(TimeValue.time(2, 41, 34, 0, ZoneOffset.ofHours(10)));
        }

        // -- label --

        @Test
        void shouldVisitNoLabelsForEmptyLabelColumn() throws IOException {
            // An empty :LABEL cell parses to a null value rather than an empty array; it must be treated as "no
            // labels" instead of throwing.
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), labelEntry("label")};
            Path csv = writeCsv(entries, "spider-man,");

            var visitor = process(csv, entries, IdType.STRING);

            assertThat(visitor.rowLabels.getFirst()).isEmpty();
        }

        @Test
        void shouldCallVisitLabelForLabelColumn() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), labelEntry("label")};
            Path csv = writeCsv(entries, "spider-man,Person");

            var visitor = process(csv, entries, IdType.STRING);

            assertThat(visitor.rowLabels.getFirst()).containsExactly("Person");
            assertThat(visitor.rowProps.getFirst()).doesNotContainKey("label");
        }

        @Test
        void shouldCallVisitLabelForEachLabelInMultiValueCell() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), labelEntry("label")};
            Path csv = writeCsv(entries, "spider-man,Person;Hero;Vigilante");

            var visitor = process(csv, entries, IdType.STRING);

            assertThat(visitor.rowLabels.getFirst()).containsExactly("Person", "Hero", "Vigilante");
        }

        @Test
        void shouldTrackLabelsPerRow() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), labelEntry("label")};
            Path csv = writeCsv(entries, """
                    spider-man,Hero
                    spider-woman,Vigilante
                    """);

            var visitor = process(csv, entries, IdType.STRING);

            assertThat(visitor.rowLabels)
                    .satisfiesExactly(
                            labels -> assertThat(labels).containsExactly("Hero"),
                            labels -> assertThat(labels).containsExactly("Vigilante"));
        }

        // -- missing trailing newline --

        @Test
        void shouldParseMultiRowFileWithoutTrailingNewline() throws IOException {
            var entries = new Entry[] {
                stringPropertyEntry("firstName"), stringPropertyEntry("lastName"), idEntry("heroId", IdType.STRING)
            };
            Path csv = writeCsv(entries, """
                Peter,Parker,spider-man
                Gwen,Stacy,spider-woman""");

            var visitor = process(csv, entries, IdType.STRING);

            assertThat(visitor.rowProps)
                    .satisfiesExactly(
                            row -> assertRowHasKeyValues(
                                    row,
                                    prop("firstName", "Peter"),
                                    prop("lastName", "Parker"),
                                    prop("heroId", "spider-man")),
                            row -> assertRowHasKeyValues(
                                    row,
                                    prop("firstName", "Gwen"),
                                    prop("lastName", "Stacy"),
                                    prop("heroId", "spider-woman")));
        }

        @Test
        void shouldParseSingleRowFileWithoutTrailingNewline() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), stringPropertyEntry("firstName")};
            Path csv = writeCsv(entries, "spider-man,Peter");

            var visitor = process(csv, entries, IdType.STRING);

            assertRowHasKeyValues(
                    visitor.rowProps.getFirst(), prop("heroId", "spider-man"), prop("firstName", "Peter"));
        }

        @Test
        void shouldStillSurfaceUnclosedQuoteAtEofWithoutTrailingNewline() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), stringPropertyEntry("alias")};
            Path csv = writeCsv(entries, "spider-man,\"Peter");

            var collector = new CollectingBadCollector();
            assertThatThrownBy(() -> process(csv, entries, IdType.STRING, collector))
                    .isInstanceOf(IllegalStateException.class);
        }

        @Test
        void shouldEmitAdditionalLabelsAfterCsvLabels() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), labelEntry("label")};
            Path csv = writeCsv(entries, """
                spider-man,Hero
                spider-woman,Vigilante
                """);

            var visitor = processWithAdditionalLabels(csv, entries, IdType.STRING, Set.of("Person"));

            assertThat(visitor.rowLabels)
                    .satisfiesExactly(
                            labels -> assertThat(labels).containsExactlyInAnyOrder("Hero", "Person"),
                            labels -> assertThat(labels).containsExactlyInAnyOrder("Vigilante", "Person"));
        }

        @Test
        void shouldEmitAdditionalLabelsWhenNoLabelColumn() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), stringPropertyEntry("alias")};
            Path csv = writeCsv(entries, """
                spider-man,Peter
                spider-woman,Gwen
                """);

            var visitor = processWithAdditionalLabels(csv, entries, IdType.STRING, Set.of("Person", "Hero"));

            assertThat(visitor.rowLabels)
                    .satisfiesExactly(
                            labels -> assertThat(labels).containsExactlyInAnyOrder("Person", "Hero"),
                            labels -> assertThat(labels).containsExactlyInAnyOrder("Person", "Hero"));
        }

        @Test
        void shouldNotEmitAdditionalLabelsWhenFileGroupHasNone() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), labelEntry("label")};
            Path csv = writeCsv(entries, "spider-man,Hero");

            var visitor = processWithAdditionalLabels(csv, entries, IdType.STRING, Set.of());

            assertThat(visitor.rowLabels.getFirst()).containsExactly("Hero");
        }

        @Test
        void shouldNotAddDuplicateLabelsWhenBothInAdditionalAndColumn() throws IOException {
            var entries = new Entry[] {idEntry("heroId", IdType.STRING), labelEntry("label")};
            Path csv = writeCsv(entries, "spider-man,Hero");

            var visitor = processWithAdditionalLabels(csv, entries, IdType.STRING, Set.of("Hero"));

            assertThat(visitor.rowLabels.getFirst()).containsExactly("Hero");
            assertThat(visitor.rowLabels.size()).isEqualTo(1);
        }

        @Test
        void shouldIsolateLabelsBetweenFileGroups() throws IOException {
            Entry[] entries = new Entry[] {idEntry("heroId", IdType.STRING)};
            Path csv1 = writeCsv(entries, "spider-man");
            Path csv2 = writeCsv(entries, "spider-woman");

            FileGroup group1 = new FileGroup(new FileGroup.NumberedFile(0, csv1));
            FileGroup group2 = new FileGroup(new FileGroup.NumberedFile(0, csv2));

            Map<Set<String>, List<FileGroup>> fileGroupsByAdditionalLabels = new HashMap<>();
            fileGroupsByAdditionalLabels.put(Set.of("Hero"), List.of(group1));
            fileGroupsByAdditionalLabels.put(Set.of("Vigilante"), List.of(group2));

            Map<Path, Header> headersByPath = new HashMap<>();
            headersByPath.put(csv1, new Header(entries));
            headersByPath.put(csv2, new Header(entries));

            var reader = CsvNodePropertyColumnReader.create(
                    directory.getFileSystem(),
                    true,
                    Charset.defaultCharset(),
                    headersByPath,
                    fileGroupsByAdditionalLabels,
                    COMMAS.toBuilder().withBufferSize(chunkSize()).build(),
                    IdType.STRING,
                    new CollectingBadCollector());

            var visitor1 = new NodeRowCollectingVisitor();
            reader.processFileGroup(group1, visitor1);
            var visitor2 = new NodeRowCollectingVisitor();
            reader.processFileGroup(group2, visitor2);

            assertThat(visitor1.rowLabels.getFirst()).containsExactly("Hero");
            assertThat(visitor2.rowLabels.getFirst()).containsExactly("Vigilante");
        }

        // -- helpers --

        private NodeRowCollectingVisitor process(Path csv, Entry[] entries, IdType idType) throws IOException {
            return process(csv, entries, idType, new CollectingBadCollector());
        }

        private NodeRowCollectingVisitor process(
                Path csv, Entry[] entries, IdType idType, CollectingBadCollector collector) throws IOException {
            return process(csv, entries, idType, COMMAS, collector);
        }

        private NodeRowCollectingVisitor process(
                Path csv, Entry[] entries, IdType idType, Configuration csvConfig, CollectingBadCollector collector)
                throws IOException {
            return runReader(
                    csv,
                    entries,
                    collector,
                    new FileGroup(new FileGroup.NumberedFile(0, csv)),
                    Collections.emptyMap(),
                    idType,
                    csvConfig);
        }

        private NodeRowCollectingVisitor processWithAdditionalLabels(
                Path csv, Entry[] entries, IdType idType, Set<String> additionalLabels) throws IOException {
            FileGroup fileGroup = new FileGroup(new FileGroup.NumberedFile(0, csv));
            Map<Set<String>, List<FileGroup>> fileGroupsByAdditionalLabels = new HashMap<>();
            fileGroupsByAdditionalLabels.put(additionalLabels, List.of(fileGroup));

            return runReader(
                    csv,
                    entries,
                    new CollectingBadCollector(),
                    fileGroup,
                    fileGroupsByAdditionalLabels,
                    idType,
                    COMMAS);
        }

        private NodeRowCollectingVisitor runReader(
                Path csv,
                Entry[] entries,
                CollectingBadCollector collector,
                FileGroup fileGroup,
                Map<Set<String>, List<FileGroup>> additionalLabelsByFileGroup,
                IdType idType,
                Configuration baseCsvConfig)
                throws IOException {
            Map<Path, Header> headersByPath = new HashMap<>();
            headersByPath.put(csv, new Header(entries));
            Configuration csvConfig =
                    baseCsvConfig.toBuilder().withBufferSize(chunkSize()).build();
            var reader = CsvNodePropertyColumnReader.create(
                    directory.getFileSystem(),
                    true,
                    Charset.defaultCharset(),
                    headersByPath,
                    additionalLabelsByFileGroup,
                    csvConfig,
                    idType,
                    collector);
            NodeRowCollectingVisitor visitor = new NodeRowCollectingVisitor();
            reader.processFileGroup(fileGroup, visitor);
            return visitor;
        }

        protected NodeRowCollectingVisitor processFromMarkers(
                Path csv,
                Entry[] entries,
                int fileGlobalId,
                IdType idType,
                NodeMarker nodeMarker,
                Optional<Integer> stopAfterRows)
                throws IOException {
            Map<Path, Header> headersByPath = Map.of(csv, new Header(entries));
            Configuration csvConfig =
                    COMMAS.toBuilder().withBufferSize(chunkSize()).build();
            var reader = CsvNodePropertyColumnReader.create(
                    directory.getFileSystem(),
                    true,
                    Charset.defaultCharset(),
                    headersByPath,
                    Collections.emptyMap(),
                    csvConfig,
                    idType,
                    new CollectingBadCollector());
            var visitor = new NodeRowCollectingVisitor();
            // A present stopAfterRows stops after that many rows; an empty one reads to EOF.
            BooleanSupplier shouldStop = stopAfterRows
                    .<BooleanSupplier>map(limit -> () -> visitor.rowProps.size() >= limit)
                    .orElse(() -> false);
            reader.processFromNodeMarker(
                    new FileGroup.NumberedFile(fileGlobalId, csv), nodeMarker, visitor, shouldStop);
            return visitor;
        }

        @Test
        void shouldStopSamplingAfterEstimateSampleSize() throws IOException {
            // Fixed-width rows keep the byte budget mapping to a known row count. The sampler must stop around
            // ESTIMATE_SAMPLE_SIZE; since stopping is checked before each row but chunks are read whole, at most
            // one chunk past the budget can be read — far before the end of this ~2 MiB file.
            String rowFormat = "%07d,n%07d\n";
            int rowBytes = rowFormat.formatted(0, 0).getBytes().length;
            int rowCount = Math.round((CsvHeaderExtractor.ESTIMATE_SAMPLE_SIZE * 2) / rowBytes);
            StringBuilder rows = new StringBuilder(rowCount * rowBytes);
            for (int i = 0; i < rowCount; i++) {
                rows.append(rowFormat.formatted(i, i));
            }
            var entries = new Entry[] {idEntry("id", EXTRACTORS.long_()), stringPropertyEntry("name")};
            Path csv = writeCsv(entries, rows.toString());
            // The sampler's byte budget and returned byte count are in decompressed bytes, so assert against the
            // uncompressed content size rather than the container's (a zipped container is smaller).
            long contentBytes = rowCount * (long) rowBytes;
            assertThat(contentBytes).isGreaterThan(CsvHeaderExtractor.ESTIMATE_SAMPLE_SIZE);

            Map<Path, Header> headersByPath = Map.of(csv, new Header(entries));
            Configuration csvConfig =
                    COMMAS.toBuilder().withBufferSize(chunkSize()).build();
            var reader = CsvNodePropertyColumnReader.create(
                    directory.getFileSystem(),
                    true,
                    Charset.defaultCharset(),
                    headersByPath,
                    Collections.emptyMap(),
                    csvConfig,
                    IdType.INTEGER,
                    new CollectingBadCollector());
            var visitor = new NodeRowCollectingVisitor();
            long bytesRead = reader.sampleFile(new FileGroup.NumberedFile(0, csv), visitor, true)
                    .bytesRead();

            assertThat(bytesRead).isLessThan(contentBytes);
            assertThat(bytesRead).isLessThanOrEqualTo(CsvHeaderExtractor.ESTIMATE_SAMPLE_SIZE + chunkSize());
            long sampledRowsUpperBound = (CsvHeaderExtractor.ESTIMATE_SAMPLE_SIZE + chunkSize()) / rowBytes;
            assertThat(visitor.rowProps.size()).isLessThanOrEqualTo((int) sampledRowsUpperBound);
        }

        @Test
        void shouldForwardReadIsForSamplingFlagToReadables() throws IOException {
            assertAdaptForSamplingCalledWith(true);
        }

        @Test
        void shouldForwardReadIsForSamplingFlagToReadablesWhenNotForSampling() throws IOException {
            assertAdaptForSamplingCalledWith(false);
        }

        private void assertAdaptForSamplingCalledWith(boolean readIsForSampling) throws IOException {
            var entries = new Entry[] {idEntry("id", EXTRACTORS.long_()), stringPropertyEntry("name")};
            Path csv = writeCsv(entries, "1,a\n2,b\n");
            var csvConfig = COMMAS.toBuilder()
                    .withBufferSize(chunkSize())
                    .withReadIsForSampling(readIsForSampling)
                    .build();
            var reader = CsvNodePropertyColumnReader.create(
                    directory.getFileSystem(),
                    true,
                    Charset.defaultCharset(),
                    Map.of(csv, new Header(entries)),
                    Collections.emptyMap(),
                    csvConfig,
                    IdType.INTEGER,
                    new CollectingBadCollector());
            var visitor = new NodeRowCollectingVisitor();

            try (var readables = mockStatic(Readables.class, CALLS_REAL_METHODS)) {
                reader.sampleFile(new FileGroup.NumberedFile(0, csv), visitor, true);

                readables.verify(() -> Readables.adaptForSampling(csv, readIsForSampling));
            }

            assertThat(visitor.rowProps).hasSize(2);
        }

        protected static Entry stringPropertyEntry(String name) {
            return new Entry(name, Type.PROPERTY, new Group(0, null), EXTRACTORS.string());
        }

        private static Entry entry(String name, Extractor<?> extractor) {
            return new Entry(name, Type.PROPERTY, new Group(0, null), extractor);
        }

        private static Entry idEntry(String name, Extractor<?> extractor) {
            return new Entry(name, Type.ID, new Group(0, null), extractor);
        }

        private static Entry entryWithOptionalParameter(
                String name, Extractor<?> extractor, CSVHeaderInformation optionalParameter) {
            return new Entry(
                    null,
                    name,
                    Type.PROPERTY,
                    new Group(0, null),
                    extractor,
                    Collections.emptyMap(),
                    optionalParameter);
        }

        private static Entry labelEntry(String name) {
            return new Entry(name, Type.LABEL, new Group(0, null), EXTRACTORS.stringArray());
        }
    }

    // Make sure that this is bigger than the longest field in the test CSVs.
    @Nested
    class SmallChunkSize extends Base {
        @Override
        int chunkSize() {
            return 36;
        }

        // -- processFromNodeMarker --
        //
        // Test data layout (chunkSize = 36):
        //   ALIGNED_ROWS    — 11 rows of 6 bytes ("aX,AX\n") = 66 bytes. Chunk K spans file bytes
        //                     [K*36, (K+1)*36), 6 rows per chunk, no stitching. Chunk 0 holds rows 1–6;
        //                     chunk 1 holds rows 7–11 (30 bytes; this chunk is shorter than chunkSize).
        //   STITCHING_ROWS  — 11 rows of 5 bytes ("aX,Y\n") = 55 bytes. Rows do not divide chunkSize, so
        //                     chunks start mid-row and stitch in the trailing partial row from the
        //                     previous chunk. Effective (overlapping) byte ranges:
        //                         chunk 0 = [0,  36) → rows 1–7  + 1 byte of row 8
        //                         chunk 1 = [35, 55) → rows 8–11 (4 rows, no trailing leftover)
        //
        // Marker convention (matches the producer at CsvNodeIdColumnReader#visit and
        // AbstractCsvColumnReader#byteOffsetOfFirstRowInChunk):
        //   byteOffsetOfFileChunk = file byte where the FIRST ROW of the current chunk's encoded
        //                           buffer starts (after stitching), NOT the channel read position.
        //   separatorsToSkip      = number of separator-offsets consumed by rows processed in the
        //                           current chunk before the next row to be visited.
        //   lineNumber            = 1-based line of the next row to be visited.

        private static final String ALIGNED_ROWS = """
                aa,Aa
                ab,Ab
                ac,Ac
                ad,Ad
                ae,Ae
                af,Af
                ag,Ag
                ah,Ah
                ai,Ai
                aj,Aj
                ak,Ak
                """;

        private static final String STITCHING_ROWS = """
                aa,A
                ab,B
                ac,C
                ad,D
                ae,E
                af,F
                ag,G
                ah,H
                ai,I
                aj,J
                ak,K
                """;

        @Test
        void processFromNodeMarkerShouldTreatTrailingColumnsOfShortRowAsAbsent() throws IOException {
            var entries = new Entry[] {stringPropertyEntry("first"), stringPropertyEntry("second")};
            Path csv = writeCsvWithoutHeader("""
                    aa,Aa
                    ab
                    ac,Ac
                    """);

            var visitor =
                    processFromMarkers(csv, entries, 0, IdType.STRING, new NodeMarker(0, 0, 0, 1), Optional.empty());

            assertThat(visitor.rowProps)
                    .satisfiesExactly(
                            row -> assertRowHasKeyValues(row, prop("first", "aa"), prop("second", "Aa")),
                            row -> assertRowHasKeyValues(row, prop("first", "ab"))
                                    .containsOnlyKeys("first"),
                            row -> assertRowHasKeyValues(row, prop("first", "ac"), prop("second", "Ac")));
            assertThat(visitor.ids).hasSize(3).containsOnly(ANONYMOUS);
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("processFromNodeMarkerCases")
        void processFromNodeMarker(
                String displayName,
                String rows,
                NodeMarker nodeMarker,
                Optional<Integer> stopAfterRows,
                int firstExpectedRow,
                int lastExpectedRow)
                throws IOException {
            var entries = new Entry[] {idEntry("id", IdType.STRING), stringPropertyEntry("name")};
            Path csv = writeCsvWithoutHeader(rows);

            var visitor = processFromMarkers(csv, entries, 0, IdType.STRING, nodeMarker, stopAfterRows);

            int expectedSize = lastExpectedRow - firstExpectedRow + 1;
            assertThat(visitor.rowProps).hasSize(expectedSize);
            assertRowHasKeyValues(visitor.rowProps.get(0), prop("id", expectedId(firstExpectedRow)));
            assertRowHasKeyValues(visitor.rowProps.get(expectedSize - 1), prop("id", expectedId(lastExpectedRow)));
        }

        @ParameterizedTest(name = "{0}")
        @MethodSource("processFromNodeMarkerNoIdColumnCases")
        void processFromNodeMarkerWithNoIdColumn(
                String displayName,
                IdType idType,
                String rows,
                NodeMarker nodeMarker,
                Optional<Integer> stopAfterRows,
                int firstExpectedRow,
                int lastExpectedRow)
                throws IOException {
            var entries = new Entry[] {stringPropertyEntry("first"), stringPropertyEntry("second")};
            Path csv = writeCsvWithoutHeader(rows);

            var visitor = processFromMarkers(csv, entries, 0, idType, nodeMarker, stopAfterRows);

            int expectedSize = lastExpectedRow - firstExpectedRow + 1;
            assertThat(visitor.rowProps).hasSize(expectedSize);
            assertRowHasKeyValues(visitor.rowProps.get(0), prop("first", expectedId(firstExpectedRow)));
            assertRowHasKeyValues(visitor.rowProps.get(expectedSize - 1), prop("first", expectedId(lastExpectedRow)));
            // Each row read reserves exactly one internal id, whether the read resumes from a marker or stops early.
            assertThat(visitor.ids).hasSize(expectedSize).containsOnly(ANONYMOUS);
        }

        // The no-ID-column header behaves the same for every id type, but each id type routes through a different
        // reader, so the marker cases are run against all of them.
        static Stream<Arguments> processFromNodeMarkerNoIdColumnCases() {
            return processFromNodeMarkerCases().flatMap(testCase -> {
                Object[] args = testCase.get();
                return Stream.of(idColTypes())
                        .map(idColType -> Arguments.of(
                                args[0] + "-" + idColType.idType(),
                                idColType.idType(),
                                args[1],
                                args[2],
                                args[3],
                                args[4],
                                args[5]));
            });
        }

        // 1-indexed: row 1 → "aa", row 11 → "ak". Matches both ALIGNED_ROWS and STITCHING_ROWS.
        private static String expectedId(int row) {
            return "a" + (char) ('a' + row - 1);
        }

        // Each case resumes from a node marker and either reads to end of file (stopAfterRows = 0) or stops once
        // shouldStop has seen stopAfterRows rows. The read-to-EOF cases exercise that the producer-encoded start state
        // (byte offset / separators / line) lands the consumer on the right row across aligned and stitched chunk
        // boundaries; the bounded cases exercise that shouldStop halts the read mid-file at the expected row, in both
        // aligned and stitched chunking.
        static Stream<Arguments> processFromNodeMarkerCases() {
            return Stream.of(
                    // -- read to end of file (stopAfterRows empty) --
                    Arguments.of(
                            "readEntireFileFromBeginning",
                            ALIGNED_ROWS,
                            new NodeMarker(0, 0, 0, 1),
                            Optional.empty(),
                            1,
                            11),
                    Arguments.of(
                            "startFromMarkerAtFirstRowOfAlignedChunk",
                            ALIGNED_ROWS,
                            new NodeMarker(0, 36, 0, 7),
                            Optional.empty(),
                            7,
                            11),
                    Arguments.of(
                            "startFromMarkerAtFourthRowOfAlignedChunk",
                            ALIGNED_ROWS,
                            new NodeMarker(0, 36, 6, 10),
                            Optional.empty(),
                            10,
                            11),
                    Arguments.of(
                            "startFromMarkerAtFirstRowOfStitchedChunk",
                            STITCHING_ROWS,
                            new NodeMarker(0, 35, 0, 8),
                            Optional.empty(),
                            8,
                            11),
                    Arguments.of(
                            "startFromMarkerAtFourthRowOfStitchedChunk",
                            STITCHING_ROWS,
                            new NodeMarker(0, 35, 6, 11),
                            Optional.empty(),
                            11,
                            11),
                    // -- stop after a bounded number of rows (shouldStop) --
                    Arguments.of(
                            "stopAfterThreeRowsWithinFirstChunk",
                            ALIGNED_ROWS,
                            new NodeMarker(0, 0, 0, 1),
                            Optional.of(3),
                            1,
                            3),
                    Arguments.of(
                            "stopAtAlignedChunkBoundary",
                            ALIGNED_ROWS,
                            new NodeMarker(0, 0, 0, 1),
                            Optional.of(6),
                            1,
                            6),
                    Arguments.of(
                            "stopMidSecondAlignedChunk",
                            ALIGNED_ROWS,
                            new NodeMarker(0, 0, 0, 1),
                            Optional.of(9),
                            1,
                            9),
                    Arguments.of(
                            "stopAtStitchedChunkBoundary",
                            STITCHING_ROWS,
                            new NodeMarker(0, 0, 0, 1),
                            Optional.of(7),
                            1,
                            7),
                    Arguments.of(
                            "stopMidStitchedChunk", STITCHING_ROWS, new NodeMarker(0, 0, 0, 1), Optional.of(10), 1, 10),
                    Arguments.of(
                            "stopAfterMarkerStartMidFile",
                            ALIGNED_ROWS,
                            new NodeMarker(0, 36, 0, 7),
                            Optional.of(2),
                            7,
                            8));
        }
    }

    @Nested
    class DefaultChunkSize extends Base {
        @Override
        int chunkSize() {
            return Configuration.Builder.DEFAULT_BUFFER_SIZE_IF_RESUMABLE;
        }
    }
}
